"""Shared transport for native datasets; business mapping belongs in ETL."""

from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
import math
from urllib.parse import parse_qs, urlsplit

import backoff
from isodate import parse_datetime
from jsonschema import Draft7Validator, ValidationError
from requests.exceptions import SSLError, TooManyRedirects
from hotglue_etl_exceptions import InvalidCredentialsError
from hotglue_singer_sdk.authenticators import APIKeyAuthenticator
from hotglue_singer_sdk.exceptions import ConfigValidationError, FatalAPIError
from hotglue_singer_sdk.helpers._network import giveup_oserror_not_transient_network
from hotglue_singer_sdk.streams import RESTStream


def utc_timestamp(value):
    try:
        timestamp = parse_datetime(value)
        if timestamp.utcoffset() is None:
            raise ValueError
        return timestamp.astimezone(timezone.utc)
    except (AttributeError, TypeError, ValueError, OverflowError):
        raise FatalAPIError("Missing or invalid timezone-aware source timestamp.") from None


_DEFAULT_DATASETS = {
    "assortment": "hfs-assortement",
    "purchase-assortment": "hfs-purchase-assortment",
}


class ReflexSystemsStream(RESTStream):
    path = ""
    primary_keys = []
    replication_key = "updated_at"
    is_sorted = False
    timeout = 30

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        if self.name == "sales-order-receipts":
            self.primary_keys = ["receipt_id"]
        self.requests_session.max_redirects = 0
        self._imported_at = None
        self._retry_after = 0.0
        self._row_validator = Draft7Validator(self.schema)

    def apply_catalog(self, catalog):
        super().apply_catalog(catalog)
        if self.selected and not self.metadata.resolve_selection()[
            ("properties", "updated_at")
        ]:
            raise ConfigValidationError("updated_at is required and cannot be deselected.")

    @property
    def url_base(self):
        return self.config["api_url"]

    @property
    def source_dataset(self):
        return self.config.get("dataset_names", {}).get(
            self.name, _DEFAULT_DATASETS.get(self.name, self.name)
        )

    @property
    def authenticator(self):
        return APIKeyAuthenticator.create_for_stream(
            self, key="X-API-Key", value=self.config["api_key"], location="header"
        )

    def get_replication_key_signpost(self, context):
        # Batch-import timestamps must not be advanced to the tap's wall clock.
        return None

    def get_records(self, context):
        state = self.get_context_state(context)
        bookmark = (
            state.get("replication_key_value")
            if state.get("replication_key") == self.replication_key else None
        )
        yield from super().get_records(context)
        if bookmark is not None:
            # Overlap-only records must not regress an already completed checkpoint.
            self._increment_stream_state(
                {self.replication_key: utc_timestamp(bookmark).isoformat(
                    timespec="microseconds"
                ).replace("+00:00", "Z")},
                context=context,
            )

    def get_url_params(self, context, next_page_token):
        params = {
            "dataset": self.source_dataset,
            "limit": self.config["page_size"],
            "offset": next_page_token if next_page_token is not None else 0,
        }
        start = (
            self.get_starting_timestamp(context)
            if self.replication_method == "INCREMENTAL" else None
        )
        if start is not None:
            # Replay ties even if updated_since is exclusive or millisecond-precision.
            params["updated_since"] = (start - timedelta(seconds=1)).astimezone(
                timezone.utc
            ).isoformat(timespec="seconds").replace("+00:00", "Z")
        return params

    def _page(self, response):
        try:
            page = response.json()
        except ValueError:
            raise FatalAPIError("The data API returned invalid JSON.") from None
        if not isinstance(page, dict):
            raise FatalAPIError("The data API returned a non-object page.")
        requested = parse_qs(urlsplit(response.request.url).query)
        offset = page.get("offset")
        limit = page.get("limit")
        rows = page.get("rows")
        next_offset = page.get("nextOffset")
        if (
            page.get("dataset") != self.source_dataset
            or type(offset) is not int
            or offset != int(requested["offset"][0])
            or type(limit) is not int
            or limit != int(requested["limit"][0])
            or not isinstance(rows, list)
            or len(rows) > limit
            or "nextOffset" not in page
        ):
            raise FatalAPIError("The data API returned inconsistent page metadata.")
        if next_offset is not None and (
            type(next_offset) is not int or next_offset <= offset or not rows
        ):
            raise FatalAPIError("The data API returned non-progressing pagination.")
        if "importedAt" not in page or (rows and page["importedAt"] is None):
            raise FatalAPIError("The data API omitted the successful import timestamp.")
        imported_at = (
            utc_timestamp(page["importedAt"]) if page["importedAt"] is not None else None
        )
        if offset == 0:
            self._imported_at = imported_at
        elif imported_at != self._imported_at:
            raise FatalAPIError("The dataset changed import during pagination; retry later.")
        return page

    def parse_response(self, response):
        page = self._page(response)
        for row in page["rows"]:
            try:
                self._row_validator.validate(row)
            except ValidationError:
                raise FatalAPIError("Source row schema changed; update the tap schema and rediscover.") from None
            timestamp = utc_timestamp(row.get("updated_at"))
            # Canonical UTC makes the SDK's string bookmark comparison chronological.
            row["updated_at"] = timestamp.isoformat(timespec="microseconds").replace(
                "+00:00", "Z"
            )
        yield from page["rows"]

    def get_next_page_token(self, response, previous_token):
        return response.json()["nextOffset"]

    def validate_response(self, response):
        self._retry_after = 0.0
        if response.status_code in (401, 403):
            raise InvalidCredentialsError("The data API rejected the API credentials.")
        if 300 <= response.status_code < 400:
            raise FatalAPIError("The data API redirected; credentials were not forwarded.")
        if response.status_code in (429, 503):
            value = response.headers.get("Retry-After")
            if value is not None:
                try:
                    delay = float(value)
                except ValueError:
                    try:
                        delay = (
                            parsedate_to_datetime(value) - datetime.now(timezone.utc)
                        ).total_seconds()
                    except (TypeError, ValueError, OverflowError):
                        raise FatalAPIError("The data API returned invalid Retry-After.") from None
                if not math.isfinite(delay) or delay > 300:
                    raise FatalAPIError("The data API requires a later retry; stopping this run.")
                self._retry_after = max(0.0, delay)
        super().validate_response(response)

    def request_decorator(self, func):
        def waits():
            delay = 1
            while True:
                wait = max(delay, self._retry_after)
                self._retry_after = 0.0
                yield wait
                delay *= 2

        # SDK full jitter could retry before the provider's Retry-After minimum.
        return backoff.on_exception(
            waits,
            self.backoff_exceptions(),
            max_tries=5,
            jitter=None,
            giveup=lambda error: isinstance(error, (TooManyRedirects, SSLError))
            or giveup_oserror_not_transient_network(error),
            on_backoff=self.backoff_handler,
        )(func)
