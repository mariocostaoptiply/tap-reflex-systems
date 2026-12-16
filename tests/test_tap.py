"""Synthetic HTTP at the requests boundary; the Singer SDK is never stubbed."""

from copy import deepcopy
from datetime import datetime, timedelta, timezone
from email.utils import format_datetime
import json
from urllib.parse import parse_qs, urlsplit

import jsonschema
import pytest
import requests
from requests.adapters import BaseAdapter
from hotglue_etl_exceptions import InvalidCredentialsError
from hotglue_singer_sdk.exceptions import ConfigValidationError, FatalAPIError, RetriableAPIError

from tap_reflex_systems.tap import TapReflexSystems


CURSOR = "2026-01-01T10:00:00.000000Z"
IMPORT = "2026-01-01T15:00:00Z"
API_URL = "https://api.example.invalid/functions/v1/data-api"
ROWS = {
    "assortment": {"plu_num": "0007", "naam_rek": "Synthetic product", "vrd_factor": "12", "inkp": "1,20", "foto_pad": None},
    "purchase-assortment": {"plu_num": 7, "leverancier": 12, "inkoop_prijs": "14,40", "vrd_factor": 12},
    "suppliers": {"cred_num": "0012", "naam": "Synthetic supplier", "email": None},
    "supplier-article-codes": {"artikel_key": "0007", "crediteur_key": "0012", "code": "PACK-7", "round_purchase_price": "14,40"},
    "sales-order-history": {"order_number": "000091", "debiteur": "0012", "lever_datum": "2026-01-02"},
    "sales-order-line-history": {"order_number": "000091", "artikel_nummer": "0007", "reg_aantal": 2, "bedrag": 28.8},
    "sales-order-receipts": {"receipt_id": "000091-1", "ord_reg": "000091-1", "order_number": "000091", "artikel_nummer": "0007", "reg_aantal": 1.5, "weeg_datum": "2026-01-02"},
    "goods-receipt-lines": {"ord_reg": "000091-1", "order_nummer": "000091", "artikel_nummer": "0007", "aantal": 2.5, "prijs": 14.4},
    "goods-receipt-orders": {"order_nummer": "000091", "debiteur": "0012", "lever_datum": "2026-01-02", "internal_order": None},
    "stock": {"plu_num": "0007", "warehouse": "A", "voorraad": 12},
    "orders": {"order_nummer": "000081", "debiteur": "0022", "leverdatum": "2026-01-02", "status": "open"},
    "order-lines": {"ord_reg": "000081-1", "order_nummer": "000081", "artikel_nummer": "0007", "aantal": 2, "gewicht": 1.25, "portie_gewicht": 0.625, "leverdatum": None},
}


def stock_row(identifier, timestamp=CURSOR):
    return {"plu_num": identifier, "warehouse": "A", "voorraad": 12, "updated_at": timestamp}


def page(request, records, next_offset=None, **overrides):
    query = parse_qs(urlsplit(request.url).query)
    body = {
        "dataset": query["dataset"][0], "offset": int(query["offset"][0]),
        "limit": int(query["limit"][0]), "rows": records, "nextOffset": next_offset,
        "importedAt": IMPORT, "refresh": "synthetic", "updatedSince": query.get("updated_since", [None])[0],
    }
    body.update(overrides)
    return body


def response(request, body, status=200, headers=None):
    result = requests.Response()
    result.status_code = status
    result._content = json.dumps(body).encode()
    result.headers.update(headers or {})
    result.request = request
    result.url = request.url
    return result


def make_tap(selected=("stock",), state=None, config=None):
    settings = {"api_key": "synthetic-only", "api_url": API_URL, "page_size": 2, **(config or {})}
    catalog = TapReflexSystems(config=settings).catalog_dict
    for stream in catalog["streams"]:
        for entry in stream["metadata"]:
            if entry["breadcrumb"] == []:
                entry["metadata"]["selected"] = stream["tap_stream_id"] in selected
    return TapReflexSystems(config=settings, catalog=catalog, state=deepcopy(state))


def messages(capsys):
    return [json.loads(line) for line in capsys.readouterr().out.splitlines() if line.startswith("{")]


def committed(state):
    return state.get("bookmarks", {}).get("stock", {}).get("replication_key_value")


@pytest.fixture
def http(monkeypatch):
    calls = []
    sleeps = []
    monkeypatch.setattr("backoff._sync.time.sleep", sleeps.append)

    def install(handler):
        calls.clear()
        sleeps.clear()
        def send(session, request, **kwargs):
            query = parse_qs(urlsplit(request.url).query)
            calls.append(query)
            assert request.method == "GET"
            assert request.headers["X-API-Key"] == "synthetic-only"
            assert "synthetic-only" not in request.url
            assert kwargs["timeout"] == 30
            return handler(request, query)
        monkeypatch.setattr(requests.Session, "send", send)
        return calls, sleeps
    return install


@pytest.mark.parametrize("prices", [(3.337, 2.718), (0, 0), (None, None)])
def test_sdk_pipeline_emits_all_native_datasets_without_business_casting(http, capsys, prices):
    source_rows = {**ROWS, "order-lines": {**ROWS["order-lines"], "prijs": prices[0], "inkoop_prijs": prices[1]}}
    source_rows["hfs-assortment"] = source_rows.pop("assortment")
    source_rows["hfs-purchase-assortment"] = source_rows.pop("purchase-assortment")
    calls, _ = http(lambda request, query: response(request, page(request, [
        {**source_rows[query["dataset"][0]], "updated_at": CURSOR}
    ])))
    tap = make_tap(selected=tuple(ROWS))
    tap.sync_all()
    emitted = messages(capsys)
    schemas = {message["stream"]: message["schema"] for message in emitted if message["type"] == "SCHEMA"}
    records = {message["stream"]: message["record"] for message in emitted if message["type"] == "RECORD"}
    assert set(records) == set(ROWS)
    assert {query["dataset"][0] for query in calls} == set(source_rows)
    for name, record in records.items():
        jsonschema.validate(record, schemas[name])
    assert records["assortment"]["plu_num"] == "0007"
    assert records["assortment"]["inkp"] == "1,20"
    assert records["purchase-assortment"]["plu_num"] == 7
    assert records["supplier-article-codes"]["crediteur_key"] == "0012"
    assert records["goods-receipt-lines"]["aantal"] == 2.5
    assert records["goods-receipt-lines"]["prijs"] == 14.4
    assert records["order-lines"]["gewicht"] == 1.25
    assert records["order-lines"]["leverdatum"] is None
    assert (records["order-lines"]["prijs"], records["order-lines"]["inkoop_prijs"]) == prices
    assert all("updated_since" not in query for query in calls)


@pytest.mark.parametrize("stream, fields", [
    ("assortment", {"length": 1.234, "onderhoud_hier": "J"}),
    ("purchase-assortment", {
        "groep": "10", "groep_naam": "Synthetic group", "onderhoud_hier": "J",
        "st_gw": "ST", "tarra": "0,25", "vrij_veld_1": "A", "vrij_veld_2": "B",
        "vrij_veld_3": "C", "vrij_veld_5": "E",
    }),
    ("suppliers", {"onderhoud_hier": "J"}),
    ("supplier-article-codes", {"onderhoud_hier": "J"}),
])
@pytest.mark.parametrize("nullable", [False, True])
def test_source_fields_unused_by_etl_are_preserved(http, capsys, stream, fields, nullable):
    fields = dict.fromkeys(fields, None) if nullable else fields
    row = {**ROWS[stream], **fields, "updated_at": CURSOR}
    http(lambda request, query: response(request, page(request, [row])))
    make_tap(selected=(stream,)).sync_all()
    record = next(message["record"] for message in messages(capsys)
                  if message["type"] == "RECORD" and message["stream"] == stream)
    assert {field: record[field] for field in fields} == fields


@pytest.mark.parametrize("business_date", [None, "2026-01-02"])
def test_purchase_business_dates_are_preserved(http, capsys, business_date):
    fields = {"goods-receipt-orders": "placed_at", "sales-order-history": "afboek_datum"}
    http(lambda request, query: response(request, page(request, [{
        **ROWS[query["dataset"][0]], fields[query["dataset"][0]]: business_date,
        "updated_at": CURSOR,
    }])))
    make_tap(selected=tuple(fields)).sync_all()
    records = {m["stream"]: m["record"] for m in messages(capsys) if m["type"] == "RECORD"}
    assert {name: records[name][field] for name, field in fields.items()} == dict.fromkeys(fields, business_date)


def test_receipts_paginate_resume_and_preserve_an_empty_nightly_import(http, capsys):
    stream = "sales-order-receipts"
    later = "2026-01-01T10:00:02.000000Z"
    rows = {
        0: [{**ROWS[stream], "updated_at": CURSOR}],
        1: [{**ROWS[stream], "receipt_id": "000091-2", "ord_reg": "000091-2", "updated_at": later}],
    }
    calls, _ = http(lambda request, query: response(request, page(
        request, rows[int(query["offset"][0])], 1 if query["offset"] == ["0"] else None
    )))
    first = make_tap(selected=(stream,))
    first.sync_all()
    emitted = messages(capsys)
    records = [m["record"] for m in emitted if m["type"] == "RECORD"]
    assert [r["receipt_id"] for r in records] == ["000091-1", "000091-2"]
    assert all(r["reg_aantal"] == 1.5 and r["weeg_datum"] == "2026-01-02" for r in records)
    assert [query["offset"] for query in calls] == [["0"], ["1"]]
    assert next(m for m in emitted if m["type"] == "SCHEMA")["key_properties"] == ["receipt_id"]
    saved = deepcopy(first.state)
    assert saved["bookmarks"][stream]["replication_key_value"] == later
    calls, _ = http(lambda request, query: response(request, page(request, [], importedAt=None)))
    empty = make_tap(selected=(stream,), state=saved)
    empty.sync_all()
    assert not [m for m in messages(capsys) if m["type"] == "RECORD"]
    assert empty.state["bookmarks"][stream]["replication_key_value"] == later
    assert calls[0]["updated_since"] == ["2026-01-01T10:00:01Z"]
    http(lambda request, query: response(request, page(request, [
        {**ROWS[stream], "reg_aantal": 2, "updated_at": "2026-01-01T10:00:03Z"}
    ])))
    resumed = make_tap(selected=(stream,), state=empty.state)
    resumed.sync_all()
    record = next(m["record"] for m in messages(capsys) if m["type"] == "RECORD")
    assert record["receipt_id"] == "000091-1" and record["reg_aantal"] == 2
    assert resumed.state["bookmarks"][stream]["replication_key_value"] == "2026-01-01T10:00:03.000000Z"


@pytest.mark.parametrize("changes", [
    {"receipt_id": None}, {"receipt_id": ""}, {"ord_reg": None},
    {"reg_aantal": "2"}, {"weeg_datum": []},
])
def test_malformed_receipt_cannot_advance_state(http, changes):
    stream = "sales-order-receipts"
    saved = {"bookmarks": {stream: {"replication_key": "updated_at", "replication_key_value": CURSOR}}}
    http(lambda request, query: response(request, page(request, [{
        **ROWS[stream], **changes, "updated_at": "2026-01-01T12:00:00Z",
    }])))
    tap = make_tap(selected=(stream,), state=saved)
    with pytest.raises(FatalAPIError):
        tap.sync_all()
    assert tap.state["bookmarks"][stream]["replication_key_value"] == CURSOR


def test_pages_preserve_tied_unsorted_cursors_and_second_run_overlap(http, capsys):
    rows = {
        0: [stock_row("A", "2026-01-01T12:00:00Z"), stock_row("B", "2026-01-01T11:00:00Z")],
        2: [stock_row("C", "2026-01-01T12:00:00Z"), stock_row("D", "2026-01-01T12:00:00Z")],
        4: [],
    }
    calls, _ = http(lambda request, query: response(request, page(
        request, rows[int(query["offset"][0])], {0: 2, 2: 4, 4: None}[int(query["offset"][0])]
    )))
    first = make_tap()
    first.sync_all()
    emitted = messages(capsys)
    assert [message["record"]["plu_num"] for message in emitted if message["type"] == "RECORD"] == ["A", "B", "C", "D"]
    assert [int(query["offset"][0]) for query in calls] == [0, 2, 4]
    assert committed(first.state) == "2026-01-01T12:00:00.000000Z"
    saved = json.loads(json.dumps(first.state))
    calls, _ = http(lambda request, query: response(request, page(request, [
        stock_row("D", "2026-01-01T12:00:00Z"), stock_row("E", "2026-01-01T12:00:01Z")
    ])))
    second = make_tap(state=saved)
    second.sync_all()
    records = [message["record"]["plu_num"] for message in messages(capsys) if message["type"] == "RECORD"]
    assert records == ["D", "E"]
    assert calls[0]["updated_since"] == ["2026-01-01T11:59:59Z"]
    assert committed(second.state) == "2026-01-01T12:00:01.000000Z"


def test_failed_page_keeps_completed_state_and_restart_replays_from_old_bookmark(http, capsys):
    saved = {"bookmarks": {"stock": {"replication_key": "updated_at", "replication_key_value": CURSOR}}}
    def fail_second(request, query):
        if query["offset"] == ["0"]:
            return response(request, page(request, [stock_row("A", "2026-01-01T12:00:00Z")], 1))
        return response(request, {}, 500)
    calls, sleeps = http(fail_second)
    failed = make_tap(state=saved)
    with pytest.raises(RetriableAPIError):
        failed.sync_all()
    assert committed(failed.state) == CURSOR
    assert len(calls) == 6
    assert sleeps == [1, 2, 4, 8]
    for message in messages(capsys):
        if message["type"] == "STATE":
            assert committed(message["value"]) == CURSOR
    recovered_state = json.loads(json.dumps(failed.state))
    calls, _ = http(lambda request, query: response(request, page(request, [
        stock_row("A", "2026-01-01T12:00:00Z"), stock_row("B", "2026-01-01T11:00:00Z")
    ])))
    recovered = make_tap(state=recovered_state)
    recovered.sync_all()
    assert calls[0]["offset"] == ["0"]
    assert calls[0]["updated_since"] == ["2026-01-01T09:59:59Z"]
    assert [message["record"]["plu_num"] for message in messages(capsys) if message["type"] == "RECORD"] == ["A", "B"]
    assert committed(recovered.state) == "2026-01-01T12:00:00.000000Z"


def test_canonical_utc_cursor_orders_offsets_and_fractional_precision(http, capsys):
    http(lambda request, query: response(request, page(request, [
        stock_row("A", "2026-01-01T12:00:00+02:00"),
        stock_row("B", "2026-01-01T10:00:00.1Z"),
    ])))
    tap = make_tap()
    tap.sync_all()
    assert committed(tap.state) == "2026-01-01T10:00:00.100000Z"
    assert [message["record"]["updated_at"] for message in messages(capsys) if message["type"] == "RECORD"] == [CURSOR, "2026-01-01T10:00:00.100000Z"]


def test_empty_sync_preserves_bookmark_without_wall_clock_advance(http):
    saved = {"bookmarks": {"stock": {"replication_key": "updated_at", "replication_key_value": CURSOR}}}
    calls, _ = http(lambda request, query: response(request, page(request, [], importedAt=None)))
    tap = make_tap(state=saved)
    tap.sync_all()
    assert committed(tap.state) == CURSOR
    assert len(calls) == 1


def test_start_date_applies_to_every_page_and_deselected_streams_make_no_requests(http):
    def handler(request, query):
        offset = int(query["offset"][0])
        return response(request, page(request, [stock_row(str(offset))], 1 if offset == 0 else None))
    calls, _ = http(handler)
    tap = make_tap(config={"start_date": "2026-01-01T10:00:00.123456Z"})
    tap.sync_all()
    assert [query["dataset"] for query in calls] == [["stock"], ["stock"]]
    assert [query["updated_since"] for query in calls] == [["2026-01-01T09:59:59Z"], ["2026-01-01T09:59:59Z"]]


def test_short_page_with_continuation_does_not_drop_later_rows(http, capsys):
    calls, _ = http(lambda request, query: response(request, page(
        request, [stock_row(query["offset"][0])], 1 if query["offset"] == ["0"] else None
    )))
    make_tap().sync_all()
    assert [query["offset"] for query in calls] == [["0"], ["1"]]
    assert [message["record"]["plu_num"] for message in messages(capsys) if message["type"] == "RECORD"] == ["0", "1"]


@pytest.mark.parametrize("overrides", [
    {"nextOffset": 0}, {"nextOffset": -1}, {"nextOffset": "2"}, {"nextOffset": True},
    {"offset": 4}, {"offset": False}, {"limit": 1}, {"limit": True},
    {"dataset": "another-tenant-dataset"}, {"rows": {}},
    {"rows": [stock_row("A"), stock_row("B"), stock_row("C")]},
    {"importedAt": None}, {"importedAt": "not-a-date"},
])
def test_malformed_page_cannot_advance_state(http, overrides):
    calls, _ = http(lambda request, query: response(request, page(request, [stock_row("A")], **overrides)))
    tap = make_tap()
    with pytest.raises(FatalAPIError):
        tap.sync_all()
    assert committed(tap.state) is None
    assert len(calls) == 1


@pytest.mark.parametrize("missing", ["nextOffset", "importedAt"])
def test_missing_page_metadata_is_not_silent_end_of_stream(http, missing):
    def handler(request, query):
        body = page(request, [stock_row("A")])
        del body[missing]
        return response(request, body)
    http(handler)
    with pytest.raises(FatalAPIError):
        make_tap().sync_all()


@pytest.mark.parametrize("body", [[], None, {"rows": "not-a-list"}])
def test_wrong_response_shape_fails_closed(http, body):
    http(lambda request, query: response(request, body))
    with pytest.raises(FatalAPIError):
        make_tap().sync_all()


def test_empty_page_cannot_loop_with_advancing_token(http):
    calls, _ = http(lambda request, query: response(request, page(request, [], 2)))
    with pytest.raises(FatalAPIError):
        make_tap().sync_all()
    assert len(calls) == 1


@pytest.mark.parametrize("timestamp", [None, "not-a-date", "2026-01-01T10:00:00", 123])
def test_bad_record_timestamp_is_not_skipped_or_committed(http, timestamp):
    http(lambda request, query: response(request, page(request, [stock_row("A", timestamp)])))
    tap = make_tap()
    with pytest.raises(FatalAPIError):
        tap.sync_all()
    assert committed(tap.state) is None


def test_non_object_record_fails_closed(http):
    http(lambda request, query: response(request, page(request, [None])))
    with pytest.raises(FatalAPIError):
        make_tap().sync_all()


def test_import_refresh_between_pages_does_not_commit_partial_dataset(http):
    def handler(request, query):
        offset = int(query["offset"][0])
        return response(request, page(request, [stock_row(str(offset))],
            1 if offset == 0 else None, importedAt=IMPORT if offset == 0 else "2026-01-01T16:00:00Z"))
    calls, _ = http(handler)
    tap = make_tap()
    with pytest.raises(FatalAPIError, match="changed import"):
        tap.sync_all()
    assert committed(tap.state) is None
    assert len(calls) == 2


@pytest.mark.parametrize("status,error", [(401, InvalidCredentialsError), (403, InvalidCredentialsError), (400, FatalAPIError), (404, FatalAPIError)])
def test_permanent_failures_are_not_retried_or_body_logged(http, capsys, caplog, status, error):
    calls, sleeps = http(lambda request, query: response(request, {"private": "DO-NOT-LOG-BODY"}, status))
    with pytest.raises(error) as failure:
        make_tap().sync_all()
    assert len(calls) == 1
    assert sleeps == []
    assert "DO-NOT-LOG-BODY" not in str(failure.value) + caplog.text + capsys.readouterr().out


@pytest.mark.parametrize("status", [429, 500, 502, 503])
def test_transient_failures_are_bounded_and_do_not_acknowledge_unread_rows(http, status):
    calls, sleeps = http(lambda request, query: response(request, {}, status))
    tap = make_tap()
    with pytest.raises(RetriableAPIError):
        tap.sync_all()
    assert len(calls) == 5
    assert sleeps == [1, 2, 4, 8]
    assert committed(tap.state) is None


def test_retry_after_is_minimum_wait_before_successful_retry(http, capsys):
    attempts = 0
    def handler(request, query):
        nonlocal attempts
        attempts += 1
        if attempts <= 2:
            return response(request, {}, 429, {"Retry-After": str(attempts * 3)})
        return response(request, page(request, [stock_row("A")]))
    calls, sleeps = http(handler)
    tap = make_tap()
    tap.sync_all()
    assert len(calls) == 3
    assert sleeps == [3, 6]
    assert committed(tap.state) == CURSOR
    assert [message["record"]["plu_num"] for message in messages(capsys) if message["type"] == "RECORD"] == ["A"]


def test_retry_after_http_date_is_respected(http, monkeypatch):
    class FixedDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2026, 1, 1, tzinfo=timezone.utc)
    monkeypatch.setattr("tap_reflex_systems.streams.datetime", FixedDatetime)
    attempts = 0
    future = format_datetime(FixedDatetime.now() + timedelta(seconds=30), usegmt=True)
    def handler(request, query):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return response(request, {}, 503, {"Retry-After": future})
        return response(request, page(request, []))
    _, sleeps = http(handler)
    make_tap().sync_all()
    assert sleeps == [30]


@pytest.mark.parametrize("value", ["3600", "inf", "NaN", "invalid"])
def test_invalid_or_excessive_retry_after_stops_without_retrying_early(http, value):
    calls, sleeps = http(lambda request, query: response(request, {}, 429, {"Retry-After": value}))
    with pytest.raises(FatalAPIError):
        make_tap().sync_all()
    assert len(calls) == 1
    assert sleeps == []


def test_invalid_json_does_not_become_empty_success(http):
    def handler(request, query):
        result = response(request, None)
        result._content = b"not json"
        return result
    http(handler)
    with pytest.raises(FatalAPIError, match="invalid JSON"):
        make_tap().sync_all()


def test_redirect_never_sends_api_key_to_a_second_host():
    calls = []
    class RedirectAdapter(BaseAdapter):
        def send(self, request, **kwargs):
            calls.append(request.url)
            return response(request, {}, 302, {"Location": "https://example.invalid/do-not-follow"})
        def close(self):
            pass
    tap = make_tap()
    tap.streams["stock"].requests_session.mount("https://", RedirectAdapter())
    with pytest.raises(requests.exceptions.TooManyRedirects):
        tap.sync_all()
    assert len(calls) == 1
    assert urlsplit(calls[0]).hostname == "api.example.invalid"


@pytest.mark.parametrize("config", [{"api_key": ""}, {"page_size": 0}, {"page_size": 1001}, {"page_size": True}])
def test_invalid_credentials_or_page_size_are_rejected_before_io(config):
    with pytest.raises(ConfigValidationError):
        TapReflexSystems(config={"api_key": "synthetic-only", "api_url": API_URL, **config})


def test_full_table_replay_does_not_apply_an_incremental_bookmark(http):
    saved = {"bookmarks": {"stock": {"replication_key": "updated_at", "replication_key_value": CURSOR}}}
    calls, _ = http(lambda request, query: response(request, page(request, [stock_row("A")])))
    tap = make_tap(state=saved)
    tap.streams["stock"].forced_replication_method = "FULL_TABLE"
    tap.sync_all()
    assert "updated_since" not in calls[0]


def test_network_timeout_retries_before_emitting_the_complete_page(http, capsys):
    attempts = 0
    def handler(request, query):
        nonlocal attempts
        attempts += 1
        if attempts < 3:
            raise requests.exceptions.ReadTimeout("synthetic timeout")
        return response(request, page(request, [stock_row("A")]))
    calls, sleeps = http(handler)
    tap = make_tap()
    tap.sync_all()
    assert len(calls) == 3
    assert sleeps == [1, 2]
    assert committed(tap.state) == CURSOR
    assert [message["record"]["plu_num"] for message in messages(capsys) if message["type"] == "RECORD"] == ["A"]


@pytest.mark.parametrize("stream, changes", [
    ("stock", {"future_column": "DO-NOT-LOG-BODY"}),
    ("stock", {"plu_num": 7}), ("stock", {"voorraad": "12"}),
    ("order-lines", {"prijs": "3,337"}), ("order-lines", {"inkoop_prijs": "2.718"}),
])
def test_schema_drift_fails_instead_of_silently_dropping_or_casting_values(http, capsys, caplog, stream, changes):
    http(lambda request, query: response(request, page(request, [{**ROWS[stream], "updated_at": CURSOR, **changes}])))
    tap = make_tap(selected=(stream,))
    with pytest.raises(FatalAPIError) as failure:
        tap.sync_all()
    emitted = messages(capsys)
    assert not [message for message in emitted if message["type"] == "RECORD"]
    assert tap.state.get("bookmarks", {}).get(stream, {}).get("replication_key_value") is None
    assert "DO-NOT-LOG-BODY" not in str(failure.value) + caplog.text


def test_null_only_observed_field_does_not_invent_a_future_type(http, capsys):
    http(lambda request, query: response(request, page(request, [{
        **ROWS["goods-receipt-orders"], "updated_at": CURSOR,
        "internal_order": {"reference": "SYNTHETIC"},
    }])))
    make_tap(selected=("goods-receipt-orders",)).sync_all()
    records = [message["record"] for message in messages(capsys) if message["type"] == "RECORD"]
    assert records[0]["internal_order"] == {"reference": "SYNTHETIC"}


def test_tls_verification_failure_is_not_retried(http):
    def handler(request, query):
        raise requests.exceptions.SSLError("synthetic certificate verification failure")
    calls, sleeps = http(handler)
    with pytest.raises(requests.exceptions.SSLError):
        make_tap().sync_all()
    assert len(calls) == 1
    assert sleeps == []


def test_overlap_only_records_cannot_regress_the_completed_bookmark(http, capsys):
    saved = {"bookmarks": {"stock": {"replication_key": "updated_at", "replication_key_value": CURSOR}}}
    calls, _ = http(lambda request, query: response(request, page(request, [
        stock_row("A", "2026-01-01T09:59:59.5Z")
    ])))
    tap = make_tap(state=saved)
    tap.sync_all()
    assert calls[0]["updated_since"] == ["2026-01-01T09:59:59Z"]
    assert committed(tap.state) == CURSOR
    assert [message["record"]["plu_num"] for message in messages(capsys) if message["type"] == "RECORD"] == ["A"]


def test_optional_field_selection_preserves_cursor_and_second_run_state(http, capsys):
    template = make_tap()
    catalog = template.catalog_dict
    for stream in catalog["streams"]:
        if stream["tap_stream_id"] == "stock":
            for entry in stream["metadata"]:
                if entry["breadcrumb"] == ["properties", "warehouse"]:
                    entry["metadata"]["selected"] = False
    http(lambda request, query: response(request, page(request, [stock_row("0007")])))
    first = TapReflexSystems(config=dict(template.config), catalog=deepcopy(catalog))
    first.sync_all()
    records = [message["record"] for message in messages(capsys) if message["type"] == "RECORD"]
    assert records[0]["plu_num"] == "0007"
    assert records[0]["updated_at"] == CURSOR
    assert "warehouse" not in records[0]
    assert committed(first.state) == CURSOR
    calls, _ = http(lambda request, query: response(request, page(request, [
        stock_row("0008", "2026-01-01T11:00:00Z")
    ])))
    second = TapReflexSystems(
        config=dict(template.config), catalog=deepcopy(catalog),
        state=json.loads(json.dumps(first.state)),
    )
    second.sync_all()
    records = [message["record"] for message in messages(capsys) if message["type"] == "RECORD"]
    assert calls[0]["updated_since"] == ["2026-01-01T09:59:59Z"]
    assert records[0]["plu_num"] == "0008"
    assert records[0]["updated_at"] == "2026-01-01T11:00:00.000000Z"
    assert "warehouse" not in records[0]
    assert committed(second.state) == "2026-01-01T11:00:00.000000Z"


@pytest.mark.parametrize("selected", [True, False])
def test_cursor_deselection_is_rejected_before_io_only_for_selected_stream(http, capsys, selected):
    template = make_tap(selected=("stock",) if selected else ())
    catalog = template.catalog_dict
    for stream in catalog["streams"]:
        if stream["tap_stream_id"] == "stock":
            for entry in stream["metadata"]:
                if entry["breadcrumb"] == ["properties", "updated_at"]:
                    entry["metadata"]["selected"] = False
    def unexpected_request(request, query):
        raise AssertionError("Invalid or unselected catalog must not contact the source")
    calls, _ = http(unexpected_request)
    if selected:
        with pytest.raises(ConfigValidationError, match="updated_at"):
            TapReflexSystems(config=dict(template.config), catalog=catalog).sync_all()
    else:
        TapReflexSystems(config=dict(template.config), catalog=catalog).sync_all()
    assert calls == []
    assert not [message for message in messages(capsys) if message["type"] == "RECORD"]


def test_configured_endpoint_is_used_for_every_page(http):
    endpoint = "https://reflex.example.invalid/tenant-a/export"
    def handler(request, query):
        parsed = urlsplit(request.url)
        assert (parsed.scheme, parsed.netloc, parsed.path) == (
            "https", "reflex.example.invalid", "/tenant-a/export")
        offset = int(query["offset"][0])
        return response(request, page(request, [stock_row(str(offset))], 1 if offset == 0 else None))
    calls, _ = http(handler)
    make_tap(config={"api_url": endpoint}).sync_all()
    assert [query["offset"] for query in calls] == [["0"], ["1"]]


@pytest.mark.parametrize("aliases", [
    None, {},
    {"assortment": "source-assortment", "purchase-assortment": "source-purchase-assortment"},
    {"assortment": "source-assortment"},
])
def test_dataset_aliases_keep_singer_names_and_incremental_bookmarks(http, capsys, aliases):
    expected = {"assortment": "hfs-assortment", "purchase-assortment": "hfs-purchase-assortment"}
    expected.update(aliases or {})
    config = {} if aliases is None else {"dataset_names": aliases}
    reverse = {value: key for key, value in expected.items()}
    def handler(request, query):
        return response(request, page(request, [
            {**ROWS[reverse[query["dataset"][0]]], "updated_at": CURSOR}
        ]))
    calls, _ = http(handler)
    tap = make_tap(selected=tuple(expected), config=config)
    tap.sync_all()
    records = {message["stream"]: message["record"] for message in messages(capsys)
               if message["type"] == "RECORD"}
    assert set(records) == set(expected)
    assert records["assortment"]["plu_num"] == "0007"
    assert {query["dataset"][0] for query in calls} == set(expected.values())
    saved = json.loads(json.dumps(tap.state))
    assert saved["bookmarks"]["assortment"]["replication_key_value"] == CURSOR
    calls, _ = http(handler)
    make_tap(selected=tuple(expected), state=saved, config=config).sync_all()
    assert all(query["updated_since"] == ["2026-01-01T09:59:59Z"] for query in calls)


def test_wrong_aliased_dataset_echo_is_rejected(http, capsys):
    http(lambda request, query: response(request, page(request, [
        {**ROWS["assortment"], "updated_at": CURSOR}
    ], dataset="assortment")))
    with pytest.raises(FatalAPIError, match="inconsistent page"):
        make_tap(selected=("assortment",),
                 config={"dataset_names": {"assortment": "source-assortment"}}).sync_all()
    assert not [message for message in messages(capsys) if message["type"] == "RECORD"]


@pytest.mark.parametrize("endpoint", [
    None, "", "http://example.invalid/data", "https://user@example.invalid/data",
    "https://example.invalid/data?key=synthetic", "https://example.invalid/data#fragment",
    "https://example.invalid/{api_key}", "https://{api_key}.example.invalid/data",
])
def test_unsafe_or_missing_endpoint_is_rejected_before_io(endpoint):
    config = {"api_key": "synthetic-only"}
    if endpoint is not None:
        config["api_url"] = endpoint
    with pytest.raises(ConfigValidationError):
        TapReflexSystems(config=config)


@pytest.mark.parametrize("aliases", ["assortment", {"assortment": ""}, {"stock": None}])
def test_invalid_dataset_aliases_are_rejected_before_io(aliases):
    with pytest.raises(ConfigValidationError):
        make_tap(config={"dataset_names": aliases})


def test_encoded_endpoint_braces_remain_literal_not_credentials(http):
    endpoint = "https://reflex.example.invalid/export/%7Bapi_key%7D"
    def handler(request, query):
        assert urlsplit(request.url).path == "/export/%7Bapi_key%7D"
        assert "synthetic-only" not in request.url
        assert request.headers["X-API-Key"] == "synthetic-only"
        return response(request, page(request, [stock_row("0007")]))
    calls, _ = http(handler)
    make_tap(config={"api_url": endpoint}).sync_all()
    assert len(calls) == 1
