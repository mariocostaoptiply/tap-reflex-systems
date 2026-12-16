# tap-reflex-systems

Read-only Singer tap built with `hotglue_singer_sdk` for a configurable Reflex Systems-compatible **dataset API**. It expects the protocol below; it does not claim compatibility with every Reflex Systems installation or API.

## Install

Python 3.10 is required by the pinned `hotglue-singer-sdk==1.0.38`.

```sh
POETRY_VIRTUALENVS_IN_PROJECT=true poetry install
```

The runtime stays locked in `poetry.lock`. Dependencies come from PyPI, not copied vendor code. The SDK-required `hotglue-etl-exceptions==0.1.0` has no declared or packaged license; clarify its distribution terms before distributing that dependency.

## Configuration

Copy `config.json.example` to an ignored local configuration. Never commit actual credentials, endpoints, exports, catalogs or state.

| Setting | Required | Meaning |
| --- | --- | --- |
| `api_url` | Yes | Literal full HTTPS dataset endpoint, including its path. No default, embedded user info, query, fragment or raw template braces. |
| `api_key` | Yes | Secret sent only in the `X-API-Key` header. |
| `page_size` | No | Integer 1–1000; default 1000. |
| `start_date` | No | Timezone-aware initial incremental timestamp. No initial filter when absent. |
| `dataset_names` | No | Optional overrides mapping Singer stream names to API dataset parameters. The two product defaults are listed below; other streams use their own names. |

Standard SDK environment names include `TAP_REFLEX_SYSTEMS_API_URL` and `TAP_REFLEX_SYSTEMS_API_KEY`. Supply secrets through the operator-managed environment or ignored local configuration, never visible command arguments. Tests use synthetic values only.

```sh
poetry run tap-reflex-systems --config config.json --discover > catalog.json
```

Discovery is offline. Select the required streams using root `selected` catalog metadata. The required `updated_at` cursor cannot be deselected on an enabled stream. Optional fields may be deselected.

The following performs source reads and requires authorization for the actual installation and bounded scope:

```sh
poetry run tap-reflex-systems --config config.json --catalog catalog.json --state state.json > output.jsonl
```

Omit `--state` only for an explicitly authorized initial sync. A target/orchestrator must persist STATE only after preceding records are durable.

## Streams and endpoint aliases

| Singer stream | Expected source dataset shape |
| --- | --- |
| `assortment` | Inventory product catalogue; API dataset `hfs-assortment` |
| `purchase-assortment` | Purchase article catalogue; API dataset `hfs-purchase-assortment` |
| `suppliers` | Supplier records |
| `supplier-article-codes` | Supplier/article references |
| `sales-order-history` | Native historical order headers; label does not establish business direction |
| `sales-order-line-history` | Native historical order lines; label does not establish business direction |
| `sales-order-receipts` | Individual historical receipt lines, not order/article aggregates |
| `goods-receipt-orders` | Native purchase/receiving headers |
| `goods-receipt-lines` | Native purchase/receiving lines |
| `stock` | Inventory quantities and source location fields |
| `orders` | Sales order headers |
| `order-lines` | Sales order lines |

The product API bindings above are built in, including when `dataset_names` is omitted or `{}`. Explicit `dataset_names` entries override those defaults. Only HTTP parameters and response-echo validation use API dataset aliases; Singer SCHEMA/RECORD/STATE continue using the neutral stream names, so these default bindings require no stream-ID or bookmark migration. Renamed stream IDs still require rediscovery and deliberate migration of existing catalog/bookmark keys; no state reset, compatibility shim or automatic migration is provided.

Schedule selections according to the configured endpoint's refresh contract. Do not fetch more frequently than its publisher allows, and do not overlap jobs sharing a checkpoint. The tap neither schedules nor silently skips requested streams.

## API contract

- GET the exact `api_url` with `dataset`, `limit`, `offset`, and optional `updated_since`.
- Return an object containing matching `dataset`, integer `offset`/`limit`, `rows`, explicit `nextOffset`, and `importedAt`. `nextOffset: null` terminates; otherwise it must advance and accompany records. Short pages with continuation are followed.
- `rows` contains schema-compatible objects with timezone-aware `updated_at`. `importedAt` must describe the successful source import and stay constant through a page chain. Refresh metadata is not a business placement/receipt date.
- Schemas include source fields independently of whether the ETL maps them. Keep all fields selected to extract the complete source rows; deselected fields are intentionally excluded by the SDK. Native values and nullability are preserved, apart from UTC normalization of `updated_at`. New fields or incompatible types fail before SDK projection rather than being silently dropped; update schemas and rediscover when the API changes. Null-only observed fields have no invented future type.
- `order-lines.prijs` and `order-lines.inkoop_prijs` are nullable JSON numbers; extraction preserves source precision. Rediscover existing catalogs and select the new fields after upgrading.
- Product fields include `length` and `onderhoud_hier`; purchase articles also expose `groep`, `groep_naam`, `st_gw`, `tarra` and `vrij_veld_1`–`vrij_veld_5`. Both supplier streams expose `onderhoud_hier`. Rediscover and select these fields after upgrading; no ETL mapping is required to extract them.
- `sales-order-history.afboek_datum` and `goods-receipt-orders.placed_at` are nullable ISO dates. They remain empty until the publisher imports their source columns.
- `sales-order-receipts` uses `receipt_id` as its primary key and `updated_at` for incremental extraction. Required source fields are `receipt_id`, `ord_reg`, `order_number`, `artikel_nummer`, `reg_aantal`, `weeg_datum` and `updated_at`. IDs remain strings; received quantity is a JSON number; the weighing date accepts null, text or an Excel serial. This new field contract comes from the provider's description and requires populated-source validation.
- `ord_reg` references the original purchase line. The downstream receipt ETL consumes this stream; no deletion signal or order/article aggregation is invented. Pagination, empty imports and durable state use the shared transport below.
- Other streams keep primary keys unset because API-wide uniqueness was not established. No deduplication, deletion reconciliation, joining, unit conversion or Optiply business mapping occurs here.
- Rediscover and select the new receipt stream and date fields after upgrading. Existing stream bookmarks remain unchanged; an initially empty receipt dataset must not advance its bookmark to the run clock.

## State and reliability

The tap normalizes cursors to UTC with six fractional digits, handles tied/unsorted rows and overlaps completed timestamps by at least one second. Completed state advances only after successful extraction; failed pages restart from the last completed bookmark, not a saved offset. Overlap-only records cannot regress state; full-table extraction does not apply incremental filtering. Late/backdated source-update guarantees still require provider confirmation.

TLS verification remains enabled; requests have a 30-second timeout. Redirects are refused before forwarding credentials. 401/403 raise `InvalidCredentialsError`; permanent failures stop. Transient failures use at most five attempts. Numeric/HTTP-date `Retry-After` is honored for 429/503 without retrying early; invalid/non-finite waits or waits above 300 seconds stop. Error messages omit response bodies and source values.

Recover by correcting configuration or the source contract and resuming from the last durably acknowledged state. Do not reset state or replay downstream receipts without explicit approval. Rollout, rollback, live pagination/incremental behavior and Hotglue linking/scheduling remain unverified.

## Verification

```sh
poetry run python3 -m pytest -q
poetry check --lock
poetry build --no-ansi
```

Tests exercise the real SDK with synthetic records and intercepted HTTP, not SDK stubs or customer requests. `VALIDATION.md` records the initial 0.1.0 baseline checks. A local test/build is not a deployed Hotglue validation.

Maintained reference: the inspected `tap-extend` revision `1600ed7bce46c33d4b7c7ecd7b7b8c412e671fbe` supplied the SDK Tap/configuration/discovery approach. Its vendor transport and bookmark compatibility layers were not copied. No additional dependencies were introduced for configurable URLs or aliases.
