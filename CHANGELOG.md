# Changelog

## Unreleased

- Accept nullable numeric `prijs` and `inkoop_prijs` on `order-lines` without rounding source prices.

## 0.1.0

- Extract eleven Reflex Systems-compatible dataset shapes with the Hotglue Singer SDK.
- Require the full HTTPS API endpoint through `api_url`; keep API credentials in secret configuration.
- Support configurable API dataset names independently of neutral Singer stream identities.
- Preserve offset pagination, overlapping UTC bookmarks and interrupted-run checkpoint safety.
- Fail closed on malformed pages, schema drift, import changes and authentication failures; bound transient retries.
