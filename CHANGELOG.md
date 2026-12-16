# Changelog

## Unreleased

- Accept nullable numeric `prijs` and `inkoop_prijs` on `order-lines` without rounding source prices.
- Accept nullable `onderhoud_hier` on `supplier-article-codes` and preserve its source value.
- Default product API requests to `hfs-assortement` and `hfs-purchase-assortment` while retaining `assortment` / `purchase-assortment` stream identities and optional dataset overrides.

## 0.1.0

- Extract eleven Reflex Systems-compatible dataset shapes with the Hotglue Singer SDK.
- Require the full HTTPS API endpoint through `api_url`; keep API credentials in secret configuration.
- Support configurable API dataset names independently of neutral Singer stream identities.
- Preserve offset pagination, overlapping UTC bookmarks and interrupted-run checkpoint safety.
- Fail closed on malformed pages, schema drift, import changes and authentication failures; bound transient retries.
