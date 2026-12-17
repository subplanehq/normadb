# normadb-protocol

HTTP `/v1` wire request and response DTOs of NormaDB (spec 08), shared by the
Rust SDK (`normadb-client`) and the server (`normad`).

## Entry points

- `query`, `pack`, `lookup`, `scan`, `reads`, `projection`: read DTOs,
  including `EvidencePack`, `QueryRequest`, `LookupResponse`,
  `ScanResponse`, and the opt-in version metadata projection
  (`VersionProjection`, `VersionDetails`, `VersionReviewOut`).
- `input`, `rows`, `mutate`, `reviews`: batch rows, interactive mutations,
  state patches, retractions, rollback, erase and reviews.
- `batch`, `drafts`, `sync`, `admin`: batch lifecycle, WIP drafts, declarative
  sync and database lifecycle/administration DTOs.
- `common`, `error`, `vector`: shared aliases and enums, error bodies, and the
  base64 vector wire codec.

No NormaDB crate dependencies: only `serde`, `serde_json`, `base64` and `url`
(for credential redaction in `Debug`).

## Gates

`just check`. Wire changes must keep the `schemas/*.json` contracts and the
server's `deny_unknown_fields` validation intact.

Overview: [ARCHITECTURE.md](../../ARCHITECTURE.md#4-module-map--dependency-boundaries).
