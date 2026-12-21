# normadb-protocol

HTTP `/v1` wire request and response DTOs of NormaDB (spec 08), shared by the
Rust SDK (`normadb-client`) and the server (`normad`).

## Entry points

- `query`, `pack`, `lookup`, `scan`, `reads`, `projection`: read DTOs,
  including `EvidencePack`, `QueryRequest`, `LookupResponse`,
  `ScanResponse`, and the opt-in metadata projection on versions and edges
  (`VersionProjection`, `VersionDetails`, `EdgeDetails`, `VersionReviewOut`).
- `idempotency_batch_id`, `sync_batch_id`: the batch IDs the server derives
  from idempotency keys.
- `input`, `rows`, `mutate`, `reviews`: batch rows, interactive mutations,
  state patches, retractions, rollback, erase and reviews.
- `batch`, `drafts`, `sync`, `admin`: batch lifecycle, WIP drafts, declarative
  sync and database lifecycle/administration DTOs.
- `common`, `error`, `vector`: shared aliases and enums, error bodies, and the
  base64 vector wire codec.

No NormaDB crate dependencies: only `serde`, `serde_json`, `base64`, `url`
(for credential redaction in `Debug`), and `sha2` and `ulid` (batch IDs). The
optional `schemars` feature derives `JsonSchema` for every wire type.

## Gates

`just check`. Wire changes must keep the `schemas/*.json` contracts and the
server's `deny_unknown_fields` validation intact; `just schemas-check`
(`tests/schemas/`) fails when a published schema and the type it describes
drift apart. See [CONTRIBUTING.md](../../CONTRIBUTING.md#published-schemas).

Overview: [ARCHITECTURE.md](../../ARCHITECTURE.md#4-module-map--dependency-boundaries).
