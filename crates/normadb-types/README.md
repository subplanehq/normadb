# normadb-types

The core NormaDB vocabulary. Every other crate depends on it, and it depends
on no other NormaDB crate. Plain data types only, no I/O.

## Entry points

- `id`: permanent IDs (`NodeId`, `VersionId`, `EdgeId`, `MentionId`),
  segment-local ordinals, database, batch and hash IDs.
- `time`: `Day`, `ValidInterval`, `Assertion`, `TimestampUs`, `edge_covers`.
- `span`: `Span`, `LocalSpan` (UTF-8 byte ranges into version text).
- `uri`: `Uri`, `Scope`, `validate_uri`, `validate_scope`.
- `model`: lifecycle states, identities, permissions, database settings.
- `supersession` and `state_hash`: shadow-record and state-hash inputs
  shared by builder, committer, query and the oracle.
- `jcs`: RFC 8785 canonical JSON for everything that is hashed.
- `error`: `NormaError`, `ErrorCode`, `ErrorEnvelope`, the API error shape.

## Tests

Unit tests live next to the code in `src/`. The conformance suite exercises
these types end to end.

## Gates

`just check`. Changes to `jcs`, `state_hash` or `supersession` feed hashes
and canonical bytes: run `just g3`.

Overview: [ARCHITECTURE.md](../../ARCHITECTURE.md#4-module-map--dependency-boundaries),
[docs/semantics.md](../../docs/semantics.md#1-core-concepts).
