# normadb-pack

Domain Pack parser, validator and canonical hash. A pack is the TOML
document that gives a database its domain rules.

## Entry points

- `DomainPack::parse(toml)`: parse and validate into a compiled pack;
  `DomainPack::hash()` is the canonical hash that pins a database to a pack.
- `PackDefinition`, `validate_definition`: the serde model and its checks.
- `pack_hash`, `canonical_json`: hashing over canonical JSON.
- `classify_pack_change`: online, layout or forbidden pack changes.
- `compare_graph_priority`: the pack's graph priority order.

## Tests

`tests/packs.rs` (the reference packs in `packs/`), `tests/validation.rs`,
`tests/adversarial.rs`, `tests/evolution.rs`, `tests/hash.rs`,
`tests/priority.rs`.

## Gates

`just check`. The pack hash is pinned in manifests and golden vectors, so a
change to hashing or canonical JSON needs `just g3` and a format decision.

Spec: [05 Domain Packs](../../spec/05-domain-packs.md).
