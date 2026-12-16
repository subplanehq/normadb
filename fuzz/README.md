# Fuzzing

Standalone libFuzzer targets for NormaDB's parser and decoder surfaces. The
crate declares its own `[workspace]` so it stays outside the root workspace and
normal `cargo` commands never pull fuzzing dependencies into `Cargo.lock` or
`deny.toml`.

## Targets

| Target | Surface |
|---|---|
| `nrmx_decode` | `.nrmx` container and sidecar decoders in `normadb-sidecar` |
| `wal_decode` | Canonical WAL Parquet decoding in `normadb-canonical` |
| `pack_parse` | Domain Pack TOML parsing in `normadb-pack` |
| `protocol_json` | HTTP `/v1` request JSON deserialization in `normadb-protocol` |

## Running

Install `cargo-fuzz` and use a nightly toolchain:

```sh
cargo +nightly fuzz run nrmx_decode
cargo +nightly fuzz run wal_decode
cargo +nightly fuzz run pack_parse
cargo +nightly fuzz run protocol_json
```

See [ARCHITECTURE.md](../ARCHITECTURE.md) for module boundaries and
[docs/semantics.md](../docs/semantics.md) for system guarantees.
