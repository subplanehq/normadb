# normadb-canonical

Canonical Arrow schemas, the table-format interface and the Parquet
backend. Canonical tables are the source of truth that every sidecar is
rebuilt from and that external engines read directly.

## Entry points

- `TableKind`: the canonical tables and their names.
- `rows`: one logical row type per table (`NodeRow`, `VersionRow`,
  `EdgeRow`, `PassageRow`, …).
- `schema`: the normative Arrow schemas.
- `rows_to_batch`, `batch_to_rows`: rows to Arrow record batches and back.
- `CanonicalFormat`, `FormatRegistry`, `ParquetFormat`: the format interface
  and its Parquet profile (format 2.6+, data page V2, Zstandard level 3, page
  indexes, `normadb.*` metadata).
- `text_blocks`, `wal`: text chunking and write-ahead log encoding.

`VersionRow::check_void_shape()` stays out of `to_columns` and
`from_batch`, so the committer can still read and reject malformed staged
void rows.

## Tests

`tests/roundtrip.rs`, `tests/parquet_profile.rs`, `tests/point_reads.rs`,
`tests/pruning.rs`, `tests/schema_versions.rs`.

## Gates

`just check` and `just g3`: Parquet bytes are canonical.

Overview: [ARCHITECTURE.md](../../ARCHITECTURE.md#4-module-map--dependency-boundaries),
[docs/semantics.md](../../docs/semantics.md#4-system-guarantees).
