# normadb-canonical

Canonical Arrow schemas and the Parquet files that hold them. Canonical
tables are the source of truth that every sidecar is rebuilt from and that
external engines read directly.

## Entry points

- `TableKind`: the canonical tables and their names.
- `rows`: one logical row type per table (`NodeRow`, `VersionRow`,
  `EdgeRow`, `PassageRow`, …).
- `SegmentData`: the rows of one segment or log entry, by table.
- `rows_to_batch`, `batch_to_rows`: rows to Arrow record batches and back.
  The `tables!` list in `convert.rs` names each table's columns once.
- `schema`: the normative Arrow schemas and the older ones still read.
- `ParquetFormat`: writes, scans and point-reads canonical files (Parquet
  format 2.6+, data page V2, Zstandard level 3, page indexes, `normadb.*`
  metadata). Its `for_manifest` refuses any other manifest `format`.
- `text_blocks`, `wal`: text chunking and write-ahead log encoding. A
  record's payload is the serde form of its row type.

`VersionRow::check_void_shape()` stays out of `rows_to_batch` and
`batch_to_rows`, so the committer can still read and reject malformed staged
void rows.

## Tests

`tests/roundtrip.rs`, `tests/parquet_profile.rs`, `tests/point_reads.rs`,
`tests/pruning.rs`, `tests/schema_versions.rs`. `tests/pinned_bytes.rs` and
`src/wal/tests/pinned.rs` hold the exact bytes and accepted values of every
table and log record.

## Gates

`just check` and `just g3`: Parquet bytes are canonical.

Overview: [ARCHITECTURE.md](../../ARCHITECTURE.md#4-module-map--dependency-boundaries),
[docs/semantics.md](../../docs/semantics.md#4-system-guarantees).
