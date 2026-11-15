# normadb-build

The segment builder. Turns a staged batch into a delta segment: canonical
Parquet files in spec row order, every sidecar, and a commit request for
the committer. Also hosts the compaction rewrite machinery.

## Entry points

- `staging`: the batch input schema and the NDJSON, Arrow IPC and Parquet
  upload parsers.
- `plan_batch`, `SegmentBuilder`, `CommitRequest`: plan and build a batch.
- `ids`: `IdAllocator` and ID reservations.
- `segment`: `build_all_sidecars`, `rebuild_segment_sidecars_from_canonical`
  (what `verify --checks rebuild` uses).
- `compact`, `snapshot`, `view`: compaction inputs, spill to disk, database
  snapshots.
- `erasure`: blanking erased content.

## Tests

`tests/build.rs`, `tests/streaming.rs`, `tests/uploads.rs`,
`tests/tritemporal.rs`, `tests/snapshot_delta.rs`, and the compaction suites
`compact_equivalence.rs`, `compact_memory.rs`, `compact_spill.rs`.

## Gates

`just check` and `just g3`: builder output is canonical bytes.

Spec: [03 Commits](../../spec/03-commits.md),
[02 §4.1 Row order](../../spec/02-storage.md#41-row-order).
