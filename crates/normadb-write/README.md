# normadb-write

The write path: staged batches become immutable delta segments, then
atomic commits advance the manifest log through one fenced writer.

## Modules

- `build`: segment builder and snapshots. Parses staged uploads, writes
  canonical Parquet files and `.nrmx` sidecars, and returns a `CommitRequest`.
- `commit`: committer. Validates kernel and pack invariants, applies triggers,
  patches, reviews, and group WAL entries, and advances the manifest.
  `GroupCommitter` pipelines groups: the next group is planned and written
  while the previous group's last directory sync runs, and each group is
  answered in commit order once it is durable.

## Entry points

- Build: `SegmentBuilder`, `plan_batch`, `CommitRequest`, `staging`,
  `DatabaseSnapshot`, `CompactSnapshot`.
- Commit: `Committer`, `GroupCommitter`, `GroupOp`, `create_database`,
  `validate_database_state`, `plan_sync`, `evaluate_overlay`. A `GroupOp` with
  a `ReviewMode` is a review request: the commit decides it (`ReviewsOutcome`)
  on the state it lands on.

## Tests

Build suites cover batches, uploads, streaming, compaction, and snapshots;
commit suites cover invariants, triggers, reviews, WAL groups, sync, overlay,
and restart. `examples/commit_latency.rs` measures commit latency.

## Gates

`just check` and `just g3`: builder output, state patches, and manifests
are deterministic bytes. Overview: [ARCHITECTURE.md](../../ARCHITECTURE.md#write-paths).
