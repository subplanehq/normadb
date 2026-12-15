# normadb-commit

The committer. Applies a build to the manifest log atomically, enforcing
every kernel and pack invariant before the new manifest becomes visible.

## Entry points

- `Committer`: the fenced single writer of a database; `CommitOutcome`.
- `GroupCommitter`, `GroupOp`: the interactive path, one write-ahead log
  entry and delta patch per group.
- `create_database`: the first manifest of a database.
- `validate_database_state`, `validate_snapshot_invariants`: invariant
  checks also used by `normad check`.
- `ReviewsRequest`: reviews and lifecycle changes.
- `plan_sync`, `execute_sync_wal`, `execute_sync_bulk`: declarative scoped
  sync; both commit paths pin the planned head (`StageOptions` on
  `Committer::stage_build_and_commit_with`).
- `request_digest`, `sync_request_digest`: the request digest recorded with
  a keyed batch; a replay with another digest is a `conflict`
  (`IDEMPOTENCY_MISMATCH_RULE`).
- `evaluate_overlay`: query a built but uncommitted batch.

## Tests

`tests/basics.rs`, `kernel_invariants.rs`, `pack_invariants.rs`,
`triggers.rs`, `reviews.rs`, `restart.rs`, `wal_group.rs`, `sync.rs`,
`overlay.rs`, `tritemporal.rs`. `examples/commit_latency.rs` measures commit
latency.

`tests/common/kt.pack.toml` is the committer test pack. It exercises every
invariant type, trigger event and review rule feature.

## Gates

`just check` and `just g3`: state patches and manifests are hashed.

Spec: [03 Commits](../../spec/03-commits.md),
[05 §6 to §8](../../spec/05-domain-packs.md#6-invariants).
