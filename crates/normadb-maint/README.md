# normadb-maint

Maintenance: compaction, leases, pins, garbage collection, write-ahead log
flush, verification and pack migration. Maintenance never changes a fact;
only physical erasure removes content that is already logically erased.

## Entry points

- `compaction`: the compaction policy and procedure, including the rehome
  of vectors added to passages of other segments. A compaction needs no
  empty write-ahead log, and writes, flushes and erasures may commit while
  it builds; content erased meanwhile stays hidden and the next erasure
  pass removes it. Compactions of one database run one at a time.
  Erasing a node or its attributes rewrites, besides the node's segment,
  every segment holding a version of the node, whose bitmaps index the
  node's facets. A segment whose `tx_max` is past the erasure is clean, so
  one rewritten right after it may be rewritten once more.
- `gc`: `gc_plan` and `gc_sweep`, two-phase collection with a grace period;
  `gc_run`, one pass by the store's clock, as a GC node runs it.
- `leases`, `pins`: `LeaseManager`, `store_now`, `create_pin`,
  `list_active_pins`.

## GC rules

- GC compares store time only: lease expiry, retention, plan age, upload
  and record ages. `store_now` reads it as the last-modified time of
  `leases/_clock.json`, written just before. A node clock ahead of the
  store therefore never expires a live lease or shortens retention or
  grace. Callers that pass a time to `gc_plan`, `gc_sweep` or
  `compute_liveness` must pass store time that is not ahead of the store.
- A plan is due once the `grace_secs` of its own head have passed since it
  was made. A later settings change does not affect plans already made.
- `create_pin` confirms a pin after writing it. When a plan naming a file
  of the commit is already due by the store's clock, or a file is gone,
  the pin is deleted again and creation fails with `replay_unavailable`.
  A pin it returns keeps its files from every sweep that is not forced.
  A pin can therefore save a commit that has left retention until its
  plan comes due, which is `grace_secs` after planning.
- A segment list (`lists/<sha256>.json`, manifest format 4) is live
  while the root of a retained or pinned manifest names it, and is swept
  like any other unreferenced file once none does. Erasure never forces a
  list, because lists hold no item content.
  - A commit rewrites only the lists it changes, by overwrite before its
    root, which refreshes their grace window.
  - A changed list makes the commit a drop commit, so the `prev_drop_tx`
    walk still reaches every manifest that named it.
  - Below the floor, the floor search reads a manifest's root alone once
    its lists are gone, and the erase-commit lookup always reads roots
    only.
- A crash during a `file://` write leaves a staged `<key>#<n>` file that
  listings never show. `gc_sweep` removes each one last modified at least
  `grace_secs`, and never less than `STAGED_MIN_AGE_SECS` (one hour), ago
  by store time; a write still in progress is never that old.
- `wal_flush`: flush log entries into a level-0 segment.
- `verify`: `verify(store, checks)` with `VerifyCheck` `chain`, `files`,
  `rebuild`, `invariants`, `oracle`; returns a `VerifyReport`.
  - `chain` checks links from manifest roots and drop history wherever
    both manifests still have their segment lists.
  - `files` also checks every segment list of the head.
  - `rebuild` also recomputes each segment's block digests sidecar and the
  head's lexical totals (`lexical_stats`). Each
  `CheckResult` lists `issues`, which fail it, and `warnings`, which do
  not: `files` warns with `bucket_versioning` when the store reports
  an object version for the head manifest or the pack file, since erasure
  is then not physical; it reads object metadata only, never the
  bucket's versioning or lifecycle configuration, so it cannot confirm a
  lifecycle rule and misses a suspended bucket whose probed objects were
  written after suspension
  ([bucket policy](../../docs/semantics.md#3-authority-lifecycle-permissions--closure)).
- `apply_pack_change`: atomic layout-epoch pack changes.
- `repair_patches`: the operator repair behind `normad repair`. Needs an
  empty write-ahead log (`wal_flush_required` otherwise). Rewrites every
  live segment's state patch that is unreadable, does not hash to its
  record, does not rebuild to its record from canonical rows at the head,
  or is missing although the head state needs one, in one fenced commit
  (`Committer::commit_patch_repair`) at new paths; returns `PatchRepair`.
  `verify` itself never repairs.
- `stale_sidecar_segments`, `rebuild_stale_sidecars`: detect stale derived
  sidecars from their headers and rebuild every live segment at the next
  layout epoch in one fenced commit.
- `scrub_erasure_traces`.

## Tests

`tests/compaction.rs`, `added_vectors.rs`, `gc.rs`, `gc_lists.rs`, `gc_races.rs`, `verify.rs`,
`pack_migration.rs`, `patch_repair.rs`, `stale_lexical.rs`, `format_v2.rs`, `tritemporal.rs`. `tests/chaos.rs` runs fault injection,
against live S3 when `NORMADB_S3_ENDPOINT` is set (`just s3-live`), including
two committers fencing each other through WAL group commit for
`NORMADB_FENCING_ROUNDS` groups.

`tests/tt.pack.toml` is a copy of the query crate's tritemporal test pack.

## Gates

`just check`. Compaction must preserve sidecar bytes and query results, so
run `just g3` when touching it. The GC and pin protocols are model-checked
in [`verify/tla-lifecycle`](../../verify/tla-lifecycle/README.md#gc-fixes-gcfixedtla),
and the WAL flush's removal re-check in
[`verify/tla-flush-removal`](../../verify/tla-flush-removal/README.md).

Overview: [ARCHITECTURE.md](../../ARCHITECTURE.md#5-how-the-pieces-work-together).
