# normadb-maint

Maintenance: compaction, leases, pins, garbage collection, write-ahead log
flush, verification and pack migration. Maintenance never changes a fact;
only physical erasure removes content that is already logically erased.

## Entry points

- `compaction`: the compaction policy and procedure, including the rehome
  of vectors added to passages of other segments.
- `gc`: `gc_plan` and `gc_sweep`, two-phase collection with a grace period.
- `leases`, `pins`: `LeaseManager`, `create_pin`, `list_active_pins`.
- `wal_flush`: flush log entries into a level-0 segment.
- `verify`: `verify(store, checks)` with `VerifyCheck` `chain`, `files`,
  `rebuild`, `invariants`, `oracle`; returns a `VerifyReport`.
- `apply_pack_change`: atomic layout-epoch pack changes.
- `stale_sidecar_segments`, `rebuild_stale_sidecars`: detect stale derived
  sidecars from their headers and rebuild every live segment at the next
  layout epoch in one fenced commit.
- `scrub_erasure_traces`.

## Tests

`tests/compaction.rs`, `added_vectors.rs`, `gc.rs`, `verify.rs`,
`pack_migration.rs`, `stale_lexical.rs`, `format_v2.rs`, `tritemporal.rs`. `tests/chaos.rs` runs fault injection,
against live S3 when `NORMADB_S3_ENDPOINT` is set (`just s3-live`), including
two committers fencing each other through WAL group commit for
`NORMADB_FENCING_ROUNDS` groups.

`tests/tt.pack.toml` is a copy of the query crate's tritemporal test pack.

## Gates

`just check`. Compaction must preserve sidecar bytes and query results, so
run `just g3` when touching it.

Overview: [ARCHITECTURE.md](../../ARCHITECTURE.md#5-how-the-pieces-work-together).
