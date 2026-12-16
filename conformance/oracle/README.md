# normadb-oracle

The independent brute-force oracle used by the conformance suite. It reads
only canonical Parquet tables and evaluates eligibility, supersession and
traversal from first principles.

Its manifest deliberately excludes `normadb-sidecar`, `normadb-query`,
`normadb-write`, and `normadb-maint`, so isolation from the query engine, the
writer, and every sidecar index path is compiler-enforced.

## Layout

| Part | Where |
|---|---|
| Canonical table loading | `src/lib.rs` (`load_segment`, `load_wal`) |
| Eligibility and scanning | `src/lib.rs` (`CanonicalOracle`) |
| Patch rebuilding | [`conformance/src/sidecars.rs`](../src/sidecars.rs) (`rebuild_patch`) |

Tests live in [`conformance/tests`](../tests) and run through
`normadb-conformance`.

## Gates

`just check` and `just g3` (release blocker).

Overview: [ARCHITECTURE.md](../../ARCHITECTURE.md#4-module-map--dependency-boundaries).
