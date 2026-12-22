# normadb-oracle

The independent brute-force oracle used by the conformance suite. It reads
only canonical Parquet tables and evaluates eligibility, supersession and
traversal from first principles, and matches phrases (`query.phrase`) by
analysing the canonical text with the pack's analyzers.

Its manifest deliberately excludes `normadb-sidecar`, `normadb-query`,
`normadb-write`, and `normadb-maint`, so isolation from the query engine, the
writer, and every sidecar index path is compiler-enforced.

## Layout

| Part | Where |
|---|---|
| Canonical table loading | `src/lib.rs` (`load_segment`, `load_wal`) |
| Eligibility and scanning | `src/lib.rs` (`CanonicalOracle`) |
| URI aliases and edge metadata | `src/lib.rs` (`node_by_uri_at`, `uris_at`, `edge_created_batch`) |
| Mention scans | `src/mentions.rs` (`mention_scan`) |
| Phrase matching from canonical text | `src/phrase.rs` (`phrase_passages`) |
| Patch rebuilding | [`conformance/src/sidecars.rs`](../src/sidecars.rs) (`rebuild_patch`) |

Tests live in [`conformance/tests`](../tests) and run through
`normadb-conformance`. `tests/oracle.rs` compares mention scans, and
lookups, traversals and edge scans by canonical URI and by URI alias
(exact, listed and prefix endpoints, aliases created with or after their
node), and the edge scan and traverse projections (`include_attrs` all or
a key list, `include_created_by`, `include_committed_at`,
`include_batch_id`, and none) against the oracle; commit times come from
the manifests.

## Gates

`just check` and `just g3` (release blocker).

Overview: [ARCHITECTURE.md](../../ARCHITECTURE.md#4-module-map--dependency-boundaries).
