# normadb-conformance

The conformance suite: golden databases, golden queries, analyzer and
arithmetic vectors, commit scenarios, and an independent oracle. It is the
executable form of [spec/09 §9](../spec/09-determinism.md#9-conformance).

## Layout

| Part | Where |
|---|---|
| Golden databases | `src/golden.rs`, `src/sidecars.rs`, `vectors/golden_hashes.json`, `tests/golden.rs` |
| Golden queries and scans | `src/queries.rs`, `vectors/golden_queries.json`, `vectors/golden_scans.json`, `tests/queries.rs`, `tests/scans.rs` |
| Analyzer vectors | `vectors/analyzers.json`, `tests/analyzers.rs` |
| Arithmetic vectors | `vectors/arithmetic.json`, `tests/arithmetic.rs` |
| Commit scenarios | `vectors/commit_scenarios.json`, `tests/commits.rs` |
| Oracle and property tests | `src/oracle.rs`, `tests/oracle.rs`, `tests/wal_*.rs`, `tests/sync_conformance.rs` |
| Gate checks | `tests/gates.rs` |

The oracle computes eligibility, supersession and closure by brute force
from canonical tables. It must not import `normadb-query` sidecar or index
paths, so that one bug cannot pass both.

Two packs back the suites. `vectors/oracle.pack.toml` is permissive: it has
no invariants, so every random batch in `tests/oracle.rs` that respects the
kernel rules commits. Its `doc` versions supersede one another by assertion
day (supersession on, K9), while `memo` versions never do, so several valid
intervals coexist. `vectors/scenario.pack.toml`, used by `tests/commits.rs`,
exercises every invariant type, trigger event and review rule feature, plus
the tritemporal rules: supersession, void versions and K8, K9 and K13 to K15.

## Running

```sh
cargo test --release -p normadb-conformance
just g3
```

`NORMADB_BLESS=1` rewrites the vector files. Use it only for an intentional
spec or format version bump, and say so in the commit message.

## Gates

`just check` and `just g3` (release blocker).
