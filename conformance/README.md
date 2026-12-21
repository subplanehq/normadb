# normadb-conformance

The conformance suite: golden databases, golden queries, analyzer and
arithmetic vectors, commit scenarios, and an independent oracle. It is the
executable source of truth for determinism and replay guarantees
([docs/semantics.md](../docs/semantics.md#4-system-guarantees)).

## Layout

| Part | Where |
|---|---|
| Golden databases | `src/golden.rs`, `src/sidecars.rs`, `vectors/golden_hashes.json`, `tests/golden.rs` |
| Golden queries and scans | `src/queries.rs`, `vectors/golden_queries.json`, `vectors/golden_scans.json`, `tests/queries.rs`, `tests/scans.rs` |
| Analyzer vectors | `vectors/analyzers.json`, `tests/analyzers.rs` |
| Arithmetic vectors | `vectors/arithmetic.json`, `tests/arithmetic.rs` |
| Commit scenarios | `vectors/commit_scenarios.json`, `tests/commits.rs` |
| Oracle and property tests | `oracle/src/lib.rs` (crate `normadb-oracle`), `tests/oracle.rs`, `tests/wal_*.rs`, `tests/sync_conformance.rs` |
| Cross-SDK HTTP contract | [HTTP contract fixture](http-contract/README.md), `http-contract/fixtures.json`, SDK contract tests |
| Phrase queries | `vectors/phrase.pack.toml`, `vectors/phrase_queries.json`, `tests/phrase.rs`, oracle `phrase_passages` |
| Gate checks | `tests/gates.rs` |
| Request-count gate | `tests/requests.rs` |
| Broad URI prefix edge scans | `tests/broad_prefix.rs` |

The oracle computes eligibility, supersession and closure by brute force
from canonical tables. It lives in its own `normadb-oracle` crate
([`oracle/README.md`](oracle/README.md)); its manifest excludes
`normadb-sidecar`, `normadb-query`, `normadb-write`, and `normadb-maint`, so
isolation from index shortcuts is compiler-enforced. Patch rebuilding lives in
`src/sidecars.rs` so the oracle crate stays free of sidecar codecs.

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

## Request-count gate

`tests/requests.rs` measures what one read costs against object storage.
Reads go through `ObjectStoreClient::counted` (feature `request-counts` of
`normadb-store`), a counting layer over the real backend, beneath the real
`TwoTierCache`, reader and query engine. Print the table with:

```sh
cargo test -p normadb-conformance --test requests -- --nocapture
```

The database lives in a temporary local directory. With
`NORMADB_S3_ENDPOINT` and `NORMADB_S3_BUCKET` set (plus `AWS_ACCESS_KEY_ID`,
`AWS_SECRET_ACCESS_KEY` and optionally `AWS_REGION`, as for
`normadb-store`'s `s3_compat` test), it lives on that S3 endpoint under a
unique prefix instead. "Cold" uses a fresh cache; "warm" repeats a read on
the same engine. The excerpt comes from a 4.75 MB `text_blocks.parquet`,
above the 4 MiB small-file limit.

Measured on `file://`:

| scenario | GET | ranged GET | LIST | HEAD | PUT | DELETE | requests | downloaded bytes |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| cold point lookup | 26 | 0 | 1 | 0 | 0 | 0 | 27 | 46537 |
| warm lookup at latest | 0 | 0 | 1 | 0 | 0 | 0 | 1 | 0 |
| 4 concurrent warm lookups at latest | 0 | 0 | 2 | 0 | 0 | 0 | 2 | 0 |
| warm lookup at explicit tx | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| warm lookup at latest, max_staleness 1 h | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| cold excerpt, text_blocks > 4 MiB | 25 | 3 | 1 | 0 | 0 | 0 | 29 | 601480 |
| warm hybrid query | 0 | 0 | 1 | 0 | 0 | 0 | 1 | 0 |

Adopting a commit reads each segment's block digests sidecar with its
other light sidecars (one `GET` per segment). The cold excerpt then reads
the `text_blocks.parquet` footer and the one 64 KiB data page it needs as
verified 256 KiB blocks, one ranged `GET` each, instead of streaming the
whole file (before the digests sidecar: 26 requests, 6,886,466 bytes; with
1 MiB blocks: 2,698,184 bytes). Each scenario's ceiling (measured value
plus a little headroom) is the `ceiling(...)` call next to it in
`reads_stay_under_request_ceilings`. A change that cuts requests or bytes
lowers that one number.
