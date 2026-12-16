# 10. Architecture, gates and future work

## 1. v0.1 scope

v0.1 is the full design of documents 00 to 09, released as one version
(D2):

- Object-store-native storage with the Parquet canonical backend, over local
  directories, memory and S3-compatible stores.
- Linear manifest log, builder and committer, writer fencing.
- Tritemporal data model (D29 to D32): valid, assertion and transaction
  time, supersession and void versions, derived shadow records, edge end
  assertion, state history, review policy, ACL sets, mentions, redirects,
  erasure and rollback.
- `assertion_cutoff` on every read, with `omitted.undated_versions` in the
  EvidencePack.
- All sidecars: rows, temporal, bitmaps, graph, hints, vector (flat and
  IVF), lexical, URI, state patches.
- Domain Packs with the full menu and the two reference packs.
- The five-stage query, EvidencePack, exact and reconstructed replay,
  lookup, text, traverse, overlays.
- Compaction, leases, pins, garbage collection, verification, the cache,
  optional automatic maintenance and the crash-recovery guarantees of
  [07](07-maintenance.md) §10.
- `normad` with all roles, the HTTP API, Prometheus metrics, and the Rust,
  Python and TypeScript SDKs.
- The conformance suite.

## 2. Architecture

The workspace is layered: a crate depends only on crates of its own layer
or the layers above it. Only `normad` and the SDKs face users, and the SDKs
depend on no engine crate.

| Layer | Crates |
|---|---|
| Foundations | `normadb-types` (IDs, days, spans, shadow records), `normadb-arith`, `normadb-pack`, `normadb-analyzers` |
| Formats | `normadb-canonical` (Arrow, Parquet), `normadb-sidecar` |
| Storage | `normadb-store` (object store, manifest log, verified cache) |
| Engine | `normadb-build`, `normadb-commit`, `normadb-query`, `normadb-maint` |
| Service | `normad` (roles, HTTP API, auth, metrics, background maintenance) |
| Clients | `sdk/rust` (`normadb-client`), `sdk/python`, `sdk/typescript` |
| Verification | `conformance` (golden data, vectors, oracle, gates), `normadb-bench` |

The conformance oracle shares no code with the engine crates, so every read
path is checked against an independent definition of G-TIME and G-ACL
([09](09-determinism.md) §9).

## 3. Reference benchmark

Gates are measured on one published configuration.

- **Data set "L100":** a synthetic legal corpus from a published, seeded
  generator: 30 million nodes, 100 million versions, 300 million passages
  with 1,024-dimension vectors from a public embedding model over public
  legal text, 1 billion edges with a power-law in-degree whose largest node
  has 1 million incoming edges, 1 percent of versions superseded per
  simulated month over 20 years by dated amendments that leave their
  predecessors' valid intervals open (an append-only chain), with a share
  of undated versions.
- **Data set "L1":** the same generator at one hundredth the size, for CI.
- **Data set "L10":** the same generator at one tenth the size, as the
  intermediate step between L1 and L100.
- **Data set "matter20":** the Atlas M1 shape: 200 matter scopes each with
  one ACL set plus 10,000 extra ACL sets, 5 million nodes, 20 million
  versions carrying K12 evidence with 3 percent supersession chains,
  20 million 1,024-dimension passages and 50 million edges.
- **Metadata-only profiles:** every data set also runs with passage vectors
  omitted; at the same storage and memory budget such a deployment holds
  roughly 2.5 to 3 times as many versions as the vector-bearing profile.
- **Data set "tiny":** about 500 nodes and 1,500 versions, for unit tests
  and gate smoke runs.
- **Vectors:** latency and scale gates use synthetic seeded vectors
  (SplitMix64, normalized 1,024-dimension). The G2 recall gate at
  1 million passages requires real embeddings from a public embedding model
  over public legal text, supplied through a separate embeddings path;
  seeded vectors never satisfy the full-scale G2 criterion.
- **Hardware:** one query node with 16 cores, 128 GiB memory and 1 TiB of
  local NVMe; an S3-compatible store in the same region.
- **Workload:** 10,000 hybrid queries with closure, `as_of` uniform over the
  20 years, a mix of scope filters, unbounded `assertion_cutoff`; and a
  bounded-cutoff workload with the cutoff drawn over the same 20 years,
  reported separately for fast-path and straddling segments
  ([06](06-query.md) §3).

### 3.1 System-of-record workloads

The interactive write path (D44), declarative scoped sync (D47,
[08](08-api.md) §6.7) and dynamic multi-tenancy (D40, [08](08-api.md)
§2.5) are measured on four further workloads.

- **G10, interactive writes:** single-item operations through the group
  committer and the write-ahead log on a database of at least 1 million
  versions (L1 or larger): a new version, a state update, a review that
  verifies it, and a retraction, one at a time, over `file://` and over an
  in-region `s3://` store. After each write a `query` and a `lookup` must
  observe it at once.
- **G11, concurrent editorial group commit:** 32 concurrent editorial
  clients for 5 minutes issuing new versions, state updates, reviews and
  retractions into one group committer, about 10 percent of them refused on
  purpose (a stale `expect_tx` or a K13 backdate without a correction),
  while a background task flushes the write-ahead log whenever the
  `flush_max_*` policy selects a flush.
- **G12, declarative sync throughput:** a 10,000-document
  `scoped_reconcile` (95 percent unchanged, 4 percent content amended,
  1 percent repealed as void versions) against a 1-million-version
  database, compared with the same batch against 10 million versions, then
  repeated unchanged. Within the interactive limits it runs through the
  group committer, above them through the bulk segment path.
- **G12-doc, bulk sync of one large embedded document:** one item of about
  1,000 passages, each with a 1,024-dimension vector in the base64 form of
  [08](08-api.md) §6.2, through `POST /sync/bulk` on a tenant database
  created under a `db_root`, then repeated unchanged. Its wall time must
  stay under 10 seconds on `file://` and is recorded on in-region `s3://`.
- **G13, multi-tenant density and eviction:** 1,000 small tenant vaults
  under a `db_root` plus one configured shared corpus (L1), with
  `max_open_databases = 256`, `max_active_committers = 32` and
  `metrics_db_label_mode = configured_only`, under Zipfian read and write
  traffic across the tenants.

`normadb-bench` runs seeded, scaled-down versions of these workloads on a
developer machine. `normadb-bench gates` streams any profile into any
object store, runs gates G1 to G9 against it by default, and writes a JSON
report with the environment, load timings, an optional commit-latency curve
and peak resident memory. `--gates all` (or
`--gates g10,g11,g12,g12-doc,g13`) adds
the system-of-record measurements, goal G10 (§4.1) and gates G11 to G13:
G10, G11 and G12 run against the loaded
database through a group committer whose back-pressure hook flushes the
write-ahead log, and on a `file://` store the report counts the file and
directory syncs of G10 and G11 per commit group. G12-doc and G13 run an
in-process `normad`, G13 over a temporary `file://` `db_root` and G12-doc
over `--g12-doc-root` (`file://` or `s3://`, by default a temporary
directory). `tiny` sizes them for smoke runs (8 G11 clients,
200 G12 documents, a 64-passage G12-doc document, 64 G13 tenants); every
other profile uses the full sizes above, and `--g11-clients`, `--g11-ops`,
`--g12-docs`, `--g12-doc-passages`, `--g13-tenants` and `--g13-requests`
override them. The standalone
`wal_interactive_latency`, `wal_concurrent_group_commit`,
`sync_scoped_reconcile` and `multitenant_density` workloads run the same
measurements on an in-memory store and a temporary directory.

## 4. Validation gates

Each gate tests an assumption the design depends on. Every v0.1 gate check
runs in CI and passes; the full-scale criteria are measured on L100 with
`normadb-bench`.

| Gate | Verifies | Criterion | CI check |
|---|---|---|---|
| **G1** | Parquet serves pinpoint excerpts | One span: p95 ≤ 40 ms cold, ≤ 2 ms warm on L100 | One excerpt from a multi-hundred-block `text_blocks` file reads < 256 KiB |
| **G2** | SQ8 with a data-independent clip keeps recall | Recall@10 ≥ 0.95 at default `nprobe`, ≥ 0.98 exact, against `float32`, on three embedding models of different dimensions | Exact SQ8 Recall@10 ≥ 0.98 at dims 128, 384, 768 |
| **G3** | Byte-identical builds and results (release blocker) | Identical sidecar and result hashes across CPU targets and thread counts over L1 and 10,000 queries | Golden hashes identical with 1 and 8 threads, and pinned hashes identical on portable x86-64 and native-SIMD builds, compared across targets |
| **G4** | State patches stay cheap | With 1 percent of versions changing state or superseded per day (shadow-only overrides included), Stage 1 rises ≤ 10 percent before `max_patch_ratio_milli` | Patch-pressure compaction and patched-path oracle agreement |
| **G5** | One committer is enough | 1,000-row state commit ≤ 2 s; 60 small commits/min sustained; 1 million passages built per minute | Fencing, idempotency and dual-committer races, in memory and on live S3 |
| **G6** | Bounded supernode reads | Negative treatment of the 1-million-edge node: p95 ≤ 5 ms warm, ≤ 150 ms cold, across 32 segments | A multi-segment supernode reads a bounded prefix, highest severity first |
| **G7** | The full-snapshot manifest scales | Manifest ≤ 4 MiB, head discovery ≤ 50 ms at 256 segments | Manifest stays far below 4 MiB over a long multi-segment history |
| **G8** | The query targets hold | The targets of [00](00-overview.md) §7 on L100 | Hybrid-with-closure workloads in `normadb-bench` |
| **G9** | Supersession is free at unbounded cutoff | Stage 1 within 5 percent of the bitemporal baseline at p50/p95; a 1,000-version key commits and reads without regression; bounded-cutoff latency published per path | Path-agreement property tests; `chain_*` workloads in `normadb-bench` |
| **G11** | Group commit scales to concurrent editors | Zero `stale_base` errors on non-conflicting operations; ≥ 300 ops/s on S3, ≥ 2,000 ops/s on NVMe; `wal.len() ≤ 64` throughout; p95 flat across flushes | `wal_concurrent_group_commit` with live flushes: no `stale_base` or other error on a valid operation, every intentional error refused, the WAL within `hard_max_entries` |
| **G12** | Declarative sync costs O(batch + scope) | ≥ 95 percent of unchanged items emit 0 rows; latency at 1 million and 10 million versions within 15 percent; G12-doc: one 1,000-passage document with 1,024-dimension vectors through `/sync/bulk` in < 10 s on `file://` | `sync_scoped_reconcile` and the gate smoke run: the reconcile's counts match the 95/4/1 mix exactly (every unchanged item counted, none emitting a row), and identical repeats commit nothing; the smoke run's G12-doc document is added once, found by its vector and not committed again; `sync_conformance` checks the plans against hand-built batches |
| **G13** | Many tenants share one process cheaply | RSS ≤ 2 GiB excluding the shared corpus cache; idle vaults make 0 S3 calls per minute; cold lazy-open p95 ≤ 150 ms; `/metrics` series O(1) in the tenant count | `multitenant_density`: open handles and running committers stay within their caps, evictions occur, no request fails, and no `db` label names a tenant |

CI also runs the S3 suites (`s3_compat`, chaos and dual-committer races,
including the race through WAL group commit) against a live RustFS server, and every SDK's end-to-end tests against a real
`normad`.

### 4.1 Performance goals

A goal states the performance NormaDB aims for, measured on the reference
hardware of §3. Unlike a gate, a missed goal does not block a release: it is
a performance defect to fix, and the measured numbers are published with the
release. The correctness part of a goal is still checked in CI.

| Goal | Aims for | Target | CI check |
|---|---|---|---|
| **G10** | Interactive writes are fast | `file://`: p50 ≤ 10 ms, p95 ≤ 30 ms; in-region `s3://`: p50 ≤ 150 ms, p95 ≤ 250 ms | Every write of the `wal_interactive_latency` workload and the tiny gate smoke run is visible to `query` and `lookup` at once; the WAL never exceeds `hard_max_entries` |

## 5. Known limitations

Documented behaviour of v0.1, not defects:

- Two versions of one key asserted on the same day with overlapping
  validity are rejected (K9); the client merges or orders them.
- A caller may see that a visible version is superseded without seeing by
  what ([01](01-data-model.md) §8.2), as a closed `valid_to` would reveal.
- BM25 and IVF statistics are those of the commit, including rows outside
  the cutoff; G-TIME does not cover scores ([00](00-overview.md)).
- Bounded-cutoff reads of straddling segments scan candidates linearly
  ([06](06-query.md) §3).
- Resolution sets are limited to 4,096 members (K9).
- Direct readers of the bucket bypass ACLs ([01](01-data-model.md) §8.3);
  use separate credentials for canonical reads.
- Canonical file bytes depend on the Parquet writer and are not part of any
  guarantee.

## 6. Deferred work (v0.2+)

Each item is compatible with the v0.1 formats unless marked otherwise.

| Item | Note |
|---|---|
| Intra-day assertion sequence | A sequence number beside `asserted_at`, so two overlapping versions asserted on one day can both be recorded; relaxes K9 |
| Checkpointed straddling temporal index | Replaces the linear straddling path of [06](06-query.md) §3; new temporal sidecar kind version |
| Exact multiple edge-end changes | Edge-level supersession, so an edge whose end moves more than once is exact at every cutoff; today the second change is a correction (D32) |
| Real-world ends for `supersession = false` kinds | Void versions or `end_asserted_at` for such versions; today closing `valid_to` is a correction at every cutoff (D30) |
| Distributed multi-writer scaling | Multi-committer or sharded databases beyond the single-committer envelope that group commit (D44) extends; 64-bit node IDs would be a format version change |
| Manifest deltas | Delta manifests with periodic checkpoints, if the full snapshot outgrows G7 |
| Additional canonical backends | Vortex or Lance files through the format interface |
| Catalog projections and graph export | Iceberg metadata over canonical Parquet; GraphAr from any pinned commit |
| Product quantization, RaBitQ, per-space clip | Smaller or better-calibrated vector codes; new vector sidecar kind version |
| Phrase and proximity queries | Positions in the lexical sidecar; new kind version |
| Sub-day valid time | Format version change; applies equally to assertion time (D26) |
| Signed reviews | Cryptographic signatures on review records |
| Embedded Rust API | Stabilise the engine crates as a public library |
| Expressions in packs, a query language | Only if the reversal criteria of D6 and D3 are met |

Out of the model by design: cross-database queries and server-side
embedding or reranking (D12).

No longer deferred: the micro-batch write-ahead log with pipelined group
commit (D43, D44; gates G10 and G11), server-side declarative scoped sync
(D47, [08](08-api.md) §6.7; gate G12) and cheap dynamic multi-tenancy under
a `db_root`, with lazy opening, handle and committer eviction and a bounded
metrics `db` label (D40, [08](08-api.md) §2.5; gate G13).

## 7. Repository layout

```
normadb/
  crates/
    normadb-types        identifiers, days, spans, lifecycle, shadow records, errors
    normadb-arith        fixed-point arithmetic, quantization, hashing
    normadb-pack         pack parser, validator, canonical hash
    normadb-analyzers    the analyzer registry
    normadb-canonical    Arrow schemas, format interface, Parquet backend
    normadb-sidecar      container and every sidecar reader and writer
    normadb-store        object-store access (local, memory, S3), manifest log, cache
    normadb-build        builder
    normadb-commit       committer, invariants, triggers, review rules
    normadb-query        eligibility, retrieval, rerank, closure, packing
    normadb-maint        compaction, leases, pins, garbage collection, verify
    normad               server binary, HTTP API, metrics, background maintenance
    normadb-bench        seeded benchmark workloads
  conformance/           golden databases, queries, vectors, oracle, gates
  sdk/
    rust/                normadb-client
    python/              normadb
    typescript/          @normadb/client
  packs/                 reference Domain Packs (legal, clinical)
  schemas/               published JSON Schemas (08 §11)
  spec/                  this specification
```

## 8. Format versions

Every format change of the system-of-record work and of Atlas W9 lands in
one v2 format window (D43).

| Artifact | Version field | v0.1 value | Written now | Read now |
|---|---|---|---|---|
| Database | `_normadb.json` `format` | 1 | 1 | 1 |
| Manifest | `format` | 1 | 3 (2 adds `wal[]` and `prev_drop_tx`; 3 adds `ids.added_vectors` over schema `"3"` files) | 1, 2, 3 |
| Canonical schemas | `normadb.schema_version` | `"1"` | `"3"` (`"2"` adds `state_note`, the `wal` table and the `node` and `node_attrs` erasure targets; `"3"` adds `created_by` on `versions`, `edges` and `mentions`, and vectors for passages of older segments) | `"1"`, `"2"`, `"3"` |
| Sidecar container | `container_version` | 1 | 1 | 1 |
| Each sidecar kind | `kind_version` | 1 | 1 for every kind, checked per kind; kind code `DeltaPatch = 10` (`wal/<id>.patch.nrmx`) joins kinds 1 to 9 | 1 per kind |
| Drafts and deletion marker | `drafts/<id>.json`, `_deleting.json` `format` | — | 1 | 1 |
| Pack schema | `[pack] normadb` | `"0.1"` | `"0.1"` | `"0.1"` |
| HTTP API | URL prefix | `/v1` | `/v1` | `/v1` |

A reader MUST refuse a version it does not know, and a kind version is
checked against the versions accepted for its own kind. Format 1 and 2
manifests and schema `"1"` and `"2"` files stay readable without migration;
every later format change ships with a compaction-time migration. Format 3
(the committing principal and vectors added to existing passages) is the
only change beyond the v2 window; a format 2 reader refuses a format 3
manifest and schema `"3"` files.
