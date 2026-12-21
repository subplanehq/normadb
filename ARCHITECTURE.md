# NormaDB Architecture

High-level end goals, module boundaries, and data flows for NormaDB.

> This document describes **what** NormaDB is built to guarantee and **how its
> modules fit together** — never internal implementation details. For exact
> schemas, constants, wire payloads, and algorithms, read the Rust crates and
> `conformance/` tests directly; code and tests are the source of truth.

## 1. End goals

1. **Deterministic grounding.** Time, authority, permissions, lifecycle, and
   mandatory context are enforced by the database kernel, never by a prompt or
   agent loop.
2. **Tritemporal integrity.** Valid time, assertion time, and transaction time
   are separate axes; historical reads never leak later amendments,
   retractions, or overrules.
3. **Bounded reads on supernodes.** Finding controlling treatment on a heavily
   cited node reads a bounded prefix, never the entire neighbourhood.
4. **Open canonical truth.** Primary records, text, edges, and embeddings live
   in open Parquet files that external engines (DuckDB, Polars) read directly.
5. **Co-versioned, disposable indexes.** One immutable manifest pins canonical
   files and derived `.nrmx` sidecars together; sidecars can always be deleted
   and rebuilt byte-for-byte.
6. **Object-store economics & stateless compute.** Durable state lives on
   object storage; query nodes hold only a disposable local cache.
7. **One kernel, many domains.** Domain semantics are declared as data in a
   Domain Pack (TOML), never compiled or scripted into the engine.

## 2. Non-goals

- **No branches or merges:** history is one linear commit log.
- **No general reasoning or open-world inference:** closure is bounded
  traversal over declared edge kinds.
- **No multi-statement OLTP or row locks:** every write commits atomically with
  optimistic preconditions.
- **No embedded models, scripts, or WASM plugins:** callers supply embeddings;
  `normad` runs no models.
- **No cross-database queries:** each query reads one database.

## 3. Architectural planes

Planes 1–3 are domain-agnostic; Plane 4 supplies domain rules as data; Plane 5
executes queries.

| Plane | Responsibility | Primary crates |
|---|---|---|
| 1. Storage & control | Object-store I/O, immutable manifest log, caching, compaction, GC, verification | `normadb-store`, `normadb-canonical`, `normadb-maint` |
| 2. Identity, time & provenance | Core vocabulary, IDs, tritemporal state, deterministic arithmetic & hashing | `normadb-types`, `normadb-arith` |
| 3. Indexes | Co-versioned, rebuildable `.nrmx` sidecars (bitmaps, graph, vectors, postings) | `normadb-sidecar` |
| 4. Domain Pack | Declarative domain schema, invariants, triggers, analyzers, closure, ranking | `normadb-pack` |
| 5. Write & query execution | Segment building, atomic commits, staged query pipeline, HTTP server & SDKs | `normadb-write`, `normadb-query`, `normadb-protocol`, `normad` |

## 4. Module map & dependency boundaries

Dependencies flow strictly downward from server to pure core. Pure crates do
zero I/O.

```text
sdk/{rust,python,typescript} ──HTTP /v1──▶ normad (server + CLI)
        │                                       │
        └───────────────┬───────────────────────┘
                        ▼
        normadb-protocol (HTTP /v1 wire DTOs, no NormaDB deps)

normad (server + CLI)
          ┌───────────────────┴───────────────┐
          ▼                                   ▼
    normadb-maint                       normadb-query
   (compact/GC/verify)                 (5-stage reads)
          │                                   │
          └───────────────┬───────────────────┘
                          ▼
                    normadb-write       normadb-store
            (build + atomic commit)   (object store + cache)
                          │                   │
          ┌───────────────┴───────┐           │
          ▼                       ▼           ▼
   normadb-sidecar         normadb-canonical  │
  (rebuildable .nrmx)      (open Parquet)     │
          │                       │           │
          └───────────┬───────────┴───────────┘
                      ▼
               normadb-pack
                      │
                      ▼
               normadb-arith (fixed-point, hashes, SQ8)
                      │
                      ▼
               normadb-types (pure vocabulary, zero deps on other crates)
```

| Crate | Owns | Boundary rule |
|---|---|---|
| [normadb-types](crates/normadb-types/README.md) | Core data vocabulary and IDs | Depends on no other NormaDB crate; zero I/O |
| [normadb-arith](crates/normadb-arith/README.md) | Bit-exact fixed-point math, SQ8, BM25, RRF, hashes | Only crate permitted `unsafe` (Miri-verified SIMD == scalar) |
| [normadb-pack](crates/normadb-pack/README.md) | Domain Pack parsing, validation, canonical hash, built-in analyzers | Declarative rules plus frozen pure tokenizers and filters; no executable code |
| [normadb-canonical](crates/normadb-canonical/README.md) | Open Parquet schemas and canonical table I/O | Source of truth; no sidecar dependencies |
| [normadb-sidecar](crates/normadb-sidecar/README.md) | `.nrmx` sidecar codecs and index readers/writers | Pure function of canonical rows + pack + layout epoch |
| [normadb-store](crates/normadb-store/README.md) | Object-store abstraction, manifest log (roots over content-addressed segment lists), local cache | Conditional-write fencing; content-verified reads, block by block against each segment's digests sidecar |
| [normadb-write](crates/normadb-write/README.md) | Segment building, snapshots, atomic manifest commits, group WAL, invariants, triggers | Writes canonical files + sidecars; single fenced writer validates all kernel & pack rules |
| [normadb-query](crates/normadb-query/README.md) | 5-stage query execution, lookups, scans, replay | Stateless over a pinned manifest |
| [normadb-maint](crates/normadb-maint/README.md) | Compaction, WAL flush, leases, pins, GC, verify, pack migration | Never alters committed facts (only physical erasure of erased rows) |
| [normadb-protocol](crates/normadb-protocol/README.md) | HTTP `/v1` wire request and response DTOs shared by SDKs and server | No NormaDB crate dependencies; serde wire types only |
| [normad](crates/normad/README.md) | HTTP `/v1` API, auth, metrics, background tasks, offline CLI | Thin host over engine crates; no business rules of its own |
| [conformance](conformance/README.md) | Golden databases, vectors, property tests, determinism gates | Consumes the separate `normadb-oracle` crate |
| [normadb-oracle](conformance/oracle/README.md) | Independent brute-force oracle over canonical Parquet tables | Compiler-enforced isolation: no `normadb-sidecar`, `normadb-query`, `normadb-write`, or `normadb-maint` dependency |
| [normadb-bench](bench/README.md) | Seeded deterministic benchmarks | Separate from production crates |
| [fuzz](fuzz/README.md) | Standalone libFuzzer targets for parser and decoder surfaces | Outside the root workspace; excluded from `Cargo.lock` and `deny.toml` |

## 5. How the pieces work together

### Process roles

Every deployment runs the single binary `normad` in one or more roles. Killing
any process loses zero committed data:

- **Query** (any count): stateless readers with a disposable local cache.
- **Builder** (any count): turns staged batches into immutable delta segments.
- **Committer** (one active, fenced by epoch): validates writes and advances
  the manifest log.
- **Maintainer** (one active, fenced): flushes WAL entries into segments,
  compacts levels, runs two-phase GC, and applies physical erasures.

### Request routing

A load balancer in front of several query processes should hash
consistently on the `{db}` path segment of `/v1/db/{db}/...`, so each
database keeps hitting the process whose cache, adopted commits and head
are already warm. The affinity is soft: any process serves any database
from object storage, so a rebalanced or failed-over database only costs a
cold start. Routing on scope buys little: scope travels in the JSON
body, and segments are not partitioned by scope, so every scope of a
database reads the same files.

### Write paths

Both paths end in a new immutable manifest and produce identical query answers:

1. **Bulk path** (batches, bulk sync): client stages records → `normadb-write`
   builds a delta segment (Parquet + sidecars) and validates it against head +
   Domain Pack, applies triggers/patches, and commits the next manifest.
2. **Interactive path** (mutations, state updates, retractions, reviews,
   erasures): `normadb-write` group-commits queued requests into one WAL entry
   plus its delta patch and advances the manifest; `normadb-maint` later
   flushes WAL entries into a segment in the background.
3. **Editorial drafts:** mutable work-in-progress stored outside the manifest
   log until submitted through a normal commit.

### Read path

Every read pins one immutable manifest and a **read context**
`(tx, as_of, assertion_cutoff, acl_labels, lifecycle_filter)`. Queries run five
stages under that same context:

1. **Eligibility** — gate candidates by time, lifecycle, tier, and ACLs.
2. **Hybrid retrieval** — fuse lexical (BM25), vector, and graph candidates
   deterministically. A `query.phrase` restricts lexical candidates to
   passages holding the phrase consecutively in a field with stored token
   positions (`positions = true`, lexical sidecar kind version 3).
3. **Authority reranking** — apply domain pack tiers, flags, and treatment.
4. **Mandatory closure** — attach required context (definitions, exceptions,
   warnings, overrulings) within bounded hops.
5. **Evidence packing** — emit a deterministic `EvidencePack` with exact text
   spans, provenance, warnings, and a replayable audit record.

## 6. Further reading

- [docs/semantics.md](docs/semantics.md): Core data concepts, tritemporal
  model, and system guarantees (`G-REPLAY` through `G-LINEAR`).
- [docs/laws.md](docs/laws.md): Whole-system engineering laws and the gate
  matrix that enforces them.
- [CODE_RULES.md](CODE_RULES.md): Implementation design laws.
- [AGENTS.md](AGENTS.md): Binding contributor and agent rules.
