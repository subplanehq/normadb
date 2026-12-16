# 00. Overview

## 1. Conventions

MUST, MUST NOT, SHOULD and MAY are used as in RFC 2119. Everything in
`spec/` is normative unless marked "informative" or "design target".

## 2. Goals

1. **Deterministic grounding.** Authority, time, permissions, lifecycle and
   mandatory context are enforced by the database, not by a prompt or an
   agent loop.
2. **Tritemporal integrity.** Valid time (when a fact held in the world),
   assertion time (when an outside authority published, issued or filed it)
   and transaction time (when the database recorded it) are separate axes.
   A historical query never sees a later amendment, retraction or
   overruling, whether "later" is measured by assertion or by commit.
3. **Bounded reads on supernodes.** The controlling treatment of a node with
   100,000 incoming edges is found by reading a prefix of its adjacency.
4. **Open canonical data.** All primary records, text, edges and embeddings
   are stored in an open columnar format that external engines read directly.
5. **Co-versioned indexes.** Canonical files, graph, vectors, postings and
   bitmaps are named by one immutable commit and cannot drift.
6. **Object-store economics.** Cold data lives on commodity object storage.
   Query nodes are stateless with a disposable local cache.
7. **One kernel, many domains.** A domain is added by writing a Domain Pack.

## 3. Non-goals

- **No branches or merges.** History is one linear log.
- **No general reasoning.** No OWL, no open-world inference. Closure is a
  bounded traversal of declared edge kinds.
- **No row-level OLTP.** No row locks and no multi-statement transactions.
  A single request (a batch, a mutation, a state change, a review, an
  erasure or a sync) commits atomically, alone or as one operation of a
  group commit ([03](03-commits.md) §7.3); optimistic preconditions
  (`expect_tx`, `expect_state_hash`) replace locks.
- **No embedded models or plugins.** The server runs no model, parser,
  script or WebAssembly module.
- **No cross-database queries.** A query reads one database.

## 4. Architecture

Planes 1 to 3 are domain-agnostic, plane 4 supplies domain rules as data,
plane 5 executes queries.

| Plane | Responsibility | Specified in |
|---|---|---|
| 1. Storage and control | Object layout, segments, manifest, commit, compaction, GC, cache | [02](02-storage.md), [03](03-commits.md), [07](07-maintenance.md) |
| 2. Identity, time, provenance | IDs, versions, state history, spans, mentions, equivalence | [01](01-data-model.md) |
| 3. Indexes | Eligibility bitmaps, temporal index, graph, vectors, postings | [04](04-indexes.md) |
| 4. Domain Pack | Schema, invariants, triggers, analyzers, closure, ranking | [05](05-domain-packs.md) |
| 5. Query | Gate, retrieve, rerank, close, pack | [06](06-query.md) |

### 4.1 Processes

Every process is the binary `normad` in one or more roles. Losing any
process loses no durable state.

| Role | Count per database | State |
|---|---|---|
| `query` | Any number | Local cache only |
| `builder` | Any number | None |
| `committer` | Exactly one active, fenced by epoch | None beyond the object store |
| `maintainer` (compaction, WAL flush and GC) | One active, same fencing as the committer | None |

### 4.2 Write path

There are two write paths. Both end in one manifest per commit and give
the same answers ([09](09-determinism.md) §9).

**Bulk path** (staged batches, bulk sync):

1. A client stages a batch of new and changed records.
2. A builder turns it into a delta segment: canonical files plus sidecars.
3. The committer validates the segment against the head commit and the
   Domain Pack, materialises state patches, runs commit triggers and creates
   the next manifest.
4. The batch is visible to every reader that loads that manifest.

**Interactive path** (mutations, state changes, retractions, reviews,
erasures, interactive sync; [08](08-api.md) §6.5, §6.7):

1. A client sends one request, synchronously, optionally with an
   `Idempotency-Key` and optimistic preconditions.
2. The group committer plans it with every other request queued at that
   moment, each validated and triggered on its own, and writes the accepted
   rows as one write-ahead log entry plus its delta patch
   ([03](03-commits.md) §7.3), then the next manifest: two object-store
   round trips.
3. The response returns the commit; the write is visible to every reader
   that loads that manifest.
4. In the background the maintainer flushes the oldest log entries into a
   level-0 segment ([07](07-maintenance.md) §3.3).

Editorial work in progress lives in mutable drafts outside the manifest
log until it is submitted ([08](08-api.md) §6.6); a draft never creates a
commit.

### 4.3 Read path

A query pins a **read context**
`(tx, as_of, assertion_cutoff, acl_labels, lifecycle_filter)`, where
`assertion_cutoff` is a day or unbounded (the default). It runs five stages,
each applying the same read context: eligibility, hybrid retrieval,
authority reranking, mandatory closure, evidence packing. The result is an
`EvidencePack`.

## 5. Guarantees

**G-REPLAY. Audit replay.** For a commit whose files are retained or pinned,
re-running a request with the same read context returns a byte-identical
`EvidencePack`, on any conforming implementation and any hardware. For an
older commit within state-history retention, replay is *reconstructed*:
eligibility is exact, scores may differ, and the response is labelled.

**G-TIME. No temporal leakage.** A row is returned or traversed only if it
covers `as_of`, was asserted at or before `assertion_cutoff`, is not
superseded on `as_of` by a version asserted at or before the cutoff, and was
recorded at or before `tx` ([01](01-data-model.md) §5.4). A timeline scan
replaces `as_of` with a window, under the same cutoff and `tx`
([06](06-query.md) §10.1). Not promised:
corpus statistics (BM25 `df`, document counts, IVF centroids) are those of
the commit and include rows outside the cutoff, as they include rows outside
`as_of`. Scores can differ from a database that never held the later rows;
the set of eligible rows cannot.

**G-ACL. No permission leakage.** A row is returned or traversed only if the
caller's labels satisfy its ACL set: for candidates, every closure hop,
every excerpt and every scan row. By default the response does not reveal that hidden rows
exist.

**G-DRIFT. No cross-index drift.** A reader loads one manifest. Every file it
reads is named by that manifest and verified against the recorded hash.

**G-REBUILD. Deterministic rebuild.** Any sidecar can be deleted and rebuilt
from the canonical files and the pack named by the manifest, with the same
bytes and hash.

**G-IMMUTABLE. Verbatim content.** The text and vectors of a version never
change after commit. Only state changes.

**G-OPEN. Open canonical data.** Every fact can be read from the canonical
files with a general-purpose engine. No fact exists only in a sidecar.

**G-LINEAR. Tamper-evident history.** Each manifest carries the hash of its
predecessor.

## 6. Limits (v0.1)

| Quantity | Limit |
|---|---|
| Nodes per database | 2^32 − 1 |
| Version rows per database (design envelope) | 100 million |
| Passages per database (design envelope) | 300 million |
| Edges per database (design envelope) | 1 billion |
| Rows per table per segment | 2^32 − 1 |
| Vector dimensions | 8 to 8192 |
| Vector spaces per database | 8 |
| ACL labels per caller (`public` included) | 4096 |
| ACL labels per ACL set (`allow` and `deny` together) | 4096 |
| Node kinds, edge kinds | 65,535 each |
| Closure depth | 2 hops |
| Resolution-set members per version key | 4,096 |
| Live segments (soft) | 256 |
| Write-ahead log entries per manifest (default `wal.hard_max_entries`) | 64 |
| Write-ahead log bytes per manifest (default `wal.hard_max_bytes`) | 64 MiB |
| Interactive request body | 4 MiB |
| Rows per interactive request (larger writes use `/batches`) | 1,000 |
| Operations per group commit | 128, and at most 4 MiB |

## 7. Design targets (informative)

On the reference hardware and data set of [10](10-roadmap.md).

| Operation | Warm cache | Cold (object store) |
|---|---|---|
| Hybrid query with closure, p50 | 50 ms | 600 ms |
| Hybrid query with closure, p95 | 150 ms | 1500 ms |
| Lookup by URI as of a date, p95 | 10 ms | 300 ms |
| Negative treatment of a 100,000-edge node, p95 | 5 ms | 150 ms |
| Commit of a 1,000-row state change | 2 s | n/a |
| Bulk build | 1 million passages per minute per builder | n/a |

Interactive writes (one item, through the group committer, measured by
goal G10 of [10](10-roadmap.md) §4.1, a goal rather than a release gate):

| Operation | Local NVMe (`file://`) | In-region `s3://` |
|---|---|---|
| Single-item mutation, state change, review or retraction, p50 | 10 ms | 150 ms |
| Same, p95 | 30 ms | 250 ms |
| Visibility to `query` and `lookup` after the response | immediate | immediate |

## 8. Terminology

| Term | Meaning |
|---|---|
| **Database** | One prefix in an object store with its own manifest log and ID spaces |
| **Node** | An identified entity: a statute section, a judgment, a drug, a policy clause, a claim |
| **Version** | One immutable content state of a node, with text |
| **State** | The mutable facts about a version or edge: validity, assertion day, lifecycle, tier, flags, ACL |
| **Passage** | A contiguous span of a version's text that is embedded and indexed |
| **Edge** | A typed, directed relation between two nodes, with evidence |
| **Mention** | An immutable reference in text to an entity not yet resolved |
| **Equivalence** | The versioned mapping from mentions to nodes, and from merged nodes to survivors |
| **Span** | `(version_id, byte_start, byte_len)`: an exact excerpt of immutable text |
| **Valid time** | The interval during which a fact held in the world |
| **Assertion time** | The day an outside authority published, issued or filed a version or edge; may be unknown |
| **Supersession** | A later-asserted version takes precedence over an earlier one of the same version key where their valid intervals overlap |
| **Void version** | A version asserting that its version key has no content over its valid interval |
| **Transaction time** | The commit at which the database recorded a fact |
| **Commit, `tx`** | One manifest; a 64-bit sequence number |
| **Segment** | An immutable set of canonical files and sidecars written by one build |
| **State patch** | A small file that overrides the state of rows in one segment |
| **Write-ahead log entry** | The rows of one group commit, in one canonical file under `wal/`, named by the manifest until a flush folds it into a segment |
| **Delta patch** | The state overrides and edge tombstones of one write-ahead log entry, keyed by permanent IDs |
| **Draft** | Mutable editorial work in progress, stored outside the manifest log until submitted |
| **Canonical file** | A file in an open format holding source-of-truth rows |
| **Sidecar** | A derived index file, rebuildable from canonical files |
| **Domain Pack** | The declarative schema and rules for a domain |
| **Read context** | `(tx, as_of, assertion_cutoff, acl_labels, lifecycle_filter)` |
| **EvidencePack** | The structured result of a query |
| **Pin** | A request to retain every file of one commit |
