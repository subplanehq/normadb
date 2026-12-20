# NormaDB Semantics & Guarantees

The conceptual model and system guarantees that NormaDB upholds regardless of
internal implementation. Exact schemas and validation rules live in the crates
(`normadb-types`, `normadb-pack`, `normadb-write`, `normadb-query`) and
`conformance/`.

## 1. Core concepts

| Concept | Meaning |
|---|---|
| **Database** | One object-store prefix with its own linear manifest log, Domain Pack, and ID spaces |
| **Node** | An identified entity (statute section, judgment, drug label, policy clause, claim) addressed by URI |
| **Version** | One immutable content snapshot of a node (verbatim text never changes after commit) |
| **State** | Mutable metadata over a version or edge: validity interval, assertion day, lifecycle, tier, flags, ACL |
| **Passage & Span** | A contiguous UTF-8 byte range of a version's immutable text used for indexing and exact citation |
| **Edge** | A typed, directed, evidence-backed relation between two nodes (e.g. amends, overrules, defines, warns) |
| **Mention & Equivalence** | Unresolved text references (`mentions`) and versioned mappings resolving them or redirecting merged nodes |
| **Domain Pack** | Declarative TOML defining a domain's node/edge kinds, invariants, triggers, analyzers, closure rules, and ranking |
| **Read context** | `(tx, as_of, assertion_cutoff, acl_labels, lifecycle_filter)` pinned uniformly across every read stage |
| **EvidencePack** | Structured query response carrying ranked items, mandatory context, excerpts, warnings, and a replayable audit record |

## 2. Tritemporal model

NormaDB keeps three orthogonal time axes so historical questions never leak
later knowledge:

- **Valid time (`as_of`):** When a fact held in the world (an interval on a
  version or edge).
- **Assertion time (`assertion_cutoff`):** The day an external authority
  published, issued, or filed the version or edge (may be unknown).
- **Transaction time (`tx`):** The monotonic commit number when NormaDB
  recorded the fact.

A row is visible under `(tx, as_of, assertion_cutoff)` only if it was recorded
at or before `tx`, covers `as_of`, was asserted at or before
`assertion_cutoff`, and is not **superseded** on `as_of` by a later-asserted
version (including a **void version**, which asserts that a node has no content
over an interval).

## 3. Authority, lifecycle, permissions & closure

- **Lifecycle & review:** Versions and edges move through declared lifecycle
  states and authority tiers (e.g. machine-extracted vs human-reviewed) with
  immutable review records. Review rules match the entity, kinds and tier,
  and for versions an optional `variants` list: a variant-scoped rule
  overrides unscoped rules for that variant, while overlapping variant-scoped
  rules for the same subject are rejected at pack validation. Under K7 a new
  item starts `proposed` or, when its review rules are satisfied by the same
  batch, `verified`; `rejected` and `retracted` are otherwise refused, and
  `rejected` is terminal. An explicit `"import": true` on `POST /batches`
  (requiring the `admin` permission) is the only opt-in that lets a migration
  batch create historical `rejected` versions, edges and mention resolutions
  in one commit; `/mutate` has no import mode. Imported rows keep the normal
  provenance and audit trail: `created_by` and `created_tx` record the
  committing principal and `tx`, their state rows carry that `tx` and the
  batch ID, and any `reviews` rows in the batch are recorded at the same
  `tx`.
- **ACLs:** Every read, closure hop, excerpt, and scan filters by the caller's
  labels against each row's ACL set. By default, responses do not leak whether
  hidden rows exist. An edge is listed only when the caller can read both its
  ends: an edge scan drops an edge whose endpoint node has versions but none
  the caller may read, or whose target mention sits in such a version, and it
  omits evidence and target spans on unreadable versions. Drafts take
  server-assigned IDs, so creating one never reveals whether a draft the
  caller cannot see exists.
- **Mandatory closure:** Domain Packs declare edges that must accompany an
  item (definitions, exceptions, boxed warnings, negative treatment such as
  overruling). The kernel attaches them automatically within bounded hops.
- **Erasure:** Logical erasure hides content immediately at commit; background
  compaction and GC physically scrub erased payloads without breaking the
  hash-chained commit log.

## 4. System guarantees

| Guarantee | Promise |
|---|---|
| **G-REPLAY** | Re-running a request against a retained or pinned commit with the same read context returns a byte-identical `EvidencePack` across hardware and SIMD targets. Older commits within state-history retention return a clearly labelled *reconstructed* replay with exact eligibility. |
| **G-TIME** | Zero temporal leakage across valid, assertion, and transaction time (corpus-wide stats like BM25 `df` reflect the commit, never changing eligibility). |
| **G-ACL** | Zero permission leakage across retrieval, closure hops, excerpts, and scans. |
| **G-DRIFT** | Zero cross-index drift: every reader loads one manifest, and every canonical and sidecar file it reads is named and hash-verified by that manifest. |
| **G-REBUILD** | Any `.nrmx` sidecar can be deleted and rebuilt byte-for-byte from canonical Parquet files and the manifest's Domain Pack. |
| **G-IMMUTABLE** | Committed text and vectors never change; only state evolves through append-only history. |
| **G-OPEN** | Every canonical fact is readable directly from open Parquet files by external engines; no fact exists only inside a sidecar. |
| **G-LINEAR** | Each manifest carries the hash of its predecessor, forming a single tamper-evident linear history. |

`not_found` (404) only ever means that something the request names does not
exist: a database, commit, batch, draft, pin or item. A stored object that
the database's own metadata references but the object store does not return
is `unavailable` (503, retryable) with rule `missing_object`, never
`not_found`.

## 5. Compatibility & versioning

On-disk formats, canonical schemas, sidecars, and HTTP `/v1` are pre-v1 and
evolve alongside the code. Any intentional format or determinism change bumps
the relevant version field in code and explicitly updates
`conformance/vectors/golden_*.json` with justification; any unexpected golden
hash change is treated as a determinism bug.

Derived sidecars at a known older `kind_version` (for example lexical
sidecars at kind version 1 after the kind version 2 analyzer change) are
**stale**, not corrupt. Reads that need a stale sidecar answer
`unavailable` with rule `stale_sidecar` and queue the database for
background maintenance; unknown or future kind versions and damaged
containers remain `corrupt`. Background maintenance rebuilds every live
segment's sidecars at the next layout epoch from canonical rows in one
fenced commit (recomputing lexical statistics and state patches), and
`normad verify` reports stale sidecars as `stale` issues needing a rebuild
without repairing them.
