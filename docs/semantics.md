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
  `tx`. A review that repeats one its principal already recorded on the same
  target, with the same verdict and tier, since the target's last state
  change (or earlier in the same commit) is refused with `conflict` (rule
  `duplicate_review`) unless its commit also changes the target's state:
  the review rules would not count it again, so the commit would do nothing.
- **Withdrawal, rejection and retraction:** A `proposed` version or edge
  cannot be retracted (K7), so `rejected` covers two acts, told apart by
  who sets it. The principal that created the item (`created_by`, or
  `source.producer` for an item written before format 3, the author review
  rules use too) *withdraws* it with plain `write`. Anyone else *rejects*
  it, which is a review decision and needs the `review` permission.
  Retracting a `verified` item follows the same rule: its creator retracts
  it with `write`, anyone else needs `review`. A mention resolution set to
  `rejected` or `retracted` follows it too, with the mention's creator as
  the creator. This is one rule of the batch planner, so it holds on every
  write path that can set a lifecycle: state patches, `/retract`,
  `/mutate`, `/reviews` with `apply`, drafts, batches, resolutions and both
  syncs (including a `scoped_reconcile` whose `missing_policy` rejects
  proposed or retracts verified items). A writer without `review` who
  rejects or retracts another principal's item is refused with `forbidden`
  (rule `reject_needs_review`, `param` the lifecycle field, such as
  `set.lifecycle`, `state_changes[0].set.lifecycle`,
  `resolutions[0].lifecycle` or `missing_policy`) and nothing is written.
  Any `review` holder may reject or retract: a reject review already blocks
  verification whatever the reviewer's class, so a pack's
  `allowed_classes` govern only which approvals count. A rejection or a
  retraction of another principal's item records a `reject` review by the
  refusing principal at the commit's `tx`; there is no separate retract
  verdict, since the state row's lifecycle (`rejected` or `retracted`)
  already tells the two acts apart. When the request carries its own
  `reject` review of the item (as `/reviews` does) that review is the
  record, otherwise the planner adds one without tier or note. A
  withdrawal, or a creator's retraction of their own item, records no
  review. A reader therefore sees a withdrawal as a `rejected` (or
  `retracted`) state row with no `reject` review at its `tx` (the item's
  `created_by` names who withdrew it), and a rejection or retraction by a
  reviewer as such a state row with a `reject` review at the same `tx`
  naming the reviewer (`include_reviews` on version reads, or the
  canonical `reviews` table for edges and mentions). Setting `rejected`
  again on an item that is already rejected is neither, and needs no
  `review`. Verifying an item, changing its tier and recording any review
  need `review` on every path as well, batches included.
  `/reviews` with `apply` decides every target (version, edge or mention) on
  the state its commit lands on: `verified` when its review rules are then
  satisfied, else `rejected` when the request rejects it. A mention keeps the
  node it resolves to.
- **ACLs:** Every read, closure hop, excerpt, and scan filters by the caller's
  labels against each row's ACL set. By default, responses do not leak whether
  hidden rows exist. An edge is listed only when the caller can read both its
  ends: an edge scan drops an edge whose endpoint node has versions but none
  the caller may read, or whose target mention sits in such a version, and it
  omits evidence and target spans on unreadable versions. A mention is
  listed only when the caller can read the version holding it and, by the
  same rule, the node it resolves to. `/changes` applies the same rules, at
  the head, to every row about a node, an edge or a mention. Endpoint
  filters (`src_uri`/`src_uris`/`src_uri_prefix`, `dst_uri`/`dst_uris`/
  `dst_uri_prefix`) and opt-in fields (`include_*` projections on versions
  and edges, traverse `include_source`, `/changes` `include_created_by`)
  only narrow or annotate rows the caller may already read; they never
  reveal a hidden row or whether one exists. `explain` counts
  only what the read context sees; its storage-layout counts
  (`segments_total`, `segments_pruned`, `lists_probed`) depend on hidden
  rows too, so they are reported only to callers with the `audit` or
  `admin` permission. Drafts take
  server-assigned IDs, so creating one never reveals whether a draft the
  caller cannot see exists.
- **Phrase search:** `query.phrase` (exclusive with `query.text`) matches a
  passage only when the phrase's analysed tokens occur consecutively, in
  order, within one lexical field whose pack marks `positions = true`. A
  token's position is its index among the field's kept tokens of the
  passage, so positions are a pure function of canonical text and the pack
  (G-REBUILD). Matching passages are scored by the same BM25 over the
  phrase's distinct terms, with no proximity boost, and ranked with the
  usual total order and tie-breaking. A phrase on a pack with no positions
  field answers `invalid_request` with rule `phrase_positions` and param
  `query.phrase`; it never falls back to term matching. Turning `positions`
  on or off is a layout change of that field: applying the pack rebuilds
  its lexical sidecars at the next layout epoch, at kind version 3 with
  positions or kind version 2 without.
- **Graph reads:** `traverse` walks the graph as the read context sees
  it, by the rule mandatory closure uses: its start node and every far
  node must be *visible*, a container or entity node or one with a version
  eligible under the whole read context (valid time, assertion cutoff,
  lifecycle filter, minimum tier and labels). A traverse from a node
  without a visible version answers `node: null` with no entries, and an
  edge whose far node is not visible is not listed even when the edge
  passes every filter itself. The lifecycle filter states which versions
  exist for the reader, so a node whose versions it all excludes is
  absent, just as one not in force on `as_of` is; this keeps traverse a
  preview of what closure can reach. An edge scan lists edges as rows
  instead: time, lifecycle, tier and flag filters apply to the edge, and
  its endpoints are checked only for labels, as above. An edge scan by
  `src_uri` can therefore list the edges of a node that traverse answers
  `null` for. Both list only edges whose ends the caller's labels allow.
  Each end of an edge scan takes one of three endpoint forms: an exact
  URI, a list of at most 100 URIs (any of which matches), or a URI
  prefix, which matches every node one of whose URIs (canonical or alias;
  an erased node's tombstone URI) starts with it, byte for byte. Every
  form follows redirects: it names the survivors of the nodes it matches
  and every node redirected to them. A prefix whose range fills at most
  two URI index pages (summed over the segments, about 4,096 URIs) is
  read from the sorted URI index of each segment, only the pages holding
  the range, and the edges then from the matched nodes' adjacency lists,
  so its cost grows with the nodes under the prefix and their edges, not
  with the database. A broader prefix is never expanded: the scan walks
  the edges in ID order and tests each edge end against the prefix
  (through its redirect class's URIs and aliases), so a page examines at
  most 4,096 edges. A page that reaches that bound before it fills ends
  early, possibly empty, with a cursor at the last edge examined; the
  answer is the same as an expanded prefix's, in the same order, and
  `count` still examines every edge.
  A traverse cursor records only how many entries the caller was already
  shown, so hidden entries never move a page boundary or show in the
  cursor. It is bound to the traversal and to the read context (commit,
  `as_of`, assertion cutoff, lifecycle filter, minimum tier, labels and
  overlay): a next page that omits `tx` or `as_of` reads the cursor's, and
  a cursor sent with another context is refused as `invalid_request`.
- **Read metadata:** Reads with the `read` permission can ask, per request,
  for who wrote a row, when and in which batch; no field appears unless
  asked, so default responses and their hashes never change. Versions
  (`query`, `lookup`, version `scan`), edge scans and traverse entries take
  `include_reviews`, `include_created_by`, `include_created_tx`,
  `include_committed_at` and `include_batch_id`. `committed_at` is the
  creating commit's manifest time in microseconds, and each review row
  then carries its own commit's `committed_at` too; `batch_id` is the batch
  that created the row. A row an overlay adds carries the overlay's batch
  and no `committed_at`, because it is not committed. Edge scan rows always
  carry `attrs` and `created_tx`, so `include_attrs: true` and
  `include_created_tx` are accepted there and change nothing, while an
  `include_attrs` key list narrows the edge's `attrs` to those keys;
  traverse adds `attrs` only when asked. `include_facets` applies to versions only, and a
  mention scan takes no projection. `/changes?include_created_by=true`
  adds `created_by` to each row: the item's author on an `add` of a
  version, edge or mention, and the reviewer on a `review` row (of a
  version, edge or mention) when exactly one principal reviewed that target
  in that commit. Every other row (state, correction, node, resolution,
  redirect, erasure, withdrawal) records no principal of its own, so it
  names the principal of its batch: a batch is one principal's write, and
  any row of the same batch the caller may read that names a principal (an
  `add` whose item records `created_by`, or such a `review`) names it for
  the whole batch. A row whose batch no readable row names (for example a
  batch of state patches alone, or of items written before format 3 that
  record only a producer) carries `null`. A write's batch ID is a pure
  function of its idempotency key, so a client that resends with stable
  keys can find what a key wrote. An interactive write (`mutate`, `review`
  and the other single-call writes) sent with key `k` by principal `p`
  commits under `k` itself when `k` is a canonical uppercase ULID, else
  under the ULID of the first 16 bytes of
  `SHA-256("normadb:idempotency:v1\n" + p + "\n" + k)`. A `sync` keyed `k`
  commits under `k` when it is a canonical ULID, else under the ULID of the
  first 16 bytes of `SHA-256("normadb-sync\0" + k)`, whoever sends it.
  Every SDK exports both as `idempotency_batch_id` and `sync_batch_id`,
  checked against `conformance/http-contract/batch-ids.json`.
- **Mandatory closure:** Domain Packs declare edges that must accompany an
  item (definitions, exceptions, boxed warnings, negative treatment such as
  overruling). The kernel attaches them automatically within bounded hops.
- **Erasure:** Logical erasure hides content immediately at commit, at every
  read context: a read at an older `tx` no longer sees the content of an
  item erased, or created by a batch withdrawn with `purge`, by any commit
  up to the head, and `/changes` answers `uri: null` in every row that named
  an erased node. Every way to erase cascades alike: a version takes the
  mentions inside it with it, and a node its versions, its incident edges
  and the mentions resolved to it. Reads at a commit before the erasure
  still list an erased version or edge, without its content. They do not
  list an erased mention, which is only content, nor an edge that targets
  it: nothing is left to tell whether the caller could read the version it
  was in. An older commit whose files still hold removed content is
  therefore no longer replayed exactly from the removing commit on: reads
  at it are served *reconstructed* from the head, and `check_exact_replay`
  reports it `replay_unavailable` with reason `erased`.
  Compaction, then GC, physically scrub erased payloads without breaking the
  hash-chained commit log. Neither is on by default: `normad` runs them in
  the background only at the intervals its
  [`[maintenance]`](../crates/normad/README.md#maintenance) settings give;
  until they run, erased payloads stay in the store.
- **Bucket policy for physical erasure:** GC erases by deleting objects, so
  erasure is physical only when the object store forgets what it deletes.
  An S3 bucket must have versioning off (never enabled), or a lifecycle
  rule that expires noncurrent versions, and removes the delete markers
  left behind, within `grace_secs`; otherwise every erased or collected
  file stays readable as a noncurrent version. `normad verify` (the
  `files` check) warns with rule `bucket_versioning`, without failing,
  when the store reports a version ID other than `null` for the head
  manifest or, failing that, for the head's pack file (usually the oldest
  live object). Verify infers versioning from object metadata only: the
  S3 client has no call for a bucket's versioning state or lifecycle
  rules. So the warning also appears when a compliant lifecycle rule
  exists (it is then safe to ignore); versioning turned on after both
  objects were written shows from the next commit; and a bucket whose
  versioning is suspended (objects written since report the version
  `null`) is detected only while the pack file or head manifest dates
  from when versioning was on, although the versions it kept remain
  either way.

## 4. System guarantees

| Guarantee | Promise |
|---|---|
| **G-REPLAY** | Re-running a request against a retained or pinned commit with the same read context returns a byte-identical `EvidencePack` across hardware and SIMD targets. Older commits within state-history retention return a clearly labelled *reconstructed* replay with exact eligibility. A commit reached by a later erasure or purge (an item it holds is erased, or created by a batch withdrawn with `purge`) replays as *reconstructed* from that commit on, with the removed content hidden, and its exact replay reports `replay_unavailable` with reason `erased`. |
| **G-TIME** | Zero temporal leakage across valid, assertion, and transaction time (corpus-wide stats like BM25 `df` reflect the commit, never changing eligibility). |
| **G-ACL** | Zero permission leakage across retrieval, closure hops, excerpts, and scans. |
| **G-DRIFT** | Zero cross-index drift: every reader loads one manifest, and every canonical and sidecar file it reads is named and hash-verified by that manifest, whole or block by block against the segment's digests sidecar, which the manifest names by hash. |
| **G-REBUILD** | Any `.nrmx` sidecar can be deleted and rebuilt byte-for-byte from canonical Parquet files and the manifest's Domain Pack; a segment's block digests sidecar is a pure function of its file bytes. |
| **G-IMMUTABLE** | Committed text and vectors never change; only state evolves through append-only history. |
| **G-OPEN** | Every canonical fact is readable directly from open Parquet files by external engines; no fact exists only inside a sidecar. |
| **G-LINEAR** | Each manifest carries the hash of its predecessor, forming a single tamper-evident linear history. |

`not_found` (404) only ever means that something the request names does not
exist: a database, commit, batch, draft, pin or item. A stored object that
the database's own metadata references but the object store does not return
is `unavailable` (503, retryable) with rule `missing_object`, never
`not_found`.

### Read projections and byte budgets

`include_attrs` on a query, lookup, scan or traverse is `false`
(the default: no `attrs`), `true` (every attribute) or a list of at most
100 keys (only those keys the row sets; order and repeats do not matter,
and an empty list returns `attrs: {}`). A request without it, or with
`false`, is byte-identical to one that never knew the option, down to
`request_sha256`.

A query's `budget.max_bytes` bounds the UTF-8 bytes of returned text
(passages, treatment excerpts and attached excerpts) and, when the request
asks for attributes, the returned attributes: every returned item (ranked
or attached) adds the length of the RFC 8785 (JCS) encoding of the `attrs`
object it returns, so `{"k":"v"}` counts 9 bytes and an empty selection 2.
`budget.used_bytes` reports that sum. An item is packed only when its text
and attributes fit, except the first ranked item, which is always
returned: its attributes are never cut, the remaining texts of its group
are cut in their usual order to what they leave, and when its attributes
alone exceed the budget `used_bytes` exceeds `max_bytes`. A required
context item whose attributes do not fit the first item's remainder is
omitted for `budget`. Requests without `include_attrs` pack exactly as
before. A scan's `budget.max_bytes` already counts the JCS bytes of whole
rows, attributes included, and a traverse takes the same `budget.max_bytes`
(default 4 MiB) and counts its entries the same way: a page ends before
the first entry that would push the JCS bytes of its entries past the
budget, with a `next_cursor` that resumes at that entry, and always holds
at least one entry.

### Errors and retries

Every error response of HTTP `/v1` has the body
`{"error": {"code", "rule"?, "param"?, "message", "hint"?, "details"}}`
([`schemas/error.schema.json`](../schemas/error.schema.json)). `code` fixes
the status. `details` lists every violation found. `rule` is the first
violated rule (the rule of the first detail that names one, such as `K13`,
`expected_head_tx` or `wal_backpressure`). `param` is the request field at
fault, as a path into the request body (`state_changes[0].correction`,
`versions[1].state`, `expected_head_tx`). `hint` is a short imperative fix.
The server leaves out `rule`, `param` and `hint` when it does not know them.
A violation by an item that is new in the rejected request names the
request's `ref` (a node's `uri`) in its target, next to the ID that was
never committed.

Every `unavailable` (503) response that clears with time, and every 429,
502 or 504 the server produces, carries `Retry-After` in whole seconds: 2
for `wal_backpressure` (the flush the refusal started frees the log), 1 for
the rest (a request timeout, a store or committer error, a committer
starting or restarting, `missing_object` while a reader catches up with
garbage collection, `stale_sidecar` while maintenance rebuilds an index).
A 503 that cannot clear by itself carries no `Retry-After`: `no_commit`
(the database's manifest log holds no commit; only creating the database
or repairing its storage fixes it), `query_role` (the process does not
serve reads; another node must) and `stale_lease` (the node's maintenance
lease went unrenewed, so it stops serving commits older than the head it
last verified; read at the head or from another node). An `unavailable`
refusal that is a missing capability or a defect of the server is not a
503 at all and carries no `Retry-After`: 501 with rule `unsupported_store`
(the object store lacks create-if-absent, or the client lacks the
multipart API to abort an upload; only another store configuration fixes
it) and 500 with rule `blocking_runtime` (object-store I/O was blocked on
from a runtime that cannot block). Clients retry a 503 only when it carries
`Retry-After`, with backoff, and never retry other 4xx, 500 or 501
responses.

- **Pre-work refusal.** `wal_backpressure` is the only 503 that guarantees
  nothing was written. The committer refuses it at the start of a commit
  attempt, before it plans, uploads or creates a manifest; an earlier
  attempt of the same commit can only have lost its manifest create, which
  commits nothing. A write without an `Idempotency-Key` can be retried on
  it.
- **Unknown outcome.** Any other 503 (a request timeout, a store error,
  `missing_object`) may arrive after the write committed. Clients retry it
  only for reads and for writes that carry an `Idempotency-Key`.
- **Lost races.** A write that lost every attempt to other writers fails
  with `conflict` and rule `stale_base`. Nothing was written and nothing is
  wrong with the request, so sending it again is safe, with or without an
  `Idempotency-Key`. Clients do not do so by themselves: it is a 409.
- **Batch commits.** `POST /batches/{id}/commit` answers before the commit
  runs, so its result is the batch's status. `rejected` is final: the
  rows broke a rule or conflict with the head. A failure that is not the
  batch's own leaves the batch `open` with `error` set: `unavailable`, a
  lost committer role (`not_committer`: the next commit takes the role
  over), or a head that moved during every attempt (`conflict` with rule
  `stale_base`, `touch_set` or `pack_changed`). Its outcome is unknown,
  like any other 503. Committing the batch again is safe: a batch ID
  commits once, so if the failed commit landed, its `tx` and assigned IDs
  are returned. Such a batch takes no more rows (`conflict`), because a
  commit that landed does not hold them; it can still be built or
  discarded, and discarding it does not undo a commit that landed.
- **Head pins.** `expected_head_tx: N` holds while every commit after `N`
  is data-neutral: an `epoch` commit a committer adds when it takes over, a
  `reserve` commit that raises the ID marks, or a `compaction` (WAL flushes
  included). None of them changes a row or a rule, so a client can pin the
  tx `GET /head` returned, even when its write starts the committer or is
  resent after a `wal_backpressure` refusal. Any other commit after `N`
  fails the pin with a `conflict` (rule `expected_head_tx`).

### Head discovery and read freshness

- **Pinned reads.** A read whose `tx` is at or below the newest head the
  serving process knows does no head discovery: committed manifests never
  change, and the response names its `tx`.
- **Latest reads.** A read without `tx` serves a head at least as new as
  every commit that completed before the request arrived. The process
  lists `manifests/` from the head it knows, once for every read waiting
  meanwhile, and reads only manifests it has not seen. A commit made by
  the process itself counts as seen when its create was sent.
- **`max_staleness`.** `read_max_staleness_ms` in the `normad`
  configuration (`QueryEngine::with_max_staleness`) lets a latest read
  serve the newest head the process confirmed, by a listing or by
  committing it, up to that long before the request, without listing.
  The default, 0, keeps the rule above. With it, a read may miss commits
  that other processes made within the window; it never misses this
  process's own commits, and the response names the `tx` it served.
- **Adoption.** A process adopts each commit at most once at a time:
  every read and background adoption that needs it while it loads awaits
  the same work. Background adoption changes when a commit is loaded,
  never which head or `tx` a read serves.

### Deleting a database and the write fence

`DELETE /v1/databases/{db}` with `delete_data` promises that once it
returns `200`, no write by any `normad` node that shares the store lands in
the database's prefix: not another node's committer, lease renewal or GC
plan, not the committer of a handle this node evicted, and not a request or
maintenance run that still holds the handle.

- **Write permit.** A node writes to a database location only while it
  holds a valid write permit for it, one per node and storage URL, shared
  by everything on the node that writes there. Renewing it reads
  `_deleting.json`, which must be absent, then `_normadb.json`, which must
  name the database the permit was first granted for; the permit is then
  valid for `P = 10 s` from just before the first read.
  Each opened store also writes only for the database whose manifests it
  read first, so a store opened before a delete and re-create at the same
  location never writes into the new database. A renewal that finds the tombstone, no marker or another database revokes
  the permit for good: the node's writes there fail with `not_found` (rule
  `write_permit`), a read that must write its lease fails the same way, and
  the node forgets its handle, so later requests answer like an unknown
  database. Renewal runs only while the node writes, in the background
  before the permit lapses. `P` is a protocol constant, not a setting: a
  `DELETE` waits out only the permit it knows, so every node (servers and
  the `normad` maintenance commands alike) uses the same one, and no
  configuration can make the nodes disagree.
- **Write bound.** Every mutating store call is issued only under a valid
  permit and abandoned when it has not completed within the write bound
  `W`: the object-store client's retry window plus one more attempt (30 s +
  30 s). On a local directory the deadline is checked again right before
  the `link()` or `rename()` that publishes a file.
- **DELETE.** It writes `_deleting.json` (or finds it, then the deletion is
  resumed), revokes this node's permit, retires the handle without waiting
  for anyone holding it, and waits the horizon `H = P + W + 5 s = 75 s`
  from the tombstone. It then aborts journaled multipart uploads and
  deletes every object, then `_normadb.json`, then `_deleting.json`. The
  request timeout of this route is extended by `H`. A deletion cut short
  (timeout, crash) leaves the tombstone, so the database stays closed on
  every node; sending the request again waits `H` again and finishes it
  (`"resumed": true`). Once a deletion succeeded, the name is unknown and a
  repeated request answers `404`.
- **Timing assumption.** The guarantee rests on a write landing within `W`
  of being issued or never, and on each node measuring `P` and `W` as
  durations on its own monotonic clock; no wall-clock time is compared
  across nodes, and rate drift and a request the store applies just after
  the client abandoned it fall within the 5 s margin. This is the same class
  of assumption as reader-lease TTLs and the GC grace period. A process
  paused between its permit check and the store call (a stopped process or
  suspended VM) breaks it, as it breaks leases.
- **Store requirement.** The object store must give strong read-after-write
  and read-after-delete consistency for a single key's GET and HEAD, as
  create-if-absent already requires. Fence decisions never depend on
  listings.
- **Head check.** A committer's store whose listing of `manifests/` names
  nothing after the newest head it knows (one it published or verified)
  checks that head with one `HEAD`, whatever the listing names; a miss
  means the database was deleted (`not_found`), never a reason to keep
  committing on the cached head. Reads trust a listing that names the
  known head and send the `HEAD` only when it does not, so a stale or
  empty listing never turns a known head into `not_found`: only a `HEAD`
  miss does. A read that does no discovery (below) does not see a
  deletion; it is fenced instead by the reader lease it writes under the
  write permit, whose renewal finds the tombstone.

## 5. Compatibility & versioning

On-disk formats, canonical schemas, sidecars, and HTTP `/v1` are pre-v1 and
evolve alongside the code. Any intentional format or determinism change bumps
the relevant version field in code and explicitly updates
`conformance/vectors/golden_*.json` with justification; any unexpected golden
hash change is treated as a determinism bug.

Manifest format 4, the current format, adds two things:

- **Block digests.** A segment entry may name a `digests` sidecar
  (`segments/<id>/digests/e<epoch>.bin`). For every canonical and sidecar
  file of the segment, it holds the SHA-256 of each 256 KiB block, with the
  block size recorded per file.
  - Readers pin the sidecar along with the light sidecars.
  - Every block fetched from the store is verified against it, so a cold
    range read costs one verified ranged GET.
  - Flush, compaction, bulk import and layout rebuilds write it.
  - `normad verify` (the `rebuild` check) recomputes it from the file bytes.
- **Segment lists.** The manifest root names its segments in
  content-addressed lists.
  - The leading full chunks of 64 entries are stored as
    `lists/<sha256>.json` (canonical `{"segments":[...]}`).
  - The root keeps the shorter tail and a `segment_lists` reference to each
    list. Its hash is still the SHA-256 of the root bytes, a pure function
    of the manifest.
  - A commit encodes, hashes and uploads only the lists it changes, then
    the root.
  - `GET /v1/db/{db}/manifests/{tx}` returns the stored root bytes.

Manifests of formats 1–3 and segments without a digests sidecar stay
readable and are never rewritten:

- Such a segment's files are verified whole on first read, as before.
- Compaction replaces those segments over time.

Garbage collection keeps a list while a retained or pinned manifest names
it. Below the retention floor, a manifest's lists may be collected, just
like its segment files:

- Its root stays readable for chain verification and timestamp resolution.
- A whole read of it answers `replay_unavailable`.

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

`normad verify` never repairs anything. A corrupt, missing, wrong or stale
state patch it reports is repaired by the explicit operator action
`normad repair`: the write-ahead log is flushed, and every state patch that
does not hold at the head is rebuilt from canonical rows (G-REBUILD) and
published at a new path by one fenced commit whose manifest names its hash
(G-DRIFT). No stored file is ever overwritten; the replaced patch file is left
for GC.
