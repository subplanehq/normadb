# 07. Maintenance: compaction, retention, garbage collection, cache

All maintenance runs in the `maintainer` role under the committer's epoch
([03](03-commits.md) §12). Maintenance never changes a fact.

## 1. Database settings

Settings live in the manifest and change only by a `settings` commit.

| Setting | Default | Meaning |
|---|---|---|
| `retention_secs` | 2,592,000 (30 days) | How long every commit stays exactly replayable without a pin |
| `grace_secs` | 259,200 (72 hours) | How long an unreferenced file is kept before deletion |
| `state_history` | `"forever"` | How long superseded state rows are kept: `"forever"` or seconds |
| `hidden_context` | `"silent"` | `silent` or `flag` ([06](06-query.md) §6.3) |
| `erase_deadline_secs` | 604,800 (7 days) | Maximum time from an erase commit to physical removal from live segments |
| `compaction.fanout` | 8 | Segments of one level merged at a time |
| `compaction.max_segment_passages` | 33,554,432 | Target upper size of a segment; capped at 4,000,000 until streaming builds (§2.1) |
| `compaction.max_patch_ratio_milli` | 100 | Compact a segment when its patch overrides more than this share of its versions, in thousandths (§2.1) |
| `draft_ttl_secs` | 2,592,000 (30 days) | `drafts/` records not updated for this long are collected (§4.2) |
| `changelog_uris` | `true` | Whether change logs record node URIs; `false` keeps them out of `changes/` entirely (W9, [03](03-commits.md) §9) |
| `wal.flush_max_entries` | 32 | Unflushed WAL entries that trigger a flush (§3.3) |
| `wal.flush_max_bytes` | 16 MiB | Unflushed WAL bytes (entries and delta patches) that trigger a flush |
| `wal.flush_max_passages` | 32,768 | Unflushed passages that trigger a flush |
| `wal.flush_max_age_secs` | 30 | Age of the oldest unflushed entry that triggers a flush |
| `wal.hard_max_entries` | 64 | WAL entries at which commits are refused (`wal_backpressure`, [03](03-commits.md) §7.3) |
| `wal.hard_max_bytes` | 64 MiB | WAL bytes at which commits are refused |
| `wal.group_coalesce_ms` | 0 | How long the group committer waits for more operations (at most 1,000) |

## 2. Compaction

### 2.1 Policy

Segments have a level; a delta segment is level 0.

- When a level holds `fanout` segments, they are merged into one segment of
  the next level, unless the result would exceed `max_segment_passages`.
  Until builds stream rows, a build and a merge hold a whole segment in
  memory, so the effective limit is `min(max_segment_passages, 4,000,000)`:
  a delta segment above 4,000,000 passages is refused with
  `invalid_request` (split the batch), and a fanout or forced merge above
  it is not executed. Rewrites of a single segment (erasure, patch and
  tombstone pressure) never grow it and are not capped, so erasure is never
  blocked.
- A segment whose state patch exceeds `max_patch_ratio_milli`, or whose
  tombstoned edges exceed the same share, is rewritten on its own. **Patch
  pressure** counts every override, including **shadow-only overrides**:
  versions whose own state did not change but which are overridden because
  another member of their version key was created, changed or withdrawn
  after the segment was built ([04](04-indexes.md) §11). Supersession by
  later versions thus drives compaction exactly as closing `valid_to` does.
- A segment holding erased content is rewritten within
  `erase_deadline_secs`.
- A segment holding vectors added to passages of another segment
  (`ids.added_vectors`, [02](02-storage.md) §5.8) is rehomed (§2.4),
  whatever the levels and sizes of the two segments.
- The live segment count SHOULD stay below 256.

At the design envelope this yields roughly ten to twenty large segments and
a few recent deltas.

### 2.2 Procedure

1. Pin a base commit `B` and choose input segments.
2. Read the inputs' canonical rows and apply the state at `B`.
3. Write one output segment:
   - content rows of every item that is not erased and not purged by a
     withdrawal;
   - every state row of the inputs, except superseded rows older than
     `state_history` (subject to protected state history, below);
   - reviews, ACL sets, erasure and withdrawal records unchanged, except
     what erasure blanks (§2.3);
   - rows sorted as in [02](02-storage.md) §4.1 using the state at `B`;
   - sidecars built from scratch from the state at `B`, folding in the input
     patches and their shadow lists: every version's shadow records are
     derived anew from its key's resolution set at `B`
     ([09](09-determinism.md) §3). Edges are indexed by the rule of
     [04](04-indexes.md) §6.
   - `tx_max`: the latest commit `t`, not before the greatest `tx_max` of
     the inputs and not after `B`, that no row of a non-input segment
     carries. If every such `t` is carried, the segments with rows at `B`
     join the inputs and the choice is repeated; if none can join, the
     compaction fails with `corrupt`.
4. Submit a `compaction` commit that removes the inputs and adds the output.
5. The committer writes a state patch for the output covering every state
   change committed after `B`, then commits.

**Protected state history.** A version's shadow records depend on the state
of every member of its version key `(node_id, variant)`. Pruning by
`state_history` is therefore decided per version key: a superseded state row
is kept whenever it is needed to derive, at the build commit of any live
segment that is not an input, the shadow records of a member of the same
key. Segments outside the compaction thus remain byte-for-byte rebuildable
from canonical rows (G-REBUILD).

A compaction commit is **logically neutral**: for any read context
`(T, D, A, labels, L)`, the eligible rows before and after are identical.
Approximate vector search may return different candidates afterwards, and
lexical scores may change because physically removed rows leave the
statistics ([09](09-determinism.md) §8). Vectors added to passages of older
segments ([02](02-storage.md) §5.8) are canonical from their commit but
searchable only once a compaction merges them with the segment holding
their passage or rehomes them into it (§2.4); such a compaction may
therefore add vector candidates.

### 2.3 What compaction may remove

| Data | Removed when |
|---|---|
| Content of an erased item | Always |
| `source.{uri,locator,sha256}` of an erased item, the `correction` and `state_note` of its state rows, and the principal and note of its reviews | Always (W9; the source URI becomes `urn:normadb:erased`) |
| URI and attributes of an erased node, and its URI aliases | Always (the node row keeps its ID and kind with URI `urn:normadb:erased:<id>` and empty attributes; alias rows are dropped, so the URI sidecar no longer resolves them) |
| Attributes of a node whose `node_attrs` are erased | Always |
| Content of an item withdrawn with `purge = true` | Always |
| Superseded state rows | Older than `state_history` |
| Graph entries for superseded edge states | Always (canonical state rows remain, subject to `state_history`) |
| Anything else | Never |

IDs are never changed or reused.

### 2.4 Rehoming added vectors

A segment holding vectors for passages of other segments (a **carrier**,
`ids.added_vectors`) would otherwise wait for a merge with each passage's
segment, which levelled fanout may never schedule when that segment is
large or on a higher level. The policy therefore plans a **rehome**
(reason `rehome`) after erasure compliance and before patch, tombstone
and fanout pressure:

- The carrier is the live segment with the lowest ID whose
  `ids.added_vectors` is set. Its **home** is the live segment holding the
  version at the low end of that range, which is always the version of one
  of its added vectors. The plan names the carrier and that home.
- The inputs are read at the base commit `B`. The live segments holding
  passages of the other vectors they hold join them, by ascending ID, while
  their passages together stay within the effective `max_segment_passages`
  (§2.1); the named pair always runs. Removed content is stripped from
  every input (§2.3), and every vector one input holds for a passage of
  another moves to the segment holding the passage. No state history is
  pruned, and `lexical_stats` changes only if stripping removed a passage
  or a title.
- Each is rewritten into its own output, keeping its level, `tx_min` and
  `tx_max`; an output left without rows (a carrier that held only added
  vectors) is dropped. Sidecars are built as in §2.2 against the live
  segments after the commit, so the moved vectors get slots in the vector
  sidecar of their passages' segment ([04](04-indexes.md) §8), and the
  committer writes each output's state patch.
- The plan commits as one `compaction` commit removing the inputs and
  adding the outputs, so readers switch atomically and GC collects the
  inputs as for any compaction.

Every rehome leaves fewer vectors held for passages of other segments, so
repeated planning settles. The canonical rows and query results after
rehoming equal those of a compaction merging the same segments, except for
the state history such a merge would prune.

## 3. Leases and pins

### 3.1 Reader leases

A query node that serves reads writes `leases/<reader_id>.json`:

```json
{"reader_id": "q-7f3a", "tx_min": 1180, "written_at": 1765500000000000}
```

- `tx_min` is the oldest commit the node may still read.
- The node rewrites its lease at least every 60 seconds.
- A lease expires 300 seconds after the object's last-modified time, judged
  by the time the object store reports, not a local clock.
- A node that cannot renew its lease within 240 seconds MUST stop serving
  commits older than the head it last verified.
- A node shutting down cleanly deletes its lease ([08](08-api.md) §2.2).

### 3.2 Pins

A pin keeps every file of one commit alive.

```json
{"pin_id": "audit-2026-q4", "tx": 1021, "created_by": "alice@example.org",
 "reason": "regulatory audit", "created_at": 1765500000000000,
 "expires_at": null}
```

- A pin is created with create-if-absent at `pins/<pin_id>.json` and removed
  by deleting the object.
- A pin can be created only for a commit that is still fully retained.
- A pinned commit is exactly replayable while the pin exists, except where
  erasure applies (§5).

Pins are how audits keep evidence and how external engines scan safely for
longer than the grace window. No lease service is required.

### 3.3 Write-ahead log flush

A flush replaces the oldest `k` entries of the head's `wal[]` (a prefix)
with one level-0 segment, in a `compaction` commit whose `tx_min` is the
first flushed entry's commit and whose `tx_max` is the last one's, `B`.

- **Policy.** First, erasure: the newest entry holding content of an erased
  or purged item is flushed with every older entry (reason `erasure`, §5).
  Then the thresholds: once any `wal.flush_max_*` threshold is reached, the
  longest prefix whose passages fit `compaction.max_segment_passages` (at
  least one entry) is flushed.
- **Output.** The flushed rows, minus erased and purged content (§2.3),
  sorted, with every sidecar built from the output's rows plus every live
  segment's rows below `B`, as for a compaction output, so `verify`
  rebuilds it byte for byte. `lexical_stats` change only by the content
  removed.
- **Commit.** The committer checks that the flushed entries are still the
  oldest entries of the log (`409 conflict` when a concurrent flush already
  took one; a forced flush then plans again), keeps the later entries, and
  materializes the state patches of the output and of every live segment a
  flushed delta patch targets, so the flushed deltas are folded in. A patch written at
  this commit covers every remaining entry.

## 4. Garbage collection

### 4.1 Liveness

The **floor** is the oldest commit that must remain exactly readable:

```
floor = min( the earliest commit with committed_at ≥ now − retention_secs,
             the smallest tx_min of any unexpired lease,
             the head )
```

A file (segment, patch, view or `wal/` file) is **live** if it is named by
the manifest of any commit at or above the floor or of any pinned commit,
or lies under `manifests/`, `packs/`, `changes/`, `pins/` or `_batches/`.
Manifests, packs and change files are never collected in v0.1: they are
small, and the manifest chain is the audit trail.

Computing liveness reads few manifests. Since `committed_at` never
decreases along the log, the floor is found by a galloping binary search
below the oldest leased commit (or the head), in `O(log window)` reads. A
file named at some `t` in `[floor, head]` and not at `t + 1` was dropped by
`t + 1`, so every such file is named by the head or by the predecessor
`d − 1` of a commit `d` in `(floor, head]` that dropped a file. Liveness
therefore reads the head, its predecessor, the floor, and `d` and `d − 1`
for each drop commit, following `prev_drop_tx` ([03](03-commits.md) §2)
from the head. Where the chain reaches a format 1 manifest, which records
no drop history, it falls back to reading every commit from there down to
the floor. It also reads the manifest of each pinned commit and the erase
commits named by the head's erasure records (to learn which erasures asked
for `immediate`, §5). Its cost follows the compactions in the window, the
pins and the erasures, not the length of the window or of the log.

### 4.2 Two-phase collection

1. **Plan.** List the database. Write `gc/<head tx>.json` naming every file
   that is not live, with the time the plan was made.
2. **Sweep.** For each plan older than `grace_secs`: recompute liveness
   against the current pins, leases and manifests, and delete each planned
   file that is still not live.

- `staging/` objects are planned when older than 7 days and not referenced
  by a queued job.
- `drafts/` records whose store last-modified time is older than
  `draft_ttl_secs` are planned, and deleted at the sweep only if still that
  old.
- Journaled multipart segment uploads ([02](02-storage.md) §2.1) whose
  record is at least `grace_secs` old by store time are aborted and their
  records deleted during the sweep; younger uploads may still be in
  progress and are left alone. A failed abort is retried by the next
  sweep.
- Expired leases and expired pins are deleted.
- A file that becomes live again between plan and sweep is not deleted.
- A planned file whose store last-modified time is less than `grace_secs`
  before the sweep is kept for a later sweep (an upload may still be in
  flight, or the caller's clock may run behind the store's), unless the
  sweep overrides the grace window or the file is erasure-forced (§5).
- Collection is idempotent; a crash at any point is safe to resume.

The grace window protects readers that hold no lease, including external
engines reading canonical files directly: a reader that started from a view
at most `grace_secs` old cannot lose a file mid-scan.

## 5. Erasure

Erasure is a legal obligation and overrides retention and pins.

1. The erase commit makes the item ineligible immediately; an erased node's
   URI and aliases stop resolving and its attributes read as empty.
2. Within `erase_deadline_secs`, compaction rewrites every live segment
   holding the content (§2.3). Compaction planning selects these segments
   first (reason `erasure`), including the segment of an erased node's row
   and every segment holding vectors added to the passages of an erased
   version ([02](02-storage.md) §5.8; found from `ids.added_vectors`).
   Content still in the write-ahead log is removed first by flushing the
   log up to the newest entry holding it (§3.3).
3. The erasure pipeline removes the URIs of erased nodes from
   `changes/<tx>.parquet` ([03](03-commits.md) §9) and deletes the
   `staging/<batch_id>/` inputs of batches that created or changed an
   erased item.
4. Files holding the content, including those kept alive only by pins or
   retention, are planned for collection at once and deleted after
   `grace_secs`. This applies to `wal/` entries no longer named by the head
   exactly as to segments. No setting lets a pin keep erased bytes.

An erase request may set `immediate: true`, which skips the grace window for
those files; readers scanning them may fail. After physical erasure, exact
replay of a commit that depended on a deleted file fails with
`replay_unavailable` and the reason `erased`. The erasure record remains in
the log.

A commit is exactly replayable when its manifest and every file it names
exist with the recorded size. The files may be probed concurrently, but the
reported file is the first missing or wrong-sized one, or the first store
error, in manifest order, as in a sequential scan. The reason is `erased`
when a later `erase` or `rollback` commit exists up to the head, else
`retention`.

## 6. Cache

Query nodes keep a disposable local cache on fast storage.

### 6.1 Rules

- **Keyed by content.** An entry is identified by object key, byte range and
  the SHA-256 the manifest records for the file. Files are immutable, so an
  entry is never stale.
- **Verified on admission.** A file's hash, or a section's CRC32C, is checked
  the first time its bytes are admitted. Unverified bytes are never served.
- **Never authoritative.** Deleting the cache changes latency only.
- **One download per file.** Concurrent cold reads of the same file share a
  single verified whole-file download. A failed download hands its error to
  the readers waiting on it; a cancelled one passes the download to one of
  them.

### 6.2 Tiers

| Tier | Contents | Policy |
|---|---|---|
| Pinned | Manifest, pack, `acl_sets`, redirect maps, bitmap directories, Bloom filters, vector centroids, lexical term indexes, graph node arrays, Parquet footers and page indexes | Loaded when a manifest is adopted; not evicted while the manifest is in use |
| Ring | Everything else, in aligned 1 MiB blocks: posting lists, vector codes, graph entries, text pages | Fixed-size ring with CLOCK eviction, in memory or as files on local disk |

Design target: the pinned tier for the design envelope fits in 64 GiB of
memory and local storage combined.

### 6.3 Adopting a commit

A query node adopts a new head by loading its manifest, verifying the chain
link, warming the pinned tier for new files and then switching. Running
queries finish on the manifest they started with. The lease `tx_min`
advances when no running query uses an older manifest.

## 7. Verification

`normad verify` (and `POST /verify`) performs any of:

| Check | Meaning |
|---|---|
| `chain` | Every manifest's `prev_sha256` matches, and every format 2 manifest's `prev_drop_tx` names the last earlier commit that dropped a file |
| `files` | Every live file (segments, patches and `wal[]` entries) exists with the recorded size and hash |
| `rebuild` | Each sidecar and live state patch rebuilt from canonical data has the recorded hash (G-REBUILD) |
| `invariants` | Kernel and pack invariants hold for the current state (segments and `wal[]` entries applied in ID order) |
| `oracle` | Sampled queries return the same eligible sets as a direct evaluation over the canonical tables |

**Rebuild.** Sidecars, including the temporal sidecar's `vast`, `eto`,
`frag`, shadow directory and `meta`, the `void` and `assertion/unknown`
bitmaps, the 40-byte graph entries and the hints `hast` section, are rebuilt
from the canonical rows live at their build commit. State patches, including
their 24-byte override records and `soff`/`srec` shadow lists, are rebuilt
from the canonical rows at the patch's commit; a patch written at commit
`t` covers the `wal[]` entries at or below `t`. The delta patch of every
live `wal[]` entry is rebuilt from the canonical rows of the manifest that
wrote it; an entry whose commit state lost a file to erasure or retention
is skipped. Shadow records use the
canonical construction of `normadb-types` ([09](09-determinism.md) §3), the
same function the builder and committer use.

**Invariants.** Besides the other kernel and pack invariants, `verify`
checks:

- K9 over every resolution set (versions that are `verified` and not
  withdrawn by a rollback, erased versions included): overlapping members
  have known and distinct `asserted_at`, and no set exceeds 4,096 members;
- K13: every change to `valid_from`, `valid_to`, `asserted_at` or
  `end_asserted_at` of an item whose previous `asserted_at` was known
  carries a non-empty `correction`, apart from the permitted closing of an
  open edge end and from rollbacks;
- K14: `end_asserted_at` is `null` when `valid_to = DAY_MAX` and is not
  before a known `asserted_at`;
- K15: every void version has empty text, no passages, no vectors, no
  evidence and a kind with `supersession = true`;
- the pack invariant `edge_valid_within` against the hull of days on which a
  non-void verified version of the endpoint is effective at unbounded
  cutoff ([05](05-domain-packs.md) §6).

## 8. Backup (informative)

A consistent backup of commit `T`: pin `T`; copy every file named by
manifest `T`, every manifest up to `T`, and the packs they name; remove the
pin. Restoring is copying the files to a new prefix. Because sidecars are
rebuildable, the canonical files, manifests and packs alone suffice.

## 9. Automatic maintenance

A `normad` process holding the `committer` role can run compaction, garbage
collection and verification on its own, configured in the `[maintenance]`
table of the server configuration. Every loop is off unless its interval is
set.

| Key | Default | Loop |
|---|---|---|
| `compact_interval_secs` | unset | Policy compaction (§2.1) of every database |
| `compact_min_segments` | unset | When the policy picks nothing but at least this many (≥ 2) segments are live, compact them all into one |
| `gc_interval_secs` | unset | A GC plan for the head, then a sweep of every plan past `grace_secs` (§4.2) |
| `verify_interval_secs` | unset | Verification (§7) |
| `verify_checks` | `chain`, `files`, `invariants` | Checks of the verify loop; `rebuild` and `oracle` are opt-in |

- Each loop visits every served database once per interval. A database with
  no commit, or a head that moved during planning, is skipped until the next
  tick.
- A run is never interrupted midway; on shutdown, a run in progress finishes
  before its loop stops.
- A failed verification is logged as an error and counted as
  `outcome="error"`; it never repairs anything.
- Every run is recorded in `normad_maintenance_runs_total{db,task,outcome}`
  ([08](08-api.md) §2.1), with `task` in `compact`, `gc`, `verify` and
  `outcome` in `ok`, `skipped`, `error`.

Automatic runs follow exactly the rules of §2 to §4 and §7; they are
equivalent to the same operations requested through the API.

## 10. Crash and fault recovery

Every write is an immutable object, and only a create-if-absent manifest
write publishes it ([03](03-commits.md)). A crash or network fault at any
point therefore leaves either the old head or the new one, never a partial
state, and every recovery below ends with all five `verify` checks passing:

| Fault | Guarantee |
|---|---|
| Lost response to a manifest write that succeeded | No commit is lost or duplicated: committing the same `batch_id` again, on the same or a fresh committer, returns the original commit (idempotency is recovered from the manifest log, [08](08-api.md) §6.1) |
| Two committers racing on one database | Writer fencing ([03](03-commits.md) §12) and create-if-absent manifests admit exactly one writer per `tx`; the log stays contiguous and every batch is committed exactly once |
| Crash mid segment upload | The head is unchanged; the orphan files are not live and GC reclaims them after `grace_secs` |
| Crash before or on a compaction manifest | The head and every read are unchanged; a re-run compacts cleanly and GC reclaims the abandoned output |
| Crash mid GC sweep | Live data is untouched (liveness is recomputed before each deletion); a re-run finishes the sweep |
| Unexpired reader lease | GC keeps every file of commits at or above the lease's `tx_min` until the lease is released or expires (§3.1, §4.1) |

These guarantees hold on any conforming object store, including S3-compatible
stores reached over HTTP with transient errors and retries.
