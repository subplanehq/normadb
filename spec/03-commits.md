# 03. Manifest and commits

## 1. The log

History is a sequence of immutable manifests `manifests/<tx>.json`,
numbered from 1 with no gaps, each describing the complete live state at
that commit.

- **Commit** `N+1` is the successful create-if-absent of
  `manifests/<N+1>.json`, the only atomic step in the system. Of two writers
  racing for one number, one succeeds; the other fails and must reload.
- A manifest carries its predecessor's SHA-256; the log is a hash chain
  (G-LINEAR).

## 2. Manifest

A manifest is JSON in RFC 8785 (JCS) canonical form; its hash is the
SHA-256 of its bytes.

```json
{
  "format": 3,
  "db_id": "6f1c…",
  "tx": 42,
  "prev_sha256": "9a0b…",
  "committed_at": 1765500000000000,
  "writer": {"epoch": 3, "id": "committer-eu-1"},
  "kind": "ingest",
  "batches": ["01JEXAMPLEBATCH"],
  "pack": {"id": "legal", "version": "1.2.0", "sha256": "c4d1…",
           "path": "packs/c4d1….toml"},
  "layout_epoch": 2,
  "next": {"node_id": 100001, "version_id": 250001, "edge_id": 900001,
           "mention_id": 40001, "review_id": 7001, "acl_set_id": 13,
           "segment_id": 162},
  "settings": {"retention_secs": 2592000, "grace_secs": 259200,
               "state_history": "forever", "hidden_context": "silent"},
  "lexical_stats": {"body": {"docs": 1200000, "total_len": 96000000}},
  "segments": [
    {
      "id": "00000000000000a1",
      "level": 0,
      "tx_min": 42, "tx_max": 42,
      "rows": {"nodes": 120, "versions": 4000, "passages": 9000, "edges": 15000},
      "ids": {"node": [99881, 100000], "version": [246001, 250000],
              "edge": [885001, 900000]},
      "zone": {"min_valid_from": 7305, "max_valid_to": 2147483647,
               "min_asserted_at": 7330, "has_undated": false,
               "scopes": ["sa"]},
      "canonical": [
        {"table": "versions", "format": "parquet",
         "path": "segments/00000000000000a1/canonical/versions.parquet",
         "rows": 4000, "size": 181234, "sha256": "…"}
      ],
      "index": [
        {"name": "rows",
         "path": "segments/00000000000000a1/index/e2/rows.nrmx",
         "size": 40960, "sha256": "…"}
      ],
      "patch": null
    }
  ],
  "wal": [],
  "prev_drop_tx": 30,
  "summary": {"added": {"versions": 4000, "edges": 15000},
              "state_changes": 12, "triggered": 3}
}
```

Field rules:

| Field | Rule |
|---|---|
| `format` | `3` for every manifest written now; readers also accept `1` (no `wal`, no `prev_drop_tx`) and `2` (canonical files of schema `"1"` or `"2"` only, no `ids.added_vectors`) and MUST reject any other value (D43). The format never decreases along the chain |
| `tx` | Equals the number in the object key |
| `prev_sha256` | Hash of manifest `tx − 1`; `null` only when `tx = 1` |
| `committed_at` | Not less than the predecessor's |
| `writer.epoch` | Not less than the predecessor's (§12) |
| `kind` | One of the kinds in §8 |
| `pack` | The Domain Pack in force for this commit |
| `layout_epoch` | Increases when index layout rules change ([05](05-domain-packs.md) §11) |
| `next` | High-water marks. Every ID in the database is below the mark. Marks never decrease |
| `settings` | Database settings ([07](07-maintenance.md) §1) |
| `lexical_stats` | Per lexical field: the sum over live segments of passage count and total token length |
| `segments` | Every live segment, ordered by `id` |
| `segments[].ids` | Inclusive minimum and maximum of the node, version and edge IDs whose content the segment holds; used to find an item's segment. Format 3 adds `added_vectors`, omitted when empty: the range of version IDs of the vectors the segment holds for passages of older segments ([02](02-storage.md) §5.8); `wal[].ids` likewise |
| `segments[].zone` | `SegmentZoneMap`, from state at the segment's build commit. `min_valid_from`, `max_valid_to`: over the segment's versions (`null` if it has none). `min_asserted_at`: least known `asserted_at` over the segment's versions **and** the edges it indexes ([04](04-indexes.md) §6), `null` if none is known. `has_undated`: true when any of those versions or edges has an unknown `asserted_at`. `scopes`: sorted top-level scopes of its nodes |
| `segments[].patch` | The current state patch for the segment, or `null` |
| `wal` | Formats 2 and 3, omitted when empty. Write-ahead log entries, strictly ascending by `id`. Each names `wal/<id>.parquet` (one unified canonical table, [02](02-storage.md) §5.18) and optionally `wal/<id>.patch.nrmx`, with its `tx`, row counts, ID ranges and zone map. Entries share the segment ID space (`id` is below `next.segment_id` and distinct from every segment) and are applied with the segments in ascending ID order |
| `prev_drop_tx` | Formats 2 and 3, omitted when `null`. The greatest `t < tx` such that manifest `t` no longer names a file that manifest `t − 1` named (a compaction, WAL flush, layout change or patch replacement); `null` when no such commit exists. When manifest `tx − 1` has format 1, it is `tx − 1`. Computed by the committer; checked by `verify` and relied on by garbage collection ([07](07-maintenance.md) §4.1) |
| `summary` | Counters and kind-specific members. A commit of keyed requests ([08](08-api.md) §6.5) adds `request_digests`, mapping each such `batch_id` to its request digest (64 hex digits); it is omitted when no batch has one, and readers that do not know it ignore it, so it needs no format change |

A manifest lists every live file; no other manifest is needed to serve a
query at that commit.

**Assertion pruning.** Under a bounded cutoff `A`, a reader MAY skip a
segment only when it has no patch, `has_undated` is false, and either
`min_asserted_at` is `null` or `A < min_asserted_at`. Because the zone
covers versions and indexed edges, a pruned segment hides neither. No
`max_asserted_at` is kept: an upper bound cannot prune a `≤ A` test. The
patch and `has_undated` conditions keep patched items and the
`omitted.undated_versions` count ([06](06-query.md)) exact.

Design target: a manifest stays under 4 MiB, which holds without manifest
deltas for at most 256 live segments.

## 3. Finding the head

`_head.json` holds `{"tx": N}`, rewritten best-effort after each commit;
it may lag. To find the head a reader:

1. reads `_head.json` (or starts from its last known `tx`);
2. lists `manifests/` with keys greater than that `tx`;
3. takes the greatest key.

A reader MUST verify that a manifest's `prev_sha256` matches the manifest it
previously held for `tx − 1`, when it has one.

## 4. Roles in a commit

| Role | Trust | Does |
|---|---|---|
| **Client** | Untrusted for consistency | Stages records |
| **Builder** | Trusted, stateless, parallel | Builds one delta segment from a staged batch |
| **Committer** | Trusted, exactly one active | Validates, patches, triggers, commits |

Clients never write canonical files or sidecars.

## 5. Staging a batch

A client writes a batch under `staging/<batch_id>/` (`batch_id`: a ULID
chosen by client or server) in the **input schema** ([08](08-api.md) §6),
which names nodes by URI and new items by batch-local references. A batch
is atomic and may contain any mix of:

- new nodes, versions with passages and vectors, edges, mentions;
- state changes to existing versions and edges: validity, assertion days,
  lifecycle, tier, flags, ACL, each with an optional `correction` note
  ([01](01-data-model.md) §5.9);
- reviews;
- mention resolutions and node redirects;
- erasure requests (requires the `erase` permission).

## 6. Building

1. **Pin a base.** Read the head manifest; call its number `base_tx`.
2. **Resolve.** Map every URI and reference to an existing ID as of
   `base_tx`, or mark it new.
3. **Reserve IDs.** Ask the committer for ID ranges covering the new items
   (§6.1). Assign IDs in the order rows appear in the batch.
4. **Complete state.** For each requested state change, read the item's
   state at `base_tx` and write a complete new state row. The row's
   `correction` and `state_note` are the notes supplied with this batch's
   changes to the item, or null; they are never copied from a row of an
   earlier commit.
5. **Write canonical files** in the row order of [02](02-storage.md) §4.1.
6. **Build sidecars** ([04](04-indexes.md)). Shadow records
   ([04](04-indexes.md) §4.1) are derived from the resolution sets formed
   by the state at `base_tx` together with the segment's own rows, so
   supersession inside one batch is in the segment's sidecars.
7. **Submit** a commit request: `base_tx`, the segment's files with sizes
   and hashes, and the **touch set** (§7).

The same batch, base and reserved ranges produce identical sidecar bytes.

### 6.1 ID reservation

The committer hands out ID ranges from blocks, making a block durable by
raising the `next` marks in a manifest (a `reserve` or any other commit)
**before** handing out any ID from it. Unused IDs of a block are lost; hence
IDs may have gaps and are never reused.

The committer's pool of reserved IDs always lies below the head's `next`
marks. A pool above them means another writer raised the marks; the pool is
then discarded and restarts at the head's marks.

## 7. Committing

The committer processes commit requests one at a time.

1. **Load the head** `H`. If the writer epoch in `H` is greater than its own,
   stop (§12).
2. **Check for conflicts.** The touch set of a request is the set of:
   - URIs it creates;
   - version keys `(node_id, variant)` of versions it adds or whose state
     it changes;
   - IDs of items whose state it changes;
   - node IDs that are endpoints of edges it adds, for edge kinds with
     pack invariants;
   - for a rollback, every item the withdrawn batch created and the version
     key of every version it withdraws.

   If any commit in `(base_tx, H]` touched an intersecting key, reject the
   request with `conflict`. The builder rebuilds on the new head. If the
   pack changed in `(base_tx, H]`, reject with `conflict`.
3. **Validate.** Check the kernel invariants ([01](01-data-model.md) §12)
   and the pack invariants ([05](05-domain-packs.md) §6) for the rows in the
   request against the state at `H`. K9 is checked over the resolution set
   of every version key in the touch set, as it would stand after the
   commit. K13 is checked from canonical state rows alone (the previous row
   at `H` and the new row with its `correction`). On failure, reject with
   `invariant_violation` and the list of violations.
4. **Run triggers** ([05](05-domain-packs.md) §7). Triggers produce
   additional state rows. The committer writes them, with any reviews and
   ACL sets it created, to a second small segment.
5. **Materialise patches.** For every older segment that holds an item whose
   state changed, or a member of a version key whose resolution set changed
   (a member created, changed or withdrawn), write a new cumulative state
   patch ([04](04-indexes.md) §11). A segment added by this commit never
   receives a patch in the same commit.
6. **Write** the change log (§9), the view file and the new manifest body.
7. **Commit**: create `manifests/<H+1>.json` if absent. If the create fails,
   another writer committed; go to step 1. A create that fails because the
   key already holds this exact manifest's bytes (a retried request whose
   first response was lost) is this commit.
8. Update `_head.json`.

Everything written before step 7 is invisible; if the committer fails
before it, the files are garbage. A commit may add several segments
(step 4), all in the same manifest.

Files at a `tx` left by a writer that lost the create for that `tx` are
garbage: state patches and the change log are written unconditionally
and replace them. The change log is encoded once, written before the create,
and written again with the same bytes once the create succeeds, so the
change file at a committed `tx` is always the winner's.

### 7.1 What the committer trusts

The committer validates every canonical row. It MAY rebuild sidecars to
verify them and SHOULD for a sample. `normad verify` checks G-REBUILD for
any segment on demand ([07](07-maintenance.md) §7).

### 7.2 Batch idempotency index

Committing a `batch_id` that the log already records returns the original
commit ([08](08-api.md) §6.1). The committer indexes the `batches` of every
fact commit of the log. It checkpoints that index best-effort, after its
first catch-up and then every 256 newly indexed commits, as shards
`_batches/<shard>.json` (`{"format": 2, "shard": ..., "batches": {batch_id:
tx}}`; the shard is the first two characters of the `batch_id` when both
are ASCII alphanumerics, else `_misc`) under a root `_batches/_index.json`
(`{"format": 2, "scanned": N, "sha256": ..., "shards": [...]}`). Only the
shards that gained entries since the last checkpoint are rewritten, then
the root. A starting committer adopts the checkpoint only when
`manifests/<N>.json` exists with hash `sha256`, `N` is not beyond the head
and every listed shard reads, and then reads only the manifests above `N`.
A shard may hold entries above `N` (written before a root that was never
written); they are true, since manifests never change. Without a sharded
checkpoint, the legacy `_batches.json` (`{"format": 1, "scanned": N,
"sha256": ..., "batches": {...}}`) is adopted under the same rules and
rewritten as shards; otherwise the committer indexes the whole log. The
checkpoint is a cache: a stale, missing or foreign one costs reads, never
correctness, because the log below a verified `N` is immutable.

### 7.3 Group commit through the write-ahead log

Batches, reviews, erasures and rollbacks may instead be committed through
the write-ahead log (D44). The **group committer** queues operations and
commits up to 128 operations or 4 MiB at a time (optionally waiting
`wal.group_coalesce_ms` for more) as **one** commit that adds one `wal[]`
entry:

1. **Plan each operation in queue order** on the state left by the
   operations already accepted in the group, drawing IDs from the head's
   `next` marks. An operation whose touch set intersects an earlier
   member's fails with `conflict` and the retryable rule `group_conflict`;
   the group committer requeues it for the next group. An operation whose
   `expected_head_tx` is not the head, or whose `expect_state_hash` does not
   match the current state of its target, fails with `conflict`.
   Validation (§7 step 3) and triggers (step 4) run per operation; a
   failing operation is dropped alone.
2. **Encode** the accepted rows, sorted canonically ([02](02-storage.md)
   §4.1), as `wal/<id>.parquet` (one unified table, §5.18). `id` is drawn
   from `next.segment_id`.
3. **Derive the delta patch** `wal/<id>.patch.nrmx`: an override with the
   current state and complete shadow list for every older version whose
   state or resolution set the entry changes, a self-override for every own
   version whose state or shadows differ from the entry's standalone build,
   and a tombstone for every edge an older segment or entry indexes at a
   superseded state. It is omitted when empty.
4. **Round trip 1:** upload both files concurrently, create-if-absent.
   **Round trip 2:** create the manifest. Its `next` marks cover every ID
   the group drew; no `reserve` commit is written. The change log
   `changes/<tx>.parquet` is a function of the entry's rows and is written
   after the manifest (recovered on replay if missing).

If a create fails because another writer committed, the group is planned
again on the new head with a fresh `id`. A `wal/` key left by a lost round
trip is never reused. Commits are refused with `unavailable` and the rule
`wal_backpressure` while the log holds `wal.hard_max_entries` entries or
`wal.hard_max_bytes` bytes ([07](07-maintenance.md) §1). While the log is
not empty, segment-path writes are routed through it: a commit that would
patch a WAL entry is refused with the rule `wal_flush_required`, and pack
changes wait for a flush.

Readers adopt an entry by building its sidecars in memory from its rows and
the point rows it references, and layer delta patches in log order. A
segment's stored state patch written at or after an entry's commit already
covers that entry. Answers, replay tokens and change logs are those of the
segment path ([09](09-determinism.md) §9).

## 8. Commit kinds

| Kind | Changes |
|---|---|
| `create` | First manifest: empty database with a pack |
| `ingest` | Adds records; may include state changes |
| `state` | Only state changes, reviews, resolutions or redirects |
| `erase` | Erasure records ([01](01-data-model.md) §11) |
| `rollback` | Withdraws a batch (§10) |
| `pack` | Activates a new Domain Pack version |
| `settings` | Changes database settings |
| `compaction` | Replaces segments with merged segments; no logical change |
| `reserve` | Raises ID marks |
| `epoch` | A new committer takes over |

`compaction`, `reserve` and `epoch` commits change no fact: queries before
and after see the same rows, though a compaction may change
approximate-search candidates and scores ([09](09-determinism.md) §8).

## 9. Change log

Each commit that changes a fact writes `changes/<tx>.parquet`:

```
tx           uint64   not null
seq          uint32   not null   order within the commit
op           string   not null   add | state | correct | review | resolve | redirect | erase | withdraw
entity       string   not null   node | node_attrs | version | edge | mention
id           uint64   not null
uri          string   nullable   node URI when known and changelog_uris is true
batch_id     string   not null
cause        string   not null   request | trigger:<name> | rollback
```

A state change whose new row carries a `correction` note is logged with
`op = correct`, any other with `op = state`. The change log is the supported
change-data-capture interface: consumers read manifests in order and each
one's change file. It is retained as long as the manifest.

Change logs lie outside the hash chain. When a node is erased, the erasure
pipeline ([07](07-maintenance.md) §5) rewrites every change log of a commit
that recorded a row of that node, of its versions, of an edge from it or of
a mention resolved to it, with `uri = null` on those rows. With the setting
`changelog_uris = false` (W9), `uri` is always `null`, so a regulated
database never writes what it would later have to scrub.

## 10. Rollback

Rolling back batch `B` is a `rollback` commit that:

1. adds a row to the canonical table `withdrawals` ([02](02-storage.md)
   §5.16);
2. for every pre-existing item whose state `B` changed, writes a state row
   restoring the state it had immediately before `B`.

Restoring rows keep the restored `asserted_at`, carry a null `correction`
and are logged with `op = state` (§9). They are validated in rollback
mode, which skips K13 and the K8 `asserted_at` check
([01](01-data-model.md) §12); all other invariants apply.

From that commit on, every item created by `B` is ineligible, as if erased,
and leaves its resolution set, so a version it superseded is effective
again (erasure, by contrast, keeps a version in its set;
[01](01-data-model.md) §11). If `purge` is true, compaction removes the
content physically; otherwise it stays for history.

A rollback is refused with `conflict` if a later commit changed the state of
an item that `B` created or changed, unless the request also rolls back
those later batches in the same commit. Rows of batches already withdrawn,
and the restoring rows of earlier rollbacks, are not later changes.
Rollback never rewinds the log or frees IDs.

## 11. Pack and settings commits

A `pack` commit names a new pack file; the committer checks the change is
permitted ([05](05-domain-packs.md) §11). A change affecting index layout
increments `layout_epoch` and, in the same manifest, switches every sidecar
and state-patch reference to files rebuilt under the new epoch.

## 12. Writer fencing

Exactly one committer may be active, fenced by the manifest log itself.

- A committer starts by reading the head `H` and committing an `epoch`
  manifest with `writer.epoch = H.writer.epoch + 1`.
- Before every commit a committer reloads the head. If the head's epoch is
  greater than its own, it MUST stop and MUST NOT commit again.
- A manifest whose epoch is lower than its predecessor's is invalid. Readers
  MUST refuse it.

A commit succeeds only against the head just read, so a stale committer
cannot commit after a newer epoch exists. Compaction and GC run under the
same epoch.

## 13. Read overlays

An overlay evaluates a built but uncommitted batch, for example to compare
two extractors. The batch is staged and built, never committed. A query
naming it as `overlay` runs steps 2 to 5 of §7 in memory against the pinned
commit and is served as if the batch were committed. Overlays never change
the log; their results are labelled and outside G-REPLAY.

The evaluation costs O(batch): the batch's state is a private delta over
the pinned commit's shared state, which is never copied or changed. The
read is served from the pinned commit's index, with the batch's segments
(built in memory) and its state patches over the older segments on top.

## 14. Failure behaviour

| Failure | Result |
|---|---|
| Builder crashes | Staged files remain; garbage after 7 days |
| Committer crashes before create | Nothing visible; files become garbage |
| Committer crashes after create, before `_head.json` | Commit is durable; readers find it by listing |
| Two committers | The lower epoch stops at its next commit attempt |
| Object store loses a file named by a manifest | Readers fail the query with `corrupt`; sidecars are rebuilt, canonical loss is unrecoverable without a backup |
