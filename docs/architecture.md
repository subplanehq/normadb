# NormaDB architecture

This is the single source for the engine design. Where a spike's own design differs, this document wins. The [vision](vision/README.md) says what NormaDB is for, and the [spike plan](spikes/README.md) says how decisions are tested.

> **Status (2026-12-23):** the architecture is decided, and no engine code exists yet. **The file format isn't frozen.** That waits for the tests in [section 15](#15-decisions-and-gates), because nothing here has run against a real bucket or at full size, and spike 6 (sparse vectors and MaxSim) hasn't run.

**Evidence labels**

| Label | Meaning |
|---|---|
| **Tested** | Measured, or every state checked in a small Blood model. It holds within the stated bounds. It is not a proof |
| **Simulated** | Random histories, or a simulation with assumed delays |
| **Published** | Reported by others, not repeated by us |
| **Untested** | Reasoned on paper only |

Short names for the evidence: [S1](spikes/01-ontology-value.md) ontology, [S2](spikes/02-blood-server.md) Blood server, [S3](spikes/03-vector-index.md) vectors, [S4](spikes/04-ids-snapshots-branches-shards.md) IDs and branches ([design](../spikes/04-ids-snapshots/DESIGN.md)), [S5](spikes/05-permissions.md) permissions ([design](../spikes/05-permissions/DESIGN.md)), [S7](spikes/07-object-storage-commits.md) commits ([design](../spikes/07-object-commits/DESIGN.md)), and [S8](#14-the-combined-model) for the combined model.

## 1. Overview

```mermaid
flowchart LR
  C[Clients] --> P[TLS proxy] --> E
  subgraph Node
    V[Supervisor] -. restarts .-> E[Engine: HTTP, queries, writer]
    V -. restarts .-> W[Worker: folding, compaction, splits]
    E <--> K[(RAM and NVMe cache)]
    E <--> F[(Local log, fast mode)]
    E -- jobs --> W
  end
  E -- "root: conditional write" --> P2[TLS proxy]
  E -- objects --> P2
  W -- objects --> P2
  P2 --> B[(Object storage)]
```

Five rules carry the design:

1. **One root per namespace.** It is the only object that ever changes. Every change to the namespace is one conditional write of it.
2. **Everything else is immutable**, under a name that is never reused.
3. **A commit refers only to objects that the writer just uploaded, or that the root it replaces already reaches.**
4. **Objects are condemned by a commit, and deleted only after a waiting time.**
5. **Record numbers are permanent and internal.** Clients see public IDs only.

| Component | Job |
|---|---|
| **Writer** | One per namespace. Checks writes, groups them, commits the root, hands out jobs |
| **Reader** | Any number. Reads the root, caches objects, answers queries |
| **Worker** | Builds objects for the writer. Never commits |
| **Deleter** | Deletes condemned objects after the waiting time. Any node may do it |

The root is what S7 calls the *head*.

**The choices in short**

| Area | We go with | Instead of |
|---|---|---|
| Storage | S3-compatible object storage that the customer runs on their own servers | Local disks only, replication built into NormaDB |
| Commits | One root per namespace, replaced by a conditional write | A numbered log, a coordinator, a replicated log |
| Writes | One writer per namespace, `durable` by default | Several writers |
| IDs | Permanent record numbers from one counter | Row positions |
| Branches | A row in the root that shares immutable objects | One manifest per branch |
| Vectors | Clusters, 1-bit codes, two rescoring steps, and an exact scan for 10,000 permitted records or fewer | HNSW |
| Text and sparse | One block layout for postings, with bounds that hold for any BM25 statistics | Scores fixed when indexing |
| MaxSim | Reranking only | A multi-vector index |
| Ontology | Type hierarchies, inverse relations, and chains followed while a query runs | Storing every implied fact |
| Graph | Typed expansion when the query asks. Each relation is stored with the node it leads to | Always-on expansion |
| Permissions | Access lists, checked before scoring, with `strict` BM25 by default | A bitmap per group, labels on each record |
| Scaling | More namespaces, then up to 16 shards in one zone | Shards across zones |
| Language | Blood, with a supervisor and separate worker processes | One process |

## 2. IDs

| ID | Form | Seen by | Evidence |
|---|---|---|---|
| **Public ID** | Type and key. The client chooses the key. A relation's key is source, type, destination and an optional qualifier | Clients | Tested (S4) |
| **Generated key** | Derived from the request ID and the position in the request, if the client gives no key | Clients | Untested |
| **Record number** | 48 bits: 32-bit block and 16-bit slot, from one counter per namespace. Kept for life, never reused | Indexes | Tested (S4) |
| **Cluster number** | One counter per namespace, never reused. It always means the same centre | Indexes | Tested (S4) |
| **Commit number** (`seq`) | Rises by one with every root write | Clients, as a snapshot name | Tested (S7) |
| **Content version** | Per branch. Rises only when records or the ontology change, not when files are reorganised | Merges, approvals | Untested |
| **Request ID** and `base` | Random ID, and a committed `seq` the client has seen | Clients | Tested (S7) |
| **Object name** | `<ns>/d/<epoch>/<writer nonce>/<n>` | Storage | Tested (S7) |

- **A record number exists only once its commit has landed.** The `fast` log holds public IDs and never numbers. Tested (S8): keeping numbers in the log gave one number to two records.
- **Why keys come from the request ID:** a `fast` write can be confirmed and then retried with a new writer. A freshly generated key would name a second record.
- Merges match records by public ID, because two branches can know one record under two numbers. Tested (S4).

## 3. Stored objects

```text
root (changes)
 ├─ epoch, owner, seq, commit ID, format version, counters
 ├─ inline batches, references to large batches          ← the tail
 ├─ branches ──► snapshot manifest ──► parts, masks, cluster table, block table,
 │   (each with its merge base)        change lists, statistics, ontology
 ├─ retained snapshots ──► snapshot manifest
 ├─ access list table, group index, records restricted everywhere
 ├─ request ID pages, floor
 ├─ condemned lists, purges
 └─ replaced nodes with an open fast log, latest upload deadline
```

- **A snapshot** is a manifest plus the tail entries of its branch, up to one `seq`. The manifest is a tree of pages, so a commit rewrites only the pages it touched. Untested at full size.
- **The tail** holds committed batches that aren't folded into parts yet. Each entry belongs to one branch and lists the record numbers it replaces, so readers can hide old rows without a lookup.
- **Pages:** any root section over its inline budget moves into an immutable object, and the root keeps a reference. Pages follow the same clean-up rule as everything else.

| Part | Ordered by | Evidence |
|---|---|---|
| Vector clusters | Cluster. About 500 records, blocks of 32: record numbers, two factors, 1-bit codes. New and moved vectors go to small add lists | Tested at 150,000 vectors (S3). Add lists untested |
| 8-bit and float16 vectors | Record number, stored apart from the codes | Untested |
| Relations | Node and type, in both directions, with score. Each entry is stored on the shard of the node it leads to | Tested (S4) |
| Text postings | Term, in blocks. Each posting has a record number, term frequency and field length. Each block keeps the (frequency, length) pairs that could score highest | Published (Lucene). Untested by us |
| Sparse postings | The same blocks, with an 8-bit weight per posting and the highest weight per block | Published. Untested by us |
| Token vectors for MaxSim | Record number, stored apart from everything else | Untested |
| Filters | Field and value, as bitmaps over record numbers. We need our own bitmap blocks, because `pkg/bitmap` can't read a stored one in place | Untested |
| Permissions | Record number → access list (ACL) number, and ACL → records. The ACL rules are stored once per namespace | Tested (S5) |
| Records | Record number, plus a key index by public ID | Tested in a prototype (S4) |
| Change lists | Commit. Changed record numbers, and the public ID of every deleted record | Tested (S4) |

All objects carry a length, checksum and format version.

**Tunable values are stored, not built in.** Every vector, posting and token block names its codec, and cluster size, code length and rescoring depth are settings kept with the data. A test that changes one of these numbers changes a setting, not the format.

**Why text blocks keep pairs, not scores.** `strict` gives each caller other word statistics, so a score fixed at indexing time would be wrong. BM25 always rises with frequency and falls with length, so the pairs give a safe upper bound for any statistics. [Lucene](https://cs.uwaterloo.ca/~jimmylin/publications/978-3-030-45442-5_3.pdf) stores pairs too, so that the scoring function can change at search time. Sparse weights come from the client's model and need no statistics.

## 4. Write path

```mermaid
sequenceDiagram
  participant C as Client
  participant W as Writer
  participant S as Object storage
  C->>W: write, request ID, base
  W->>W: check ID, purges, ontology
  opt fast mode
    W->>W: sync to local log
    W-->>C: confirmed (fast)
  end
  opt batch over 32 KiB
    W->>S: upload batch
  end
  W->>S: PUT root, If-Match
  S-->>W: 200
  W-->>C: confirmed (durable)
```

1. **Accept.** Refuse the request if its `base` is older than `floor`, or if it touches a record that was purged after its `base`. If its ID is committed, return the old answer. **If its ID is in a batch that is still uploading, join that batch.** Tested (S8): checking only committed IDs applied a retry twice.
2. **Validate** against the newest root the writer has sent, then group.
3. **Commit** every 100 ms or so. Up to 32 KiB travels inside the root and costs one request. More is uploaded first and costs two. Estimated p99 is 284 ms and 447 ms (S7, from published S3 latency). **Not measured.**
   - **Storage check:** some S3-compatible systems accept a conditional write and ignore the condition, which would let a replaced writer overwrite newer data. So a namespace opens only after a startup check: a stale `If-Match`, a correct one, `If-None-Match` on an existing object, and 20 writers competing for one name. If any result is wrong, NormaDB refuses the storage. In [tests by another project](https://github.com/wisecom-oy/atlas/issues/915), RustFS 1.0.6 and SeaweedFS 4.55 behaved correctly, and Garage 2.1.0 and Ceph RGW 18.2.4 didn't. Untested by us.
   - **Durability:** `durable` is only as safe as the storage below it. On bare metal, that depends on how the storage copies data and syncs its disks, so gate C includes a power cut.
   - **Provider limits:** [Google Cloud Storage](https://docs.cloud.google.com/storage/quotas) and [Cloudflare R2](https://developers.cloudflare.com/r2/platform/limits/) allow one write per second to one object. There the interval is at least 1 s, and `durable` misses the 500 ms target. AWS documents [no such limit](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html) on its conditional writes page, but we haven't tested it.
4. **Fold** in the background: turn the tail into parts and assign vectors to clusters. Until then, tail vectors are searched exactly.

| Mode | Confirmed when | What can be lost |
|---|---|---|
| `durable` (default) | The root write is known to be applied | Nothing. Tested and simulated (S7, S8) |
| `fast` | The write is on the local disk, and the writer proved its epoch less than *L* ago | Writes not yet uploaded, if the disk is lost **or the writer is replaced** |

**More about `fast`:**
- Unuploaded writes are visible only on the writer's node, and can vanish after a takeover. The reply says so and gives the upload lag.
- The reply has no commit number, so it can't be used as a `base`.
- Branches, merges, purges, permission rules and ontology changes are always `durable`. They first upload the log.
- Confirming stops when the upload lag passes its limit.

## 5. Commit rules

Tested and simulated in S7 and S8 unless marked.

- One root write is in flight at a time, always with `If-Match`.
- **Any reply but `200` is unknown.** Read the root from the origin. If it carries my commit ID, it was applied. If it is unchanged, send the same bytes again. If anything else is there, stop.
- While the outcome is unknown, the writer gives up nothing. Tested (S8): deleting the output of a job whose commit timed out broke the next root.
- **New work starts from the newest root the writer has sent**, not the last one it saw confirmed. That root either lands, or the writer is replaced and its work is thrown away. Tested (S8): a job started from the older root copied purged data, or outlived a dropped branch.
- Before sending, the writer decodes the new root again and checks its size and references. Untested.
- **Background jobs claim what they touch.** An object can be the input of one job at a time. A cluster that is being split accepts no new vectors. A commit keeps only rows that are still live, so later updates win. Tested (S8).
- Job results, condemned lists and pages travel with the next user commit, and cost no extra root write while the namespace is busy.

### Failover

1. A new writer overwrites the root with a higher epoch, then loads state from **that** root.
2. It rebuilds the request ID table, and accepts writes.
3. Jobs of the old writer are lost. Their output becomes garbage.
4. If the old writer used `fast`, the root records its node as **open**. When that node returns, it reads the root, stops confirming, drops what is committed or purged, and reports the rest. An operator imports or discards those writes. Imports keep their request ID, and get new record numbers. While such a log is open, time doesn't raise `floor`, so a late import can still tell what was applied. Only the limit of 4 million IDs does.

A restart on the same node takes a new epoch too, and replays its local log if nobody took over in between.

## 6. Clean-up

S4 and S7 had different rules. This one replaces both. Tested and simulated (S8).

**The reference rule:** a commit may add a reference only to
- an object its writer uploaded in this epoch and has never referred to or given up, or
- something the replaced root already reaches.

So once an object is unreachable, it stays unreachable. A scan for dead objects may take minutes and use an old root, and its result is still right.

**The clean-up rule:**
1. **Find.** An object is dead if the root doesn't reach it and it isn't pending. *Pending* means an input or output of the writer's own running jobs and uploads.
2. **Condemn.** The writer adds dead objects to the root in a commit.
3. **Wait** *W*. A process counts from when it first saw the entry, with its own clock.
4. **Delete.** Any process may do it, any number of times. The entry goes once the object is gone.

**What the root reaches:** every branch, its merge base, every retained snapshot, the last snapshot of a dropped branch that one of these needs for its current ACLs, the tail, change lists still needed for a merge, the current ACL table, all pages, and everything that a kept backup copy of the root reaches.

| Case | Result |
|---|---|
| Branch creation, retained snapshot | Refers only to what is reachable now. "Branch from yesterday" needs a snapshot retained yesterday |
| Compaction, splits, resharding | Outputs are new, and inputs stay pending until the job ends |
| Failover | The new writer inherits every reference. The old writer's unfinished uploads aren't pending any more, so they are dead |
| Uploaded, never committed | Found by listing the bucket, then condemned like the rest. A copy that lands late is found by a later scan |
| Cancelled job | Its output stops being pending |

**Leases.** Leases aren't stored in the root.
- A reader may use a snapshot for *L* = 60 s, counted from when it **sent** the request for that root. *W* is *L* plus a margin for clock drift. Clocks never need to agree.
- It must check the lease before it answers. After that, the query fails with "snapshot expired", never with a partial result.
- Asking the root again starts a new lease only for the new snapshot. Tested (S8).
- Anything longer, such as an export or a backup, creates a retained snapshot with an expiry time.

**Why S7's rule wasn't enough:** it deletes an unreachable object of an older epoch at once. After a takeover, that breaks queries already running. Tested (S8).

## 7. Purge

A purge permanently removes records, for legal requests. Tested and simulated for one purge (S8), except where marked.

1. **Hide.** One commit adds the purge to the root. It strips the records from inline batches in the same write, on every branch, and cancels running jobs.
2. **Tombstone.** The purge keeps record numbers and keyed hashes of the public IDs, not the IDs. Writes with an older `base` that touch them are refused, also by a replaced node that knew of the purge. The tombstone stays until `floor` has passed the purge and no `fast` log is open.
3. **Rewrite.** Every part, change list, index page, ACL column and root backup that holds the records is rewritten without them. Affected centres and statistics are recomputed. *Untested.*
4. **Delete** the old objects through normal clean-up.
5. **Complete** only when all of these hold:

| Condition | Because |
|---|---|
| A bucket listing finds no object that may hold the records, including unfinished multipart uploads, and versioning is off | A plain delete [keeps the data](https://docs.aws.amazon.com/AmazonS3/latest/userguide/DeletingObjectVersions.html) in a versioned bucket, and unfinished uploads [never expire](https://docs.aws.amazon.com/AmazonS3/latest/userguide/mpuoverview.html) |
| No earlier upload can still land. Known uploads have ended, and the credentials of replaced writers and lost jobs have expired | Uploads aren't fenced by the epoch. On AWS, [temporary credentials](https://docs.aws.amazon.com/STS/latest/APIReference/API_AssumeRole.html) last at least 15 minutes. With permanent keys, an operator must confirm that the old process is gone |
| Every reader lease from before the purge has ended | Block caches still hold the old blocks |
| The writer's log is erased, **after** the purge commit has landed | Erasing it earlier can lose confirmed writes |
| Every open node has returned, or an operator declares its disk destroyed | Its `fast` log may hold the records |

- The purge reports `hidden` one lease after its first commit, and `complete` at the end.
- **Caches:** a reader drops blocks of condemned objects each time it reads the root. A node that was switched off cleans its NVMe cache before serving. *Untested.*
- **Buckets with versions:** creating a namespace is refused if the bucket has versioning (on or suspended) or Object Lock. If someone turns either on later, a purge stops at `hidden`, raises an alarm and never reports `complete`. Root backups replace versioning as the protection against damage. Untested.
- **Lost disks:** an operator with a separate right may declare a node's disk destroyed. The purge record keeps who did it and when, and the purge then reports `complete (declared)`, not `complete`. Untested.
- **A purge can't reach** exports, bucket replicas, disk images, or a switched-off node's disk.

## 8. Branches and merges

- A branch is one row in the root. Its inline tail is folded or uploaded first, so the row refers only to finished objects. No stored record is copied. Tested (S4, S8). Without that step, the branch lost those writes.
- **Dropping a branch keeps its request IDs.** Otherwise a late retry is applied to a new branch of the same name. Tested (S8).
- Each branch row has an incarnation, so a job can't commit to a later branch with the same name.
- Merges run only between a branch and its parent. They match by public ID, compare three ways, and check the rules that the changes touch. Tested (S4): about 16 lookups per changed record.
- **An approval covers two content versions.** Folding, compaction and cluster splits don't change them. Tying approval to exact heads, as S4 does, would cancel approvals every few seconds in a busy namespace. Untested.
- A merge keeps the target's clusters and inserts the changed vectors there.
- **Ontology rules** may look at a record and its direct relations. Rules that need a graph search, such as "no cycles", aren't supported, because a merge couldn't check them from its changes.
- A purge can leave a record without a required link. It is flagged, and stays readable.

## 9. Vector clusters

- Search: 1-bit codes, then 8-bit rescoring of 100 to 200, then float16 rescoring of 40. Recall was at least 0.957 at 150,000 vectors (S3). **1M is not measured.**
- A split writes two new clusters with new numbers and changes only this branch's table. Retained snapshots and other branches keep the old one. Tested (S4).
- Moving a vector adds the new entry and masks the old one in one commit.
- Two jobs, moves and updates together never lost or repeated a vector. Tested (S8), on one branch.

## 10. Queries

One request runs against one snapshot.

1. **Pin a snapshot.** By default, a reader checks the root about once a second. A `latest` read checks it for this query, and a client can ask for "at least commit N". If a reader can't check for 5 s, it starts no new query in a namespace that uses ACLs, because it could miss a revocation. A namespace without ACLs goes on until its lease ends.
2. **Scope.** Turn the caller's groups into the set of permitted ACLs, and combine it with types, time and filters.
3. **Search** vectors, text and exact aliases, plus the tail exactly. Each record's ACL is checked **before** scoring.
   - Up to 10,000 permitted records: list and scan them all. Above that: use clusters. Tested at 150,000 (S3).
4. **Expand**, only if the query asks for it (S1).
5. **Fuse** with reciprocal rank fusion, or with linear weights from the client (S1).
6. **Rescore, assemble,** check the lease, answer.

**What the query accepts**

| Input | Rule | Evidence |
|---|---|---|
| `expand` | Off by default. One or two hops, or PageRank | Tested on synthetic questions (S1) |
| `answer_types` | A set of types, each with an optional weight. A strict filter only if asked for | Filter tested (S1). Weights untested |
| `relation_weights` | From the ontology, with a per-query override | Tested (S1) |
| `fusion_weights` | Optional. Trained outside NormaDB | Tested (S1) |
| Intermediates | 100 by default, at most 1,000 | Tested: 30 to 1,000 gave the same recall (S1) |
| Relations per node and type | The best *L* that the caller may see | Tested (S4) |
| Relations read per query | 100,000 visible ones by default, then the answer is marked incomplete | Untested |
| `follow_chains` | Off by default. Follows a relation that the ontology marks as a chain, 5 steps by default and 10 at most | Untested |
| Deadline | 30 s at most, so it always ends within a lease | Untested |

- **Hidden relations never count towards a limit.** Counting them would change results and reveal them. They cost only time, which the deadline bounds.
- **Degree:** expansion divides by the square root of a node's relation count per type. S5 allows only visible relations in that count, and the relations are spread over shards. So each shard returns its visible count with its best *L*, and the coordinator adds them up. This needs no extra round trip, but each shard must walk a hub's whole list. Untested.
- **Chains** let a search on a division find the teams in its departments. They are worked out while the query runs and never stored, so writes and merges don't change. Every step checks permissions, and a step the caller may not see ends that path. Each entity is visited once, so a loop in the data can't run forever. The result shows the whole path, because the implied link has no source of its own. On shards, each step costs one round trip, so chains longer than two steps are **outside the 25 ms target**.
- **PageRank** first collects a bounded neighbourhood, then iterates on one node. This avoids a round trip per iteration. Untested.

### Latency budget

For 1M vectors on one node with a warm cache. Vector and text search run in parallel. The limits are ours, and p99 values don't simply add up, so only a full test can confirm the total.

| Step | p99 budget | What we know |
|---|---|---|
| Scope | 2 ms | 0.6 to 0.7 ms with 200,000 ACLs, and 1.5 to 1.9 ms with 750,000, at 10M records and 1,000 groups ([engine](../bench/permissions/RESULTS.md)) |
| Vector and text search | 5 ms | Vectors: 2.0 ms at 150,000 (S3). **Text: 4.7 to 6.4 ms at 3M passages on four cores, with `strict`** (gate B) |
| Fuse, rescore, assemble | 3 ms | Not measured |
| **Without expansion** | **10 ms** | |
| Expansion | 15 ms | 11.7 ms on 16 shards, simulated (S4) |
| **With expansion** | **25 ms** | |

**Text search is close.** With block skipping and exact word statistics per caller, p99 is 2 to 3 ms at 1M passages and 4.7 to 6.4 ms at 3M, on four cores and one query at a time ([gate B](../bench/text/RESULTS.md)). The statistics take under 1 ms, because common words keep their counts per access list.

### Permissions

From S5, unless marked. Leak tests found no difference in 6 million answers from small random worlds. Two speed marks were **missed**: the permitted set takes 0.69 ms at p99 when records share ACLs, but 47.6 ms when almost every record has its own, and checks add up to 1.85× to expansion (at most 0.02 ms per query).

- **ACL rules belong to the namespace, not to a snapshot.** The root names the current table, so an edit applies to every branch and old snapshot at once.
- **`strict` BM25 is on by default** in a namespace that uses ACLs. The owner can turn it off, and `explain` then hides scores and word statistics.
- **Old snapshots show less, never more.** A record must be visible under its old ACL and its current one, both read with today's rules. "Current" means the head of the snapshot's own branch.
- **Deleted records stay visible in old snapshots** to callers who pass both checks. Their last ACL number is kept as the current one while a retained snapshot can show them. If a newer record has the same public ID, the caller must be allowed to see that one too. That still holds after the newer one is deleted, because a deletion must never give access. S5 hid deleted records instead, but then an old snapshot couldn't answer "what did the database say then?". To hide a record everywhere, restrict it in the root. To remove it, purge it. Random and short histories tested.
- **Dropped branches:** a retained snapshot keeps the last ACL numbers of its branch. If the parent has the record too, the parent's ACL must also allow it. **A branch created from an older snapshot follows the same rule while it lives**, or "branch from yesterday" would bring back yesterday's permissions. Random and short histories tested.
- **One case is open:** a branch may create a public ID that its parent deleted before the branch began. The two records have nothing in common, but an old snapshot still asks for the deleted one's ACL until a fold forgets it. That can only hide the new record, never show it.
- So the same query on the same snapshot repeats only with the same permissions.
- **A revocation reaches** new queries when the reader next checks the root, normally within a second and at most 5. Running queries finish with the table they started with. The timing rule is checked in every state of a small model.
- The coordinator sends the group list and the ACL table version to all shards. A shard that can't use that version refuses. Tested inside one process, not yet over the network.
- An unknown or unreadable ACL hides the record or fails the query. A group list over the limit is refused, never cut.

## 11. Shards

- A block of 65,536 record numbers belongs to one shard. All shards commit through the same root, so a snapshot is consistent across them.
- The coordinator sends the snapshot name to every shard, and each shard answers from exactly that one.
- Each hop asks all shards once and returns the same results as one shard. Tested (S4). Worst p99 for 16 shards in one zone was 11.7 ms, simulated.
- **Resharding** is a job. It writes new parts, and commits them with the new block table. Old snapshots keep their own table. Untested.
- All shards of a namespace stay in one zone, which on bare metal means one data center. Across zones, 16 shards took 15.03 ms at p99 against a budget of 15 (S4, simulated).
- A shard holds about 10M records, and a namespace at most 16 shards. S4 tested no more than 16, so larger data needs several namespaces.

## 12. Processes in Blood

| Process | Contents | If it traps |
|---|---|---|
| **Supervisor** | Starts and restarts the others, with growing pauses. No engine code | The operating system restarts it |
| **Engine** | HTTP, queries, the writer, block cache | Every namespace on this node pauses. The supervisor restarts it, and each writer takes a new epoch |
| **Worker** | Folding, compaction, splits, merge checks | The job is retried. Queries continue |

All three are the same program with different arguments. A trap in Blood ends the whole process ([L1](../spikes/02-blood-server/BLOOD-FINDINGS.md)), so crash recovery is a normal path. The supervisor and the split into processes are untested.

```text
HTTP workers ──► channel ──► scan pool (one task per core) ──► block cache ──► read pool ──► NVMe, bucket
     │                                                             ▲
     └──► channel ──► writer (one task per namespace) ─────────────┘
```

- **Reads** are positioned reads into our own block cache, because HTTP handlers can't hold memory maps. Speed matched C on data in memory. Tested (S2). Larger data and cold reads are not measured.
- **Handlers block** while they wait, so the HTTP pool is sized for waiting requests and the scan pool for cores.
- **Every scan block checks** the deadline and a cancel flag. Channel reads use timeouts, because a cancelled task doesn't wake them.
- **Request bodies** are limited to 8 MiB. Larger imports are split by the client.
- **Shutdown:** answer 503, finish running requests, commit the last batch, exit. Some clients still get a reset. They retry with the same request ID.
- **Repeated traps:** the engine notes running requests in a small file. After two crashes with the same request, it refuses that request. Untested.
- **Worker results** are checked for length and checksum before the writer commits them.
- Files, network, clock and randomness are Blood services, so the simulator can replace them.

## 13. Limits

The sizes are proposals, not measurements. A test encoded every section at its limit: 200,896 bytes, under the 256 KiB cap. It was written before S5 finished, whose references add a few hundred bytes.

| Limit | Value | When it is reached |
|---|---|---|
| Root size | 256 KiB | The commit is not built. The limits below should always act first |
| Inline batch, all inline batches | 32 KiB, 128 KiB | The batch is uploaded as an object, and folding starts |
| Large batch, references to them | 8 MiB, 128 | Writes wait, then get a "slow down" reply |
| Records not yet folded, per shard | 20,000 | Same. More would make exact search of the tail too slow |
| Changed branch rows in the root | 128 | They move to a page |
| Shards | 16, of about 10M records each | Resharding further is refused |
| Root backups | 24 hourly and 7 daily | The oldest goes first. Objects they reach are kept, so replaced data stays in the bucket for up to 7 days |
| Live branches | 1,000 | Creating one is refused |
| Changed and total retained snapshots | 64, 1,000 | They move to a page. At the total, creating one is refused. Expired ones go first |
| Condemned lists | 128, any length | Lists are combined, with the newest waiting time. Background jobs pause before an entry is ever dropped |
| ACLs per shard | 750,000 | A warning. Permitted sets then take over 2 ms for callers in 1,000 groups (S5, [engine](../bench/permissions/RESULTS.md)) |
| Groups per caller | 1,000 | The query is refused |
| Active purges | 16, any number of records | New ones are combined into the next purge |
| Request IDs remembered | 1 hour or 4 million | `floor` rises. Older retries get "expired, outcome unknown" |
| `fast` upload lag | 5 s or 64 MiB | `fast` waits for the upload. This also keeps `floor` moving |
| Open `fast` logs | 16 | New writers offer `durable` only |

**The bottleneck.** One namespace has one stream of root writes, shared by all branches and shards. With S3 latency as published, that is about 9 commits per second with small batches and 4.6 with large ones (simulated, S8). Batching hides this until **folding**, not committing, limits the write rate: when clients sent more than the assumed folding speed, the excess was refused and no limit was broken in 20 simulated loads.

- Many branches don't add speed. Each branch gets a fair share of a batch.
- The way out is more namespaces. Several writers per namespace would need a new design.

## 14. The combined model

Code: [`spikes/08-combined-model`](../spikes/08-combined-model/). `run.sh` rebuilds from nothing and reruns everything. Results are in [`results/`](../spikes/08-combined-model/results/).

**Main model.** One root, main, one branch, one retained snapshot, one reader, one purge, background jobs, takeovers, late uploads, lost replies and `fast` logs. Every state was checked in these runs, with 0 violations:

| Features on top of commits, clean-up and takeover | Requests, objects | States |
|---|---|---|
| None | 2, 4 | 48,591 |
| None | 3, 4 | 826,626 |
| Branch | 2, 4 | 455,951 |
| Retained snapshot | 2, 4 | 138,466 |
| Reader leases | 2, 4 | 250,665 |
| Purge | 2, 4 | 921,963 |
| `fast` writes | 2, 4 | 1,031,499 |
| Branch and retained snapshot | 2, 5 | 3,587,482 |
| Branch and leases | 2, 4 | 2,892,771 |
| Retained snapshot and leases | 2, 4 | 786,480 |
| Purge and leases | 2, 4 | 6,715,324 |

**Stopped early, no violation found:** branch, retained snapshot and purge (9,000,000 states), `fast` and purge (9,000,000), everything together (9,000,000 with 2 requests, 7,000,000 with 3). So **no run with all features together was complete.**

**Random histories** cover that gap: seeds 0 to 999,999, all features, 4 requests, 8 objects, 300 steps each. No violation. They include 498,777 completed purges, 4.5 million takeovers and 564,013 late uploads. At the end of each, clean-up ran until nothing was left, and no garbage or unfinished purge remained.

**Second model:** two background jobs at once, cluster splits, moves and updates. 379,437 states with 2 writes and 2,495,087 with 3, all checked, 0 violations.

**Planted bugs: all 28 were caught.** 22 of the 24 in the main model were caught by searching states, and 2 only by random histories (60,000 seeds each). All 4 in the second model were caught.

| Joint | Planted bugs |
|---|---|
| Commits and jobs | Root written without a condition. Output deleted after a timeout. Job started before a purge landed, or on a dropped branch\*. Folding brings back old rows. Retry accepted during an upload |
| Branches and the tail | Branch or retained snapshot forgets inline writes. Request IDs dropped with the branch |
| Clean-up | S7's rule as written. No waiting time. Scan forgets pending uploads, retained snapshots or late uploads\*. Branch from an unreachable snapshot. Lease renewed without reading the root |
| Purge | Forgets inline writes, late retries, late uploads, readers or a replaced node's log. A replaced node forgets the purge |
| `fast` | Record numbers kept in the log. Log erased before the purge landed |
| Two jobs | Fold or move into a cluster being split. Two jobs with one input. Old rows brought back |

\* Caught only by random histories. The dropped-branch bug showed in just 5 of 60,000 seeds, and the ignored late upload during a purge in 41, so rare bugs of this kind could still be missed.

One more planted bug, forgetting the request IDs of purged writes, did no harm, because the tombstone already refuses those retries.

**Flaws the model found by itself:** a retry accepted while its first copy was still uploading, and a replaced node that confirmed `fast` writes for a purge it already knew about. Both are fixed above.

All results are from a cold build: store and binary deleted, `BLOOD_QUERY_V2_COLD=1`, Blood 0.0.19.

**Not in the model:** permissions (S5's own test had one shard and no branches), two claimants at once and `floor` (both in S7), merges and several branches (S4), shards, resharding, real time, retained snapshot expiry, more than one purge, reader or late upload at a time, root pages, and damaged data. Background jobs run one at a time in the main model and two at a time in the smaller one.

## 15. Decisions and gates

### Decided on 2026-12-23

| # | Decision | Why | Reopen if |
|---|---|---|---|
| 1 | One commit stream per namespace is enough | Batching hides the commit rate, and folding is the likelier limit (section 13) | One namespace must take more writes than folding can handle |
| 2 | S3-compatible storage only. Bare metal comes first, with RustFS and SeaweedFS as the systems we test. AWS S3 follows. Google Cloud Storage and R2 work with commits of 1 s or more | Product choice: bare metal first, and object storage over local disks or built-in replication. One storage design to build and test. The cost: even one server needs a second system | Customers refuse to run object storage. Storage access is behind one interface, so a local-disk version could be added |
| 3 | No replicated log | Not needed for a 500 ms target | Gate C misses, or confirmed writes must return in a few ms and survive a lost node |
| 4 | `strict` BM25 by default with ACLs | The default leaks how common a word is in hidden text | Gate B shows that it breaks the text budget |
| 5 | No multi-vector index. MaxSim reranks 50 to 200 candidates | The spike plan allows an index only with proof of 2 points of nDCG@10, and there is none. Published results are mixed: [one study](https://arxiv.org/abs/2601.05200) reports comparable or better quality at over 24× the speed when a learned sparse search feeds the reranking. [Another](https://arxiv.org/html/2404.14989v1) finds that reranking BM25 results alone falls short of the best quality | Spike 6 measures a gain of 2 points. An index would be a new kind of part |
| 6 | Text and sparse postings share one block layout | One reader and one compaction path. [Published work](https://arxiv.org/html/2405.01117) shows that small blocks with 8-bit maxima are fast for sparse vectors | Gate B |
| 7 | No bucket versioning. An operator may declare a lost disk destroyed | A purge must be able to finish, and must say on whose word (section 7) | A customer must have versioning |
| 8 | 24 hourly and 7 daily root backups | The same 7 days as hourly copies for a week, but far fewer replaced objects are kept | Storage cost is too high |
| 9 | All shards in one zone, at most 16 | Section 11 | A namespace needs over 160M records, or must survive the loss of a zone without a pause |
| 10 | A purge may leave a record without a required link, flagged | A data rule can't block a legal deletion | |
| 11 | A merge needs new approval if its target's content changed | Reviewers approve a result, not only a change | Busy branches can't get merges through |
| 12 | Deleted records stay readable in old snapshots | Otherwise history is incomplete (section 10). Product choice | The leak test finds a way around it |
| 13 | Accept spike 5's two missed speed marks | Checks add at most 0.02 ms per query. The permitted set stays under 2 ms up to 750,000 ACLs per shard, which is now a limit (section 13). The pass marks themselves don't change | Real data has more ACLs per shard |
| 14 | Retest spike 3's missed update mark in gate A, with more queries | It missed by 0.2 points on 200 queries, too few to tell | |
| 15 | Chains are followed at query time | [Stardog](https://docs.stardog.com/inference-engine/) and [Neo4j's add-on](https://neo4j.com/labs/neosemantics/5.14/inference/) also reason at query time. [GraphDB](https://graphdb.ontotext.com/documentation/11.5/reasoning.html) stores implied facts and warns of slower loading | Common chains are too slow. Then precompute them per snapshot |
| 16 | A namespace holds up to about 160M records | [Onyx](https://docs.onyx.app/deployment/getting_started/resourcing) plans for 200 to 1,500 passages per employee per year. At about 5 relations per passage, 160M records hold some 20 to 25M passages (our estimate) | Customers extract far more relations per passage |

Settled earlier: `durable` is the default, and learned fusion weights are an optional client input.

### Gates

The decisions above rest on small tests, simulations and published results. Each gate names what must not be fixed until it passes. **None has passed.**

| Gate | Test and pass mark | Blocks | If it fails |
|---|---|---|---|
| **A. Vectors** | Spike 3's pass marks at 1M, then the winner at 10M | Vector part format | Change the stored settings first. If clusters themselves fail, redesign section 9 |
| **B. Text and sparse** | Block skipping with `strict`, at 1M passages, within 5 ms p99, then at 3M. Then the rest of spike 6 | Posting and token formats | Run terms on several cores, then reconsider `strict` as the default |
| **C. Real storage** | Spike 7's pass marks on RustFS and SeaweedFS on bare metal, with rapid overwrites of one object, lost replies, a storage server that stops, and a power cut. AWS S3 afterwards | Commit protocol | Numbered slots listed in the root (S7, alternative B) |
| **D. Blood** | Spike 2's 8-hour run, and data larger than memory | Release. It doesn't hold up building the engine | Narrow the design or wait for fixes, as spike 2 says. The file format doesn't depend on Blood |
| **E. Folding** | A prototype that shows the real rate | The limits in section 13 | Lower the limits, or fold on several workers |
| **F. Ontology** | At least 500 human questions, single-hop questions with vectors, and a graph **extracted from text**. Spike 1 used a curated graph only, but company documents won't come with one | Any claim about ontology-aware ranking. **It doesn't block the engine**, because expansion is optional | The ontology keeps filters, answer types and data quality, and the vision's position changes |
| **G. New rules** | The leak test and models, extended to every rule marked *untested* in sections 7, 8, 10 and 19 | Release | Return to S5's stricter rule for deleted records |

**Order:** B and A first. Text search matters most to company search and has the largest gap, and A can change the vector format. Then C, which now needs servers but no cloud account, and E. D can run at any time before the release. Until then, building on Blood is an accepted risk. F can run beside any of them, and should finish before we claim that the graph helps company search.

**Safe to start now,** because no gate changes it: the benchmark suite, the ontology compiler, the simulated object store, the S3 client and the query API.

## 16. Invariants

"Models" means bounded models and random histories.

| # | Invariant | Checked in |
|---|---|---|
| 1 | The root changes only by a conditional write. Its epoch never falls, and a replaced writer never changes it | S7, S8 models |
| 2 | Every confirmed `durable` write is in every later root, unless purged | S7, S8 models |
| 3 | A request is applied at most once, also after a lost reply, a dropped branch or a takeover | S7, S8 models |
| 4 | A commit adds references only to its writer's new uploads, or to what the replaced root reaches | S8 model |
| 5 | Everything the root reaches exists, matches its checksum and isn't condemned | S4, S7, S8 models. Checksums: S7 only |
| 6 | No object is deleted while a lease from before its condemnation is running | S8 model |
| 7 | Inputs and outputs of a running job are never condemned | S4, S8 models |
| 8 | Once faults stop, all garbage is deleted and every purge finishes | S7, S8 random histories |
| 9 | A snapshot shows each of its records exactly once, in the right version, and nothing else | S4, S8 models |
| 10 | Branches and retained snapshots never refer to inline batches | S8 model |
| 11 | A record number never means two records, and is given out only by a commit | S4, S8 models |
| 12 | A cluster number never means two centres | S4 model |
| 13 | Every live vector is found exactly once, in the tail or in a current cluster | S4, S8 models |
| 14 | Reorganising one branch changes nothing on another | S4 model |
| 15 | A merged graph obeys every ontology rule | S4 model |
| 16 | A merge applies every one-sided change and reports every conflict | S4 model |
| 17 | Checking only the changes gives the same answer as checking everything | S4 model |
| 18 | A merge commits only if both content versions are the approved ones | Untested |
| 19 | Expansion results don't depend on the number of shards | S4 test |
| 20 | From the first commit of a purge, no newer root shows the record | S4, S8 models |
| 21 | After a purge is complete, no stored object, live reader or known log holds the record | S4, S8 models |
| 22 | A confirmed `fast` write is committed, on a disk, reported or purged. It never vanishes silently | S7, S8 models |
| 23 | A replaced writer stops confirming `fast` writes within *L* | S7 simulation |
| 24 | The root never exceeds its cap | S8 size test |
| 25 | A query answers from one snapshot, within its lease, or fails | Untested as a whole |
| 26 | An answer is the same as if hidden records had never existed, with `strict` on. Known exceptions: timing, cluster shapes, and refused writes | S5 test, with exact vector search |
| 27 | An old snapshot never shows more than current permissions allow | Leak test on the engine's own permission code, with deleted records and branches. Not yet on whole answers |
| 28 | All shards of a query use one snapshot and one ACL table version | The leak test catches a shard with an older table. Untested over the network |

## 17. Failures

| Failure | What happens | What is lost | Recovery |
|---|---|---|---|
| Engine traps or is killed | All its queries and unconfirmed writes stop | Nothing confirmed. `fast` writes are in the local log | The supervisor restarts it. Each writer takes a new epoch and replays its log. Clients retry |
| Worker traps | The running job stops | Its output | The writer drops the job and starts it again. The output is cleaned up |
| One request traps the engine repeatedly | The node keeps restarting | Availability | The request is refused after two crashes |
| Writer's node is lost | Writes stop until a takeover. Other readers continue | `durable`: nothing. `fast`: writes not uploaded | A new writer claims the root |
| Writer pauses, is replaced, and wakes up | Its root write fails, and it stops. It may confirm `fast` writes for up to *L* | Those `fast` writes aren't committed | They are reported when it reads the root |
| Two nodes claim at once | One wins. The other sees a higher epoch and stops | Nothing | None needed |
| The reply to a root write is lost | The writer reads the root, and repeats the same bytes if it is unchanged | Nothing. Commits wait meanwhile | Automatic |
| Bucket unreachable or throttled | No `durable` commits. `fast` goes on until its lag limit. Running queries finish within their lease. New ones stop after 5 s, or at the end of the lease in a namespace without ACLs | Nothing | Commits and queries resume |
| Upload lands after its writer was replaced | An object that nobody refers to | Nothing | A scan condemns it. A purge waits for it |
| Reader pauses past its lease | The query fails with "snapshot expired" | That query | The client retries |
| Clocks jump or disagree | Nothing. Only elapsed time is used, on one machine at a time | Nothing | None needed. Badly wrong clocks make the bucket refuse signed requests |
| Local disk full | `fast` stops confirming. Caching stops | Nothing | Writes continue as `durable` |
| Local disk lost | The cache is empty | `fast` writes not uploaded | The cache fills again |
| Stored object damaged or missing | The checksum fails, and queries that need it fail | That object's data, unless the bucket has a copy | Alarm. Derived parts are rebuilt from records. Records come from a backup |
| Root damaged by a software fault | Writes stop | Commits since the last root backup, up to one hour | An operator restores a copy, with a higher epoch and all counters moved forward. Its objects still exist, because backup copies count for clean-up. *Untested* |
| Shard node lost | Queries that need it fail or wait | Nothing | Another node loads the shard from the bucket |
| Folding or compaction falls behind | Limits are reached, and writes slow down | Nothing | Writes speed up as it catches up |
| Takeover during a purge | The purge is in the root, and the new writer continues it | Nothing | Completion waits for the old writer's credentials and log |
| SIGTERM | The last batch is committed. Unread requests are reset | Nothing confirmed | Clients retry with the same request ID |

## 18. How the conflicts were settled

| Conflict between spikes | Result |
|---|---|
| S4 condemns, S7 deletes by epoch | Condemn, wait, delete. S7's reasoning shows why an old scan is safe (section 6) |
| S7: "only refer to objects of this epoch", against branches, snapshots, failover | The wider reference rule (section 6). S7's `retired` list is gone |
| Everything lives in one root | Budgets and pages (section 13). Leases left the root |
| S7: "committed data only grows", against purge | It grows except for purged records |
| Branch rows refer to manifests, but recent writes are inline | Fold or upload first (section 8) |
| S4 ties credentials to an epoch, but a job cancelled in the same epoch can upload late too | A purge waits for both (section 7) |
| S4 approval of exact heads, against constant folding | Content versions (section 8) |
| S1's limit on edges, against S4's visible-only limit | Only visible relations count (section 10) |
| S1 needs a node's degree, S4 spreads its relations, and S5 allows only visible ones | Shards return visible counts, and the coordinator adds them (section 10) |
| S3 scans with a record bitmap, but S5 found that building one is too slow | The scan looks up each record's ACL |
| S5 rules apply at once, against immutable snapshots and 60 s leases | The table hangs off the root, not the snapshot. Readers stop starting queries after 5 s without a root check (section 10) |
| S7 allows large batches to pile up, but S3 searches new vectors exactly | A limit on unfolded records (section 13) |
| S2: one trap ends the process, against one writer per namespace | Workers in their own process. Every restart is a normal takeover (section 12) |
| S5 hides deleted records in old snapshots, but the vision promises "what did the database say then?" | They stay visible under their last ACL (section 10) |
| S5's `strict` changes statistics per caller, but fast text search relies on precomputed bounds | Bounds from (frequency, length) pairs (section 3) |
| Queries could go on from cache for a full lease, but a revocation must arrive within 5 s | Only namespaces without ACLs go on (section 10) |

## 19. Around the engine

First users are **company search and Q&A teams** that run NormaDB on their own servers. Everything here is part of the single release, and all of it is untested.

```mermaid
flowchart LR
  F[JSON Lines, CSV, Parquet] --> T[SDK and helpers]
  O[OWL, RDF] --> T
  M[Customer's AI model] <--> T
  T --> P[Proxy: TLS and sign-in]
  U[Web interface] --> P
  P --> E[NormaDB nodes] --> S[(S3-compatible storage)]
```

| Part | What it does | What it doesn't do |
|---|---|---|
| **Search API** | JSON over HTTP. One request combines text, vectors, filters, expansion and chains | No graph query language |
| **SDKs** | Python and TypeScript, thin layers over the API | No logic that the API lacks |
| **Import and export** | JSON Lines, CSV and Parquet. The engine reads JSON Lines, and the Python SDK converts the other two, so the engine needs no Parquet reader | No PDF or Word files, and no connectors. Customers extract the text |
| **Ontology import** | Converts OWL and RDF to our schema file: classes, subclasses, properties, inverses and chains. **It lists every rule it can't convert** | No changes to a live ontology without review |
| **Embedding helper** | In the SDK. Calls the model the customer chose, for writes and queries, and records its name and version | The engine never calls a model |
| **Extraction helper** | In the Python SDK. Uses the customer's model to find entities and relations in text | It never writes to `main` |
| **Web interface** | Explore the graph, see why a result was found, review and merge branches | No editing of facts or of the ontology |

- **OWL means something else by domain and range.** There, they let a reasoner conclude a type. Here, they reject a wrong write. The importer reports each one, so that nobody is surprised by refused data.
- **Extraction** finds only the types and relations in the ontology. Open-ended extraction can make [2,300 to 4,000 links per 10,000 tokens](https://arxiv.org/pdf/2506.05690), which would pass the size limit long before the text does. Each fact links to its passage and carries a confidence.
- **Reviewing a first import:** nobody can check millions of facts one by one. The helper sorts them by type and confidence, the reviewer checks a sample of each group, and accepts or rejects the group. How well this works must be measured.
- **Sign-in:** the engine doesn't store users. The proxy signs people in with the company's own identity provider, and passes the user and their groups to NormaDB. The engine accepts these only from the proxy. Applications that call the API directly send the group list themselves (section 10). A missing or shortened group list is refused where it can be detected.
- **The web interface** uses the public API with the user's own permissions, and has no other access. It ships inside the binary as static files. Merging needs the right to see every changed record.
- **Hosted service, later:** nothing is built for it now. Three things keep the way open: customers never share a namespace, usage is counted per namespace, and nodes keep no state that can't be rebuilt from storage, except the `fast` log.
