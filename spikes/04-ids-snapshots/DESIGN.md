# IDs, snapshots, branches and shards

Status: design for spike 4. The [decision record](../../docs/spikes/04-ids-snapshots-branches-shards.md) has the verdicts. Section 10 lists the flaws we found, on paper and with the model.

## 1. Assumptions

| # | Assumption | If it is wrong |
|---|---|---|
| A1 | Expansion follows one or two hops, with a limit per node and relation type, and checks permissions at every hop. Relation weights may depend on the query (spike 1) | Weights per type don't touch stored order. A query-dependent order *within* a type would |
| A2 | Vectors live in clusters with a centroid, and codes are stored relative to that centroid. Clusters split, merge and hand over border vectors (spike 3) | Cluster sizes, code sizes and copies per vector can change freely. An HNSW-style index would need a new section 6 |
| A3 | One active writer per namespace, for all its branches and shards (vision, section 6) | The ID counter must hand out ranges to each writer |
| A4 | Object storage has strong reads after writes and [conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html) (spike 7) | The commit protocol must be redesigned |
| A5 | A record is an entity, relation or passage. About 10M records per shard | More shards |

## 2. IDs

| ID | Form | Who sees it |
|---|---|---|
| **Public ID** | Type + key. The client chooses the key, or gets a UUIDv7. A relation's key is source + type + destination + optional qualifier | Clients |
| **Record number** | 48 bits: a 32-bit block and a 16-bit slot | Indexes only, never clients |
| **Version** | Commit number that last wrote the record | Merge and diff |

**Rules**

- The namespace has one counter for record numbers. All branches and shards draw from it, so two branches can't get the same number.
- A record keeps its number for life, through updates, compaction, merges and resharding. Numbers are never reused.
- Deleting a record and creating it again gives a new number.
- One block (65,536 numbers) is one Roaring container. Each block belongs to one shard.
- The counter's position is saved with every commit. A new writer continues from the saved position, so restarts waste no numbers.

**Why not the alternatives**

| Option | Good | Why it lost |
|---|---|---|
| **A. Stable record numbers** (chosen) | Relations, bitmaps and clusters stay valid through compaction. One ID space for every index | Needs a number-to-row lookup in each segment. Long-lived namespaces get sparse blocks, at up to 2 bytes per set member |
| **B. Segment + row position**, as [Lucene](https://lucene.apache.org/core/9_11_0/core/org/apache/lucene/codecs/lucene99/package-summary.html) uses internally and [Lance](https://github.com/lance-format/lance/blob/main/docs/src/format/table/row_id_lineage.md) uses in its indexes | Densest and fastest to scan | Positions change in compaction. Every relation and cluster entry elsewhere that points at a moved record must be rewritten, on every branch. Lance is adding stable row IDs to its indexes for this reason |
| **C. Branch prefix + branch counter** | No shared counter | Limits the number of branches, and scatters each branch into its own sparse containers. With one writer, the shared counter costs nothing |
| **D. Public ID everywhere** | No mapping | 16 bytes or more per posting, and no bitmaps |

[Iceberg v3](https://iceberg.apache.org/spec/#row-lineage) and Lance also use one table-wide counter for stable row IDs. [Dolt](https://www.dolthub.com/blog/2023-10-27-uuid-keys/) shares its counter between branches for the same reason.

**The same public ID created on two branches** gives two record numbers. The merge detects this through the public ID. Equal records become one, and different ones are a conflict. The target keeps its number, and incoming relations are rewritten to use it. The source keeps its own number, so **two branches may know one record under different numbers**. Merges therefore always match records by public ID, never by number.

**Entity resolution** (two public IDs, one real thing) is a stored `same_as` redirect, so it can be undone. It never edits record numbers.

## 3. Storage objects

Everything except the root is immutable and has a name that is never reused.

```text
root ──► branch table ──► snapshot manifest ──► parts (records, vectors, relations, postings, filters)
  │                              ├──► masks (rows of a part that this snapshot hides)
  │                              └──► cluster table, ontology version
  ├──► retained snapshots
  └──► counter, epoch, condemned objects, purges
```

**Root:** one small object, replaced with a conditional write. It is the only commit point for all branches and shards.

| Root field | Purpose |
|---|---|
| Format version | Compatibility |
| Writer epoch, last commit token | Blocks replaced writers. The token shows whether a commit with a lost reply succeeded |
| Record number counter per shard, cluster number counter | Allocation |
| Branch table: name, **incarnation**, head, parent, **merge base**, last merged snapshot per direction | Branch heads. The incarnation separates two branches that reuse a name |
| Retained snapshots, reader leases | Roots for clean-up |
| Condemned objects | Decided for deletion and never usable again |
| Active purges | Records hidden at once, and purge progress |

**Snapshot manifest:** an immutable tree of pages, so a commit rewrites only the pages it touched.

| Manifest field | Purpose |
|---|---|
| Parent snapshots, commit number, epoch, time | History and merge bases |
| Ontology version, embedding models | Meaning of the data |
| Parts per kind and shard: size, checksum, format, block range, row count, statistics | What to read and what to skip |
| Mask per part | Deleted and replaced rows |
| Block table: block → shard | Placement. Old snapshots keep their own copy |
| Cluster table: cluster number → centroid, in pages | Vector routing |
| **Changed records per commit**: a bitmap, plus the public ID of every deleted record | Diff and merge without scanning |
| BM25 statistics, relation counts | Scoring and validation |

**Creating a branch** adds one row to the branch table. No part, mask or manifest page is copied.

**Alternative: one mutable manifest per branch.** Branches could then commit independently. It lost because a purge, a clean-up and the shared counter each need one decision across all branches, and separate manifests make those a multi-object transaction. The cost of our choice is one commit stream per namespace. Commits from all branches share it as a group.

## 4. Writes and compaction

- An update writes a new row with the same record number and masks the old row. Each live record has exactly one unmasked row.
- **Compaction doesn't renumber.** It copies live rows into new parts, and commits a manifest that swaps old parts for new ones. Older snapshots still list the old parts.
- While compaction runs, records may be updated or deleted. Its commit carries over every mask added since it started.
- A compaction job is tied to a branch incarnation. It is dropped if the branch is deleted or a purge starts.

## 5. Merges

1. **Change set.** Union the changed records of the source's commits since it was last merged into this target. Compaction commits change no records.
2. **Three-way comparison** per public ID and property, using base, source and target. Different edits of the same property conflict, as do edit against delete.
3. **Revalidation** of the merged result against the merged ontology.
4. **Commit** only if the target head is still the one that was checked. Otherwise repeat from step 2.

**Why checking the source's changes is enough:** the target was valid. A rule can only be broken in the merged graph if it involves a record the source changed. So each changed record triggers the rules it takes part in, and those are answered by index lookups:

| Rule | Lookup against the target |
|---|---|
| Endpoints exist and have an allowed type | Record by number, twice per changed relation |
| Deleted or retyped entity still in use | Its relation count, then only relations the source didn't delete |
| Cardinality and required links | Relation count per node and type, plus the source's difference |
| Uniqueness | The value in the unique index |
| Required properties, value types | The record itself |

- **The limit of this argument:** it holds for rules answered from a record and its direct relations. Rules such as "no cycles" would need graph searches, so the ontology must not include them.
- **If the source changed the ontology,** the target's changes are checked as well. If only the target did, the source's changes are checked against the new rules anyway. New rules also apply to every record of the changed types, as they do for any ontology deployment.
- **Merges run only between a branch and its parent**, in either direction. Two sibling branches merge through their parent. Each branch then has exactly one merge base, and one snapshot to retain for it. A branch with children can't be deleted before them.
- **Merge base.** After a merge, the base becomes the source snapshot that was merged. Each side also remembers its own last snapshot that went into the other, because the base alone doesn't show what the target still has to send back. Change lists outlive their snapshots until every such marker has passed them.
- **Settling a conflict writes a new version** of the record, even if one side wins unchanged. Later merges can then tell that decision apart from the old value.
- **Approval** covers one exact pair of source and target heads.

[Dolt](https://docs.dolthub.com/sql-reference/version-control/merges) also separates conflicts from constraint violations that appear only in the merged result. [Omnigraph 0.7.1](https://docs.rs/omnigraph-engine/0.7.1/src/omnigraph/exec/merge.rs.html) checks orphans, cardinality and uniqueness too, but by scanning whole tables.

## 6. Vector clusters

- A branch shares its parent's cluster table and vector parts until it changes them.
- Cluster numbers come from a namespace-wide counter and are never reused. A number always means the same centroid.
- **A split** creates two new cluster numbers and new vector parts, and removes the old number from *this branch's* cluster table. Other branches still list the old cluster and its old parts.
- Border vectors that move to a neighbouring cluster get a new entry, and the old entry is masked. SPFresh does the same with [version numbers](https://arxiv.org/html/2410.14452v1).
- Vectors written while a split runs are carried over in the same way as masks in section 4.
- **A merge of branches never merges clusters.** They are derived data. The target keeps its cluster table, and the source's changed vectors are assigned to the target's clusters. Mixing both tables would leave overlapping clusters.
- The cluster table is paged. With 20,000 centroids of 4 KB each, copying the whole 80 MB on every split would be too slow.

## 7. Shards

- Each block belongs to one shard. The shard's parts hold only what that shard serves.
- A lookup by public ID uses a key index split by hash of the public ID.
- One root commits all shards, so a snapshot is consistent across them without a distributed transaction.
- Resharding changes the block table and rewrites parts in the background. Record numbers stay the same.

**Where relations live.** Each relation is stored in two indexes, one per direction. **Each index entry sits with the node it leads to, not the node it starts from.**

| Option | Round trips per hop | Hubs | Permissions |
|---|---|---|---|
| **With the node it leads to** (chosen) | 1, to all shards | Spread over all shards | The destination is checked where it lives |
| With the starting node, as [TAO](https://www.usenix.org/system/files/conference/atc13/atc13-bronson.pdf) and [NebulaGraph](https://docs.nebula-graph.io/3.8.0/1.introduction/3.nebula-graph-architecture/4.storage-service/) do | 2 or more: read the list, ask each destination's shard if it is visible, repeat if too few are | One shard does all the work | The destination is remote |
| Copy destination permissions onto each relation | 1 | One shard does all the work | A permission change on a hub rewrites every relation to it |

- Spreading a hub's relations over machines is the idea behind [PowerGraph's vertex-cuts](https://www.usenix.org/system/files/conference/osdi12/osdi12-final-167.pdf).
- The relation's own permission and validity bits are stored with both copies.
- **Fixed meaning of the limit:** per node and relation type, take the first *L* relations the caller may see, by stored score, then by a hash of the relation's public key. Hidden relations don't use up the limit.
- Each shard returns its own best *L* and the coordinator keeps the best *L* overall, which is exact.

## 8. Clean-up, purge and failover

**Clean-up**
1. Find objects that no branch head, merge base, retained snapshot, lease or running job uses.
2. Add them to the condemned list with a root commit. From then on, no commit may refer to them.
3. Delete them after the reader lease time. Any process may do this step, at any time.

A reader whose lease has ended gets an error, never a partial result. Iceberg instead relies on a [waiting time](https://iceberg.apache.org/docs/latest/maintenance/) (3 days by default) and warns that a shorter one can delete files still being written.

**Purge**
1. The root commit that starts a purge hides the record on every branch and snapshot. Running jobs are cancelled.
2. Its relations are removed too. Records left without a required link are flagged, because a legal deletion can't be refused by a data rule.
3. Every part and change list that holds the record or its public ID is rewritten, for all branches and retained snapshots. Affected cluster centroids and statistics are recomputed without it.
4. Old objects are condemned and deleted, including [old object versions](https://docs.aws.amazon.com/AmazonS3/latest/userguide/DeletingObjectVersions.html).
5. The purge is complete when no stored object holds the record, reader caches have expired **and** no older writer can still upload. Storage credentials are therefore short-lived and tied to an epoch. On AWS the shortest [temporary credential](https://docs.aws.amazon.com/STS/latest/APIReference/API_AssumeRole.html) lasts 15 minutes, so a purge takes at least that long after a failover.

**Failover**
- A new writer raises the epoch in the root with a conditional write.
- An old writer's commit fails because the root changed. It must then read the root again, see the higher epoch and stop. It must never retry with its own cached counter.
- In `fast` mode, writes left on a failed node are submitted again by public ID. The record numbers in that log are ignored.

## 9. Invariants

| # | Invariant | Checked by |
|---|---|---|
| I1 | A record number never means two different records | Store model |
| I2 | Every record a snapshot should show has exactly one live row, with the right version. Nothing else is visible | Store model |
| I3 | No root refers to a missing or condemned object | Store model |
| I4 | A running job's output is never deleted before the job ends | Store model |
| I5 | From the first commit of a purge, no snapshot shows the record | Store model |
| I6 | After a purge is reported complete, no stored object holds the record | Store model |
| I7 | A replaced writer changes nothing that a snapshot shows | Store model |
| I8 | A merged graph obeys every ontology rule | Merge rules model, random histories |
| I9 | A merge applies every one-sided change and reports every conflict | Merge rules and merge base models, random histories |
| I10 | The incremental check gives the same answer as a full check | Merge rules model, random histories |
| I11 | Every live vector can be found through a live cluster. No stale entry is visible | Cluster model |
| I12 | A cluster number never means two different centroids | Cluster model |
| I13 | Reorganizing clusters on one branch changes nothing on another | Cluster model |
| I14 | Expansion results don't depend on the number of shards | Expansion test |

## 10. Flaws found

### On paper, before any code

| # | Flaw in the first draft | Fix |
|---|---|---|
| F1 | Two branches create the same public ID. After a merge, relations could point to the losing record number | Rewrite references inside the change set (section 2) |
| F2 | The merge base expires with normal retention, so the merge can't compare | Merge bases are clean-up roots |
| F3 | A compaction finishes after a delete and brings the record back | Carry over masks added since the start |
| F4 | A branch is deleted and its name reused while a compaction runs, and the job commits to the wrong branch | Branch incarnations |
| F5 | Comparing part lists to find changes makes a merge read everything that compaction rewrote | A bitmap of changed records per commit |
| F6 | A paused writer resumes its clean-up, lists the bucket and deletes files a newer writer just wrote. A conditional write doesn't protect a delete | Only condemned objects are deleted, and condemning needs a root commit |
| F7 | A compaction that started before a purge writes the purged record into a new part | A purge cancels running jobs |
| F8 | A paused writer uploads a part with purged data after the purge was reported complete. Uploads aren't fenced either | Short-lived credentials per epoch, and completion waits for them to expire |
| F9 | Applying the limit before the permission check lets hidden relations use it up, which loses results and leaks their existence | The limit counts visible relations only |
| F10 | With relations stored at the starting node, F9's fix needs repeated round trips for hubs | Store each entry with the node it leads to |
| F11 | Breaking score ties by record number gives different results after resharding or reloading | Break ties by a hash of the public key |
| F12 | A stricter ontology on one branch is never checked against new records on the other | Check both change sets when the ontology changed |
| F13 | Each restart of an idle namespace starts a new block and wastes most of it | Save the counter position in the root |
| F14 | Every vector split copies the whole 80 MB cluster table | Page the cluster table |
| F15 | A person approves a merge, and the target changes before it commits | Approval covers exact heads |


### Later, by the models, the prototype and a second review

| # | Flaw | Found by | Fix |
|---|---|---|---|
| F17 | A record created on both branches has two numbers. After a merge, one branch deletes it. The change list named it by a number the base doesn't know, so **the delete was silently lost** | Random histories compared with a full scan. The first run, an ordinary build of code since replaced, had 7 wrong merges in 1,800, some from this and the rest from a prototype bug with empty properties | Change lists keep the public ID of deleted records, and merges match by public ID |
| F18 | "Changes since the base" is undefined after a merge in the other direction, because the base is then on the partner's history | Writing the prototype | One marker per direction |
| F19 | With merges between any two branches, two people can settle one conflict in opposite ways. The next merge then drops one decision without a report | Merge base model, 7 commits | Settling writes a new version, and merges run only between parent and child |
| F16 | Change lists keep public IDs, which can be personal data | Second review on paper, after coding | Purge rewrites them too |
| F20 | Normal retention removes old snapshots, and their change lists with them. The next merge then misses those changes | Second review on paper, after coding | Change lists are kept until every marker has passed them |

The first store model also reported a lost record that isn't a design flaw. It reused a part slot while a job still remembered the old part. Real part names are never reused, and the model now follows that rule.

## 11. What the models leave out

- More than one branch besides main in the store model. The merge base model has three branches.
- Lost replies to a commit, reader leases measured in time, and purges across shards.
- Rules beyond those in the merge model, and entity resolution redirects.
- Personalized PageRank over shards. Each iteration needs one more round trip to every shard.
