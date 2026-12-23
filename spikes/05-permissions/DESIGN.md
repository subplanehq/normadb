# Permissions

Status: design for spike 5. The [decision record](../../docs/spikes/05-permissions.md) has the verdicts, and [PROTOCOL.md](PROTOCOL.md) the test setup.

## 1. The three options

| | Stored | Good | Bad |
|---|---|---|---|
| **A. A bitmap per group** | Group → records | Fast checks once built | Building takes too long for callers in many groups. Moving a record to another set of groups edits a bitmap for every group |
| **B. Labels on each record** | Record → groups | Nothing to build. Stored this way by [Turbopuffer](https://turbopuffer.com/docs/permissions) and [Qdrant](https://qdrant.tech/documentation/guides/multiple-partitions/) | Every check walks a list. A rule change on a folder rewrites all its records |
| **C. ACL numbers** (chosen) | Record → ACL number, and ACL → groups | Small sets to build. A folder's rule changes in one place | An extra lookup per check. Gains little if every record has its own ACL |

An **ACL** (access list) is a set of allowed groups and a set of denied groups. C is the mix the spike asked for: a label on each record, and bitmaps per group over ACLs instead of records.

## 2. What is stored

| Part | Content | Where |
|---|---|---|
| **ACL table** | ACL number → allowed and denied groups | Once per namespace, named by the root. Copied to every shard |
| **Group index** | Group → ACLs that allow it, and ACLs that deny it | With the ACL table |
| **ACL column** | Record number → ACL number, 4 bytes, one page per block of 65,536 records | In the snapshot, on the record's shard |
| **ACL members** | ACL number → records, plus the record count, passage count and total passage length | In the snapshot, on the record's shard |
| **Relation entry** | The relation's own ACL number, in both copies of the entry | With the relation index |

- ACL numbers come from a counter in the root and are never reused. Number 0 means nobody.
- Equal rules may share a number or not. A folder normally gets its own number, so that its rule can change in one place.
- The destination's ACL number is **not** copied into relation entries. A copy would be faster (section 7), but moving one busy node to another ACL would rewrite all its entries, and a missed one would be a leak.

## 3. The check

1. The request carries the caller's **group list**. NormaDB doesn't store who is in which group. The application flattens nested groups, as [Zanzibar's Leopard index](https://www.usenix.org/system/files/atc19-pang.pdf) does for Google.
2. Each shard unites the caller's allow sets, then removes the union of the deny sets. **Deny always wins.** The result is the set of permitted ACLs.
3. A record is visible if its ACL is in that set. A relation is visible if the relation and both its ends are.

**The rule is applied before anything is scored, counted or followed.**

| Stage | How |
|---|---|
| Vector scan | Look up the ACL of each record in a block of 32, before scoring. This replaces the ready-made record bitmap in spike 3 |
| 10,000 permitted records or fewer | List them from ACL members, then scan exactly. The planner can stop counting at 10,001 |
| BM25 | Skip hidden postings before scoring |
| Expansion, paths, PageRank | Check the relation, then the node it leads to, at every step. Limits and degrees count visible relations only |
| Metadata filters | Intersect with the permission check. Filters never replace it |

**Repeat callers:** when a permitted set is found in the cache, a record bitmap may be built for that caller (1.25 MB per 10M records). It gives the same answers with faster checks.

## 4. Changes, snapshots and time

| Change | What is written | Takes effect |
|---|---|---|
| Edit an ACL's rule | ACL table and group index | With the next commit, on **every branch and every old snapshot** |
| Give records another ACL | Column pages and ACL members, plus entries of changed relations | In the next snapshot of that branch |
| Restrict everywhere | A list of records in the root, checked like a running purge until every branch is rewritten | With the next commit, everywhere |

- **Old snapshots.** A record is visible only if the caller may see it under its ACL in the old snapshot **and** under its current ACL. A record deleted since is hidden. Otherwise, reading history would bring back lost access.
- **Fresh permissions.** Every commit returns its number. A request can say "at least commit N", and a reader that is behind catches up or refuses. This is Zanzibar's answer to the "new enemy" problem, where an old rule is applied to new content.
- **The same query on the same snapshot can now return less** after a permission change. The vision's repeatability rule needs "with the same permissions" added.

**Cache key:** snapshot, ACL table version and the exact sorted group list. The key never includes a user name. Entries are never updated, only dropped.

## 5. Branches, merges, purge and shards

- **Branches** share column pages like any other part. ACL rules are not branched, so an agent can't loosen a rule on its branch. Editing rules needs its own right.
- **Merges** treat a record's ACL number as a property. Different edits conflict, even if one is stricter. The diff marks every change that gives someone new access.
- **Reviewing a merge** needs the right to see every changed record. A partial diff would have to say that something is missing, which is a leak, or stay silent, which is unsafe.
- **Purge** also removes the record from the column and ACL members, and recomputes the totals. Group names are not stored, only group numbers, because names can be personal data.
- **Shards** each hold the whole ACL table and their own column pages. The coordinator sends the group list, not a bitmap. All shards must use the same ACL table version, or refuse.

## 6. Failing closed

| Case | Result |
|---|---|
| Record without an ACL, or with an unknown ACL number | Hidden |
| Empty group list | Sees nothing, not even public records. "Everyone" is an ordinary group |
| Unknown group in the request | Matches nothing |
| Group list over the limit | **Error. Never cut**, because a cut list can lose the group that a deny rule names |
| ACL table or column page can't be read | The query fails |
| Hidden record named by a client | The same answer as for a record that doesn't exist |

**Deny rules depend on a complete group list.** If the application forgets a group, an allow rule hides too much, but a deny rule shows too much. The documentation must say so, and recommend allow rules where possible.

## 7. Measured choices

10M records. "Shared" has 200,000 ACLs. "Independent" has 7.1M, so almost every record has its own.

| | A. Group bitmaps | B. Labels | C. ACL numbers |
|---|---|---|---|
| Build for a caller in 1,000 groups, p50 / p99: shared | 17.4 / 44.3 ms | 0.002 / 0.004 ms | **0.31 / 0.69 ms** |
| The same, independent | 15.9 / 67.7 ms | 0.002 / 0.007 ms | 11.3 / 47.6 ms |
| Expansion time against no checks, worst of 20 rows | 1.55× | 13.0× | 1.85× |
| Add a group to 1M records that share ACLs | 0.1 ms, 1.3 MB | 249 ms, 102 MB | 2.2 ms, 2.0 MB |
| Give 1M records in a run another ACL | 55 ms, 0.5 MB | 11 ms, 6.5 MB | **3.9 ms**, 6.2 MB |
| Give 1M scattered records another ACL | 173 ms, 63 MB | 252 ms, 96 MB | **8.1 ms**, 42 MB |
| Memory, shared / independent | 69 / 74 MB | 101 / 101 MB | 134 / 359 MB |

- A's build times use our own union (`world.blood`). `pkg/bitmap` took 56 ms and 95 ms at the median. A's memory is for `pkg/bitmap`.
- C's memory counts the column (40 MB), both directions of the ACL index, the ACL table and the copy in relation entries (48 MB).
- Change times cover building the new blocks in memory. Upload, relation entries and ACL members are not included.
- With 0.77M ACLs over 1M records, C took 1.2 ms at p99. So **the 2 ms mark holds up to about 750,000 ACLs per shard** for callers in 1,000 groups. Above that, use several cores (2.5 ms at the median for 7.1M ACLs) or the cache.

**Expansion, all variants.** The worst row is a narrow caller starting at a hub, except for the relation copy.

| Variant | Caller who sees everything | Worst row | Rows within 1.2× |
|---|---|---|---|
| Record bitmap | 1.05 to 1.10× | 1.55× | 17 of 20 |
| Relation's ACL number copied (chosen) | 1.47 to 1.85× | 1.85× | 10 of 20 |
| Both ACL numbers copied | 1.17 to 1.27× | 1.31× | 16 of 20 |
| Nothing copied, two column lookups | 1.66 to 2.14× | 2.42× | 9 of 20 |
| No set, test the groups at each check | 2.91 to 5.59× | 25.9× | 4 of 20 |

- In absolute terms, the chosen variant added at most 18 µs to a mean of 18 to 25 µs per query. The budget for expansion is 15 ms.
- Checking relations in batches of 64 helped at hubs only, and was slower on ordinary short lists.
- A scattered check costs 3 to 4 ns with a record bitmap and 8 to 10 ns through the column. That is about 1 ms per 100,000 vector candidates.
- Turning C's set into a record bitmap took 8.2 to 10.8 ms at the median on one core, and 2.0 to 2.2 ms on all cores. So it is only worth it for repeat callers.
- Listing up to 10,000 permitted records took 0.04 ms at p99 (shared) and 0.82 ms (independent).

## 8. Strict BM25

`strict` takes the passage count, average length and term frequencies from permitted passages only.

- Passage count and average length come from per-ACL totals. Old snapshots need a scan, because two ACLs apply to each record.
- Term frequencies need a pass over each query term's postings. Top-k pruning can't skip it.
- **Measured cost:** 1.1 to 1.5 ms at the median and up to 3.5 ms at p99, for 3M passages and 4 terms. Our plain search took 5 to 7.5 ms because it doesn't prune, so the relative cost will be higher in the real engine.
- **Effect on results:** the default gave the same top 10 in the same order for only 45% to 79% of queries. The first result was the same for 97% to 99%, and 97% to 99% of top-10 results were shared.

**What the default reveals.** [Wang and others](https://www.cs.princeton.edu/~lw19/pub/sp2017.pdf) showed that scores on a shared index reveal how many hidden documents contain a term, and that [hiding the scores isn't enough](https://stressattack.github.io). Elasticsearch [documents the same limit](https://www.elastic.co/docs/deploy-manage/security/limitations) for its document-level security. Qdrant can compute term statistics over a [chosen filter](https://qdrant.tech/documentation/guides/multiple-partitions/).

**Recommendation:** make `strict` the default in any namespace that uses ACLs, and let the owner turn it off. In default mode, `explain` must not show scores or term statistics.

## 9. Invariants

| # | Invariant | Checked by |
|---|---|---|
| P1 | A caller's answer is the same as if hidden records had never been stored, with `strict` on and outside section 10 | Leak test |
| P2 | Hidden and missing records give the same answer, errors included | Leak test |
| P3 | Deny beats allow, in every combination of groups | Leak test, build benchmark |
| P4 | A record without a usable ACL is hidden | Leak test |
| P5 | A permission change shows in the first query after its commit, with the cache on | Leak test |
| P6 | Reading an old snapshot never shows more than current permissions allow | Leak test |
| P7 | Hidden relations and nodes use up no limit, add to no degree and lie on no path | Leak test |
| P8 | No answer depends on a record number | Leak test: the reference has other numbers |
| P9 | A, B and C allow the same records | Build, expansion and change benchmarks |
| P10 | A cached set is used only for the same snapshot, ACL table version and group list | Leak test covers the version and list |
| P11 | "Restrict everywhere" holds on every branch and snapshot | **Not tested** |
| P12 | All shards of a query use one ACL table version | **Not tested** |
| P13 | The ACL number in a relation entry equals the one in the column | **Not tested** |

**Leak test:** 20,000 random worlds with up to 14 nodes, 24 relations and 5 snapshots gave 6 million answers. None differed from the reference, and a commit changed what a caller saw 113,077 times. One third of the answers were errors. All 21 planted leaks were caught, most of them in the first world. The test uses its own small engine, not the benchmark code.

## 10. What can still leak

| Channel | What it shows | Response |
|---|---|---|
| **Timing** | A query slows down with hidden postings, hidden hub relations and cache state. Not measured | Accept, and document it. Separate namespaces for data that must be isolated |
| **Default BM25** | How common a term is in hidden text. 99% of text answers in small random worlds had different scores, and 21% a different order | `strict` |
| **Clustered vector search** | Hidden vectors move cluster centres, so an approximate search can miss a different record. The leak test used an exact scan | Document it. An exact scan has no such effect |
| **Writes** | A public ID or unique value that a hidden record already holds is refused. So is deleting a node that a hidden relation still needs | Can't be avoided with one ID space. Writers are more trusted than readers. Use random IDs |
| **Commit numbers and operating metrics** | How busy the namespace is | Metrics need an operator right |
| **Derived data** | A visible entity whose name or properties came from a hidden passage | The client must give it a fitting ACL. NormaDB can't know |
| **Ontology** | Type and property names | The schema is visible to all callers |

## 11. Flaws found in our first drafts

| # | Flaw | Fix |
|---|---|---|
| 1 | Old snapshots kept old permissions, so time travel undid a revocation | Check both, section 4 |
| 2 | Rules stored in the branch would let an old branch ignore a revocation | Rules belong to the namespace |
| 3 | Reassigning a record on `main` doesn't reach other branches | "Restrict everywhere" |
| 4 | A group list that is too long was cut, which can drop a denied group | Refuse it |
| 5 | Strict BM25 used per-ACL totals on old snapshots, where two ACLs count | Scan there |
| 6 | With C alone, nothing could list a small caller's records quickly | ACL members |

## 12. Blood 0.0.19

No crash, wrong answer or stale build in this spike.

| # | Finding | What we did |
|---|---|---|
| 1 | `pkg/bitmap` united 1,000 groups 3 to 6 times slower than a union that goes block by block. It builds a new array for each pair of small sets, and has no union that delays counting | Wrote our own, about 50 lines |
| 2 | `pkg/bitmap` keeps its containers private and can't read a stored bitmap in place, so our union can't work on its data | NormaDB needs its own bitmap blocks for the file format too |
| 3 | We found no prefetch instruction in `std`, which could speed up the column lookup | None |
| 4 | `let w = out[0..1024]` on a `mut` slice gives a read-only slice. The compiler refuses writes to it | Index `out` directly. Only matters for removing bounds checks |

## 13. Not covered

- Reading the ACL table and column from disk or object storage, and several queries at once.
- Real permission data. How often records share an ACL is an assumption, and C depends on it.
- Changes to relation entries and ACL members, "restrict everywhere", and more than one shard or branch.
- Learned sparse vectors, which spike 6 defines. Any statistics they take from the collection need the same `strict` rule as BM25.
