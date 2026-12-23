# Spike 5 protocol

Written 2026-12-23, before any code ran. Later changes go in the log at the end.

## Data

10M records and 10,000 groups: 1M entities, 3M passages and 6M relations. Each relation is a record of its own and is indexed in both directions, so the graph has 12M entries. Seeds are fixed in the code.

| Item | Choice |
|---|---|
| Group popularity | Group *i* is chosen with weight 1/(*i* + 10), so a few groups are very large. Group 0 is "everyone" and is on 10% of ACLs |
| Groups per record | 1 to 5, mean 3 |
| Deny rules | 5% of access lists also deny one group |
| Graph | 4 relation types, power-law degree, and 5 hubs that together receive about 10% of relations |

An **access list (ACL)** is a set of allowed groups and denied groups. We don't know how often real records share one, so there are two shapes:

- **`shared`**: 200,000 ACLs, as when passages inherit from a folder. ACL sizes are skewed, and records with the same ACL come in runs with a mean of 20. 80% of relations take the ACL of their source node.
- **`independent`**: every record draws its own groups. This is the worst case for overlap, locality and sharing.

**Callers** are in 1, 10, 100 or 1,000 groups, plus "everyone". Groups are drawn without repeats, with weight equal to the square root of the group's popularity, because larger groups tend to have more members. 1,000 callers per size. A *mixed* row draws the size log-uniformly from 1 to 1,000.

## Candidates

| | Stored | Check |
|---|---|---|
| **A. Group bitmaps** | Group → records | Union of the caller's groups, as a record bitmap |
| **B. Labels** | Record → its groups | Test each label against the caller's groups |
| **C. ACL numbers** (the mix) | Record → ACL number, ACL → groups, group → ACLs | Union of the caller's groups over *ACLs*, then one lookup per record |
| **C on demand** | As C | The union over ACLs is skipped. Each check reads the record's ACL and tests its groups |

A runs with `pkg/bitmap` and with our own union, so that a slow library isn't mistaken for a slow design. Every candidate must give the same permitted set, and this is checked.

## How each frozen pass mark is judged

| Pass mark | Judged by |
|---|---|
| Building an uncached permitted set takes under 2 ms at p99 | **Building** starts with the caller's group list and ends when any record can be checked exactly in constant time. One thread. All stored structures are in memory, but 24 MB of other data is read before each build to push them out of the CPU cache. The mark must hold for callers in 1,000 groups, on both shapes. The mixed row can't rescue it. If a candidate doesn't produce a **record bitmap**, which spike 3's scan expects, the time to make one is reported next to it against the same 2 ms. The planner also needs the number of permitted records, so the time to count them is reported too |
| Checks add no more than 20% to graph expansion time | Total time of the same 2-hop queries with checks, divided by the time without. Both the relation and the destination are checked. 20 starting nodes, at most 20 relations per node and type, 500 queries. The mark must hold for a caller who sees everything (same work, so this is the pure check cost) and for each caller size, on both shapes. Queries starting at hubs are reported as separate rows and also count |
| A permission change takes effect in the next snapshot | Snapshot N gives the old answer and N + 1 the new one, with the cache on, in every random history |
| The probes find no hidden record, count or path | Zero differences between the real engine and a reference engine that was never given the hidden records. Planted leaks must all be caught, or the test doesn't count |

**Percentiles** use the nearest rank over individual builds. Timed runs hold the exclusive lock. Binaries come from builds with `BLOOD_QUERY_V2_COLD=1`.

## Also measured, without a pass mark

- Time and bytes written to change permissions on 1M records: one shared rule, 1M records in runs, and 1M scattered records.
- Memory per candidate. Storage is reported as the uncompressed size, since no file format exists yet.
- Cost of a check for scattered candidates, as in a vector cluster scan.
- `strict` BM25: added time, and how far the top 10 differs from the default. 3M passages, 4-term queries, terms found in 0.01% to 30% of passages.

## Leak test

- Each random world has entities, passages, typed relations, ACLs with deny rules, several snapshots with permission changes, and several callers.
- The **reference** is built only from what the caller may see. It gets the records in another order and with other record numbers, so any answer that depends on a number or on a hidden record comes out different.
- Whole responses are compared as text: ranked results with scores, counts, facets, `explain`, errors, lookups, expansion and paths. BM25 runs in `strict` mode.
- The same worlds run in default mode, to measure what the default ranking reveals.

## Change log

- 2026-12-23, after small smoke runs at 1M records and before any 10M result: added a multi-core row for building C's set.
- 2026-12-23: the first 10M build run was disturbed by our own compile job, so it was repeated. Both are kept (`build-disturbed.txt`, `build.txt`). Medians barely moved.
- 2026-12-23, after the first 10M expansion run (`expand-first.txt`): added checks in batches, and a variant that copies both ACL numbers into the relation's entry. Repeats went from 3 to 5. The verdict uses the second run. No candidate passed in either.
- 2026-12-23: each expansion measurement now starts with one round that is thrown away, so no variant pays for a cold cache. This came before the first 10M expansion run.
- 2026-12-23: "snapshot N gives the old answer" holds until the change is committed. The design then also applies the new permissions to snapshot N, so the leak test expects the stricter answer there.
- 2026-12-23, added test: listing up to 10,000 permitted records, which spike 3's exact scan needs (`list.txt`).
- 2026-12-23: vector search in the leak test is an exact scan. A clustered index is not covered.
