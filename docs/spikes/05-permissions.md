# Spike 05: permissions

**Date:** 2026-12-23

**Question:** how should permissions be stored so checks stay fast and leak nothing?

**Answer:** give each record the number of an **access list (ACL)**, and store each ACL's groups once. The leak tests found nothing, and changes apply at the next commit. **Two speed marks were missed.** Building the permitted set is fast only when records share ACLs, and checks add more than 20% to graph expansion.

## Setup

- **Data:** 10M synthetic records (4M nodes, 6M relations), 10,000 groups, 3 groups per record on average, some deny rules. Callers are in 1 to 1,000 groups. Two shapes: *shared* (200,000 ACLs, like folders) and *independent* (7.1M ACLs, almost one per record).
- **Machine:** i5-10500T, Blood 0.0.19, cold release builds, exclusive lock, data in memory, at most 1.4 GB used. Some p99 values are up to 4 times the median even for fixed work, so the machine wasn't fully quiet. No verdict depends on it.
- **Run:** in `spikes/05-permissions`: `./build.sh`, then `./run.sh NAME COMMAND ARGS`. Each file in `results/` starts with its command. Seeds are in the code, and rules in the [protocol](../../spikes/05-permissions/PROTOCOL.md).

## Result

| Pass mark | Measured at 10M records | Verdict |
|---|---|---|
| Building an uncached permitted set takes under 2 ms at p99 | Callers in 1,000 groups, one core. Shared: **0.69 ms**. Independent: **47.6 ms** (median 11.3) | **Missed.** Met for shared ACLs only |
| Checks add at most 20% to expansion time | Chosen layout: up to **1.85×**, within the mark in 10 of 20 cases. With a cached record bitmap: up to **1.55×**, 17 of 20 | **Missed.** At most 0.02 ms per query, of a 15 ms budget |
| A permission change takes effect in the next snapshot | A commit changed what a caller saw 113,077 times. It always showed in the first query after the commit, with the cache on | **Met**, in small random worlds |
| The probes find no hidden record, count or path | 6 million answers from 20,000 random worlds, compared with an engine that never had the hidden records: **0 differences**. All 21 planted leaks were caught | **Met**, in small random worlds with exact vector search and `strict` BM25 |

- **The set is over ACLs, not records.** Spike 3's scan expected a record bitmap. Making one takes 8 to 11 ms on one core and 2 ms on all cores (medians), which misses the mark. The scan should look up each record's ACL instead, at 8 to 10 ns.
- **Changing 1M records:** 2 ms to edit the rule of shared ACLs, 4 ms to move a run of records to another ACL, and 8 ms for scattered ones. This writes 2, 6 and 42 MB, without upload or updates to other indexes.
- **Memory:** 134 MB (shared) to 359 MB (independent) for 10M records.
- **`strict` BM25** adds 1.1 to 1.5 ms at the median and up to 3.5 ms at p99. The default gave a different top 10, or another order, for 21% to 55% of queries.

## Decision

Details and invariants are in the [design](../../spikes/05-permissions/DESIGN.md).

1. **Storage:** record → ACL number, ACL → allowed and denied groups, group → ACLs, and ACL → records. Relation entries also hold the relation's own ACL number.
2. **Check:** unite the caller's groups over ACLs, remove denied ACLs, then test each record before scoring, counting or following it. Cache by snapshot, ACL table version and exact group list. Repeat callers may also get a record bitmap.
3. **Rules belong to the namespace, not to a branch.** Editing one applies at once to all branches and old snapshots. An old snapshot also applies each record's current ACL.
4. **Fail closed:** no ACL means hidden, hidden looks the same as missing, and a group list that is too long is refused, never cut.
5. **Limit:** about 750,000 ACLs per shard for callers in 1,000 groups. That keeps the build under 2 ms (1.2 ms measured with 0.77M ACLs).
6. **Recommended, for the owner to decide:** turn `strict` on by default in namespaces that use ACLs.

**Still revealed:** query timing (not measured), default BM25 ranking, clustered vector search (hidden vectors move the clusters), and refused writes when a hidden record holds the same ID or unique value. Data that must be fully isolated needs its own namespace.

## Rejected

- **A bitmap per group over records:** 17 ms at the median for callers in 1,000 groups, and `pkg/bitmap` took 56 to 95 ms.
- **Labels on each record:** nothing to build, but expansion took up to 13 times as long, and a folder's rule change rewrites 102 MB.
- **Copying the destination's ACL number into relation entries:** faster (at most 1.31×), but moving a busy node to another ACL would rewrite all its entries, and a missed one would leak.

## Not run

Reading from disk, concurrent queries, real permission data, timing probes, several shards or branches, and the namespace-wide restriction list. The leak test uses its own small engine, so the real engine needs the same test.

## Reopen if

- Real namespaces have more than 750,000 ACLs per shard, or callers in more than 1,000 groups.
- Expansion runs near its 15 ms budget. Then reconsider copying the destination's ACL number.
- Permission lookups slow the vector scan too much. They add about 1 ms per 100,000 candidates.
- Blood gains a prefetch instruction.
