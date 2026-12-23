# Spike 04: IDs, snapshots, branches and shards

**Date:** 2026-12-23

**Question:** which ID and manifest design works for every index, branch, merge and shard?

**Setup:** i5-10500T shared with other jobs, Blood 0.0.19, synthetic data, fixed seeds. `spikes/04-ids-snapshots/run.sh` rebuilds and reruns everything. The [design](../../spikes/04-ids-snapshots/DESIGN.md) has the details, invariants and flaws. The [protocol](../../spikes/04-ids-snapshots/PROTOCOL.md) has the assumptions, and raw output is in `results/`.

All results come from cold builds (`BLOOD_QUERY_V2_COLD=1`), because a normal Blood rebuild can keep running old code. They match the earlier builds exactly.

## Result

| Pass mark | Verdict | Evidence |
|---|---|---|
| No ID clash, lost record, invalid merge or early deletion in any explored state | **Met, within the bounds below** | No violation. All 31 deliberate bugs were caught |
| Creating a branch copies no record data | **Met** in the prototype | One object read and one written, under 100 bytes each, at 10,000 to 1M records |
| Merge revalidation costs in proportion to the change | **Met** in the prototype | About 16 lookups per changed record, the same at 12,000 and 480,000 records |
| Sharded expansion returns the same results | **Met** | 192,000 result lists on 4 and 16 shards, all identical to one shard |
| Sharded expansion leaves room for 25 ms p99 | **Partly met, simulated only** | See below |
| Most conflicts can be resolved from the diff alone | **Not measured** | [Ten conflicts and their diffs](../../spikes/04-ids-snapshots/results/conflicts.txt) are ready for a study with people or agents |

**Bounds explored.** This is bounded checking, not a proof.

| Model | Bounds | States |
|---|---|---|
| Storage, all eight actions | 2 records, main and 1 branch, 2 writes, 5 stored parts | 13,233,472, complete |
| Storage, without purge, failover and retained snapshots | As above, with 3 writes | 3,528,224, complete |
| Storage, all actions | 3 writes, 6 parts | 5,000,000, stopped early |
| Merge rules | Every base, source and target from 112 valid graphs | 1,417,584, complete |
| Merge base | 3 branches, 8 commits | 82,506 for each branch layout, complete |
| Vector clusters | 3 vectors, 6 clusters, 2 branches | 213,336, complete |

We also ran 1 million random storage histories, and 300,000 random merges compared with a full scan. Neither found a violation in the final design.

**Expansion latency is simulated, not measured.** Expansion may use 15 ms of the 25 ms. The worst simulated p99 values, including queries that start from nodes with up to 80,000 relations:

| Setup | 4 shards | 16 shards | Messages per query | Data per query |
|---|---|---|---|---|
| Same zone | 7.3 ms | 11.7 ms | 16 or 64 | Up to 171 KB |
| Across zones | 10.9 ms | **15.03 ms, just over** | 16 or 64 | Up to 171 KB |
| Across zones, late shards asked twice | 10.1 ms | 13.3 ms | 16 or 65 | Up to 175 KB |

The model assumes 1% of messages are 5 ms late, and this decides most of the p99.

## Decision

- **IDs:** clients see stable public IDs. Indexes use a 48-bit record number from one counter per namespace, shared by all branches. A record keeps its number through updates, compaction and resharding, and no number is reused.
- **Manifest:** one small root object is the only commit point for all branches and shards. It points to immutable, paged snapshot manifests. A branch is one row in the root.
- **Compaction** swaps parts and never renumbers.
- **Merges** match records by public ID, run only between a branch and its parent, and check the rules touched by the changes.
- **Clusters:** a branch shares its parent's clusters until it splits one. A merge keeps the target's clusters.
- **Shards:** each relation is stored with the node it leads to, so permissions are checked there and one round trip per hop is enough. Shards of a namespace stay in one zone.
- **Clean-up** deletes only objects first condemned by a root commit.

## Rejected

| Option | Why |
|---|---|
| Row positions as IDs (Lucene style) | Compacting 10 of 100 parts would rewrite 449,275 of 5 million relation entries in other parts |
| Branch prefix in the ID | Limits the number of branches and scatters their records |
| One manifest per branch | Purge, clean-up and ID allocation would each need a transaction across manifests |
| Relations stored with their starting node | The same queries needed up to 16 round trips and 37 ms in one zone |
| Merges between any two branches | Needs several merge bases per branch. It was also safe in the model, so this is for simplicity |

## Reopen if

- a namespace needs several writers at once, or one commit stream is too slow (spike 7)
- the vector index isn't cluster-based (spike 3), or expansion needs a query-dependent order within one relation type (spike 1)
- the ontology needs rules that search the graph, such as "no cycles"
- real network tests show more than 15 ms, or personalized PageRank must run across shards. It wasn't tested, and each iteration adds a round trip
- a purge must finish sooner than storage credentials expire
