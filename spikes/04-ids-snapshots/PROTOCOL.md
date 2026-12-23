# Spike 4 protocol

Written 2026-12-23, after the design was drafted and attacked on paper, and before any model or simulation was run. Later changes go in the log at the end.

## How each frozen pass mark is judged

| Pass mark | Judged by |
|---|---|
| No ID clash, lost record, invalid merge or early deletion in any explored state | Three `verify` models, each explored until no new state is left inside its bounds, plus deliberate bugs that must all be caught |
| Creating a branch copies no record data | Bytes and objects read and written by branch creation in the prototype, at several namespace sizes |
| Merge revalidation costs in proportion to the change | Index lookups counted at several change sizes and namespace sizes. A full-graph check must agree with the incremental one |
| Sharded expansion returns the same results and leaves room for 25 ms p99 | Result lists compared one by one with a single shard. Latency is **simulated** |
| Most conflicts can be resolved from the diff alone | Needs people or agents who haven't seen the answer. No study is run, so this is **not measured** |

## Latency budget

The vision allows 10 ms p99 for hybrid search and 25 ms p99 with two-hop expansion. Expansion therefore gets **15 ms at p99**.

## Simulation assumptions, fixed before the first run

These are assumptions, not measurements.

| Item | Same zone | Across zones |
|---|---|---|
| One-way network delay, base | 0.15 ms | 0.75 ms |
| Added random delay per message | Exponential, mean 0.10 ms | Exponential, mean 0.25 ms |
| Slow messages | 1% get an extra 5 ms | 1% get an extra 5 ms |

- Link speed 10 Gbit/s per node, charged on every message. Messages that arrive at the coordinator queue behind each other.
- Compute per shard, one thread: 0.2 µs per adjacency lookup, 0.02 µs per relation examined, 20 µs fixed per request.
- AWS describes the round trip as typically under a millisecond in one zone and single-digit milliseconds between zones ([source](https://aws.amazon.com/blogs/architecture/improving-performance-and-reducing-cost-using-availability-zone-affinity/)). Our bases sit inside that.
- Graph: 200,000 nodes and about 2 million relations of 4 types, with a power-law degree and 5 hubs of 20,000 to 100,000 relations.
- Queries: 20 starting nodes, 2 hops, at most 20 relations per node and type. Permissions let the caller see 100%, 10% or 1% of nodes.
- One query set is ordinary. In the other, every query starts from at least one hub.

## Change log

- 2026-12-23, before the first simulation run: added a second set of rows with **hedged requests**. If a shard hasn't replied 1.5 ms (same zone) or 4 ms (across zones) after its compute time, the coordinator also asks a replica and uses whichever reply comes first. The unhedged rows stay the main result.
- 2026-12-23, before the first simulation run: each result set is every node reached within two hops with its best path score, not only the top 10. Nodes are placed on shards at random, which is the worst case for locality.
- 2026-12-23, after the first store model runs: added a merge base model with three branches, and random histories of edits and merges compared with a full scan. Both are extra checks. No pass mark changed.
- 2026-12-23: a merge's lookup count was extended to include applying the changes, and rows were added where the target changed far more than the source.
- 2026-12-23, after the simulation: the hubs were drawn with 20,000 to 100,000 relations, but duplicates are dropped, so the largest has 80,233.
- 2026-12-23: everything was rebuilt cold and rerun, after spike 2 found that ordinary rebuilds can run old code. Apart from run times, every output line was the same.
