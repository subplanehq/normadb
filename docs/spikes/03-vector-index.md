# Spike 03: vector index

**Date:** 2026-12-23

**Question:** which index layout keeps recall high with filters and constant updates?

**Answer:** clusters with 1-bit codes and rescoring, plus an exact scan when few records are permitted. At 150,000 records it met the recall and latency numbers. One of ten update checks missed. **The pass marks are defined at 1M records, so none of them is passed yet.** The 1M and 10M runs were dropped when the user reduced the scope.

## Setup

- **Data:** 150,000 vectors, plus 45,000 for updates, from [Cohere's MS MARCO v2.1 embeddings](https://huggingface.co/datasets/CohereLabs/msmarco-v2.1-embed-english-v3) (revision `e78737f`, 1024 dimensions, float16, cosine). Queries are 1,677 real TREC queries: 477 for tuning, 1,200 for test (400 when filtered).
- **Machine:** i5-10500T, one thread, data in memory, compiled AVX2 kernel. Seeds, versions and rules are in the [protocol](../../spikes/03-vector-index/PROTOCOL.md).
- **Filters:** *random*, and *topic-far*, where the permitted records are about a subject unlike the query.
- **Run:** in `spikes/03-vector-index`: `get1m.py` (then cut `x.f16` to 195,000 rows), `gt.py`, `sweep.py`, `hnsw.py 16`, `churn.py random`, `churn.py drift`, `final.py`. Raw results are in `results/`.

## Result: measured here (150,000 vectors)

| Pass mark | Measured | Verdict |
|---|---|---|
| Recall@10 at least 0.95 at every filter level | Lowest is 0.957 (topic-far, 10%) | Met at 150,000. **Not measured at 1M or 10M** |
| Recall drops at most 1 point after replacing 30% | Unfiltered: 0.1 points. Worst case: **1.2 points** (topic-far 10%, with topic drift) | **Missed in 1 of 10 checks** at 150,000. Not measured at 1M |
| Leaves room for 10 ms p99 hybrid search. Our budget for the dense part is 5 ms | Worst p99 is 2.0 ms | Met at 150,000. **Not measured at 1M or 10M**, and hybrid search itself doesn't exist yet |

| Permitted | Plan | Recall: random / topic-far | p50 / p99 in ms (slower filter) | HNSW recall: random / topic-far |
|---|---|---|---|---|
| 100% | Index | 0.958 | 0.74 / 1.95 | 0.955 |
| 10% (15,000) | Index | 0.996 / **0.957** | 1.48 / 1.78 | 0.978 / **0.875** |
| 1% (1,500) | Exact scan | 1.0 / 1.0 | 0.21 / 0.26 | 0.981 / **0.249** |
| 0.1% (150) | Exact scan | 1.0 / 1.0 | 0.05 / 0.08 | 0.656 / **0.050** |

The first rows ran while other jobs used 2 to 2.6 cores, so their times are on the high side. Python adds 0.02 ms per call, which is not included. HNSW (M = 16, up to 2,048 candidates) took 5.8 to 7.3 ms p99 wherever it needed 2,048.

**Updates.** On the case that missed, a full rebuild on the final data also lost 1.0 point, so most of the drop comes from the data becoming harder. The test has 200 queries, too few to separate 1.2 points from 1.0. Across all checks, recall stayed within 0.8 points of a rebuild. Without splits and merges, the largest cluster grew to 3,161 records instead of 992.

**Hardest case.** For topic-far at 10%, the index had to score two thirds of the permitted codes. This is the case most likely to fail at 1M. In a separate stress test, the permitted records were the ones *least* similar to the query. Index recall was 0.02 at 10%, because those records are almost tied. Only a full-precision scan got them right (1.0, 2.8 ms p99). We set this case aside before testing, because no real permission works that way.

**Not run:** 1M and 10M, cold reads from disk, several threads at once, HNSW under updates or with filter-aware search (ACORN), and filters with 512-bit codes.

## Published by others (not our measurements)

| Source | What it reports |
|---|---|
| [VectorDBBench data](https://github.com/zilliztech/VectorDBBench/blob/main/vectordb_bench/results/leaderboard_v2.json), 10M × 768, recall@100, run by Zilliz | Milvus 8-bit: 0.951 at 3.9 ms p99. Qdrant: 0.951 at 9.8 ms. Turbopuffer: 0.835 at 55 ms. With 1% permitted, Turbopuffer: 0.875 at 106 ms |
| [Filtered search in PostgreSQL](https://arxiv.org/html/2603.23710), 5M to 10M | At 1% permitted and far from the query, graph indexes lose 44% to 89% of throughput and clusters lose none. Graphs still win from 5% to 50%. At 10M × 768, the index is 38 GB for HNSW and 2 GB for clusters |
| [Milvus RaBitQ](https://milvus.io/blog/bring-vector-compression-to-the-extreme-how-milvus-serves-3%C3%97-more-queries-with-rabitq.md), 1M × 768 | 1-bit codes alone: 76% recall. With 8-bit rescoring: 94.7%, at over 3× the throughput of uncompressed clusters |
| [Extended RaBitQ](https://arxiv.org/html/2409.09913v1) | About 5 bits per dimension gives over 95% recall with no rescoring. Also run on all 113M vectors of our dataset |
| [SPFresh](https://arxiv.org/html/2410.14452v1), 100M, 1% replaced daily for 100 days | Splits, merges and local moves keep p99.9 near 4 ms. Only 0.4% of inserts trigger rebalancing |
| [Turbopuffer](https://turbopuffer.com/blog/ann-v3), 100B | Same design: clusters, RaBitQ and rescoring of under 1% of the vectors searched. 200 ms p99 |
| [Vespa](https://blog.vespa.ai/tweaking-ann-parameters/), 1M × 768 | Switches to an exact scan below 5% permitted by default, and 1% after tuning |

These support the design at larger sizes. They use other data, hardware and recall definitions, so they don't settle our pass marks.

## Decision

**Layout:** about 500 records per cluster, 1024-bit codes, 8-bit rescoring of the best 100 to 200, then float16 rescoring of the best 40. Unfiltered search visits 64 of 318 clusters. That number must be tuned again at 1M.

- **Code size:** 2048-bit codes were slower for the same recall. 512-bit codes were faster unfiltered (0.30 against 0.45 ms) but untested with filters.
- **Cluster size:** 250, 500 and 1,000 were within 25% of each other.
- **Final rescoring:** 8-bit alone topped out near 0.99 recall. Float16 raises that to 0.999 for almost no time.

**Planner rule:** switch on the *number* of permitted records, not the percentage.

- **Up to 10,000:** scan them all with 8-bit codes, then rescore the best 40 in float16. The two plans cost the same at about 7,000 to 8,000 records (interpolated between 4,500 and 15,000). We set the switch higher because the scan's recall is better.
- **Above 10,000:** use the index. Visit the nearest clusters until enough *permitted* codes are scored. Here that was 10,000 at the 10% level.
- **Fallback:** scanning 45,000 records took 4.8 ms p99, so a scan is still affordable when the index looks unreliable.

**Memory per million records,** calculated from the measured layout:

| Part | Size |
|---|---|
| 1-bit codes, record IDs and factors | 0.15 GB |
| 8-bit vectors | 1.03 GB |
| Float16 vectors | 2.05 GB |

The first two should stay in memory (about 1.2 GB). Float16 can live on NVMe, but we haven't timed that. HNSW needs 0.14 GB of links plus the vectors.

## What the engine needs from this

Spike 4 depends on these answers. Items marked † are design conclusions, not tested here.

**What a cluster holds on disk**
- A header with the cluster ID, centre and record count.
- Blocks of 32 records: record IDs, two correction factors per record, and the 1-bit codes interleaved for the scan.
- Codes and factors depend on the centre, so they must be rewritten when a record moves. 8-bit and float16 vectors don't, so store them separately, found by record ID.†

**Splits, merges and record IDs**
- Records change cluster often: up to 26,290 moves for 45,000 inserts. **A record ID must never contain its cluster or position.** Keep a separate map from record ID to cluster.†
- Each insert caused 2.1 to 2.8 codes to be written, counting its own. A split can also move records out of up to 32 nearby clusters, so use small add and delete lists instead of rewriting each one.†

**Snapshots and branches†**
- Clusters are immutable. A split writes new clusters and a new centre table, and the old ones stay until no snapshot uses them.
- Each snapshot must see a record in exactly one cluster, so a move has to commit as one change.
- Branches share clusters until they change them. Merge branches by *record*, never by cluster: keep the target's clusters and reinsert the changed records.

**Permission sets**
- The permission set is a bitmap over internal record IDs. The scan checks it for each block of 32 **before** scoring, and skips blocks with no permitted record. A hidden record never becomes a candidate.
- Compaction that renumbers records must rewrite the IDs in every cluster and the bitmaps together. The codes stay valid.†

## Rejected

- **HNSW:** recall collapses when permitted records are far from the query. Filter-aware graphs may do better, but were not tested.
- **1-bit codes without rescoring:** published recall is about 76%.
- **Exact scan only:** fine up to tens of thousands of permitted records, too slow beyond that.

## Reopen if

- A 1M run misses 0.95 recall or 5 ms, especially with 10% permitted and far from the query. **Do this run before the file format is fixed.** It fits on this machine.
- The update drop is still above 1 point with more queries.
- 10M is typical. It needs about 12 GB for codes and 8-bit vectors in memory, so plan for 32 GB of RAM and 50 GB of free NVMe.
- 512-bit codes hold up with filters and drifting data.
