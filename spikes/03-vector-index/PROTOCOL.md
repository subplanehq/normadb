# Spike 3 protocol: vector index

Written 2026-12-23, before any index was built or any result seen. Changes made later go in the log at the end, dated, with the reason.

## Data

- **Source:** `CohereLabs/msmarco-v2.1-embed-english-v3` on Hugging Face, revision `e78737fe92ac1b783211b705c12207ca75fcc9b7`. Cohere Embed English v3 embeddings of web passages, 1024 dimensions, published as float16. Embeddings are Apache 2.0; the passage text has the MS MARCO licence, and we do not download it.
- **Queries:** 1,677 real TREC Deep Learning 2021-2023 queries, embedded with the same model.
- **Sampling:** split all 60 files into runs of 2,048 consecutive rows and shuffle the runs (NumPy PCG64, seed 3).
  - Base set: the first 1,000,000 rows. Replacement pool: the next 300,000.
  - 10M set: the first 4,883 runs (10,000,384 rows), which includes both sets above.
- **Distance:** dot product of the vectors as published. They have length 1 to within float16 rounding, so this is cosine similarity.
- "Full precision" means the published float16. No float32 original exists.

## Queries: tuning and test

Queries are shuffled (seed 3). The first 477 are for tuning, the other 1,200 for test. Filtered tests use the first 100 tuning and first 400 test queries, because each query has its own filters. Settings are chosen on tuning queries only. The chosen settings are then run on the test queries, and that number is reported, pass or fail.

## Ground truth and recall

- Exact top 10 by float32 dot product over every permitted record.
- Recall@10 = share of the 10 returned records whose exact similarity is at least the true 10th similarity minus 2e-7. This only forgives exact ties, such as duplicate passages.
- Reported: mean over queries. The 5th percentile and worst query are reported as extra information.

## Filters

A filter is a bitmap over record IDs, given as input. Levels: 100%, 10%, 1%, 0.1%. Extra levels 30%, 3% and 0.3% are used only to locate the switch-over.

| Kind | Permitted records |
|---|---|
| **random** | Each query gets its own uniformly random set |
| **topic-far** | Pick an anchor record at random from the 10% of records least similar to the query. Permit the records most similar to the anchor |
| **shell** (stress) | Permit the records least similar to the query, all of them below a similarity cut |

**Which kinds count for the pass mark:** random and topic-far. Topic-far is a permission group about an unrelated subject, which is what "permitted records sit far from the query" means in practice.

**Shell is a stress test, declared here before running.** At 10% of 1M records the best permitted records are packed against the cut. With a similarity spread of about 0.05, neighbours there differ by about 3e-7. 8-bit codes have an error near 3e-4, so an index cannot separate them, and nor does the order mean anything. No real permission is defined by similarity to the query. We report its recall and its similarity loss (mean exact similarity of the true top 10 minus that of the returned 10) next to the verdict, and say what would pass it.

## Layouts and grid

1. **Exact scan** of permitted records, float16 and 8-bit.
2. **Clusters + codes + rescoring.** K-means clusters. Codes are RaBitQ-style: rotate the residual to the centroid, keep the sign bits, and correct the estimate with two stored factors. A compiled AVX2 kernel scans 32 codes at a time.
   - Average cluster size: 250, 500, 1000, 2000 records
   - Code: 512 bits (top 512 principal directions), 1024 bits (1 per dimension), 2048 bits (2 per dimension)
   - Clusters probed: 8 to all
   - Candidates rescored: 50 to 3200
   - Rescoring: 8-bit only, float16 only, or 8-bit then float16
   - Filtered search visits clusters nearest first, skips clusters with no permitted record, and stops once it has visited at least P clusters and scored at least T permitted codes
3. **HNSW** (faiss), M = 16 and 32, efConstruction 200, efSearch 16 to 2048, float16 and 8-bit storage, filtered during traversal.

At each filter level **one setting must serve every filter kind**, because the planner knows how many records are permitted but not how they relate to the query.

**Choosing the winner:** the setting with the lowest tuning latency whose tuning recall is at least 0.96. The extra point is a margin against tuning luck.

## Pass marks

| Mark | Computed as |
|---|---|
| Recall | Mean test Recall@10 >= 0.95 for each of 100%, random 10/1/0.1% and topic-far 10/1/0.1%. One miss fails the mark |
| Updates | Recall before minus recall after replacing 30% of the data, each against its own fresh ground truth, <= 0.01. Same search settings. Applied to unfiltered search and to each filtered case tested |
| Latency | Test p99 of the dense stage <= 5 ms at every level above, at the settings that give the recall |

**Why 5 ms.** Dense, sparse and BM25 searches run in parallel in one request. Half of the 10 ms target goes to the slowest search, and half stays for filter resolution, fusion, final rescoring, evidence and scheduling. The dense time covers everything from the raw query vector and a ready bitmap to ten record IDs, on **one thread**. The other two searches are not built, so this is a budget and not a hybrid measurement.

## Timing

- Under `flock -x`, pinned to one core, one thread, data in memory and warmed by one full pass.
- Per query, clocked inside the compiled kernel. The same queries are also clocked from Python, so interpreter cost is separate.
- 3 repeats over the test queries. p50 and p99 are over all query runs. System load is recorded.

## Updates

- Replace 300,000 of 1,000,000 records in 100 batches of 3,000 deletes and 3,000 inserts.
- **Random:** delete random base records, insert the replacement pool.
- **Topic drift** (harder): pool all 1.3M, cut into 100 coarse topics, hold back whole topics as the inserts and delete other whole topics.
- An insert joins its nearest cluster. A cluster above twice the average size splits in two. A cluster below a quarter of the average is dissolved and its records join their nearest clusters. After a split, records of nearby clusters are checked and moved if a new centre is closer.
- Compared: before, after, after without splits and merges, and a full rebuild on the final data. Records re-encoded per insert are counted.

## 10M

Run if disk (15 GB), memory (6 GB) and download time allow: 1-bit codes in memory, 8-bit codes on NVMe. Ground truth is computed while streaming the float16 data, which is then discarded. The filter cuts are similarity thresholds estimated on the 1M set, so levels are approximate and the real share is reported. Recall is a real measurement. Latency is reported with 8-bit data warm in the page cache and separately cold. Whatever isn't run is listed as not run.

## Change log

- 2026-12-23, before any index result: other jobs on this machine don't all take the lock, and an early kernel check ran 5 to 10 times slower while they were busy. Timed runs therefore also wait for the machine to be nearly idle, and record how many cores other processes used. While tuning, each setting is timed twice and the faster time per query is kept. Reported test latency uses every run.
- **2026-12-23, scope change by the user, before any index result.** Spikes now test algorithms on small local data, and large-scale work becomes web research. This replaces the matching parts above:
  - Data: base set of 150,000 rows and a replacement pool of 45,000 (the first 195,000 rows of the same shuffled sample). Same queries, splits, filters, recall definition and pass marks.
  - Grid: average cluster size 250, 500, 1000. Cluster size matters more than cluster count for scan cost, and larger sizes would leave under 100 clusters here. All three code sizes. HNSW is one graph, M = 16, efConstruction 200. Everything else in the grid is trimmed to what can matter at this size.
  - Updates: replace 45,000 of 150,000 (30%) in 100 batches of 450.
  - 1M and 10M are **not run**. They are covered by published results, kept separate from our measurements.
  - The pass marks were set for 1M records. A result on 150,000 records cannot pass them, so the verdict states what was measured and marks the 1M and 10M parts "not measured".
  - Before this change a 1M clustering finished, and an early kernel check ran on 100,000 rows to test the code. Neither was used to choose anything.
- 2026-12-23, scope cut again, still before any index result: one compact round. Layouts: cluster size 500 with all three code sizes, and sizes 250 and 1000 with 1024-bit codes. Filtered tuning covers size 500 with 1024-bit and 2048-bit codes. Timing for all tuning settings shares one lock hold, with 50 queries per setting.
- 2026-12-23, after tuning, before the final test run. Two departures from "lowest tuning latency with recall >= 0.96":
  - The rule picks 512-bit codes for unfiltered search (0.30 ms against 0.45 ms). Filtered settings were only tuned for 1024 and 2048 bits, so the final run uses 1024 bits. 512 bits stays open.
  - The update test ran first with provisional settings (64 clusters, 100 rescored). They are kept, being within 1% of the rule's own pick (48 clusters, 400 rescored) in time. The final run tests both. 8-bit then float16 rescoring is used at every level for simplicity, at 0 to 3% more time than the fastest pick. The update test had already shown unfiltered test recall of 0.958 for the kept settings, so that choice was not blind.
