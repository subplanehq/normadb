# NormaDB spikes

These seven experiments settle the decisions that are expensive to reverse. All of them finish before the design lock, because NormaDB is then built in full and released once. See the [vision](../vision/README.md) for the scope.

> **Status (2026-12-23):** spikes 1 to 5 and the simulated half of 7 have run. Spike 6 has not started. Results are combined in the [architecture](../architecture.md), which is decided. The tests still missing are its [gates](../architecture.md#15-decisions-and-gates), and they come before the file format is frozen. Pass marks are frozen as written below.
>
> **Scope change:** local runs are limited to short algorithm tests, with no local AI models. Heavy tests are [deferred to a bigger machine](#deferred-to-a-bigger-machine), and web research guides those decisions until then.

## Rules

- **Agree on the pass mark before running the spike.** Don't adjust it to fit the result.
- **Spike code is disposable.** It lives outside the engine and is never promoted into it.
- **Spikes 2 and 4 to 7 use Blood where the result depends on Blood.** Spikes 1 and 3 can use Python and existing libraries, because they test ideas.
- **Every spike ends with a decision record**, including the ones that fail.
- **Record the setup:** hardware, dataset version, seeds, commands and raw results.

**Working assumption:** a large namespace holds about 10M records, and anything larger is sharded. Tests start at 1M. If 100M or more is typical, spikes 3, 4 and 5 need new targets.

## Summary

| # | Spike | Decides | Depends on |
|---|---|---|---|
| 1 | [Ontology value](#1-ontology-value) | Whether typed expansion belongs in ranking | None |
| 2 | [Blood server](#2-blood-server) | Whether Blood can carry the engine, and what to work around | None |
| 3 | [Vector index](#3-vector-index) | Clustering, codes and filter handling | None |
| 4 | [IDs, snapshots, branches and shards](#4-ids-snapshots-branches-and-shards) | Record IDs, manifest, merges and cross-shard expansion | 1, 3 |
| 5 | [Permissions at scale](#5-permissions-at-scale) | How permissions are stored and checked | 3, 4 |
| 6 | [Sparse vectors and MaxSim](#6-sparse-vectors-and-maxsim) | Storage layout, and whether a multi-vector index is in scope | 3 |
| 7 | [Object storage commits](#7-object-storage-commits) | Default write mode, and whether a replicated log is in scope | 2, 4 |

### Results so far

| # | Record | Met | Missed | Not measured |
|---|---|---|---|---|
| 1 | [Ontology value](01-ontology-value.md) | Gain over hybrid, gain over untyped | | Single-hop loss |
| 2 | [Blood server](02-blood-server.md) | Speed against C, scaling, workarounds | | 8-hour stability |
| 3 | [Vector index](03-vector-index.md) | | Update drop, once (1.2 points at 150,000 vectors) | All marks at 1M |
| 4 | [IDs, branches, shards](04-ids-snapshots-branches-shards.md) | Model, branch cost, merge cost, same results | | Real cross-shard latency, conflict study |
| 5 | [Permissions](05-permissions.md) | Next snapshot, no leaks (small worlds) | Permitted set with one access list per record, expansion overhead | |
| 7 | [Commits](07-object-storage-commits.md) | | | Safety on a real bucket (held in simulation), latency, TLS proxy |

**Order:** run 1 and 2 first, in parallel, because either can change the whole project. Then run 3, then 4, 5 and 6. Run 7 last.

---

## 1. Ontology value

**Question:** does a typed graph find better evidence than plain hybrid search?

**Test**
- Compare five setups with the same embeddings and result count:
  1. Vector search only
  2. Hybrid: vector + BM25
  3. Hybrid + untyped graph expansion
  4. Hybrid + typed expansion, using types, relation weights and aliases
  5. Hybrid + typed personalized PageRank
- Use STaRK, which has typed knowledge bases, and MuSiQue for multi-hop text questions.
- MuSiQue has no ready-made ontology, so its graph must be extracted. Report its results separately.
- Damage the clean graph on purpose by removing and miswiring 10%, 25% and 50% of relations. This shows how much graph quality matters.
- Try learned fusion weights against reciprocal rank fusion, on held-out questions.

**Pass**
- The best typed setup gains at least 5 points of evidence recall over hybrid on multi-hop questions.
- It also beats the untyped graph, so the gain comes from the ontology.
- It loses no more than 1 point on single-hop questions.

**If it fails:** the ontology stays for data quality and filtering, but leaves ranking. The product's position must then be rethought before any other work.

**Also decides:** whether learned fusion weights are in scope.

## 2. Blood server

**Question:** can Blood 0.0.19 run a fast, stable, multi-core database server?

**Test**
- Build a small HTTP server that scans vector files on all cores and returns the top results.
- Use data larger than CPU cache, then data larger than memory.
- Compare memory-mapped files with positioned reads on a thread pool.
- Build the same scan in C as a reference.
- Run it under steady load for at least 8 hours, with clients that disconnect and send malformed requests.
- Record every compiler bug, missing library feature and workaround.

**Pass**
- Throughput is within 1.5× of the C version.
- Six physical cores give at least 4.5× the throughput of one, unless memory bandwidth also limits the C version.
- Memory stays flat and there are no crashes or corrupted results.
- Every blocker has a workaround in pure Blood.

**If it fails:** list the blockers, then narrow the design to avoid them or wait for fixes in Blood.

**Also decides:** the file reading method, and whether direct file I/O is worth building.

## 3. Vector index

**Question:** which index layout keeps recall high with filters and constant updates?

**Test**
- Use 1M real embeddings with 768 to 1024 dimensions, then repeat the winner at 10M.
- Compare clusters + 1-bit codes + rescoring against HNSW and exact search.
- Vary the cluster size, the code size, and 8-bit against full-precision rescoring.
- Filter to 100%, 10%, 1% and 0.1% of records. Use random filters and **correlated** ones, where the permitted records sit far from the query.
- Replace 30% of the data in small batches, with clusters splitting and merging.
- Find the point where scanning permitted records exactly beats the index.

**Pass**
- Recall@10 is at least 0.95 at every filter level, including correlated filters.
- Recall drops by no more than 1 point after replacing 30% of the data.
- Results at that recall leave room for the 10 ms p99 target for full hybrid queries.

**If it fails:** change the clustering, the codes or the planner before fixing the file format.

**Also decides:** the planner's switch-over point, and memory needed per million records.

## 4. IDs, snapshots, branches and shards

**Question:** which ID and manifest design works for every index, branch, merge and shard?

This is the hardest decision to undo, because every index stores record IDs.

**Test**
- Write a short design covering:
  - stable public IDs, and the compact internal IDs used by bitmaps and postings
  - how two branches create records without ID clashes
  - how compaction renumbers records without breaking snapshots
  - which vector clusters a branch shares, and what happens when they split
  - how entities and relations are placed on shards
- Model it with Blood's `verify` package. Actions are branch, write, delete, compact, merge, clean up, purge and fail over.
- Prototype two-hop expansion across 4 and 16 simulated shards, with realistic network delay and highly connected entities.
- Give people and agents a set of real merge conflicts to resolve from the diff.

**Pass**
- The model finds no ID clash, lost record, invalid merge or early deletion in any state it explores. The explored bounds are recorded.
- Creating a branch copies no record data.
- Revalidating a merge costs in proportion to the change, not the namespace.
- Sharded expansion returns the same results as a single shard and leaves room for the 25 ms p99 target.
- Most test conflicts can be resolved from the diff alone.

**If it fails:** redesign on paper and model it again. If only cross-shard expansion is too slow, consider copying boundary relations between shards or limiting expansion depth.

## 5. Permissions at scale

**Question:** how should permissions be stored so checks stay fast and leak nothing?

**Test**
- Compare one bitmap per group, labels on each record, and a mix of both.
- Use 10M synthetic records, 10,000 groups, and users in 1 to 1,000 groups.
- Measure building a user's permitted set, checking it at every graph hop, and changing permissions on 1M records.
- Measure `strict` mode, which computes BM25 statistics from permitted documents only.
- Probe for leaks through results, counts, facets, `explain`, errors and graph paths. Record what timing and ranking still reveal.

**Pass**
- Building an uncached permitted set takes under 2 ms at p99.
- Checks add no more than 20% to graph expansion time.
- A permission change takes effect in the next snapshot.
- The probes find no hidden record, count or path.

**If it fails:** limit groups per user, cache permitted sets per snapshot, or move large permission groups into separate namespaces.

## 6. Sparse vectors and MaxSim

**Question:** what do these features add, and what do they cost?

**Test**
- Add learned sparse vectors to the hybrid baseline, on BEIR-style data. Check whether they can share the BM25 posting format.
- Rerank the top 50, 100 and 200 candidates with MaxSim, using compressed token vectors.
- Compare that with searching a dedicated multi-vector index.
- Record quality, latency and storage per million records for each.

**Pass**
- Sparse vectors and MaxSim reranking each have a layout that fits the latency targets.
- Their quality gain is measured and published, even if it is small.
- A dedicated multi-vector index is in scope only if it adds at least 2 points of nDCG@10 over MaxSim reranking, at an acceptable storage cost.

**If it fails:** sparse vectors and MaxSim are in the agreed scope, so removing either needs an explicit decision.

## 7. Object storage commits

**Question:** are commits to object storage fast and safe enough to be the default?

**Test**
- Write a minimal S3 client in Blood: signing, conditional writes, range reads and retries.
- Connect it to a real bucket through the TLS proxy, from the same region.
- Group writes into commits at several intervals and measure latency and request cost.
- Run two competing writers, pause one, then let it resume after the other has taken over.
- Inject timeouts where the commit succeeded but the reply was lost.
- Repeat the failures in the simulator. `SimNet` covers the network, but we must write the simulated object store.

**Pass**
- No confirmed `durable` write is lost and none is applied twice.
- A replaced writer can never commit.
- p99 commit latency is under 500 ms from the same region.
- The TLS proxy adds under 2 ms at p99.

**If it fails:** if only latency misses, choose between making `fast` the default and adding a replicated log to the scope. If safety misses, redesign the commit protocol.

**Needs:** a test bucket and credentials, a machine in the same region, and an agreed spending limit.

---

## Deferred to a bigger machine

Decided on 2026-12-23. Published results guide these decisions for now, but don't pass a mark. A decision that depends on one of these tests stays **provisional** until the test has run.

| Spike | Deferred test | What it could change |
|---|---|---|
| 1 | Human-written, single-hop and MuSiQue questions, which need new embeddings | Whether typed expansion is on by default |
| 2 | Data larger than memory | File reading method, direct file I/O |
| 2 | 8-hour stability run | Whether Blood is stable enough |
| 3 | 1M vectors, then the winner at 10M | Cluster and code sizes, memory per million, latency target |
| 4 | Expansion over a real network, and conflicts resolved by people or agents | Shard placement, diff format |
| 5 | Reads from disk, concurrent queries, timing probes, real permission data | Access list limit, whether timing leaks matter |
| 7 | Real storage, first RustFS and SeaweedFS on bare metal: latency, rapid overwrites of one object, lost replies, TLS proxy | Default write mode, commit protocol |

Add tests here when later spikes defer them.

## Decision record

Each spike adds `docs/spikes/NN-name.md`, one page long:

```markdown
# Spike NN: name

**Date:**
**Question:**
**Setup:** hardware, data, versions, seeds, commands
**Result:** measurements against each pass mark
**Decision:** what we will build
**Rejected:** other options, and why
**Reopen if:** what would change this decision
```

## Design lock checklist

- [ ] All seven decision records are written
- [x] Every failed pass mark has an agreed response: [decisions 13 and 14](../architecture.md#decided-on-2026-12-23)
- [ ] Every deferred test has run, or its risk is accepted in writing
- [x] Learned fusion weights: in, as optional client input
- [x] Multi-vector index: out, unless spike 6 shows the gain
- [x] Replicated log: out, unless a real bucket misses 500 ms
- [x] Default write mode chosen: `durable`
- [ ] Record ID scheme and manifest fixed (scheme decided, format waits for the gates)
- [ ] Namespace sizes: about 10M records per shard, at most 16 shards (proposed)
- [x] The vision matches the decisions
