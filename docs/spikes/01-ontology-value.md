# Spike 01: ontology value

**Date:** 2026-12-23

**Question:** does a typed graph find better evidence than plain hybrid search?

**Short answer:** yes on STaRK-Prime's synthetic relational questions, by a wide margin. Most of the gain comes from the graph and from knowing the answer's type. Relation weights add only 2 to 5 points. The single-hop mark was not measured, and a rough proxy suggests that always-on expansion would fail it.

## Setup

- **Data:** STaRK-Prime, 129,375 entities, 8.1M directed edges, 2,801 official test questions, published ada-002 vectors.
- **Method:** small linear models fitted on `train`, settings picked on 900 `val` questions, paired bootstrap with 5,000 resamples and fixed seeds.
- **Check:** our vector-only scores (Hit@1 12.64, Recall@20 36.00) match the [published ones](https://arxiv.org/html/2404.13207) (12.63, 36.00).
- **Machine:** i5-10500T, 15 GB RAM, Python 3.12, versions in `requirements.txt`.
- **Files:** code, raw JSON and the dated [protocol](../../spikes/01-ontology-value/PROTOCOL.md) are in `spikes/01-ontology-value`. Run `prep.py`, `prime_eval.py`, `prime_ext.py tune`, `test` and `fusion`, then `human_text.py` and `intervals.py`.

## Result: measured here

All numbers are Recall@20 points. Brackets are 95% intervals.

| Pass mark | Verdict | Evidence |
|---|---|---|
| Gain at least 5 points over hybrid, multi-hop | **Passed** | Typed PageRank 76.2, hybrid 47.8: **+28.4** [26.6, 30.1] |
| Beat the untyped graph | **Passed as written** | **+16.9** [15.4, 18.4]. Only **+2.1** [1.0, 3.2] when the untyped graph also knows the answer type |
| Lose at most 1 point, single-hop | **Not measured** | Needed new embeddings, which were taken out of scope |

STaRK has no hop labels, so the first two marks use the whole test set.

### Where the gain comes from

| Setup | Recall@20 | Hit@1 |
|---|---|---|
| Hybrid | 47.8 | 17.2 |
| Hybrid + answer type, no graph | 55.8 | 23.3 |
| Untyped expansion | 59.3 | 25.4 |
| Typed expansion, fixed relation weights | 62.6 | 24.3 |
| Untyped expansion + answer type | 74.1 | 35.6 |
| Typed expansion, weights predicted per question + answer type | 75.2 | 35.3 |
| Typed PageRank, same weights + answer type | 76.2 | 32.7 |
| **Typed expansion, fixed weights + answer type** (added) | **78.9** | **37.0** |

- **Relation weights:** fixed weights add 4.8 [3.9, 5.8] over untyped expansion + answer type. Predicting them per question did worse.
- **Entity links and search hits:** using only linked entities as starting points costs 5.6 points. Aliases add 0.2, which is within noise. Linking without a graph was not tested.
- **Depth:** the second hop adds 5.1 [4.1, 6.1]. Keeping 30, 100, 300 or 1,000 intermediate entities gives the same recall.
- **Damage:** the gain over hybrid shrinks but survives. Text and vectors stayed clean, which favours hybrid.

| Gain over hybrid | Clean | 25% removed | 50% removed | 25% miswired | 50% miswired |
|---|---|---|---|---|---|
| Typed PageRank | 28.4 | 24.5 | 19.9 | 22.7 | 17.6 |
| Typed expansion, predicted weights | 27.4 | 20.9 | 14.6 | 20.7 | 14.0 |
| Typed expansion, fixed weights, no answer type | 14.8 | 10.1 | 4.1 | 8.6 | 1.4 |
| Untyped expansion | 11.5 | 8.5 | 5.6 | 7.0 | 4.3 |

### Warning signs from a text-only proxy

This added test uses BM25 with and without the graph, and no vector search. It decides no pass mark.

- **Human questions (98):** the answer-type model falls from 98.9% to 85.7% accuracy, so its synthetic score partly reflects shared templates. Typed PageRank gains 5.8 [-1.6, 13.3], which is inconclusive. Fixed relation weights add 0.3 [-0.1, 0.7] over the untyped graph with answer type.
- **Known-item sentences (1,000):** typed PageRank **loses 9.7** [7.6, 11.9]. The answer-type filter alone loses 7.7. These are description sentences, not questions, so they are a harsh test for that model.

### Learned fusion

Compared with val-tuned RRF, learned linear weights change Recall@20 by +0.2 [-0.5, 0.8] on hybrid, +1.4 [0.8, 2.1] on the best typed setup and -0.6 [-1.1, 0.0] on typed PageRank. Hit@1 rises from 36.9 to 43.4 on the best typed setup.

## Published by others

These studies use different models, data and metrics, so their numbers are not comparable with ours or with each other.

- **Type filters help an agent:** [ARK](https://arxiv.org/pdf/2601.13969) drops from 73.3 to 65.0 Recall@20 on a 10% Prime sample without type-based filtering.
- **Relation types may add little:** in [AF-Retriever](https://arxiv.org/pdf/2505.09246), Prime Recall@20 is 50.6 with no type filter, 51.7 with relation types, 52.2 with node types and 50.9 with both.
- **Human questions are harder for trained systems:** [ResonatE](https://github.com/jinxmcg/resonate-stark) reports 74.8 on synthetic Prime questions and 60.6 [51.6, 69.4] on human ones. This is a self-reported repository result.
- **Single-hop depends on the design:** [HippoRAG 2](https://arxiv.org/html/2502.14802) reports Recall@5 of 78.0 against 75.4 for its embedding model on NQ, and 74.7 against 69.7 on MuSiQue. The original HippoRAG got only 44.4 on NQ. [Another study](https://arxiv.org/html/2502.11371v2) finds GraphRAG slightly behind plain RAG on NQ (F1 63.0 against 64.8) and ahead on HotpotQA (61.7 against 60.0).
- **Missing facts hurt gradually:** [removing 20% of triples](https://arxiv.org/html/2504.05163v2) cut RoG's WebQSP accuracy from 76.8 to 72.2.
- **Tuned score fusion can beat RRF:** [this study](https://arxiv.org/abs/2210.11934) finds so in and out of domain, with few training examples.

## Decision

Typed expansion stays in ranking, **chosen per query and not always on**. The engine needs:

1. **Answer types in the query.** Accept a set of types, each with an optional weight. Filter strictly only when the client is certain, because a wrong guess removes the answer. The weighted form is our proposal and is untested.
2. **Relation weights in the schema**, with a per-query override. Store out-degree per relation type, because expansion divides by its square root.
3. **Two hops, with a limit on intermediates.** Default to 100 per query and make it configurable. This does not limit how many edges one entity can read, so that needs its own cap.
4. **Typed expansion as the default graph method.** PageRank stays in scope as an option. It scored 2.7 points lower than the best expansion, though the two used different weights. It held up better on a damaged graph.
5. **Learned fusion weights: in scope, as optional input.** The engine accepts linear weights over scaled scores and ranks. Training happens outside it, and RRF stays the default.

**Rejected:** always-on expansion, per-question relation weights as a built-in feature, and claiming that relation types are the main source of the gain.

## What this does not show

- That the gain holds on real questions. STaRK builds its questions from relation templates on the same graph we search.
- That it holds on graphs extracted from text, or outside biomedicine. MuSiQue was not run.
- That single-hop questions are safe.
- Anything about speed.

**Not run:** human questions, single-hop and MuSiQue with vectors; damage on the added setups; PageRank with fixed weights.

## Reopen if

- A vector-based single-hop test loses more than 1 point even with expansion chosen per query.
- On at least 500 human-written questions, typed expansion does not beat hybrid, or does not beat untyped expansion with the same answer types.
- Clients cannot supply answer types reliably.
