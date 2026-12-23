# Spike 1 protocol (written before any result)

**Primary data:** STaRK-Prime, 129,375 entities, 10 entity types, 18 relation types, 11,204 questions. Official splits.
**Primary metric:** Recall@20 on the official test split. Also Hit@1, Recall@5, MRR. Paired bootstrap 95% interval.
**Tuning:** weights are learned on `train`, settings picked on `val`. `test` is scored once per setup.

## Setups
1. Vector (published ada-002 embeddings; they include relation text)
2. Hybrid: vector + BM25, RRF. BM25 text with or without neighbour names, whichever is better on val
3. Hybrid + untyped expansion. Same entity linking and seeds as 4 and 5
4. Hybrid + typed expansion
   - 4a static: one global weight per relation type, no question understanding
   - 4b intent: relation and answer-type weights predicted from the question by a linear model learned on `train`
5. Hybrid + typed personalized PageRank, same 4b weights

## Ablations, so the gain is credited correctly
- 2t: hybrid + predicted answer type, no graph
- 3t: untyped expansion + predicted answer type
- 5u: untyped personalized PageRank
- Aliases on or off

## Pass marks as we measure them
- **+5 points:** best of 4a/4b/5 against 2, Recall@20, test. STaRK has no hop labels. Its questions are relational by construction, so all of test counts as multi-hop.
- **Beats untyped:** best typed against best of 3 and 5u, interval above zero.
- **Single-hop, at most 1 point lost:** 1,000 entities outside the question set, each queried with a sentence of its own description with the name masked. No ada embeddings exist for these, so this test uses bge-small for questions and documents.

## Also
- Damage: remove, and separately miswire, 10%, 25%, 50% of relations. Text and embeddings stay clean, which favours the baseline.
- Learned linear fusion against RRF, trained on `train`.
- MuSiQue dev, reported separately: pooled paragraphs, graph from title mentions. It has no types, so it only tests setups 1, 2, 3 and 5u.

## Amendment 1, 2026-12-23 (after seeing val scores, before any test, human, single-hop or MuSiQue score)

Added tests. No pass mark changes.

- **Selection:** "best typed" and "best untyped" are chosen on val, not on test.
- **2w:** hybrid with RRF weights tuned on val. Setup 2 had no tuned settings, while graph setups did.
- **5ut:** untyped PPR + predicted answer type. Without it, setup 5's gain cannot be split between answer type and relation weights.
- **4at / 4bn:** static relation weights + answer type, and intent relation weights without answer type.
- **Tuning fairness:** untyped setups also get a second tuning pass, so they have at least as many tries as typed ones.
- **Stricter credit test:** best typed against best of 3t and 5ut. Reported next to the pass mark, not in place of it.
- **Damage:** also run on 3t and 5ut, with paired intervals between typed and untyped at equal damage.
- **Human-written questions:** the 98 STaRK-Prime human questions, with bge-small for all vectors. Settings are carried over from the synthetic val set. The answer-type and relation models are refitted on bge vectors of `train`. The bge document text has no relation text.
- **Learned fusion:** linear weights over per-question scaled scores, listwise loss, `train` only. Compared with equal and val-tuned RRF, and carried over unchanged to the human, single-hop and MuSiQue questions.
- **MuSiQue:** a random 40% of dev tunes the settings and the other 60% is scored. The first sub-question of each question also gives a single-hop test for untyped expansion.

## Amendment 2, 2026-12-23 (scope changed by the user; the first STaRK test scores had been seen by now)

- No local embedding or other model inference. `bge_mp` and `bge_d` were never finished, so these planned tests are **not run**: human-written questions with vectors, single-hop with vectors, MuSiQue. Published studies replace them. A pass mark not measured here is recorded as "not measured", whatever the published work says.
- Still run here: the STaRK-Prime ablations, damage and learned fusion of amendment 1, on the published ada-002 vectors.
- Added, small, no new embeddings: (a) accuracy of the answer-type model on the 98 human questions, fitted on the finished bge vectors of `train` questions; (b) a **text-only proxy** on the human questions and the 1,000 known-item sentences, BM25 with and without the graph, settings carried over. It has no vector search, so it does not decide any pass mark.
- Learned fusion is no longer carried over to other question sets.

## Amendment 3, 2026-12-23 (wrap-up requested by the coordinator)

- Added after the first test scores were seen, for the engine design only: expansion depth, intermediate limit, search seeds and aliases on setup 4at. They are reported, not used to pick a setup.
- **Not run:** damage on 3t, 5ut and 4at; PageRank with static weights; hybrid with entity linking but no graph; the second tuning pass changed no untyped setting.
