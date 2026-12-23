# Gate F protocol (written before any score)

**Question:** does ontology-aware ranking still help when questions are written by people and the graph is extracted from text? Section 15 of the [architecture](../../docs/architecture.md) sets the gate, and spike 1 sets the pass marks.

**What this run can decide:** the ranking idea, in a Python reference. The same questions are run again through the engine once it exists. A pass here isn't a pass of the engine.

## Data

| Set | Passages | Questions | Graph |
|---|---|---|---|
| HotpotQA | 9,221 | 1,000, written by people, two passages each | Triples extracted by Llama 3 70B |
| MuSiQue | 11,656 | 1,000, two to four passages. Composed by machine from questions that people wrote | Triples extracted by GPT-4o mini |
| Single-hop | Same as MuSiQue | Sub-questions of the MuSiQue questions that need one passage. `#n` is replaced by its answer, and template questions with `>>` are left out | Same |

All of it comes from the [HippoRAG repository](https://github.com/OSU-NLP-Group/HippoRAG) (MIT), including the extracted triples, so no language model runs here. Vectors: all-MiniLM-L6-v2 on the CPU, 384 dimensions, 256 tokens.

**Known gap:** the triples are open, so their relations are free text. The product's extraction helper would only produce relations from the ontology. `ontology.json` is a small general ontology, and each free-text relation is mapped to the closest entry by vector similarity of at least 0.55, or to `related_to`. The mapping and the threshold are fixed before any score. A real helper may do better or worse.

## Setups

1. Vector only
2. Hybrid: vector and BM25, reciprocal rank fusion, weights tuned
3. Hybrid and untyped expansion, two hops
4. Hybrid and typed expansion, one fixed weight per relation
5. Hybrid and untyped expansion, with answer types
6. Hybrid and typed expansion, with answer types
7. Hybrid and PageRank, untyped and typed

The **answer type** comes from the question's wording by fixed rules (`who` gives Person or Organization). It stands in for a client that supplies one, so it can be wrong.

Every graph setup starts from the same entity links and search hits. The final score is a weighted sum of the hybrid score and the graph score.

## Tuning and scoring

- For HotpotQA and MuSiQue, a random 40% (seed 1) tunes the settings, and the other 60% is scored once. HotpotQA's 600 scored questions meet the gate's "at least 500 human questions".
- Relation weights are learned on the 40% only.
- Single-hop questions come only from the scored MuSiQue questions, and use the settings tuned on multi-hop questions, since a client doesn't know the kind of question. At least 500 are needed. If fewer remain, the mark is recorded as not measured.
- **Best typed** and **best untyped** are chosen on the tuning questions.
- Metric: Recall@5 decides, because these questions have two to four right passages. Recall@20 is reported next to it. Paired bootstrap, 5,000 resamples, 95% interval.

## Pass marks

| Mark | Passes if |
|---|---|
| Gain on multi-hop | Best typed gains at least 5 points over hybrid on **HotpotQA**. MuSiQue is reported next to it |
| The ontology matters | Best typed beats best untyped, interval above zero, on both sets. "Untyped" may use answer types in a second, stricter comparison |
| Single-hop is safe | Best typed loses at most 1 point against hybrid on single-hop questions, with the expansion always on. The lower end of the interval must also be above -1 |
