# Gate F results (2026-12-23)

**Not passed.** All three marks were missed. The graph helps on questions that need several documents. Its relation types and answer types add nothing that this test could measure.

This is the Python reference from [PROTOCOL.md](PROTOCOL.md), not the engine. All numbers are Recall@5 in percent, with 95% intervals. Everything else is in `results.json`.

| Mark | Needed | Measured | Verdict |
|---|---|---|---|
| Gain on multi-hop, HotpotQA | Best typed at least +5 over hybrid | **+4.8** (3.2 to 6.6) | Missed |
| The ontology matters | Best typed above best untyped on both sets, interval above 0 | HotpotQA +0.3 (-0.6 to 1.2), MuSiQue +0.7 (-0.3 to 1.6) | Missed |
| Single-hop is safe | Loses at most 1, and the interval stays above -1 | -0.8 (-2.8 to 1.3) | Missed: too uncertain with 530 questions |

| Setup | HotpotQA, 600 questions | MuSiQue, 600 | Single-hop, 530 |
|---|---|---|---|
| Vector | 71.2 | 48.3 | 88.9 |
| BM25 | 73.2 | 46.7 | 84.0 |
| Hybrid | 76.2 | 49.8 | 90.4 |
| Untyped expansion | 80.7 | 54.1 | 89.6 |
| Typed expansion | **81.0** | **54.8** | 89.8 |
| Typed expansion and answer type | 80.8 | 54.7 | 89.6 |
| Untyped PageRank | 80.6 | 52.6 | 90.6 |
| Typed PageRank | 80.3 | 52.7 | 90.6 |

On MuSiQue, the best typed setup gains 4.9 points over hybrid (3.5 to 6.3). At Recall@20 the gain is 2.8 points on HotpotQA and 6.1 on MuSiQue.

## What it does and doesn't show

- **Shown:** a graph extracted from text finds more of the right passages on multi-hop questions, by about 5 points.
- **Not shown:** that an ontology improves the ranking. A small gain, below about 1.5 points, is still possible.
- **The graph is a weak test of types.** Its relations are free text, and more than half could only be mapped to `related_to`. An extraction guided by the ontology could give another result. It needs a language model to test, and this run had none.
- **The answer type came from the question's wording** by fixed rules, so it can be wrong.
- **The questions are about Wikipedia**, not company documents.

## Run it again

`prep.py` lists the files it expects under `DOWNLOADS`. They come from the HippoRAG repository, and the ONNX model from Chroma's public download.

    pip install -r requirements.txt
    python prep.py DOWNLOADS DATA
    python evaluate.py DATA results.json
