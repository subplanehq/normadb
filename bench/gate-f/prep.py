"""prep.py DOWNLOADS OUT: reads the HippoRAG data, embeds it, and maps free-text relations to the ontology."""
import ast, collections, json, os, re, sys
import numpy as np
from embed import embed, model
D, O = sys.argv[1].rstrip('/') + '/', sys.argv[2].rstrip('/') + '/'
os.makedirs(O, exist_ok=True); m = model(D + 'minilm/m/onnx'); H = D + 'hippo/'
lit = lambda x: ast.literal_eval(x) if isinstance(x, str) else x
onto = json.load(open(os.path.dirname(os.path.abspath(__file__)) + '/ontology.json'))
names = list(onto['relations']); RV = embed(m, [onto['relations'][r][0] for r in names])

def save(name, titles, texts, triples, questions):
    preds = sorted({t[1].strip().lower() for d in triples for t in d})
    pv = embed(m, preds, 256); sim = pv @ RV.T; best = sim.argmax(1)
    rel = {p: (names[b] if sim[i, b] >= .55 else 'related_to') for i, (p, b) in enumerate(zip(preds, best))}
    use = collections.Counter(rel[t[1].strip().lower()] for d in triples for t in d); n = sum(use.values())
    print(name, len(texts), 'passages', n, 'triples', len(preds), 'relation texts, related_to', round(use['related_to'] / n, 3), use.most_common(8), flush=True)
    np.savez(O + name + '.npz', d=embed(m, [a + '\n' + b for a, b in zip(titles, texts)]), q=embed(m, [q['q'] for q in questions]))
    json.dump(dict(titles=titles, texts=texts, triples=[[[t[0], rel[t[1].strip().lower()], t[2]] for t in d] for d in triples], questions=questions), open(O + name + '.json', 'w'))

good = lambda ts: [[str(y) for y in t] for t in ts if len(t) == 3 and all(str(y).strip() for y in t)]
c = json.load(open(H + 'HippoRAG-legacy/data/hotpotqa_corpus.json')); titles = list(c); at = {t: i for i, t in enumerate(titles)}
docs = json.load(open(H + 'HippoRAG-legacy/output/openie_hotpotqa_results_ner_meta-llama_Llama-3-70b-chat-hf_9221.json'))['docs']
assert all(d['passage'].startswith(titles[int(d['idx'])]) for d in docs)
tri = [[] for _ in titles]
for d in docs: tri[int(d['idx'])] = good(lit(d['triples'])) or good(lit(d['extracted_triples']))
qs = [dict(q=x['question'], gold=sorted({at[t] for t, _ in x['supporting_facts']})) for x in json.load(open(H + 'HippoRAG-legacy/data/hotpotqa.json'))]
save('hotpotqa', titles, [''.join(c[t]) for t in titles], tri, qs)

c = json.load(open(H + 'HippoRAG-main/reproduce/dataset/musique_corpus.json')); at = {(x['title'], x['text']): i for i, x in enumerate(c)}
docs = json.load(open(H + 'HippoRAG-main/outputs/musique/openie_results_ner_gpt-4o-mini.json'))['docs']; tri = [[] for _ in c]
for d in docs: tri[at[d['title'], d['text']]] = good(lit(d['extracted_triples']))
qs = []
for x in json.load(open(H + 'HippoRAG-main/reproduce/dataset/musique.json')):
    ps = {p['idx']: at[p['title'], p['paragraph_text']] for p in lit(x['paragraphs']) if p['is_supporting']}; ans, subs = [], []
    for s in lit(x['question_decomposition']):
        q = re.sub(r'#(\d)', lambda k: ans[int(k[1]) - 1], s['question']); ans.append(s['answer'])
        if '>>' not in s['question']: subs.append(dict(q=q, gold=[ps[s['paragraph_support_idx']]]))
    qs.append(dict(q=x['question'], gold=sorted(set(ps.values())), subs=subs))
flat, seen = [], set()
for i, x in enumerate(qs):
    for s in x.pop('subs'):
        if s['q'] not in seen: seen.add(s['q']); flat.append(dict(s, parent=i))
print('single-hop questions', len(flat))
save('musique', [x['title'] for x in c], [x['text'] for x in c], tri, qs + flat)
