"""evaluate.py PREPARED OUT.json: tunes on 40% of the questions, scores the rest once, and prints which marks passed.

The marks are fixed. All are in points of Recall@5, as mean and 95% interval."""
import collections, itertools, json, os, re, sys, unicodedata
import numpy as np, scipy.sparse as sp
D, OUT = sys.argv[1].rstrip('/') + '/', sys.argv[2]
onto = json.load(open(os.path.dirname(os.path.abspath(__file__)) + '/ontology.json')); RELS = list(onto['relations']) + ['related_to']
TYPES = ['Person', 'Organization', 'Place', 'Work', 'Event', 'Date', 'Number', 'Role', 'Kind']; RULES = [(re.compile(p), t) for p, t in onto['answer_rules']]
WORD = re.compile(r'\w+'); STOP = set('a an and are as at be but by for from had has have he her his in is it its of on or she that the their they this to was were which who whom whose what when where why how with did does do'.split())
norm = lambda s: ' '.join(WORD.findall(unicodedata.normalize('NFKC', s).lower()))
DATE, NUM = re.compile(r'\b(1\d{3}|20\d\d)\b|january|february|march|april|june|july|august|september|october|november|december'), re.compile(r'^[\d.,% ]+( \w+)?$')
rows = lambda m: sp.diags(1 / np.maximum(np.asarray(m.sum(1)).ravel(), 1e-9)) @ m

def bm25(texts, queries, k1=1.2, b=.75):
    tok = lambda s: [w for w in norm(s).split() if w not in STOP]; voc, r, c = {}, [], []
    for i, t in enumerate(texts):
        for w in tok(t): r.append(i); c.append(voc.setdefault(w, len(voc)))
    tf = sp.csr_matrix((np.ones(len(r)), (r, c)), (len(texts), len(voc))); tf.sum_duplicates(); dl = np.asarray(tf.sum(1)).ravel(); df = np.bincount(tf.indices, minlength=len(voc))
    idf = np.log(1 + (len(texts) - df + .5) / (df + .5)); x = tf.tocoo(); w = idf[x.col] * x.data * (k1 + 1) / (x.data + k1 * (1 - b + b * dl[x.row] / dl.mean()))
    W = sp.csr_matrix((w, (x.row, x.col)), tf.shape); qr, qc = zip(*[(i, voc[w]) for i, q in enumerate(queries) for w in set(tok(q)) if w in voc])
    return np.asarray((sp.csr_matrix((np.ones(len(qr)), (qr, qc)), (len(queries), len(voc))) @ W.T).todense(), np.float32)

def ranks(s): r = np.empty(s.shape, np.int32); np.put_along_axis(r, np.argsort(-s, 1, 'stable'), np.arange(s.shape[1])[None], 1); return r
peak = lambda s: s / np.maximum(s.max(1, keepdims=True), 1e-9)

class Set:
    def __init__(z, name):
        j = json.load(open(D + name + '.json')); v = np.load(D + name + '.npz'); z.q = j['questions']; docs = [a + '\n' + b for a, b in zip(j['titles'], j['texts'])]
        z.vec = v['q'] @ v['d'].T; z.rv, z.rb = ranks(z.vec), ranks(bm25(docs, [q['q'] for q in z.q])); z.gold = [q['gold'] for q in z.q]
        ent, m, tri, vote = {}, [], [], collections.defaultdict(collections.Counter); eid = lambda s: ent.setdefault(s, len(ent))
        for i, t in enumerate(j['titles']): m.append((i, eid(norm(t) or '?')))
        for i, d in enumerate(j['triples']):
            for a, r, b in d:
                a, b = norm(a), norm(b)
                if not a or not b or a == b: continue
                x, y = eid(a), eid(b); m += [(i, x), (i, y)]; tri.append((x, RELS.index(r), y))
                if r != 'related_to': _, dom, rng = onto['relations'][r]; vote[x][dom] += 1; vote[y][rng] += 1
        n = len(ent); z.M = sp.csr_matrix((np.ones(len(m)), tuple(zip(*m))), (len(docs), n)); z.M.data[:] = 1; tri = np.array(sorted(set(tri)))
        z.A = []  # per relation, forwards then backwards, each divided by the square root of the node's relation count
        for r in range(len(RELS)):
            t = tri[tri[:, 1] == r]; a = sp.csr_matrix((np.ones(len(t)), (t[:, 0], t[:, 2])), (n, n))
            for x in (a, a.T.tocsr()): z.A.append(sp.diags(1 / np.sqrt(np.maximum(np.asarray(x.sum(1)).ravel(), 1))) @ x)
        u = sp.csr_matrix((np.ones(len(tri)), (tri[:, 0], tri[:, 2])), (n, n)); u = ((u + u.T) > 0).astype(float); z.U = sp.diags(1 / np.sqrt(np.maximum(np.asarray(u.sum(1)).ravel(), 1))) @ u
        z.T = np.zeros((n, len(TYPES)), np.float32)
        for s, i in ent.items():
            k = 'Number' if NUM.match(s) and not DATE.search(s) else 'Date' if DATE.search(s) and len(s) < 25 else next((t for t, _ in vote[i].most_common() if t in TYPES), None)
            if k: z.T[i, TYPES.index(k)] = 1
        z.want = np.array([[any(t in ts for ts in [next((ts for p, ts in RULES if p.search(q['q'].lower())), [])]) for t in TYPES] for q in z.q], np.float32)
        z.rare = 1 / np.sqrt(np.asarray(z.M.sum(0)).ravel()); r, c = [], []
        for i, q in enumerate(z.q):
            w, k = norm(q['q']).split(), 0
            while k < len(w):
                for l in range(min(10, len(w) - k), 0, -1):
                    s = ' '.join(w[k:k + l])
                    if s in ent and len(s) > 2 and s not in STOP: r.append(i); c.append(ent[s]); k += l - 1; break
                k += 1
        z.link = sp.csr_matrix((np.ones(len(r)), (r, c)), (len(z.q), n)); z.back = (sp.diags(z.rare) @ z.M.T).tocsr()
        print(name, len(docs), 'passages', n, 'entities', len(tri), 'relations', 'typed entities', round(float(z.T.max(1).mean()), 2), 'questions with an answer type', round(float(z.want.max(1).mean()), 2), flush=True)
    def hybrid(z, w): return w / (60 + z.rv) + (1 - w) / (60 + z.rb)
    def seeds(z, h, ix):
        top = np.argsort(-h[ix], 1)[:, :10]; w = 1 / (1 + np.arange(10)); s = sp.csr_matrix((np.tile(w, len(ix)), (np.repeat(np.arange(len(ix)), 10), top.ravel())), (len(ix), z.M.shape[0]))
        return rows(sp.csr_matrix(s @ rows(z.M))) + rows(z.link[ix])
    def graph(z, seed, A, ix, hops, a, beta, ppr):
        if ppr:
            P = rows(A); x = s = np.asarray(seed.todense(), np.float32)
            for _ in range(12): x = .5 * s + .5 * (P.T @ x.T).T
            e = x
        else:
            x, e = seed, seed
            for h in range(hops): x = a * (x @ A); e = e + x
            e = np.asarray(e.todense(), np.float32)
        if beta: e = e * (1 + beta * (z.want[ix] @ z.T.T))
        return np.asarray((z.back.T @ e.T).T, np.float32)

def recall(s, gold, k): t = np.argpartition(-s, k, 1)[:, :k]; return np.array([len(set(a) & set(g)) / len(g) for a, g in zip(t.tolist(), gold)])

def learn(z, h, ix):
    """One weight per relation and direction: how much more often it leads to a right passage than chance."""
    seed = z.seeds(h, ix); G = sp.csr_matrix((np.ones(sum(len(z.gold[i]) for i in ix)), ([r for r, i in enumerate(ix) for _ in z.gold[i]], [g for i in ix for g in z.gold[i]])), (len(ix), z.M.shape[0]))
    hit = (G @ z.M > 0).astype(float); good, total = zip(*[((x := seed @ a).multiply(hit).sum(), x.sum()) for a in z.A]); good, total = np.array(good), np.array(total)
    return np.clip((good + 5 * good.sum() / total.sum()) / (total + 5) / (good.sum() / total.sum()), .1, 5)

def run(name, tune, test, extra=()):
    z = Set(name); g = z.gold; sub = lambda ix: [g[i] for i in ix]
    w = max(np.linspace(0, 1, 11), key=lambda w: recall(z.hybrid(w)[tune], sub(tune), 5).mean()); h = z.hybrid(w); lift = learn(z, h, tune); typed = sum(x * a for x, a in zip(lift, z.A)).tocsr()
    setups = {}
    for typ, ans, ppr in itertools.product((0, 1), (0, 1), (0, 1)):
        best = (-1,)
        for hops, a, beta in itertools.product((1, 2) if not ppr else (0,), (.3, 1.) if not ppr else (0,), (.5, 2.) if ans else (0,)):
            s = peak(z.graph(z.seeds(h, tune), typed if typ else z.U, tune, hops, a, beta, ppr))
            for lam in (.05, .1, .2, .4, .8): best = max(best, (recall(peak(h[tune]) + lam * s, sub(tune), 5).mean(), hops, a, beta, lam))
        setups[' '.join(['typed' if typ else 'untyped', 'PageRank' if ppr else 'expansion'] + ['+ answer type'] * ans)] = (typ, ppr, best)
    out = dict(vector_share=float(w), settings={k: dict(zip(('tune_recall5', 'hops', 'decay', 'answer_boost', 'graph_weight'), map(float, b))) for k, (_, _, b) in setups.items()},
               relation_weights={r: [round(float(lift[2 * i]), 2), round(float(lift[2 * i + 1]), 2)] for i, r in enumerate(RELS)})
    pick = lambda f: max((k for k in setups if f(k)), key=lambda k: setups[k][2][0]); isT = lambda k: k.startswith('typed')
    T, U, U0 = pick(isT), pick(lambda k: not isT(k)), pick(lambda k: not isT(k) and 'answer' not in k); out['picked'] = dict(typed=T, untyped=U, untyped_no_answer_type=U0)
    for label, ix in (('test', test),) + tuple(extra):
        S = {'vector': z.vec[ix], 'BM25': -z.rb[ix].astype(np.float32), 'hybrid': h[ix]}
        for k, (typ, ppr, (_, hops, a, beta, lam)) in setups.items(): S[k] = peak(h[ix]) + lam * peak(z.graph(z.seeds(h, ix), typed if typ else z.U, ix, hops, a, beta, ppr))
        R = {k: (recall(s, sub(ix), 5), recall(s, sub(ix), 20)) for k, s in S.items()}; rng = np.random.default_rng(1); bs = rng.integers(0, len(ix), (5000, len(ix)))
        ci = lambda a, b, k: [round(100 * float(x), 1) for x in ((R[a][k] - R[b][k]).mean(), *np.quantile((R[a][k] - R[b][k])[bs].mean(1), (.025, .975)))]
        out[label] = dict(questions=len(ix), recall5={k: round(100 * float(r[0].mean()), 1) for k, r in R.items()}, recall20={k: round(100 * float(r[1].mean()), 1) for k, r in R.items()},
                          typed_minus_hybrid=ci(T, 'hybrid', 0), typed_minus_untyped=ci(T, U0, 0), typed_minus_untyped_with_answer_type=ci(T, U, 0), typed_minus_hybrid_at20=ci(T, 'hybrid', 1))
        print(name, label, json.dumps(out[label], indent=1), flush=True)
    print(name, out['picked'], out['settings']); return out

def split(n): p = np.random.default_rng(1).permutation(n); c = int(.4 * n); return np.sort(p[:c]), np.sort(p[c:])
res = {}; tu, te = split(1000); res['hotpotqa'] = run('hotpotqa', tu, te)
q = json.load(open(D + 'musique.json'))['questions']; keep = set(te.tolist()); one = np.array([i for i, x in enumerate(q) if x.get('parent') in keep])
print('single-hop questions scored', len(one)); res['musique'] = run('musique', tu, te, (('single_hop', one),)); json.dump(res, open(OUT, 'w'), indent=1)
hot, mus, single = res['hotpotqa']['test'], res['musique']['test'], res['musique']['single_hop']
marks = {'gain on multi-hop': hot['typed_minus_hybrid'][0] >= 5,
         'the ontology matters': all(x['typed_minus_untyped'][1] > 0 for x in (hot, mus)),
         'single-hop is safe': single['questions'] >= 500 and single['typed_minus_hybrid'][0] >= -1 and single['typed_minus_hybrid'][1] > -1}
print('marks', marks)
