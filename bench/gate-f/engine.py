"""engine.py PREPARED URL OUT.json: the test of evaluate.py through the engine's HTTP API.

Loads the two sets and searches each with the setups that the engine offers. The search weights are the ones
that evaluate.py tuned on the other 40% of the questions, so nothing is tuned here. The engine takes
one weight per relation, so it gets the larger of the two directions. The key is in NORMA_KEY."""
import base64, collections, http.client, json, os, re, secrets, sys, threading, time, unicodedata, urllib.parse
from concurrent.futures import ThreadPoolExecutor
import numpy as np
D, URL, OUT = sys.argv[1].rstrip('/') + '/', urllib.parse.urlparse(sys.argv[2]), sys.argv[3]
HERE = os.path.dirname(os.path.abspath(__file__)) + '/'
onto = json.load(open(HERE + 'ontology.json')); tuned = json.load(open(HERE + 'results.json'))
TYPES = ['Person', 'Organization', 'Place', 'Work', 'Event', 'Date', 'Number', 'Role', 'Kind']
RULES = [(re.compile(p), t) for p, t in onto['answer_rules']]
WORD = re.compile(r'\w+'); norm = lambda s: ' '.join(WORD.findall(unicodedata.normalize('NFKC', s).lower()))
DATE = re.compile(r'\b(1\d{3}|20\d\d)\b|january|february|march|april|june|july|august|september|october|november|december'); NUM = re.compile(r'^[\d.,% ]+( \w+)?$')
local = threading.local()

def call(method, path, body=None):
    """Sends the same bytes again while there is no clear answer, as docs/api.md asks."""
    data = None if body is None else json.dumps(body).encode()
    head = {'Authorization': 'Bearer ' + os.environ.get('NORMA_KEY', ''), 'Content-Type': 'application/json'}
    for n in range(12):
        try:
            c = getattr(local, 'c', None) or http.client.HTTPConnection(URL.hostname, URL.port, timeout=60); local.c = c
            c.request(method, path, data, head); r = c.getresponse(); text = r.read()
            if r.status < 300: return json.loads(text)
            if r.status < 500 and r.status != 429: raise SystemExit(f'{method} {path}: {r.status} {text[:500]}')
        except (OSError, http.client.HTTPException): local.c = None
        time.sleep(min(5, .2 * 2 ** n))
    raise SystemExit(f'{method} {path}: no answer')

def schema():
    out = ['format = 1', 'name = "gate_f"', '', '[entity.Thing]', 'properties.name = { type = "text", required = true, language = "en" }']
    for t in TYPES: out += ['', f'[entity.{t}]', 'extends = "Thing"']
    out += ['', '[passage.Paragraph]', '', '[relation.mentions]', 'from = "Paragraph"', 'to = "Thing"', 'inverse = "mentioned_in"']
    # The free-text relations often break the ontology's own endpoint types, so the schema doesn't limit them.
    for r in list(onto['relations']) + ['related_to']: out += ['', f'[relation.{r}]', 'from = "Thing"', 'to = "Thing"']
    return '\n'.join(out) + '\n'

vec = lambda v: base64.b64encode(np.asarray(v, '<f4').tobytes()).decode()

def load(name):
    j = json.load(open(D + name + '.json')); v = np.load(D + name + '.npz'); ns = f'gate-f-{name}-{secrets.token_hex(4)}'
    call('PUT', f'/v1/ns/{ns}', dict(request_id=secrets.token_hex(16), permissions=False, ontology=schema(), vector_spaces=[dict(name='text', kind='dense', dimensions=int(v['d'].shape[1]), distance='cosine')]))
    vote, rel, men = collections.defaultdict(collections.Counter), set(), collections.defaultdict(set)
    for i, t in enumerate(j['titles']): men[i].add(norm(t) or '?')
    for i, d in enumerate(j['triples']):
        for a, r, b in d:
            a, b = norm(a), norm(b)
            if not a or not b or a == b: continue
            men[i] |= {a, b}; rel.add((a, r, b))
            if r != 'related_to': _, dom, rng = onto['relations'][r]; vote[a][dom] += 1; vote[b][rng] += 1
    kind = {s: 'Number' if NUM.match(s) and not DATE.search(s) else 'Date' if DATE.search(s) and len(s) < 25 else next((t for t, _ in vote[s].most_common() if t in TYPES), 'Thing') for s in {x for m in men.values() for x in m}}
    key = lambda s: s.encode()[:512].decode(errors='ignore'); eid = {s: f'{t}/{key(s)}' for s, t in kind.items()}
    ents = {e: dict(kind='entity', type=kind[s], key=key(s), aliases=[s], properties=dict(name=s)) for s, e in eid.items()}
    first = list(ents.values())
    then = [dict(kind='passage', type='Paragraph', key=str(i), text=t + '\n' + x, mentions=sorted({eid[s] for s in men[i]}), vectors=dict(text=dict(values=vec(v['d'][i])))) for i, (t, x) in enumerate(zip(j['titles'], j['texts']))]
    then += [dict(kind='relation', type=r, **{'from': eid[a], 'to': eid[b]}) for a, r, b in sorted(rel) if eid[a] != eid[b]]
    start = time.time()
    for records in (first, then):  # entities before what links to them
        with ThreadPoolExecutor(4) as pool: list(pool.map(lambda k: call('POST', f'/v1/ns/{ns}/write', dict(request_id=secrets.token_hex(16), operations=[dict(op='put', record=r) for r in records[k:k + 500]])), range(0, len(records), 500)))
    print(name, len(first), 'entities', len(then), 'passages and relations loaded in', round(time.time() - start), 's', flush=True)
    return ns, j['questions'], v['q']

def search(ns, q, v, setup, w, s):
    body = dict(text=q, vectors=[dict(space='text', values=vec(v))], kinds=['passage'], limit=20, include=dict(properties=False, text=False, evidence=False), fusion=dict(method='rrf', weights=dict(text=1 - w, vector=w)))
    if setup == 'vector': del body['text'], body['fusion']
    if setup == 'BM25': del body['vectors'], body['fusion']
    if 'expansion' in setup or 'PageRank' in setup:
        body['expand'] = dict(method='pagerank') if 'PageRank' in setup else dict(method='typed', hops=2)
        body['fusion']['weights']['graph'] = s['graph_weight']
        if setup.startswith('untyped'): body['relation_weights'] = {r: 1 for r in list(onto['relations']) + ['related_to']}
        else: body['relation_weights'] = {r: max(x) for r, x in tuned[s['set']]['relation_weights'].items()}
        if 'answer' in setup: body['answer_types'] = [dict(type=t) for t in next((ts for p, ts in RULES if p.search(q.lower())), []) if t in TYPES]
    a = call('POST', f'/v1/ns/{ns}/search', body)
    return [int(h['id'].split('/', 1)[1]) for h in a['results']], a['took_ms']

SETUPS = ['vector', 'BM25', 'hybrid', 'untyped expansion', 'typed expansion', 'typed expansion + answer type', 'untyped PageRank', 'typed PageRank']

def score(name, label, ns, qs, vs, ix):
    got, out = {}, dict(questions=len(ix), recall5={}, recall20={}, median_ms={})
    for setup in SETUPS:
        s = dict(tuned[name]['settings'].get(setup, {}), set=name)
        with ThreadPoolExecutor(4) as pool: r = list(pool.map(lambda i: search(ns, qs[i]['q'], vs[i], setup, tuned[name]['vector_share'], s), ix))
        rec = lambda k: np.array([len(set(h[:k]) & set(qs[i]['gold'])) / len(qs[i]['gold']) for i, (h, _) in zip(ix, r)])
        got[setup] = rec(5); out['recall5'][setup] = round(100 * got[setup].mean(), 1); out['recall20'][setup] = round(100 * rec(20).mean(), 1); out['median_ms'][setup] = round(float(np.median([t for _, t in r])), 1)
    bs = np.random.default_rng(1).integers(0, len(ix), (5000, len(ix)))
    ci = lambda a, b: [round(100 * float(x), 1) for x in ((got[a] - got[b]).mean(), *np.quantile((got[a] - got[b])[bs].mean(1), (.025, .975)))]
    out['typed_minus_hybrid'] = ci('typed expansion', 'hybrid'); out['typed_minus_untyped'] = ci('typed expansion', 'untyped expansion')
    print(name, label, json.dumps(out, indent=1), flush=True); return out

test = np.sort(np.random.default_rng(1).permutation(1000)[400:]).tolist(); res = {}
ns, qs, vs = load('hotpotqa'); res['hotpotqa'] = score('hotpotqa', 'test', ns, qs, vs, test)
ns, qs, vs = load('musique'); res['musique'] = score('musique', 'test', ns, qs, vs, test)
keep = set(test); res['single_hop'] = score('musique', 'single_hop', ns, qs, vs, [i for i, q in enumerate(qs) if q.get('parent') in keep])
json.dump(res, open(OUT, 'w'), indent=1)
