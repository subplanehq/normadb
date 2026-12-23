// A stand-in for the engine with made-up records, for working on the interface and for its tests.
// Like the engine, it refuses request fields that docs/api.md doesn't list. It is never shipped.
'use strict';
const T = '2025-11-02T09:00:00Z', enc = encodeURIComponent;
const E = (type, key, properties, x = {}) => ({ id: `${type}/${key}`, kind: 'entity', type, key, properties, ...x });
const P = (key, document, text, mentions = []) => ({ id: `Passage/${key}`, kind: 'passage', type: 'Passage', key, document, text, mentions, properties: {} });
const R = (type, from, to, x = {}) => ({ id: `~${type}/${enc(from)}/${enc(to)}`, kind: 'relation', type, from, to, properties: {}, ...x });
const src = (n, confidence, x = {}) => ({ confidence, source: { document: `Document/contract-${n}`, passage: `Passage/c${n}-1`, uri: `https://files.example/contract-${n}.txt` }, ...x });

const PEOPLE = [['ann-li', 'Ann Li', 'Head of procurement'], ['omar-haddad', 'Omar Haddad', 'Finance director'], ['june-park', 'June Park', 'Data protection officer']];
const RIGHTS = ['read', 'write', 'branch', 'merge'];
const prop = (name, type) => ({ name, type, list: false, required: false, unique: false });
const ent = (name, ...properties) => ({ name, parents: [], subtypes: [], abstract: false, properties });
const rel = (name, from, to, inverse, chain = false) => ({ name, from: [from], to: [to], inverse, symmetric: false, chain, weight: 1, min_out: 0, min_in: 0, properties: [] });
const COMPILED = {
  entities: [ent('Contract', prop('name', 'string'), prop('value_eur', 'int')), ent('Department', prop('name', 'string')), ent('Document', prop('name', 'string')), ent('Person', prop('name', 'string'), prop('title', 'string')), ent('Policy', prop('name', 'string'), prop('limit_eur', 'int')), ent('Supplier', prop('name', 'string'), prop('country', 'string'))],
  passages: [ent('Passage')],
  relations: [rel('approved_by', 'Contract', 'Person', 'approved'), rel('supplied_by', 'Contract', 'Supplier', 'supplies'), rel('works_in', 'Person', 'Department', 'employs'), rel('governed_by', 'Contract', 'Policy', 'governs'), rel('reports_to', 'Person', 'Person', 'manages', true), rel('mentions', 'Passage', 'Supplier', 'mentioned_in')],
};
const READ = ['branch', 'snapshot', 'at_seq', 'min_seq', 'latest'], MERGE = ['min_seq', 'direction', 'source_version', 'target_version', 'resolutions', 'message'];
const FIELDS = {
  search: [...READ, 'text', 'vectors', 'sparse', 'aliases', 'start', 'kinds', 'types', 'filter', 'valid_at', 'min_confidence', 'within', 'expand', 'follow_chains', 'relation_weights', 'answer_types', 'answer_types_only', 'fusion', 'maxsim', 'exact', 'effort', 'limit', 'include', 'explain', 'deadline_ms'],
  'records/get': [...READ, 'ids', 'include'], 'records/list': [...READ, 'types', 'kinds', 'filter', 'valid_at', 'limit', 'cursor', 'include'],
  neighbors: [...READ, 'id', 'relations', 'valid_at', 'limit', 'cursor', 'include'],
  diff: ['min_seq', 'direction', 'types', 'kinds', 'changes', 'only_conflicts', 'min_confidence', 'max_confidence', 'sample', 'seed', 'limit', 'cursor'],
  'diff/summary': ['min_seq', 'direction'], 'merge/check': MERGE, merge: ['request_id', ...MERGE],
};
class Refused extends Error { constructor(status, code, message, x = {}) { super(message); this.status = status; this.body = { error: { code, message, retry: 'no', ...x } }; } }
const fail = (...a) => { throw new Refused(...a); };

function createMock({ rights = RIGHTS, facts = 36 } = {}) {
  const base = [
    ...PEOPLE.map(([k, name, title]) => E('Person', k, { name, title }, k === 'ann-li' ? { aliases: ['A. Li'] } : {})),
    E('Department', 'procurement', { name: 'Procurement' }), E('Department', 'finance', { name: 'Finance' }),
    E('Supplier', 'northwind', { name: 'Northwind Components', country: 'Denmark' }), E('Supplier', 'kestrel', { name: 'Kestrel Logistics', country: 'Ireland' }),
    E('Contract', 'q3-supplier', { name: 'Q3 supplier contract', value_eur: 420000 }, src(91, .98, { valid_from: '2025-07-01T00:00:00Z', valid_to: '2026-07-01T00:00:00Z' })),
    E('Contract', 'freight-2025', { name: 'Freight agreement 2025', value_eur: 185000 }, src(77, .95, { valid_from: '2025-01-01T00:00:00Z', valid_to: '2026-01-01T00:00:00Z' })),
    E('Policy', 'spend-approval', { name: 'Spend approval policy', limit_eur: 250000 }, { acl: 'finance' }),
    E('Document', 'contract-91', { name: 'Contract 91, signed copy' }), E('Document', 'contract-77', { name: 'Contract 77, signed copy' }), E('Document', 'policy-12', { name: 'Policy 12' }),
    P('c91-1', 'Document/contract-91', 'This supply contract between the company and Northwind Components starts on 1 July 2025 and was approved by Ann Li, Head of procurement.'),
    P('c77-1', 'Document/contract-77', 'Kestrel Logistics provides freight services through 31 December 2025. Approved for the company by Omar Haddad.'),
    P('p12-1', 'Document/policy-12', 'Any supplier contract above EUR 250,000 needs approval from both procurement and finance.'),
    R('mentions', 'Passage/c91-1', 'Supplier/northwind'), R('mentions', 'Passage/c77-1', 'Supplier/kestrel'),
    R('approved_by', 'Contract/q3-supplier', 'Person/ann-li', src(91, .97, { valid_from: '2025-06-24T00:00:00Z' })), R('approved_by', 'Contract/freight-2025', 'Person/omar-haddad', src(77, .93)),
    R('supplied_by', 'Contract/q3-supplier', 'Supplier/northwind', src(91, .99)), R('supplied_by', 'Contract/freight-2025', 'Supplier/kestrel', src(77, .96)),
    R('works_in', 'Person/ann-li', 'Department/procurement'), R('works_in', 'Person/omar-haddad', 'Department/finance'), R('works_in', 'Person/june-park', 'Department/finance'),
    R('governed_by', 'Contract/q3-supplier', 'Policy/spend-approval', { confidence: .88 }), R('governed_by', 'Contract/freight-2025', 'Policy/spend-approval', { confidence: .71 }),
    R('reports_to', 'Person/ann-li', 'Person/omar-haddad'),
  ];
  const main = new Map(base.map(r => [r.id, r])), extracted = [];
  const towns = ['Aarhus', 'Cork', 'Lyon', 'Porto', 'Ghent', 'Turku'], goods = ['Packaging', 'Tooling', 'Cleaning', 'Catering', 'Courier', 'Printing'];
  for (let i = 0; i < facts; i++) {
    const n = 101 + i, who = PEOPLE[i % 3], low = i % 6 === 5, c = low ? .58 : i % 3 === 1 ? .81 : .95, name = `${goods[i % 6]} contract, ${towns[(i / 6 | 0) % 6]}`;
    for (const r of [P(`c${n}-1`, `Document/contract-${n}`, `${name}, number ${n}. Approved for the company by ${who[1]}.`), E('Document', `contract-${n}`, { name: `Contract ${n}` })]) main.set(r.id, r);
    extracted.push(E('Contract', `c-${n}`, { name }, src(n, .96)), R('approved_by', `Contract/c-${n}`, 'Person/' + (low ? PEOPLE[(i + 1) % 3] : who)[0], src(n, c)));
  }
  const got = id => main.get(id), edit = (id, p, x = {}) => ({ ...got(id), ...x, properties: { ...got(id).properties, ...p } });
  const changed = (id, base, source, fields, x = {}) => ({ id, change: 'changed', base, source, target: got(id), fields, conflicts: [], widens_access: false, ...x });
  const branches = {
    main: { name: 'main', parent: null, created_at: T, seq: 1842, version: 611 },
    'extract-contracts': { name: 'extract-contracts', parent: 'main', created_at: '2025-12-20T10:12:00Z', seq: 1840, version: 614 },
    'supplier-cleanup': { name: 'supplier-cleanup', parent: 'main', created_at: '2025-12-18T15:40:00Z', seq: 1833, version: 609 },
  };
  const diffs = {
    'extract-contracts': extracted.map(r => ({ id: r.id, change: 'created', base: null, source: r, target: null, fields: [], conflicts: [], widens_access: false })),
    'supplier-cleanup': [
      changed('Supplier/northwind', edit('Supplier/northwind', { name: 'Northwind' }), edit('Supplier/northwind', { name: 'Northwind Components A/S' }), ['properties.name'], { conflicts: ['properties.name'] }),
      changed('Policy/spend-approval', got('Policy/spend-approval'), edit('Policy/spend-approval', {}, { acl: 'all-staff' }), ['acl'], { widens_access: true }),
      changed('Supplier/kestrel', got('Supplier/kestrel'), edit('Supplier/kestrel', { country: 'Northern Ireland' }), ['properties.country']),
      { id: 'Document/policy-12', change: 'deleted', base: got('Document/policy-12'), source: null, target: got('Document/policy-12'), fields: [], conflicts: [], widens_access: false },
    ],
  };
  const merged = new Map();
  const all = q => { const b = q.branch || 'main'; if (!branches[b]) fail(404, 'branch_not_found', 'No branch with this name.'); const m = new Map(main); for (const c of diffs[b] || []) c.source ? m.set(c.id, c.source) : m.delete(c.id); return m; };
  const snap = q => q.snapshot ? { branch: 'main', seq: 1650, name: q.snapshot } : { branch: q.branch || 'main', seq: branches[q.branch || 'main'].seq };
  const page = (list, q, size) => { const from = +(q.cursor || 0), to = from + (q.limit || size); return { items: list.slice(from, to), next_cursor: to < list.length ? String(to) : null }; };
  const fits = (r, q) => (!q.types || q.types.includes(r.type)) && (!q.valid_at || ((!r.valid_from || r.valid_from <= q.valid_at) && (!r.valid_to || q.valid_at < r.valid_to))) && (q.min_confidence == null || r.confidence >= q.min_confidence);

  function search(q) {
    const m = all(q), rels = [...m.values()].filter(r => r.kind === 'relation'), terms = (q.text || '').toLowerCase().split(/\W+/).filter(w => w.length > 2);
    const hay = r => [r.key, r.text, ...Object.values(r.properties)].join(' ').toLowerCase();
    const text = [...m.values()].filter(r => r.kind !== 'relation').map(r => ({ r, n: terms.filter(t => hay(r).includes(t)).length })).filter(x => x.n).sort((a, b) => b.n - a.n || (a.r.id < b.r.id ? -1 : 1));
    const out = new Map(text.slice(0, 50).map((x, i) => [x.r.id, { by: [{ search: 'text', rank: i + 1, score: x.n * 1.37 }], paths: [], s: 1 / (61 + i) }]));
    if (q.expand) { let g = 0; for (const x of text.slice(0, 5)) for (const e of rels) {
      const back = e.to === x.r.id; if (!back && e.from !== x.r.id) continue;
      const to = back ? e.from : e.to, h = out.get(to) || { by: [], paths: [], s: 0 };
      if (!h.by.some(f => f.search === 'graph')) { h.by.push({ search: 'graph', rank: ++g, score: .5 / g }); h.s += 1 / (60 + g); }
      h.paths.push({ score: .7, implied: false, steps: [{ from: x.r.id, relation: e.id, type: e.type, to, backwards: back }] }); out.set(to, h);
    } }
    const hits = [...out].map(([id, h]) => ({ id, h, r: m.get(id) })).filter(x => fits(x.r, q)).sort((a, b) => b.h.s - a.h.s).slice(0, q.limit || 10);
    return { snapshot: snap(q), complete: true, warnings: [], took_ms: 6.8,
      results: hits.map(({ id, h, r }) => ({ id, score: h.s, record: r, evidence: { found_by: h.by, paths: h.paths.slice(0, 3), source: r.source, confidence: r.confidence, valid_from: r.valid_from, valid_to: r.valid_to } })),
      ...(q.explain && { explain: { plan: { vector: 'none', permitted: m.size, text: 'exhaustive', shards: 1 },
        stages: [{ name: 'pin', took_ms: .2 }, { name: 'scope', took_ms: .4 }, { name: 'text', took_ms: 2.9, candidates: text.length }, { name: 'expand', took_ms: 2.1, candidates: out.size }, { name: 'fuse', took_ms: .3 }, { name: 'assemble', took_ms: .9 }],
        terms: terms.map(term => ({ term, documents: [...m.values()].filter(r => hay(r).includes(term)).length, weight: 1.3 })),
        hits: hits.map(x => ({ id: x.id, parts: x.h.by.map(f => ({ search: f.search, rank: f.rank, raw: f.score, contribution: 1 / (60 + f.rank) })) })) } }) };
  }
  function neighbors(q) {
    const m = all(q), node = m.get(q.id); if (!node) fail(404, 'not_found', 'No such record.');
    const groups = new Map();
    for (const e of m.values()) if (e.kind === 'relation') for (const backwards of [false, true]) {
      if ((backwards ? e.to : e.from) !== q.id) continue;
      const k = e.type + '|' + backwards; if (!groups.has(k)) groups.set(k, { type: e.type, backwards, items: [] });
      groups.get(k).items.push({ relation: e, record: m.get(backwards ? e.from : e.to) });
    }
    const [only, from] = q.cursor ? q.cursor.split('#') : [];
    return { snapshot: snap(q), node, groups: [...groups].filter(([k]) => !only || k === only).map(([k, g]) => { const p = page(g.items, { cursor: from, limit: q.limit }, 20); return { ...g, total: g.items.length, items: p.items, next_cursor: p.next_cursor && k + '#' + p.next_cursor }; }) };
  }
  const pair = b => ({ source_version: b.version, target_version: branches[b.parent].version });
  const counts = d => Object.fromEntries(['created', 'changed', 'deleted'].map(k => [k, d.filter(c => c.change === k).length]));
  const rec = c => c.source || c.target;
  function diff(b, q) {
    const d = diffs[b.name]; let list = d.filter(c => { const r = rec(c), x = c.source?.confidence; return (!q.types || q.types.includes(r.type)) && (!q.kinds || q.kinds.includes(r.kind)) && (!q.changes || q.changes.includes(c.change)) && (!q.only_conflicts || c.conflicts.length)
      && (q.min_confidence == null || x >= q.min_confidence) && (q.max_confidence == null || x < q.max_confidence); });
    if (q.sample) { const order = i => (((i + 1) * 2654435761) ^ (q.seed || 0)) >>> 0; list = list.map((c, i) => [order(i), c]).sort((a, z) => a[0] - z[0]).slice(0, q.sample).map(x => x[1]); }
    const p = page(list, q, 100);
    return { ...pair(b), counts: counts(d), conflicts: d.filter(c => c.conflicts.length).length, changes: p.items, next_cursor: p.next_cursor };
  }
  function summary(b) {
    const g = new Map();
    for (const c of diffs[b.name]) { const r = rec(c), x = c.source?.confidence, confidence = x == null ? null : Math.floor(Math.min(x, .999) * 10) / 10, k = [r.type, c.change, confidence].join();
      if (!g.has(k)) g.set(k, { type: r.type, kind: r.kind, change: c.change, confidence, count: 0, conflicts: 0 }); g.get(k).count++; if (c.conflicts.length) g.get(k).conflicts++; }
    return { ...pair(b), groups: [...g.values()] };
  }
  function check(b, q) {
    if (!rights.includes('merge')) fail(403, 'right_required', 'This needs the right merge.', { details: { right: 'merge' } });
    const v = pair(b); if (q.source_version !== v.source_version || q.target_version !== v.target_version) fail(409, 'version_changed', 'A side of the merge changed.', { retry: 'changed', details: v });
    const unresolved = diffs[b.name].flatMap(c => c.conflicts.filter(f => !(q.resolutions || []).some(r => r.id === c.id && (!r.field || r.field === f))).map(field => ({ id: c.id, field })));
    return { ...v, counts: counts(diffs[b.name]), unresolved, violations: [], can_merge: !unresolved.length };
  }
  function merge(b, q) {
    if (!/^[A-Za-z0-9_-]{16,64}$/.test(q.request_id)) fail(400, 'bad_request', 'request_id is missing or malformed.');
    if (merged.has(q.request_id)) return { ...merged.get(q.request_id), replayed: true };
    const c = check(b, q); if (!c.can_merge) fail(409, 'merge_conflict', 'Unresolved conflicts.', { details: c.unresolved });
    for (const x of diffs[b.name]) { const r = (q.resolutions || []).some(s => s.id === x.id && s.take === 'target') ? x.target : x.source; r ? main.set(x.id, r) : main.delete(x.id); }
    diffs[b.name] = []; const p = branches[b.parent]; p.seq++; p.version++;
    const a = { request_id: q.request_id, seq: p.seq, replayed: false, applied: c.counts }; merged.set(q.request_id, a); return a;
  }
  function route(method, url, q) {
    const path = url.split('?')[0]; if (path === 'me') return { user: 'sample.reviewer', groups_count: 3, rights, namespaces: ['company', 'archive'] };
    const p = path.split('/').map(decodeURIComponent); if (p[0] !== 'ns') fail(404, 'no_route', 'No such path.');
    const rest = p.slice(2), b = rest[0] === 'branches' && rest[1] && (branches[rest[1]] || fail(404, 'branch_not_found', 'No branch with this name.')), op = b ? rest.slice(2).join('/') : rest.join('/');
    const allowed = FIELDS[op]; if (method === 'POST') { if (!allowed) fail(404, 'no_route', 'No such path.'); for (const k of Object.keys(q)) if (!allowed.includes(k)) fail(400, 'unknown_field', `Unknown field ${k}.`, { field: k }); }
    if (q.branch && q.snapshot) fail(400, 'bad_request', 'branch and snapshot exclude each other.');
    if (b) return op === '' ? b : op === 'diff' ? diff(b, q) : op === 'diff/summary' ? summary(b) : op === 'merge/check' ? check(b, q) : merge(b, q);
    switch (op) {
      case 'ontology': return { snapshot: snap({}), version: 12, source: '', compiled: COMPILED };
      case 'branches': return { branches: Object.values(branches) };
      case 'snapshots': return { snapshots: [{ name: 'audit-2025-q3', branch: 'main', seq: 1650, created_at: '2025-10-01T00:00:00Z', expires_at: null }] };
      case 'search': return search(q); case 'neighbors': return neighbors(q);
      case 'records/get': { const m = all(q); return { snapshot: snap(q), records: q.ids.map(i => m.get(i) || null) }; }
      case 'records/list': { const f = q.filter, l = page([...all(q).values()].filter(r => fits(r, q) && (!f || r.confidence >= f.value)), q, 100); return { snapshot: snap(q), records: l.items, next_cursor: l.next_cursor }; }
      default: return fail(404, 'no_route', 'No such path.');
    }
  }
  // `url` is the part after /v1/. Returns what an HTTP server would send.
  return { branches, handle(method, url, body) { try { return { status: 200, body: route(method, url, body || {}) }; } catch (e) { if (e instanceof Refused) return { status: e.status, body: e.body }; throw e; } } };
}
if (typeof module !== 'undefined') module.exports = { createMock };
