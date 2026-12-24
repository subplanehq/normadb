// NormaDB's web interface. It uses only the public API (docs/api.md), from the address that serves it,
// with the rights and groups of the person who is signed in. It never edits records or the ontology.
{
'use strict';
const $ = id => document.getElementById(id);

// ---- Building the page. Every value from the API becomes text here, never markup.
const flat = kids => kids.flat(9).filter(x => x != null && x !== false && x !== '');
function build(e, props, kids) {
  for (const [k, v] of Object.entries(props || {})) {
    if (v == null || v === false) continue;
    if (k.startsWith('on')) e.addEventListener(k.slice(2), v);
    else if (['value', 'checked', 'disabled', 'open', 'selected'].includes(k)) e[k] = v;
    else e.setAttribute(k, v === true ? '' : v);
  }
  e.append(...flat(kids));
  return e;
}
const h = (tag, props, ...kids) => build(document.createElement(tag), props, kids);
const s = (tag, props, ...kids) => build(document.createElementNS('http://www.w3.org/2000/svg', tag), props, kids);
const fill = (e, ...kids) => { e.replaceChildren(...flat(kids)); return e; };

// ---- API
class ApiError extends Error { constructor(status, e) { super(e.message); this.status = status; this.code = e.code; this.details = e.details; } }
const ROOT = new URL('../v1/', document.baseURI).href;
const wait = ms => new Promise(r => setTimeout(r, ms));

// Repeating the same bytes is safe for every request: reads change nothing, and a merge has a request ID.
async function api(method, path, body) {
  for (let turn = 0; ; turn++) {
    let r = null, j = null;
    try {
      r = await fetch(ROOT + path, { method, credentials: 'same-origin', cache: 'no-store',
        headers: body ? { 'Content-Type': 'application/json' } : {}, body: body && JSON.stringify(body) });
      const text = await r.text();
      j = text ? JSON.parse(text) : {};
    } catch { /* no answer, or not JSON: j stays null */ }
    if (r?.ok && j) return j;
    const e = j?.error;
    if (turn < 3 && (!r || e?.retry === 'same')) { await wait(Math.min(5000, 1000 * (+r?.headers.get('Retry-After') || .15 * 2 ** turn))); continue; }
    if (e) throw new ApiError(r.status, e);
    if (!r) throw new ApiError(0, { code: 'offline', message: 'NormaDB did not answer. Check your connection and try again.' });
    throw new ApiError(r.status, { code: 'http_' + r.status, message: r.ok ? 'The answer did not come from NormaDB. You may need to sign in again: reload the page.' : 'The server answered with status ' + r.status + '.' });
  }
}
const enc = encodeURIComponent;
const ns = (path, body) => api(body ? 'POST' : 'GET', 'ns/' + enc(st.ns) + '/' + path, body);

const SIGN_IN = 'You are not signed in. Open NormaDB through your company sign-in page.';
const HELP = {
  bad_key: SIGN_IN, unknown_caller: SIGN_IN,
  groups_required: 'Your sign-in did not say which groups you are in, so NormaDB refused the request. Tell your administrator.',
  right_required: 'Your account does not have the right to do this.',
  review_forbidden: 'You cannot review this branch, because it changes records you are not allowed to see. Ask someone with wider access.',
  not_found: 'This record does not exist, or you are not allowed to see it.',
  version_changed: 'The branch or its parent changed since you opened this review. Nothing was merged. Reload the review and check the new changes.',
  snapshot_expired: 'This snapshot has expired. Choose another one.',
  outcome_unknown: 'NormaDB could not confirm the result. Press the button again to ask once more. A merge is never applied twice.',
  merge_conflict: 'Some conflicts are not settled. Reload the review and choose a side for each.',
  rule_violation: 'The result would break a rule of the ontology, so nothing was merged.',
};
const errorBox = e => h('div', { class: 'note err', role: 'alert' }, HELP[e.code] || e.message || 'Something went wrong.', e.code && h('span', { class: 'dim small' }, ' (' + e.code + ')'));

// ---- State, and routes of the form #/{namespace}/{view}?params
const st = { me: null, ns: '', onto: null, branches: [], snaps: [], trail: [], reviews: new Map(), seen: {}, names: new Map() };
let turn = 0;
const safe = t => { try { return decodeURIComponent(t); } catch { return ''; } };
function route() {
  const [path, q = ''] = location.hash.replace(/^#\/?/, '').split(/\?(.*)/s), [n = '', v = ''] = path.split('/');
  return { ns: safe(n), view: v || 'search', p: new URLSearchParams(q) };
}
function link(view, params = {}) {
  const p = new URLSearchParams();
  for (const [k, v] of Object.entries({ at: route().p.get('at'), ...params })) if (v != null && v !== '') p.set(k, v);
  return '#/' + enc(st.ns) + '/' + view + (p.size ? '?' + p : '');
}
function readAt(p) {
  const at = p.get('at') || 'b:main', to = at.slice(2);
  if (at.startsWith('s:')) return { snapshot: to };
  return { branch: to, ...(st.seen[to] ? { min_seq: st.seen[to] } : {}) };  // after a merge, never show the state before it
}

// ---- Words for records
const cut = (t, n) => t.length > n ? t.slice(0, n - 1).trimEnd() + '…' : t;
const words = t => String(t).replace(/_/g, ' ');
function idName(id) {
  if (!id.startsWith('~')) return id.slice(id.indexOf('/') + 1) || id;
  const [t, a = '', b = ''] = id.slice(1).split('/').map(safe);
  return label(a) + ' ' + words(t) + ' ' + label(b);
}
const label = id => st.names.get(id) || idName(id);
// Relations, paths and sources name other records only by ID. Look those up, so that people read names.
async function learn(where, records, ids = []) {
  const want = new Set(ids);
  for (const r of records) {
    if (r.kind === 'relation') { want.add(r.from); want.add(r.to); } else st.names.set(r.id, cut(name(r), 80));
    for (const id of [r.source?.document, r.document]) if (id) want.add(id);
  }
  const ask = [...want].filter(id => !st.names.has(id)).slice(0, 1000);
  if (!ask.length) return;
  try { (await ns('records/get', { ...where, ids: ask, include: { text: false } })).records.forEach(r => r && st.names.set(r.id, cut(name(r), 80))); } catch { /* the IDs are shown instead */ }
}
function name(r) {
  if (r.kind === 'relation') return label(r.from) + ' ' + words(r.type) + ' ' + label(r.to);
  const p = r.properties || {};
  return String(p.name ?? p.title ?? (r.kind === 'passage' ? label(r.document || r.id) : r.key ?? idName(r.id)));
}
const show = v => v == null ? '(none)' : Array.isArray(v) ? v.map(show).join(', ') : typeof v === 'object' ? JSON.stringify(v) : String(v);
const count = (n, one, many) => n.toLocaleString() + ' ' + (n === 1 ? one : many || one + 's');
const day = t => { const d = new Date(t); return isNaN(d) ? String(t) : d.toLocaleDateString(undefined, { year: 'numeric', month: 'short', day: 'numeric', timeZone: 'UTC' }); };
const pct = c => c == null ? null : Math.round(c * 100) + '%';
const valid = r => [r.valid_from && 'from ' + day(r.valid_from), r.valid_to && 'until ' + day(r.valid_to)].filter(Boolean).join(' ') || 'no limits recorded';
function relWord(type, back) {
  const r = st.onto.relations.find(x => x.name === type);
  return !back || r?.symmetric ? words(type) : r?.inverse ? words(r.inverse) : words(type) + ' (reversed)';
}
const recLink = (id, text) => h('a', { href: link('explore', { id }) }, text || label(id));
const facts = pairs => h('dl', {}, pairs.filter(x => x[1] != null && x[1] !== false).map(([k, v]) => [h('dt', {}, k), h('dd', {}, v)]));
const props = r => Object.entries(r.properties || {}).map(([k, v]) => [words(k), show(v)]);
function sourceOf(o) {
  if (!o || !(o.uri || o.document || o.passage || o.note)) return 'none recorded';
  const web = /^https?:\/\//i.test(o.uri || '');
  return [o.document && recLink(o.document), o.passage && [' ', recLink(o.passage, 'passage')],
    o.uri && [h('br'), web ? h('a', { href: o.uri, rel: 'noopener noreferrer', target: '_blank' }, o.uri) : o.uri], o.note && [h('br'), o.note]];
}

// ---- Top bar
function bar() {
  const r = route(), at = r.p.get('at') || 'b:main', opt = (v, t) => h('option', { value: v, selected: v === at }, t);
  fill($('bar'), h('b', {}, 'NormaDB'),
    h('nav', { 'aria-label': 'Main' }, [['search', 'Search'], ['explore', 'Explore'], ['branches', 'Branches']].map(([v, t]) =>
      h('a', { href: link(v), 'aria-current': (r.view === v || (v === 'branches' && r.view === 'review')) && 'page' }, t))),
    st.me.namespaces.length > 1 && h('label', {}, 'Namespace', h('select', { id: 'pick-ns', onchange: e => { location.hash = '#/' + enc(e.target.value) + '/search'; } },
      st.me.namespaces.map(n => h('option', { value: n, selected: n === st.ns }, n)))),
    ['search', 'explore'].includes(r.view) && h('label', {}, 'Reading', h('select', { id: 'pick-at', onchange: e => { location.hash = link(r.view, { ...Object.fromEntries(r.p), at: e.target.value }); } },
      h('optgroup', { label: 'Branches' }, st.branches.map(b => opt('b:' + b.name, b.name))),
      st.snaps.length > 0 && h('optgroup', { label: 'Snapshots' }, st.snaps.map(x => opt('s:' + x.name, x.name))))),
    st.me.user && h('span', { class: 'dim small' }, st.me.user));
}

// ---- Search
const BY = { text: 'words', vector: 'meaning', sparse: 'sparse terms', alias: 'name', graph: 'connections', maxsim: 'close reading' };
async function searchView(p, out, live) {
  const q = p.get('q') || '', type = p.get('type') || '', graph = p.get('graph') !== '0', explain = p.get('explain') === '1';
  const go = () => { location.hash = link('search', { q: $('q').value.trim(), type: $('type').value, on: $('on').value, min: $('min').value, graph: $('graph').checked ? '' : '0', explain: $('explain').checked ? '1' : '' }); };
  const types = [...st.onto.entities, ...st.onto.passages].map(t => t.name).sort();
  out.append(h('form', { class: 'find', role: 'search', onsubmit: e => { e.preventDefault(); go(); } },
    h('div', { class: 'row' }, h('input', { id: 'q', type: 'search', value: q, 'aria-label': 'Search', placeholder: 'Search records and passages', autocomplete: 'off' }), h('button', { class: 'main' }, 'Search')),
    h('div', { class: 'row gap' },
      h('label', { class: 'opt' }, 'Type', h('select', { id: 'type', onchange: go }, h('option', { value: '' }, 'Any'), types.map(t => h('option', { value: t, selected: t === type }, t)))),
      h('label', { class: 'opt' }, 'Valid on', h('input', { id: 'on', type: 'date', value: p.get('on') || '', onchange: go })),
      h('label', { class: 'opt' }, 'Confidence', h('select', { id: 'min', onchange: go }, [['', 'Any'], ['0.7', '70% or more'], ['0.9', '90% or more']].map(([v, t]) => h('option', { value: v, selected: v === (p.get('min') || '') }, t)))),
      h('label', { class: 'opt' }, h('input', { id: 'graph', type: 'checkbox', checked: graph, onchange: go }), 'Follow connections'),
      h('label', { class: 'opt' }, h('input', { id: 'explain', type: 'checkbox', checked: explain, onchange: go }), 'Show ranking details'))));
  const area = h('div'); out.append(area);
  if (!q && !type) {
    fill(area, h('h2', {}, 'Browse by type'), types.length ? h('ul', { class: 'list' }, types.map(t => h('li', {}, h('a', { class: 'hit', href: link('search', { type: t }) }, t)))) : h('p', { class: 'note' }, 'This namespace has no types yet. Deploy an ontology and import some records first.'));
    return;
  }
  fill(area, h('p', { class: 'dim', role: 'status' }, 'Searching'));
  const common = { ...readAt(p), limit: q ? 25 : 100 };
  if (type) common.types = [type];
  if (p.get('on')) common.valid_at = p.get('on') + 'T00:00:00Z';
  const min = +p.get('min') || 0;
  let a;
  if (q) a = await ns('search', { ...common, text: q, ...(min ? { min_confidence: min } : {}), ...(explain ? { explain } : {}), ...(graph ? { expand: { hops: 2 } } : {}) });
  else {
    const l = await ns('records/list', { ...common, ...(min ? { filter: { field: '@confidence', op: 'gte', value: min } } : {}) });
    a = { snapshot: l.snapshot, results: l.records.map(r => ({ id: r.id, record: r })), warnings: l.next_cursor ? [{ message: 'These are only the first ' + l.records.length + '. Search to narrow them down.' }] : [], complete: true };
  }
  await learn(readAt(p), a.results.map(x => x.record), a.results.flatMap(x => (x.evidence?.paths || []).flatMap(t => t.steps.flatMap(k => [k.from, k.to]))));
  if (!live()) return;
  if (!a.results.length) { fill(area, h('p', { class: 'note', role: 'status' }, 'Nothing you can see matches. Try fewer words, or clear the type, date and confidence filters.')); return; }
  const pane = h('section', { class: 'pane', 'aria-label': 'About this result' });
  const pick = (i, move) => {
    btns.forEach((b, j) => b.setAttribute('aria-pressed', String(i === j))); why(pane, a, a.results[i]); pane.scrollTop = 0;
    if (move && matchMedia('(max-width:900px)').matches) pane.scrollIntoView({ block: 'start' });
  };
  const btns = a.results.map((x, i) => {
    const r = x.record, by = (x.evidence?.found_by || []).map(f => BY[f.search] || f.search);
    return h('button', { class: 'hit', type: 'button', onclick: () => pick(i, true) }, h('strong', {}, name(r)),
      h('span', { class: 'dim small' }, r.type, by.length > 0 && ', found by ' + by.join(' and ')), r.text && h('span', { class: 'clip small' }, r.text));
  });
  fill(area, h('p', { class: 'dim small', role: 'status' }, count(a.results.length, 'result'), a.took_ms != null && ' in ' + a.took_ms.toFixed(1) + ' ms', ', commit ' + a.snapshot.seq),
    a.warnings.map(w => h('p', { class: 'note warn' }, w.message)),
    !a.complete && !a.warnings.length && h('p', { class: 'note warn' }, 'A limit stopped this search early, so some results may be missing.'),
    h('div', { class: 'two' }, h('ul', { class: 'list' }, btns.map(b => h('li', {}, b))), pane));
  pick(0);
}
function why(pane, a, x) {
  const r = x.record, e = x.evidence, ex = a.explain?.hits.find(k => k.id === x.id), pr = props(r);
  // The engine leaves a score out where it would reveal words in hidden records.
  const num = n => n == null ? h('span', { class: 'dim' }, 'not shown') : h('span', { class: 'num' }, (+n).toFixed(4));
  fill(pane, h('h2', {}, name(r)), r.text && h('blockquote', {}, r.text), h('p', {}, h('a', { href: link('explore', { id: x.id }) }, 'Explore connections')),
    e && [h('h3', {}, 'Why it was found'),
      h('table', {}, h('thead', {}, h('tr', {}, ['Matched by', 'Rank', 'Score'].map(t => h('th', {}, t)))),
        h('tbody', {}, e.found_by.map(f => h('tr', {}, h('td', {}, BY[f.search] || f.search, f.space && ' (' + f.space + ')'), h('td', { class: 'num' }, f.rank), h('td', {}, num(f.score)))))),
      e.paths.length > 0 && [h('h3', {}, e.paths.length > 1 ? 'Paths that led here' : 'Path that led here'), e.paths.map(path)]],
    h('h3', {}, 'Source and validity'),
    facts([['Source', sourceOf(e?.source || r.source)], ['Confidence', pct(e?.confidence ?? r.confidence) ?? 'not recorded'], ['Valid', valid(e || r)],
      ['Note', e?.restored_from === 'deleted' && 'Deleted since. You see it because you are reading an old snapshot.']]),
    pr.length > 0 && [h('h3', {}, 'Properties'), facts(pr)],
    ex && [h('h3', {}, 'Ranking'), facts([...ex.parts.map(t => [BY[t.search] || t.search, ['rank ' + t.rank + ', adds ', num(t.contribution)]]), ['Total', num(x.score)]])],
    a.explain && h('details', { class: 'change' }, h('summary', {}, 'How the search ran'),
      facts([['records in scope', show(a.explain.plan.permitted)], ...a.explain.stages.map(t => [t.name, t.took_ms.toFixed(1) + ' ms' + (t.candidates != null ? ', ' + count(t.candidates, 'candidate') : '')])]),
      a.explain.terms?.length > 0 && [h('h3', {}, 'Words'), facts(a.explain.terms.map(t => [t.term, 'in ' + count(t.documents, 'record') + ', weight ' + t.weight.toFixed(2)]))]));
}
const path = p => h('div', {}, p.implied && h('p', { class: 'small dim' }, 'Implied by a chain of the same relation. Each link below is stored.'),
  h('ol', { class: 'path' }, h('li', {}, recLink(p.steps[0].from)), p.steps.map(t => h('li', {}, h('span', { class: 'dim' }, relWord(t.type, t.backwards) + ' '), recLink(t.to)))));

// ---- Explore: relations into the record on the left, out of it on the right
async function exploreView(p, out, live) {
  const id = p.get('id');
  if (!id) {
    out.append(h('h1', {}, 'Explore'), h('p', {}, 'Open a record from a search, or enter its ID.'),
      h('form', { class: 'row find', onsubmit: e => { e.preventDefault(); const v = $('rid').value.trim(); if (v) location.hash = link('explore', { id: v }); } },
        h('input', { id: 'rid', 'aria-label': 'Record ID', placeholder: 'Type/key' }), h('button', { class: 'main' }, 'Open')));
    return;
  }
  const a = await ns('neighbors', { ...readAt(p), id, limit: 8 });
  await learn(readAt(p), [a.node]);
  if (!live()) return;
  const r = a.node, i = st.trail.findIndex(t => t.id === id);
  if (i >= 0) st.trail.length = i;
  st.trail.push({ id, name: cut(name(r), 40) }); if (st.trail.length > 8) st.trail.shift();
  if (st.trail.length > 1) out.append(h('nav', { class: 'crumbs', 'aria-label': 'Visited records' }, st.trail.map((t, j) =>
    j === st.trail.length - 1 ? h('span', { 'aria-current': 'page' }, t.name) : [recLink(t.id, t.name), h('span', { class: 'dim', 'aria-hidden': 'true' }, '›')])));
  out.append(h('h1', {}, name(r)), h('p', { class: 'dim' }, r.id));
  if (r.text) out.append(h('blockquote', {}, r.text));
  if (r.kind === 'relation') out.append(h('p', {}, recLink(r.from), ' ' + words(r.type) + ' ', recLink(r.to)));
  const box = h('div', { class: 'scroll' }), more = h('div', { class: 'row gap' }); out.append(box, more);
  const draw = () => {
    fill(box, a.groups.length ? [graph(r, a.groups), groupList(a.groups)] : r.kind !== 'relation' && h('p', { class: 'note' }, 'No connections that you can see.'));
    fill(more, a.groups.filter(g => g.next_cursor).map(g => h('button', { type: 'button', onclick: async ev => {
      ev.target.disabled = true;
      try {
        const n = (await ns('neighbors', { ...readAt(p), id, limit: 50, cursor: g.next_cursor })).groups[0];
        g.items.push(...(n?.items || [])); g.next_cursor = n?.next_cursor || null; if (live()) draw();
      } catch (e) { more.append(errorBox(e)); }
    } }, 'More: ' + relWord(g.type, g.backwards) + ' (' + (g.total - g.items.length).toLocaleString() + ' left)')));
  };
  draw();
  const pr = props(r);
  out.append(h('div', { class: 'two' }, h('section', {}, h('h2', {}, 'Properties'), pr.length ? facts(pr) : h('p', { class: 'dim' }, 'None')),
    h('section', {}, h('h2', {}, 'Source and validity'), facts([['Source', sourceOf(r.source)], ['Confidence', pct(r.confidence) ?? 'not recorded'], ['Valid', valid(r)], ['Also called', r.aliases?.length > 0 && r.aliases.join(', ')], ['Access list', r.acl]]))));
}
// The same connections as a list, for narrow screens
const groupList = groups => h('div', { class: 'graph-list' }, groups.map(g => [h('h3', {}, relWord(g.type, g.backwards)),
  h('ul', { class: 'list' }, g.items.map(it => h('li', {}, h('a', { class: 'hit', href: link('explore', { id: it.record.id }) }, name(it.record), h('span', { class: 'dim small' }, ' ' + it.record.type)))))]));
function graph(node, groups) {
  const W = 1000, H = 28, side = b => groups.filter(g => g.backwards === b), tall = gs => gs.reduce((n, g) => n + g.items.length + 1.5, 0) * H;
  const height = Math.max(tall(side(true)), tall(side(false)), 4 * H) + 10, cy = height / 2;
  const lines = s('g'), texts = s('g');
  for (const back of [true, false]) {
    const x = back ? 310 : 690, edge = back ? 390 : 610, mid = (edge + x) / 2, anchor = back ? 'end' : 'start';
    let y = (height - tall(side(back))) / 2 + H;
    for (const g of side(back)) {
      texts.append(s('text', { class: 'rel', x, y, 'text-anchor': anchor }, relWord(g.type, back))); y += H;
      for (const it of g.items) {
        const tip = name(it.record) + ', ' + it.record.type + (it.relation.confidence != null ? ', confidence ' + pct(it.relation.confidence) : '');
        lines.append(s('path', { d: `M${edge} ${cy}C${mid} ${cy} ${mid} ${y - 5} ${x + (back ? 8 : -8)} ${y - 5}` }));
        texts.append(s('a', { href: link('explore', { id: it.record.id }) }, s('title', {}, tip), s('text', { x, y, 'text-anchor': anchor }, cut(name(it.record), 38)))); y += H;
      }
      y += H * .5;
    }
  }
  return s('svg', { class: 'graph', viewBox: `0 0 ${W} ${height}`, role: 'group', 'aria-label': 'Connections of ' + name(node) }, lines, texts,
    s('rect', { class: 'hub', x: 390, y: cy - 24, width: 220, height: 48, rx: 8 }), s('text', { class: 'hubt', x: 500, y: cy + 5, 'text-anchor': 'middle' }, cut(name(node), 26)));
}

// ---- Branches
async function branchesView(p, out, live) {
  st.branches = (await ns('branches')).branches;
  if (!live()) return;
  const own = st.branches.filter(b => b.parent);
  out.append(h('h1', {}, 'Branches'), h('p', {}, 'Review what a branch changes, then merge it into its parent.'),
    own.length ? h('div', { class: 'scroll' }, h('table', {}, h('thead', {}, h('tr', {}, ['Branch', 'Merges into', 'Created', ''].map(t => h('th', {}, t)))),
      h('tbody', {}, own.map(b => h('tr', {}, h('td', {}, h('strong', {}, b.name)), h('td', {}, b.parent), h('td', {}, day(b.created_at)), h('td', {}, h('a', { href: link('review', { name: b.name }) }, 'Review'))))))) : h('p', { class: 'note' }, 'There are no branches to review.'));
}

const newId = () => [...crypto.getRandomValues(new Uint8Array(16))].map(b => b.toString(16).padStart(2, '0')).join('');
const MAX_CONFLICTS = 5000;
const inBand = low => low >= .9 ? { min_confidence: low } : { min_confidence: low, max_confidence: Math.round((low + .1) * 10) / 10 };
const bandName = low => low >= .9 ? Math.round(low * 100) + '% or more' : Math.round(low * 100) + '% to ' + (Math.round(low * 100) + 9) + '%';
const versions = d => ({ source_version: d.source_version, target_version: d.target_version });
const same = (a, b) => a.source_version === b.source_version && a.target_version === b.target_version;

// A review belongs to two content versions. What the reviewer decided is kept for this tab, so a page reload doesn't lose it.
class Review {
  constructor(b) { this.b = b; this.url = 'branches/' + enc(b.name); }
  async load() {
    const [d, sum] = await Promise.all([this.diff({ limit: 1 }), ns(this.url + '/diff/summary', {})]);
    this.versions = versions(d); this.counts = d.counts; this.total = d.counts.created + d.counts.changed + d.counts.deleted; this.conflicts = [];
    this.key = ['norma-review', st.ns, this.b.name, d.source_version, d.target_version].join('/');
    this.check(sum);
    for (let cursor; d.conflicts && this.conflicts.length < MAX_CONFLICTS;) {
      const x = await this.diff({ only_conflicts: true, limit: 500, ...(cursor && { cursor }) });
      this.conflicts.push(...x.changes); if (!(cursor = x.next_cursor)) break;
    }
    this.tooMany = d.conflicts > this.conflicts.length;
    this.types = [...new Set(sum.groups.map(g => g.type))].sort();
    this.groups = sum.groups.filter(g => g.confidence != null && g.change !== 'deleted').sort((x, y) => x.type < y.type ? -1 : x.type > y.type ? 1 : y.confidence - x.confidence || (x.change < y.change ? -1 : 1));
    this.state = { picks: {}, groups: {}, message: '', request: newId() };
    try { Object.assign(this.state, JSON.parse(sessionStorage.getItem(this.key))); } catch { /* storage is off: keep it in memory */ }
    return this;
  }
  check(d) { if (this.versions && !same(d, this.versions)) throw new ApiError(409, { code: 'version_changed', message: '' }); return d; }
  async diff(req) { return this.check(await ns(this.url + '/diff', req)); }
  group(g) { return this.state.groups[[g.type, g.change, g.confidence]] ||= { seed: crypto.getRandomValues(new Uint32Array(1))[0], marks: {}, verdict: '' }; }
  save(changesMerge) { if (changesMerge) this.state.request = newId(); try { sessionStorage.setItem(this.key, JSON.stringify(this.state)); } catch { /* as above */ } }
}
const pickKey = (id, f) => JSON.stringify([id, f]);

async function reviewView(p, out, live) {
  const nm = p.get('name') || '', tab = p.get('tab') === 'samples' ? 'samples' : 'changes', key = st.ns + '/' + nm;
  const status = h('p', { class: 'dim', role: 'status' }, 'Loading changes'); out.append(status);
  const again = () => { st.reviews.delete(key); render(); };
  let v = st.reviews.get(key);
  try {
    if (!v) { const b = await ns('branches/' + enc(nm)); if (!b.parent) { status.textContent = nm + ' has no parent, so there is nothing to merge.'; return; } v = await new Review(b).load(); }
  } catch (e) { status.remove(); throw e; }
  if (!live()) return;
  st.reviews.set(key, v); status.remove();
  const b = v.b;
  out.append(h('h1', {}, nm + ' into ' + b.parent), h('p', { class: 'dim' }, v.counts.created.toLocaleString() + ' created, ' + v.counts.changed.toLocaleString() + ' changed, ' + v.counts.deleted.toLocaleString() + ' deleted'));
  if (!v.total) { out.append(h('p', { class: 'note' }, 'This branch has no changes to merge.')); return; }
  if (v.groups.length) out.append(h('div', { class: 'tabs' }, [['changes', 'All changes'], ['samples', 'Extracted facts (' + count(v.groups.length, 'group') + ')']].map(([k, t]) =>
    h('button', { type: 'button', 'aria-pressed': String(tab === k), onclick: () => { location.hash = link('review', { name: nm, tab: k }); } }, t))));
  const body = h('div'), panel = h('section', { class: 'merge', 'aria-label': 'Merge' }); out.append(body, panel);
  const refresh = () => mergePanel(panel, v, out, again); refresh();
  if (tab === 'samples' && v.groups.length) samples(body, v, refresh, live, again); else await changeList(body, v, refresh, live, again);
}
const reviewError = (e, again) => [errorBox(e), e.code === 'version_changed' && h('button', { type: 'button', onclick: again }, 'Reload review')];

// ---- All changes, a page at a time. Conflicts come first, because they block the merge.
async function changeList(body, v, refresh, live, again) {
  const f = { kind: '', type: '', only: v.conflicts.length > 0 }, list = h('ul', { class: 'list' }), foot = h('div', { class: 'row gap' });
  let cursor, round = 0;
  const page = async fresh => {
    const my = fresh ? ++round : round; if (fresh) { cursor = undefined; }
    fill(foot, h('p', { class: 'dim', role: 'status' }, 'Loading'));
    try {
      const d = await v.diff({ limit: 50, ...(cursor && { cursor }), ...(f.kind && { changes: [f.kind] }), ...(f.type && { types: [f.type] }), ...(f.only && { only_conflicts: true }) });
      await learn({ branch: v.b.name }, d.changes.map(c => c.source || c.target || c.base));
      if (!live() || my !== round) return;
      const items = d.changes.map(c => h('li', {}, change(c, v, refresh))); if (fresh) fill(list, items); else list.append(...items);
      cursor = d.next_cursor; fill(foot, cursor ? h('button', { type: 'button', onclick: () => page(false) }, 'Show more') : !list.children.length && h('p', { class: 'dim' }, 'No changes match.'));
    } catch (e) { if (live() && my === round) fill(foot, reviewError(e, again)); }
  };
  const pick = (id, label, set, options) => h('label', { class: 'opt' }, label, h('select', { id, onchange: e => { set(e.target.value); page(true); } }, options.map(([a, t]) => h('option', { value: a }, t))));
  body.append(h('div', { class: 'row gap' },
    pick('f-kind', 'Change', x => { f.kind = x; }, [['', 'All'], ['created', 'Created'], ['changed', 'Changed'], ['deleted', 'Deleted']]),
    pick('f-type', 'Type', x => { f.type = x; }, [['', 'All'], ...v.types.map(t => [t, words(t)])]),
    v.conflicts.length > 0 && h('label', { class: 'opt' }, h('input', { id: 'f-con', type: 'checkbox', checked: f.only, onchange: e => { f.only = e.target.checked; page(true); } }), 'Conflicts only')), list, foot);
  await page(true);
}
const at = (r, f) => { if (!r) return null; const i = f.indexOf('.'); return i < 0 ? r[f] : r[f.slice(0, i)]?.[f.slice(i + 1)]; };
const fieldName = f => words(f.replace(/^properties\./, ''));
function change(c, v, refresh) {
  const r = c.source || c.target || c.base, parent = v.b.parent, fields = [...new Set([...c.fields, ...c.conflicts])].filter(f => f !== '@record');
  return h('details', { class: 'change', open: c.conflicts.length > 0 || c.widens_access },
    h('summary', {}, h('span', { class: 'tag' }, c.change), c.conflicts.length > 0 && h('span', { class: 'tag bad' }, 'conflict'), c.widens_access && h('span', { class: 'tag bad' }, 'more people could see it'),
      h('strong', {}, name(r)), h('span', { class: 'dim small' }, ' ' + words(r.type) + (r.confidence != null ? ', ' + pct(r.confidence) : ''))),
    c.change === 'changed' ? h('div', { class: 'scroll' }, h('table', {}, h('thead', {}, h('tr', {}, ['Field', 'Before', parent + ' now', 'This branch'].map(t => h('th', {}, t)))),
      h('tbody', {}, fields.map(f => h('tr', {}, h('td', {}, fieldName(f)), h('td', {}, show(at(c.base, f))), h('td', {}, show(at(c.target, f))), h('td', {}, h('strong', {}, show(at(c.source, f)))))))))
      : facts([...props(r), ['Text', r.text], ['Source', sourceOf(r.source)], ['Valid', valid(r)], ['Access list', r.acl]]),
    c.conflicts.map(f => {
      const k = pickKey(c.id, f), whole = f === '@record', group = newId();
      const radio = (take, t) => h('label', { class: 'opt' }, h('input', { type: 'radio', name: group, checked: v.state.picks[k] === take, onchange: () => { v.state.picks[k] = take; v.save(true); refresh(); } }), h('span', {}, t));
      const side = rec => whole ? (rec ? ' (changed)' : ' (deleted)') : ': ' + show(at(rec, f));
      return h('fieldset', {}, h('legend', {}, whole ? 'One side deleted this record and the other changed it' : 'Both sides changed ' + fieldName(f)), radio('target', 'Keep ' + parent + side(c.target)), radio('source', 'Take this branch' + side(c.source)));
    }));
}

// ---- Extracted facts: a random sample of each group of one type and confidence, beside its source
const SAMPLE = 10;
function samples(body, v, refresh, live, again) {
  const table = h('tbody'), work = h('section', { 'aria-label': 'Sample' });
  body.append(h('p', {}, 'Facts with a confidence are grouped by type and confidence. Check a random sample of up to ' + SAMPLE + ' in each group against its source, then accept or reject the whole group.'),
    h('div', { class: 'scroll' }, h('table', {}, h('thead', {}, h('tr', {}, ['Type', 'Confidence', 'Facts', 'Decision', ''].map(t => h('th', {}, t)))), table)), work);
  const rows = () => fill(table, v.groups.map(g => { const x = v.group(g); return h('tr', {},
    h('td', { class: 'mid' }, words(g.type), g.change === 'changed' && h('span', { class: 'dim small' }, ' (changed)')), h('td', { class: 'mid' }, bandName(g.confidence)), h('td', { class: 'mid num' }, g.count.toLocaleString()),
    h('td', { class: 'mid ' + ({ accepted: 'good', rejected: 'bad' }[x.verdict] || 'dim') }, x.verdict || 'not reviewed'), h('td', {}, h('button', { type: 'button', onclick: () => open(g, x) }, 'Check sample'))); }));
  let round = 0;
  async function open(g, x) {
    const my = ++round, ok = () => live() && my === round; fill(work, h('p', { class: 'dim', role: 'status' }, 'Loading the sample')); work.scrollIntoView({ block: 'nearest' });
    try {
      const list = (await v.diff({ types: [g.type], kinds: [g.kind], changes: [g.change], ...inBand(g.confidence), sample: SAMPLE, seed: x.seed, limit: SAMPLE })).changes;
      const ids = [...new Set(list.map(c => c.source.source?.passage).filter(Boolean))], texts = new Map();
      if (ids.length) (await ns('records/get', { branch: v.b.name, ids })).records.forEach((r, i) => r && texts.set(ids[i], r.text));
      await learn({ branch: v.b.name }, list.map(c => c.source));
      if (!ok()) return;
      const tally = h('p', { role: 'status' });
      const decide = t => () => { x.verdict = t; v.save(); rows(); refresh(); fill(work); };
      const yes = h('button', { type: 'button', class: 'main', onclick: decide('accepted') }, 'Accept all ' + g.count.toLocaleString()), no = h('button', { type: 'button', onclick: decide('rejected') }, 'Reject all ' + g.count.toLocaleString());
      const tell = () => { const m = list.map(c => x.marks[c.id]).filter(Boolean); tally.textContent = m.length + ' of ' + list.length + ' checked, ' + m.filter(t => t === 'wrong').length + ' wrong'; yes.disabled = no.disabled = m.length < list.length; };
      fill(work, h('h2', {}, words(g.type) + ', ' + bandName(g.confidence)), h('ul', { class: 'list' }, list.map(c => {
        const r = c.source, text = texts.get(r.source?.passage), group = newId(), pr = r.kind === 'relation' ? [] : props(r);
        return h('li', { class: 'change' }, h('strong', {}, name(r)), h('span', { class: 'dim small' }, ' ' + pct(r.confidence)), pr.length > 0 && facts(pr), text ? h('blockquote', {}, text) : h('p', { class: 'dim small' }, 'No source passage that you can see.'),
          h('div', { class: 'row gap' }, [['right', 'Matches the source'], ['wrong', 'Wrong']].map(([m, t]) => h('label', { class: 'opt' }, h('input', { type: 'radio', name: group, checked: x.marks[c.id] === m, onchange: () => { x.marks[c.id] = m; v.save(); tell(); } }), t))));
      })), tally, h('div', { class: 'row' }, yes, no));
      tell(); work.scrollIntoView({ block: 'start' });
    } catch (e) { if (ok()) fill(work, reviewError(e, again)); }
  }
  rows();
}

// ---- Merge
function mergePanel(panel, v, out, again) {
  const { b, state } = v, left = v.conflicts.flatMap(c => c.conflicts.map(f => pickKey(c.id, f))).filter(k => !state.picks[k]).length;
  const rejected = v.groups.filter(g => v.group(g).verdict === 'rejected'), open = v.groups.filter(g => !v.group(g).verdict).length, can = st.me.rights.includes('merge');
  const said = h('div', { 'aria-live': 'polite' });
  const body = () => {
    const resolutions = Object.entries(state.picks).map(([k, take]) => { const [id, field] = JSON.parse(k); return field === '@record' ? { id, take } : { id, field, take }; });
    return { direction: 'to_parent', ...v.versions, ...(resolutions.length && { resolutions }) };
  };
  const problems = c => [c.unresolved.length > 0 && h('p', { class: 'note warn' }, count(c.unresolved.length, 'conflict') + ' still to settle. Reload the review to see them.'),
    c.violations.length > 0 && h('div', { class: 'note err', role: 'alert' }, h('p', {}, 'Nothing was merged. The result would break these rules:'), h('ul', {}, c.violations.map(x => h('li', {}, label(x.id) + ': ' + x.message))))];
  const run = async () => {
    go.disabled = true; fill(said, h('p', { class: 'dim' }, 'Checking and merging'));
    try {
      const c = await ns(v.url + '/merge/check', body());
      if (!c.can_merge) { fill(said, problems(c)); go.disabled = false; return; }
      const m = await ns(v.url + '/merge', { request_id: state.request, ...body(), ...(state.message && { message: state.message }) });
      st.seen[b.parent] = m.seq; st.reviews.delete(st.ns + '/' + b.name); try { sessionStorage.removeItem(v.key); } catch { /* storage is off */ }
      fill(out, h('h1', {}, 'Merged into ' + b.parent), h('p', { role: 'status' }, (m.applied ? count(m.applied.created + m.applied.changed + m.applied.deleted, 'change') : 'All changes') + ' from ' + b.name + ' applied in commit ' + m.seq + '.'), h('p', {}, h('a', { href: link('branches') }, 'Back to branches')));
    } catch (e) { fill(said, reviewError(e, again)); go.disabled = e.code === 'version_changed'; }
  };
  const go = h('button', { type: 'button', class: 'main', disabled: !can || left > 0 || v.tooMany || rejected.length > 0, onclick: run }, 'Merge ' + count(v.total, 'change') + ' into ' + b.parent);
  fill(panel, h('h2', {}, 'Merge'), !can && h('p', {}, 'You can read this review, but your account cannot merge.'),
    v.tooMany && h('p', { class: 'bad' }, 'This branch has more than ' + MAX_CONFLICTS.toLocaleString() + ' conflicting records. Settle them on the branch or through an SDK.'),
    left > 0 && h('p', { class: 'bad' }, count(left, 'conflict needs', 'conflicts need') + ' a choice first.'),
    rejected.length > 0 && h('p', { class: 'bad' }, 'You rejected ' + rejected.map(g => words(g.type) + ' at ' + bandName(g.confidence)).join(', ') + '. Remove those facts from the branch, then review it again.'),
    open > 0 && h('p', {}, count(open, 'group of extracted facts has', 'groups of extracted facts have') + ' not been reviewed. You can still merge.'),
    h('p', { class: 'dim small' }, 'Merging approves exactly what this review shows. If ' + b.name + ' or ' + b.parent + ' has changed since, nothing is merged.'),
    h('div', { class: 'row' }, h('input', { id: 'msg', 'aria-label': 'Merge message', placeholder: 'Message (optional)', value: state.message, oninput: e => { state.message = e.target.value; v.save(true); } }), go), said);
}

// ---- Start
const VIEWS = { search: searchView, explore: exploreView, branches: branchesView, review: reviewView };
async function openNs(n) {
  const at = 'ns/' + enc(n) + '/', [o, b, k] = await Promise.all([api('GET', at + 'ontology'), api('GET', at + 'branches'), api('GET', at + 'snapshots')]);
  Object.assign(st, { ns: n, onto: o.compiled, branches: b.branches, snaps: k.snapshots, trail: [], seen: {}, names: new Map() }); st.reviews.clear();
}
async function render() {
  const my = ++turn, live = () => my === turn, out = h('div');
  try {
    st.me ||= await api('GET', 'me');
    if (!live()) return;
    const r = route(), want = st.me.namespaces.includes(r.ns) ? r.ns : st.me.namespaces[0];
    if (!want) { fill($('view'), h('p', { class: 'note' }, 'Your account has no namespaces to open. Ask your administrator for access.')); return; }
    if (st.ns !== want) { await openNs(want); if (!live()) return; }
    bar(); fill($('view'), out);
    await (VIEWS[r.view] || searchView)(r.p, out, live);
  } catch (e) {
    if (!live()) return;
    if (!(e instanceof ApiError)) console.error(e);
    if (!out.isConnected) fill($('view'), out);
    out.querySelectorAll('[role=status]').forEach(x => x.remove()); out.append(errorBox(e));
  }
}
addEventListener('hashchange', () => { render(); scrollTo(0, 0); });
render();
}
