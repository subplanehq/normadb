// Browser tests against the sample API. Run: node --test web/test/ui.test.js (needs Playwright with Chromium)
'use strict';
const { test, before, after } = require('node:test'), assert = require('node:assert/strict');
const { chromium } = require('playwright');
const { start } = require('../mock/server.js'), { createMock } = require('../mock/api.js');
let browser; before(async () => { browser = await chromium.launch(); }); after(() => browser.close());

async function open(t, hash, options = {}, view = {}) {
  const s = await start(options), page = await browser.newPage(view), problems = [];
  page.setDefaultTimeout(5000);
  page.on('pageerror', e => problems.push(e.message));
  page.on('console', m => { if (m.type() === 'error' && !/status of (4|5)\d\d/.test(m.text())) problems.push(m.text()); });
  page.on('request', r => { if (!r.url().startsWith(s.url)) problems.push('outside request: ' + r.url()); });
  t.after(async () => { await page.close(); s.server.close(); });
  await page.goto(s.url + '/ui/#/company/' + hash);
  return { page, problems, ...s };
}
const button = (page, name) => page.getByRole('button', { name });

test('search shows why a result was found', async t => {
  const { page, problems } = await open(t, 'search?q=supplier+contract&explain=1');
  await page.locator('.hit', { hasText: 'Ann Li' }).click();
  const pane = page.locator('.pane');
  await pane.getByText('Path that led here').waitFor();
  await pane.getByText('How the search ran').click();
  const text = await pane.innerText();
  for (const x of ['connections', 'Q3 supplier contract', 'approved by', 'Head of procurement', 'Ranking', 'records in scope']) assert.ok(text.includes(x), x + ' missing in ' + text);
  assert.deepEqual(problems, []);
});

test('search passes its filters on, and reads old snapshots', async t => {
  const seen = [], { page, problems } = await open(t, 'search?q=contract', { before: (m, u, b) => { if (u.endsWith('/search')) seen.push(b); } });
  await page.locator('.hit').first().waitFor();
  await page.getByLabel('Type').selectOption('Contract'); await page.locator('.hit').first().waitFor();
  await page.getByLabel('Confidence').selectOption('0.9'); await page.getByLabel('Valid on').fill('2025-08-01'); await page.waitForTimeout(200);
  await page.getByLabel('Reading').selectOption('s:audit-2025-q3'); await page.getByText('commit 1650').waitFor();
  const q = seen.at(-1);
  assert.deepEqual([q.types, q.min_confidence, q.valid_at, q.snapshot, q.branch], [['Contract'], .9, '2025-08-01T00:00:00Z', 'audit-2025-q3', undefined]);
  assert.deepEqual(problems, []);
});

test('scores that the engine leaves out are marked, not shown as zero', async t => {
  const mock = createMock(), { page } = await open(t, 'search?q=northwind', { mock, before: (m, u, b) => { if (!u.endsWith('/search')) return; const a = mock.handle(m, u, b); a.body.results.forEach(r => r.evidence.found_by.forEach(f => delete f.score)); return a; } });
  await page.locator('.pane').getByText('not shown').first().waitFor();
});

test('values from records are text, never markup', async t => {
  const bad = '<img src=x onerror=window.hit=1>', mock = createMock();
  const { page } = await open(t, 'explore?id=Person/ann-li', { mock, before: (m, u, b) => { if (!u.endsWith('/neighbors')) return; const a = structuredClone(mock.handle(m, u, b)); a.body.node.properties.name = bad; a.body.node.source = { uri: 'javascript:window.hit=1' }; return a; } });
  await page.getByRole('heading', { name: bad }).waitFor();
  assert.equal(await page.evaluate(() => window.hit), undefined);
  assert.equal(await page.locator('a[href^="javascript:"]').count(), 0);
});

test('exploring moves along relations and loads more', async t => {
  const { page, problems } = await open(t, 'explore?id=Contract/q3-supplier');
  await page.locator('svg.graph a', { hasText: 'Ann Li' }).click();
  await page.getByRole('heading', { name: 'Ann Li' }).waitFor();
  assert.ok(await page.locator('.crumbs').getByText('Q3 supplier contract').isVisible());
  await page.getByLabel('Reading').selectOption('b:extract-contracts');
  const more = button(page, /^More: approved/); await more.waitFor();
  const n = await page.locator('svg.graph a').count(); await more.click(); await more.waitFor({ state: 'detached' });
  assert.ok(await page.locator('svg.graph a').count() > n);
  assert.deepEqual(problems, []);
});

test('on a phone, connections are a list', async t => {
  const { page } = await open(t, 'explore?id=Person/ann-li', {}, { viewport: { width: 390, height: 800 } });
  await page.getByRole('link', { name: 'Q3 supplier contract' }).click(); await page.getByRole('heading', { name: 'Q3 supplier contract' }).waitFor();
  assert.equal(await page.locator('svg.graph').isVisible(), false);
});

test('a hidden or missing record says so', async t => {
  const { page } = await open(t, 'explore?id=Person/nobody'); await page.getByText('you are not allowed to see it').waitFor();
});

test('a conflict blocks the merge until a side is chosen', async t => {
  const sent = [], { page, problems, mock } = await open(t, 'review?name=supplier-cleanup', { before: (m, u, b) => { if (u.endsWith('/merge')) sent.push(b); } });
  const merge = button(page, /^Merge 4 changes/); await merge.waitFor(); assert.ok(await merge.isDisabled());
  await page.getByLabel('Conflicts only').uncheck(); await page.getByText('more people could see it').waitFor();
  await page.getByLabel('Take this branch: Northwind Components A/S').check();
  await page.reload(); await merge.waitFor(); assert.ok(await merge.isEnabled(), 'the choice survives a page reload');
  await page.getByLabel('Merge message').fill('Tidy suppliers'); await merge.click();
  await page.getByRole('heading', { name: 'Merged into main' }).waitFor();
  assert.deepEqual(sent[0].resolutions, [{ id: 'Supplier/northwind', field: 'properties.name', take: 'source' }]);
  assert.equal(sent[0].message, 'Tidy suppliers'); assert.equal(mock.branches.main.version, 612);
  assert.deepEqual(problems, []);
});

test('extracted facts are sampled by group, and a rejected group blocks the merge', async t => {
  const { page, problems } = await open(t, 'review?name=extract-contracts&tab=samples');
  await button(page, 'Check sample').first().waitFor(); assert.equal(await button(page, 'Check sample').count(), 4);
  const decide = async (row, wrong, verdict, again) => {
    await button(page, 'Check sample').nth(row).click(); const go = button(page, new RegExp('^' + verdict)); await go.waitFor(); assert.equal(await go.isDisabled(), !again, 'every fact in the sample must be checked first');
    const items = page.locator('.change'), n = await items.count(); assert.ok(n > 0 && n <= 10); assert.ok(await items.first().locator('blockquote').isVisible());
    for (let i = 0; i < n; i++) await items.nth(i).getByLabel(i < wrong ? 'Wrong' : 'Matches the source').check();
    await go.click();
  };
  const merge = button(page, /^Merge 72 changes/);
  await decide(3, 4, 'Reject all'); assert.ok(await merge.isDisabled()); await page.getByText('Remove those facts from the branch').waitFor();
  await decide(3, 0, 'Accept all', true); assert.ok(await merge.isEnabled());
  await merge.click(); await page.getByRole('heading', { name: 'Merged into main' }).waitFor();
  assert.deepEqual(problems, []);
});

test('a merge of a changed branch is refused and offers a reload', async t => {
  const { page, mock } = await open(t, 'review?name=extract-contracts'); const merge = button(page, /^Merge 72/); await merge.waitFor();
  mock.branches.main.version++; await merge.click(); await page.getByText('Nothing was merged').waitFor(); assert.ok(await merge.isDisabled());
  await button(page, 'Reload review').click(); await page.waitForTimeout(300); assert.ok(await merge.isEnabled());
});

test('an unclear merge is repeated with the same bytes', async t => {
  const sent = []; const { page } = await open(t, 'review?name=extract-contracts', { before: (m, u, b) => { if (u.endsWith('/merge') && sent.push(JSON.stringify(b)) < 3) return { status: 503, body: { error: { code: 'outcome_unknown', message: '', retry: 'same' } } }; } });
  await button(page, /^Merge 72/).click(); await page.getByRole('heading', { name: 'Merged into main' }).waitFor();
  assert.equal(sent.length, 3); assert.equal(new Set(sent).size, 1);
});

test('without the merge right the review is read-only', async t => {
  const { page } = await open(t, 'review?name=extract-contracts', { mock: createMock({ rights: ['read'] }) });
  await page.getByText('your account cannot merge').waitFor(); assert.ok(await button(page, /^Merge 72/).isDisabled());
});

test('a review with hidden records explains the refusal', async t => {
  const { page } = await open(t, 'review?name=extract-contracts', { before: (m, u) => u.includes('/diff') ? { status: 403, body: { error: { code: 'review_forbidden', message: '', retry: 'no' } } } : undefined });
  await page.getByText('Ask someone with wider access').waitFor(); assert.equal(await button(page, /^Merge/).count(), 0);
});

test('no screen scrolls sideways on a phone', async t => {
  for (const hash of ['search', 'search?q=supplier+contract&explain=1', 'explore?id=Contract/q3-supplier', 'branches', 'review?name=supplier-cleanup', 'review?name=extract-contracts&tab=samples']) {
    const { page } = await open(t, hash, {}, { viewport: { width: 360, height: 740 } }); await page.waitForTimeout(400);
    assert.ok(await page.evaluate(() => document.documentElement.scrollWidth) <= 360, hash);
  }
});
