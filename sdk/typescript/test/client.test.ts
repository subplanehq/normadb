import { after, before, beforeEach, describe, test } from "./harness.ts";
import assert from "node:assert/strict";

import {
  decodeReplayToken,
  decodeVector,
  encodeVector,
  NormaApiError,
  NormaClient,
  NormaNetworkError,
  NormaTimeoutError,
  responseMeta,
  toAuditRecord,
  isHistoryVersion,
  IDEMPOTENCY_HEADER,
  validateIdempotencyKey,
  type LookupCurrentVersion,
  type LookupHistoryVersion,
  type MutateRequest,
  type QueryRequest,
  type SyncRequest,
} from "../src/index.ts";
import { MockServer, PACK_JSON } from "./mock-server.ts";

const BIG = 9007199254740993n;
const srv = new MockServer();
let client: NormaClient;

before(async () => {
  await srv.start();
  client = new NormaClient({ baseUrl: srv.baseUrl + "/", token: "secret-token" });
});
after(() => srv.stop());
beforeEach(() => srv.reset());

const ctxJson = `{"db_id": "6f1c", "tx": 9007199254740993, "manifest_sha256": "aa", "pack": {"id": "legal", "version": "1.0.0", "sha256": "bb"}, "as_of": "2024-03-01", "assertion_cutoff": null, "lifecycle": ["verified"], "min_tier": null, "labels_sha256": "cc", "overlay": null}`;

describe("NormaClient", () => {
  test("healthz / readyz never throw on status", async () => {
    srv.on("GET /v1/healthz", { body: `{"status": "ok"}` });
    srv.on("GET /v1/readyz", { status: 503, body: `{"error": {"code": "unavailable", "message": "cache warming"}}` });
    assert.deepEqual(await client.healthz(), { ok: true, status: 200, body: { status: "ok" } });
    const r = await client.readyz();
    assert.equal(r.ok, false);
    assert.equal(r.status, 503);
  });

  test("createDatabase posts JSON to /v1/databases", async () => {
    srv.on("POST /v1/databases", { status: 201, body: `{"name": "ny-law", "tx": 1}` });
    const res = await client.createDatabase({ name: "ny-law", pack_toml: "[pack]\nid = 'legal'" });
    assert.deepEqual(res, { name: "ny-law", tx: 1n });
    const r = srv.last();
    assert.equal(r.headers["content-type"], "application/json");
    assert.deepEqual(JSON.parse(r.body), { name: "ny-law", pack_toml: "[pack]\nid = 'legal'" });
  });

  test("token function and custom headers; base URL trailing slash", async () => {
    let n = 0;
    const c = new NormaClient({ baseUrl: srv.baseUrl, token: async () => `t${++n}`, headers: { "x-app": "tests" } });
    srv.on("GET /v1/db/a%2Fb/head", { body: `{"tx": 1}` });
    await c.database("a/b").head();
    await c.database("a/b").head();
    assert.equal(srv.requests[0]!.headers.authorization, "Bearer t1");
    assert.equal(srv.requests[1]!.headers.authorization, "Bearer t2");
    assert.equal(srv.requests[1]!.headers["x-app"], "tests");
    assert.equal(srv.requests[1]!.path, "/v1/db/a%2Fb/head");
  });

  test("requires a base URL", () => {
    assert.throws(() => new NormaClient({ baseUrl: "" }), TypeError);
  });
});

describe("DatabaseClient reads", () => {
  test("query: path, auth, lossless body, bigint pack, response meta", async () => {
    srv.on("POST /v1/db/ny-law/query", { body: PACK_JSON, headers: { "x-normadb-tx": "9007199254740993" } });
    const db = client.database("ny-law");
    const req: QueryRequest = {
      tx: BIG,
      query: { text: "termination without notice", vectors: { default: new Float32Array([0.5, -0.25]) } },
      as_of: "2024-03-01",
      retrieval: { top_k: 10 },
      budget: { max_tokens: 6000 },
    };
    const pack = await db.query(req);
    const r = srv.last();
    assert.equal(r.method, "POST");
    assert.equal(r.path, "/v1/db/ny-law/query");
    assert.equal(r.headers.authorization, "Bearer secret-token");
    assert.equal(r.headers["content-type"], "application/json");
    assert.match(r.body, /"tx":9007199254740993[,}]/);
    assert.match(r.body, /"default":\[0.5,-0.25\]/);

    assert.equal(pack.context.tx, BIG);
    const item = pack.items[0]!;
    assert.equal(item.version.version_id, 9007199254740995n);
    assert.equal(item.version.source.retrieved_at, 1733961600000001n);
    assert.equal(item.node.node_id, 8812);
    assert.equal(item.scores.final, -9223372036854775808n);
    assert.equal(item.scores.channels["lexical"]!.score, 51234567890123456789n);
    assert.equal(item.treatment[0]!.edge_id, 18446744073709551615n);
    assert.equal(item.treatment[0]!.from.version_id, 300881n);
    assert.equal(item.treatment[0]!.excerpt!.span.version_id, 300881n);
    assert.deepEqual(item.closure[0]!.via, [BIG, 650990n]);
    assert.equal(item.variants[0]!.final, 12n);
    assert.equal(item.passages[0]!.text, "tx 9007199254740993");
    assert.equal(pack.context.assertion_cutoff, "2024-05-01");
    assert.deepEqual(
      [item.version.asserted_at, item.version.effective_from, item.version.effective_to],
      ["2018-11-20", "2019-01-01", "2024-01-01"],
    );
    const t = item.treatment[0]!;
    assert.deepEqual([t.valid_to, t.asserted_at, t.end_asserted_at], [null, "2023-06-30", null]);
    assert.equal(pack.omitted.undated_versions, 3);
    assert.equal(typeof pack.omitted.undated_versions, "number");

    const meta = responseMeta(pack);
    assert.equal(meta?.tx, BIG);
    assert.equal(meta?.status, 200);
    assert.match(meta?.requestId ?? "", /^req-\d+$/);
  });

  test("query requires text or vectors", async () => {
    const db = client.database("ny-law");
    await assert.rejects(() => db.query({ query: {} }), TypeError);
    assert.equal(srv.requests.length, 0);
  });

  test("queryWithExplain: bare pack with explain member, and {pack, explain} envelope", async () => {
    const db = client.database("ny-law");
    const explain = `{"segments_total": 4, "segments_pruned": 1, "eligible_versions": 10, "eligible_passages": 30, "candidates_per_channel": {"lexical": 5}, "lists_probed": 8, "graph_entries_read": 2, "hint_pruned_nodes": 0}`;
    srv.on("POST /v1/db/ny-law/query", { body: PACK_JSON.replace(/}\s*$/, `, "explain": ${explain}}`) });
    let res = await db.queryWithExplain({ query: { text: "x" }, explain: true });
    assert.equal(res.explain?.segments_total, 4);
    assert.equal("explain" in res.pack, false);
    assert.equal(res.pack.result_sha256, "ff");

    srv.on("POST /v1/db/ny-law/query", { body: `{"pack": ${PACK_JSON}, "explain": ${explain}}` });
    res = await db.queryWithExplain({ query: { text: "x" }, explain: true });
    assert.equal(res.explain?.lists_probed, 8);
    assert.equal(res.pack.context.tx, BIG);
  });

  test("audit record pins resolved tx/as_of and replays", async () => {
    srv.on("POST /v1/db/ny-law/query", { body: PACK_JSON });
    srv.on("POST /v1/db/ny-law/replay", { body: `{"pack": ${PACK_JSON}, "match": true}` });
    const db = client.database("ny-law");
    const req: QueryRequest = { query: { text: "x" } };
    const pack = await db.query(req);
    const rec = db.auditRecord(pack);
    assert.deepEqual(rec, {
      request: { query: { text: "x" }, tx: BIG, as_of: "2024-03-01" },
      token: pack.replay.token,
      expect_result_sha256: "ff",
    });
    assert.deepEqual(toAuditRecord(pack, req, { pinContext: false }).request, req);

    const rep = await db.replay(rec);
    assert.equal(rep.match, true);
    assert.equal(rep.pack.context.tx, BIG);
    const sent = srv.last();
    assert.equal(sent.path, "/v1/db/ny-law/replay");
    assert.match(sent.body, /"tx":9007199254740993/);
    assert.deepEqual(Object.keys(JSON.parse(sent.body)).sort(), ["expect_result_sha256", "request", "token"]);

    const tok = decodeReplayToken(pack.replay.token);
    assert.equal(tok.tx, BIG);
    assert.equal(tok.db_id, "6f1c");
  });

  test("assertion_cutoff passes through query, lookup, text, traverse and replay", async () => {
    srv.on("POST /v1/db/ny-law/query", { body: PACK_JSON });
    srv.on("POST /v1/db/ny-law/replay", { body: `{"pack": ${PACK_JSON}, "match": true}` });
    srv.on("POST /v1/db/ny-law/lookup", { body: `{"context": ${ctxJson}, "results": []}` });
    srv.on("POST /v1/db/ny-law/text", { body: `{"context": ${ctxJson}, "spans": []}` });
    srv.on("POST /v1/db/ny-law/traverse", { body: `{"context": ${ctxJson}, "node": null, "entries": [], "next_cursor": null}` });
    const db = client.database("ny-law");
    const sent = () => JSON.parse(srv.last().body) as Record<string, unknown>;

    const pack = await db.query({ query: { text: "x" }, as_of: "2024-05-01", assertion_cutoff: "2024-05-01" });
    assert.equal(sent()["assertion_cutoff"], "2024-05-01");
    await db.query({ query: { text: "x" }, assertion_cutoff: null });
    assert.ok("assertion_cutoff" in sent() && sent()["assertion_cutoff"] === null, "explicit null is sent");
    await db.query({ query: { text: "x" } });
    assert.equal("assertion_cutoff" in sent(), false, "absent stays absent");

    await db.lookup({ uris: ["/a"], history: true, assertion_cutoff: "2024-05-01" });
    assert.deepEqual(sent(), { uris: ["/a"], history: true, assertion_cutoff: "2024-05-01" });
    await db.text({ spans: [{ version_id: 1, byte_start: 0, byte_len: 1 }], assertion_cutoff: "2024-05-01" });
    assert.equal(sent()["assertion_cutoff"], "2024-05-01");
    await db.traverse({ node: "/a", direction: "in", assertion_cutoff: "2024-05-01" });
    assert.equal(sent()["assertion_cutoff"], "2024-05-01");
    for await (const _ of db.traverseAll({ node: "/a", direction: "out", assertion_cutoff: "2023-01-01" })) void _;
    assert.equal(sent()["assertion_cutoff"], "2023-01-01");

    const rec = db.auditRecord(pack);
    assert.equal(rec.request.assertion_cutoff, "2024-05-01");
    await db.replay(rec);
    assert.equal((sent()["request"] as Record<string, unknown>)["assertion_cutoff"], "2024-05-01");
  });

  test("lookup with history: true returns typed history versions", async () => {
    const hv = (id: string, extra: string) =>
      `{"version_id": ${id}, "variant": "en", "title": null, "valid_from": "2020-01-01", "valid_to": null, ${extra}, "lifecycle": "verified", "tier": "machine", "flags": [], "text_sha256": "x", "source": {"uri": "u", "producer": "p"}}`;
    srv.on("POST /v1/db/ny-law/lookup", {
      body: `{"context": ${ctxJson.replace('"assertion_cutoff": null', '"assertion_cutoff": "2025-01-01"')}, "results": [{"node": {"uri": "/a", "node_id": 1, "kind": "k", "scope": "s", "authority": 1, "redirected_from": []}, "versions": [` +
        `${hv("9007199254740993", `"void": false, "asserted_at": "2019-12-01", "effective": [{"from": "2020-01-01", "to": "2024-01-01"}]`)}, ` +
        `${hv("9007199254740995", `"void": true, "asserted_at": "2024-12-01", "effective": [{"from": "2024-01-01", "to": null}]`)}, ` +
        `${hv("7", `"void": false, "asserted_at": null, "effective": []`)}]}]}`,
    });
    const res = await client.database("ny-law").lookup({ uris: ["/a"], history: true, assertion_cutoff: "2025-01-01" });
    assert.equal(res.context.assertion_cutoff, "2025-01-01");
    const vs: LookupHistoryVersion[] = res.results[0]!.versions;
    assert.ok(vs.every(isHistoryVersion));
    assert.deepEqual(
      vs.map((v) => [v.version_id, v.void, v.asserted_at, v.effective]),
      [
        [BIG, false, "2019-12-01", [{ from: "2020-01-01", to: "2024-01-01" }]],
        [9007199254740995n, true, "2024-12-01", [{ from: "2024-01-01", to: null }]],
        [7n, false, null, []],
      ],
    );
    assert.equal("effective_from" in vs[0]!, false);
  });

  test("replay without expectation has match null", async () => {
    srv.on("POST /v1/db/ny-law/replay", { body: `{"pack": ${PACK_JSON}, "match": null}` });
    const rep = await client.database("ny-law").replay({ request: { query: { text: "x" } }, token: "t", labels: ["public"] });
    assert.equal(rep.match, null);
    assert.deepEqual(JSON.parse(srv.last().body).labels, ["public"]);
  });

  test("lookup", async () => {
    srv.on("POST /v1/db/ny-law/lookup", {
      body: `{"context": ${ctxJson}, "results": [{"node": {"uri": "/us/ny/lab/s201", "node_id": 8812, "kind": "k", "scope": "us/ny", "authority": 80, "redirected_from": []}, "versions": [{"version_id": 9007199254740993, "variant": "en", "title": null, "valid_from": null, "valid_to": null, "asserted_at": null, "effective_from": null, "effective_to": null, "lifecycle": "verified", "tier": null, "flags": [], "text_sha256": "x", "source": {"uri": "u", "producer": "p"}, "text": "hello"}]}, null]}`,
    });
    const res = await client.database("ny-law").lookup({ as_of: "2024-03-01", uris: ["/us/ny/lab/s201", "/nope"], variants: ["en"], history: false, include_text: true });
    assert.deepEqual(JSON.parse(srv.last().body), { as_of: "2024-03-01", uris: ["/us/ny/lab/s201", "/nope"], variants: ["en"], history: false, include_text: true });
    assert.equal(res.results[0]!.versions[0]!.version_id, BIG);
    assert.equal(res.results[0]!.versions[0]!.text, "hello");
    assert.equal(res.results[0]!.versions[0]!.effective_to, null);
    assert.equal(isHistoryVersion(res.results[0]!.versions[0]!), false);
    assert.equal(res.results[1], null);
    assert.equal(res.context.tx, BIG);
  });

  test("text", async () => {
    srv.on("POST /v1/db/ny-law/text", { body: `{"context": ${ctxJson}, "spans": [{"span": {"version_id": 9007199254740993, "byte_start": 0, "byte_len": 4}, "text": "abcd"}, null]}` });
    const res = await client.database("ny-law").text({ as_of: "2024-03-01", spans: [{ version_id: BIG, byte_start: 0, byte_len: 4 }, { version_id: 7, byte_start: 0, byte_len: 1 }] });
    assert.equal(srv.last().body, `{"as_of":"2024-03-01","spans":[{"version_id":9007199254740993,"byte_start":0,"byte_len":4},{"version_id":7,"byte_start":0,"byte_len":1}]}`);
    assert.equal(res.spans[0]!.span.version_id, BIG);
    assert.equal(res.spans[1], null);
  });

  test("traverse and traverseAll follow cursors", async () => {
    const entry = (id: string) =>
      `{"edge_id": ${id}, "kind": "interprets", "severity": 0, "far": {"uri": "/x", "node_id": 1, "kind": "k", "scope": "s", "authority": 1, "redirected_from": []}, "state": {"valid_from": null, "valid_to": null, "asserted_at": "2024-09-01", "end_asserted_at": null, "lifecycle": "verified", "tier": null, "flags": []}, "evidence": {"version_id": 9007199254740993, "byte_start": 1, "byte_len": 2}, "created_tx": 9007199254740993, "attrs": {"note": "ratio"}, "source": {"uri": "https://example.org/e", "producer": "p"}}`;
    srv.on("POST /v1/db/ny-law/traverse", (r) => {
      const cursor = JSON.parse(r.body).cursor;
      return cursor === "c2"
        ? { body: `{"context": ${ctxJson}, "node": null, "entries": [${entry("3")}], "next_cursor": null}` }
        : { body: `{"context": ${ctxJson}, "node": null, "entries": [${entry("18446744073709551615")}, ${entry("2")}], "next_cursor": "c2"}` };
    });
    const db = client.database("ny-law");
    const page = await db.traverse({ as_of: "2024-03-01", node: "/us/ny/lab/s201", direction: "in", edge_kinds: ["interprets"], limit: 100, cursor: null });
    assert.equal(page.entries[0]!.edge_id, 18446744073709551615n);
    assert.equal(page.entries[0]!.evidence!.version_id, BIG);
    assert.equal(page.entries[0]!.attrs!["note"], "ratio");
    assert.equal(page.entries[0]!.created_tx, BIG);
    assert.equal(page.entries[0]!.source!.uri, "https://example.org/e");
    assert.equal(page.next_cursor, "c2");
    assert.deepEqual([page.entries[0]!.state.asserted_at, page.entries[0]!.state.end_asserted_at], ["2024-09-01", null]);
    await db.traverse({ node: "/us/ny/lab/s201", direction: "in", include_attrs: true });
    assert.equal(JSON.parse(srv.last().body).include_attrs, true);
    await db.traverse({ node: "/us/ny/lab/s201", direction: "in", include_source: true });
    assert.equal(JSON.parse(srv.last().body).include_source, true);
    await db.traverse({ node: "/us/ny/lab/s201", direction: "in" });
    assert.equal("include_source" in JSON.parse(srv.last().body), false);
    const all = [];
    for await (const e of db.traverseAll({ node: "/us/ny/lab/s201", direction: "in" })) all.push(e.edge_id);
    assert.deepEqual(all, [18446744073709551615n, 2n, 3n]);
  });

  test("scan and scanAll follow cursors", async () => {
    const row = (id: string, superseded: boolean) =>
      `{"node": {"uri": "/x", "node_id": 1, "kind": "k", "scope": "s", "authority": 1, "redirected_from": []}, "version": {"version_id": ${id}, "node_id": 1, "variant": "en", "title": null, "valid_from": "2020-01-01", "valid_to": null, "asserted_at": "2019-12-01", "effective": [{"from": "2020-01-01", "to": "2024-01-01"}], "superseded": ${superseded}, "lifecycle": "verified", "tier": null, "flags": [], "text_sha256": "dd", "source": {"uri": "https://example.org"}}, "text": {"text": "ab", "truncated": true}}`;
    const page = (rows: string, next: string) =>
      `{"normadb": "0.1", "context": ${ctxJson}, "request_sha256": "ee", "replay": {"level": "exact", "token": "t"}, "mode": "timeline", "order": "valid_from_asc", "rows": [${rows}], "total_count": 3, "next_cursor": ${next}, "budget": {"max_bytes": 10, "used_bytes": 9}, "result_sha256": "ff"}`;
    srv.on("POST /v1/db/ny-law/scan", (r) => {
      const cursor = JSON.parse(r.body).page?.cursor;
      return cursor === "c2"
        ? { body: page(row("3", false), "null") }
        : { body: page(`${row("9007199254740993", true)}, ${row("2", false)}`, `"c2"`) };
    });
    const db = client.database("ny-law");
    const req = {
      mode: "timeline" as const,
      window: { from: "2024-06-01" },
      include_superseded: true,
      count: true,
      page: { limit: 2 },
      text: { max_bytes_per_row: 2 },
      budget: { max_bytes: 10 },
      assertion_cutoff: "2024-05-01",
    };
    const first = await db.scan(req);
    assert.equal(first.rows[0]!.version.version_id, BIG);
    assert.equal(first.rows[0]!.version.superseded, true);
    assert.equal(first.rows[0]!.text!.text, "ab");
    assert.equal(first.total_count, 3);
    assert.equal(first.next_cursor, "c2");
    assert.equal(
      srv.last().body,
      `{"mode":"timeline","window":{"from":"2024-06-01"},"include_superseded":true,"count":true,"page":{"limit":2},"text":{"max_bytes_per_row":2},"budget":{"max_bytes":10},"assertion_cutoff":"2024-05-01"}`,
    );
    const all = [];
    for await (const r of db.scanAll(req)) all.push(r.version.version_id);
    assert.deepEqual(all, [BIG, 2n, 3n]);
    assert.deepEqual(JSON.parse(srv.last().body).page, { limit: 2, cursor: "c2" });
  });

  test("edge and mention scans carry the target", async () => {
    const nodeJson = `{"uri": "/x", "node_id": 1, "kind": "k", "scope": "s", "authority": 1, "redirected_from": []}`;
    const state = `{"valid_from": null, "valid_to": null, "asserted_at": "2024-01-01", "end_asserted_at": null, "lifecycle": "proposed", "tier": null, "flags": []}`;
    const edge = `{"edge": {"edge_id": 9007199254740993, "kind": "amends", "src_node": 1, "dst_node": null, "dst_mention": 9007199254740993, "severity": 2, "evidence": null, "target_span": {"version_id": 9007199254740993, "byte_start": 0, "byte_len": 4}, "attrs": {"a": "b"}, "source": {"uri": "s"}, "created_tx": 9007199254740993, "state": ${state}}, "src": ${nodeJson}, "dst": null}`;
    const mention = `{"mention": {"mention_id": 9007199254740993, "span": {"version_id": 7, "byte_start": 2, "byte_len": 4}, "surface": "wage", "expected_kind": "defined_term", "source": {"uri": "s"}, "created_tx": 9007199254740993, "state": {"node_id": 1, "lifecycle": "proposed", "confidence": 9000}}, "node": ${nodeJson}}`;
    srv.on("POST /v1/db/ny-law/scan", (r) => {
      const body = JSON.parse(r.body);
      const next = body.page?.cursor === "c2" ? "null" : `"c2"`;
      const items = body.target === "edges" ? `"edges": [${edge}]` : `"mentions": [${mention}]`;
      return {
        body: `{"normadb": "0.1", "context": ${ctxJson}, "request_sha256": "ee", "replay": {"level": "exact", "token": "t"}, "target": "${body.target}", "mode": "in_force", "order": "valid_from_asc", "rows": [], ${items}, "total_count": 2, "next_cursor": ${next}, "budget": {"max_bytes": 10, "used_bytes": 9}, "result_sha256": "ff"}`,
      };
    });
    const db = client.database("ny-law");
    const flt = { kinds: ["amends"], src_uri: "/a", dst_uri: "/b" };
    const first = await db.scan({ target: "edges", filter: flt, count: true, page: { limit: 1 } });
    assert.equal(srv.last().body, `{"target":"edges","filter":{"kinds":["amends"],"src_uri":"/a","dst_uri":"/b"},"count":true,"page":{"limit":1}}`);
    assert.equal(first.target, "edges");
    const e = first.edges![0]!.edge;
    assert.deepEqual([e.edge_id, e.dst_node, e.dst_mention, e.created_tx], [BIG, null, BIG, BIG]);
    assert.equal(e.target_span!.version_id, BIG);
    assert.equal(e.state.lifecycle, "proposed");
    await db.scan({ target: "edges", filter: { src_uris: ["/a", "/b"], dst_uris: ["/c"] } });
    assert.equal(srv.last().body, `{"target":"edges","filter":{"src_uris":["/a","/b"],"dst_uris":["/c"]}}`);
    const edges = [];
    for await (const r of db.scanAllEdges({ page: { limit: 1 } })) edges.push(r.edge.edge_id);
    assert.deepEqual(edges, [BIG, BIG]);
    assert.deepEqual(JSON.parse(srv.last().body), { page: { limit: 1, cursor: "c2" }, target: "edges" });
    const mentions = [];
    for await (const r of db.scanAllMentions({})) mentions.push(r);
    assert.deepEqual(
      mentions.map((m) => [m.mention.mention_id, m.mention.created_tx, m.mention.state.confidence, m.node!.uri]),
      [
        [BIG, BIG, 9000, "/x"],
        [BIG, BIG, 9000, "/x"],
      ],
    );
  });

  test("version projections on query, lookup and scan", async () => {
    const details = `"attrs": {"population": "100"}, "facets": {"regulator": "fda"}, "created_by": "alice", "created_tx": 9007199254740993, "reviews": [{"review_id": 9007199254740993, "principal": "bob", "principal_class": "human", "verdict": "approve", "tier": "reviewed", "note": "checked", "tx": 9007199254740993}]`;
    const projected = PACK_JSON.replace(
      `"text_sha256": "ee", "source": {"uri": "gazette", "locator": "p. 14", "producer": "x", "retrieved_at": 1733961600000001}}`,
      `"text_sha256": "ee", "source": {"uri": "gazette", "locator": "p. 14", "producer": "x", "retrieved_at": 1733961600000001}, ${details}}`,
    );
    srv.on("POST /v1/db/ny-law/query", { body: projected });
    const db = client.database("ny-law");
    const flags = { include_attrs: true, include_facets: true, include_reviews: true, include_created_by: true, include_created_tx: true };
    const pack = await db.query({ query: { text: "wages" }, ...flags });
    const qbody = JSON.parse(srv.last().body);
    for (const key of Object.keys(flags)) assert.equal(qbody[key], true);
    const qv = pack.items[0]!.version;
    assert.deepEqual(qv.attrs, { population: "100" });
    assert.deepEqual(qv.facets, { regulator: "fda" });
    assert.equal(qv.created_by, "alice");
    assert.equal(qv.created_tx, BIG);
    assert.equal(qv.reviews![0]!.review_id, BIG);
    assert.equal(qv.reviews![0]!.tx, BIG);
    assert.equal(qv.reviews![0]!.tier, "reviewed");
    await db.query({ query: { text: "wages" } });
    const qdefault = JSON.parse(srv.last().body);
    for (const key of Object.keys(flags)) assert.equal(key in qdefault, false);

    const lookupVersion = `{"version_id": 9007199254740993, "variant": "en", "title": null, "valid_from": null, "valid_to": null, "asserted_at": null, "effective_from": null, "effective_to": null, "lifecycle": "verified", "tier": null, "flags": [], "text_sha256": "x", "source": {"uri": "u", "producer": "p"}, ${details}}`;
    srv.on("POST /v1/db/ny-law/lookup", {
      body: `{"context": ${ctxJson}, "results": [{"node": {"uri": "/u", "node_id": 1, "kind": "k", "scope": "s", "authority": 1, "redirected_from": []}, "versions": [${lookupVersion}]}]}`,
    });
    const looked = await db.lookup({ uris: ["/u"], ...flags });
    const lbody = JSON.parse(srv.last().body);
    for (const key of Object.keys(flags)) assert.equal(lbody[key], true);
    const lv = looked.results[0]!.versions[0]!;
    assert.deepEqual(lv.attrs, { population: "100" });
    assert.deepEqual(lv.facets, { regulator: "fda" });
    assert.equal(lv.created_by, "alice");
    assert.equal(lv.created_tx, BIG);
    assert.equal(lv.reviews![0]!.verdict, "approve");
    await db.lookup({ uris: ["/u"] });
    const ldefault = JSON.parse(srv.last().body);
    for (const key of Object.keys(flags)) assert.equal(key in ldefault, false);

    const scanVersion = `{"version_id": 9007199254740993, "node_id": 1, "variant": "en", "title": null, "valid_from": "2020-01-01", "valid_to": null, "asserted_at": "2019-12-01", "effective": [{"from": "2020-01-01", "to": null}], "superseded": false, "lifecycle": "verified", "tier": null, "flags": [], "text_sha256": "dd", "source": {"uri": "u", "producer": "p"}, ${details}}`;
    srv.on("POST /v1/db/ny-law/scan", {
      body: `{"normadb": "0.1", "context": ${ctxJson}, "request_sha256": "ee", "replay": {"level": "exact", "token": "t"}, "mode": "in_force", "order": "valid_from_asc", "rows": [{"node": {"uri": "/u", "node_id": 1, "kind": "k", "scope": "s", "authority": 1, "redirected_from": []}, "version": ${scanVersion}}], "total_count": 1, "next_cursor": null, "budget": {"max_bytes": 10, "used_bytes": 9}, "result_sha256": "ff"}`,
    });
    const scanned = await db.scan(flags);
    const sbody = JSON.parse(srv.last().body);
    for (const key of Object.keys(flags)) assert.equal(sbody[key], true);
    const sv = scanned.rows[0]!.version;
    assert.deepEqual(sv.attrs, { population: "100" });
    assert.deepEqual(sv.facets, { regulator: "fda" });
    assert.equal(sv.created_by, "alice");
    assert.equal(sv.created_tx, BIG);
    assert.equal(sv.reviews![0]!.principal, "bob");
    await db.scan({});
    const sdefault = JSON.parse(srv.last().body);
    for (const key of Object.keys(flags)) assert.equal(key in sdefault, false);
  });

  test("head, changes, changesAll, manifest, view", async () => {
    srv.on("GET /v1/db/ny-law/head", { body: `{"tx": 9007199254740993, "manifest_sha256": "aa", "committed_at": 1733961600000000, "pack": {"id": "legal", "version": "1", "sha256": "bb"}, "settings": {"hidden_context": "silent"}}` });
    const db = client.database("ny-law");
    const head = await db.head();
    assert.equal(head.tx, BIG);
    assert.equal(head.committed_at, 1733961600000000n);

    srv.on("GET /v1/db/ny-law/changes", (r) => {
      const from = r.query.get("from_tx");
      if (from === "9007199254740993") {
        return { body: `{"changes": [{"tx": 9007199254740994, "seq": 0, "op": "add", "entity": "version", "id": 9007199254740995, "uri": null, "batch_id": "b", "cause": "request"}], "next_from_tx": 9007199254740994}` };
      }
      return { body: `{"changes": [], "next_from_tx": null}` };
    });
    const ch = await db.changes({ from_tx: BIG, limit: 10 });
    const r = srv.last();
    assert.equal(r.query.get("from_tx"), "9007199254740993");
    assert.equal(r.query.get("limit"), "10");
    assert.equal(ch.changes[0]!.id, 9007199254740995n);
    assert.equal(ch.next_from_tx, 9007199254740994n);
    const rows = [];
    for await (const row of db.changesAll({ from_tx: BIG })) rows.push(row.tx);
    assert.deepEqual(rows, [9007199254740994n]);

    srv.on("GET /v1/db/ny-law/manifests/9007199254740993", { body: `{"tx": 9007199254740993, "parent_sha256": "x"}` });
    assert.equal((await db.manifest(BIG)).tx, BIG);
    srv.on("GET /v1/db/ny-law/views/42", { body: `{"tx": 42, "tables": {"versions": ["a.parquet"]}}` });
    assert.equal((await db.view(42)).tx, 42n);
    await assert.rejects(() => db.view(-1), RangeError);
    await assert.rejects(() => db.view(2 ** 60), RangeError);
  });
});

describe("DatabaseClient writes and admin", () => {
  test("reviews", async () => {
    srv.on("POST /v1/db/ny-law/reviews", {
      body: `{"tx": 44, "manifest_sha256": "m", "batch_id": "b", "review_ids": [9007199254740993], "targets": [{"target_type": "version", "target_id": 9007199254740995, "verified": true, "remaining_approvals": 0, "blocked_by_reject": false}], "triggered": 0}`,
    });
    const out = await client.database("ny-law").reviews({
      reviews: [{ target: { type: "version", id: 9007199254740995n }, verdict: "approve", tier: "counsel", note: "checked against gazette" }],
      apply: true,
    });
    assert.equal(srv.last().body, `{"reviews":[{"target":{"type":"version","id":9007199254740995},"verdict":"approve","tier":"counsel","note":"checked against gazette"}],"apply":true}`);
    assert.deepEqual(out.review_ids, [BIG]);
    assert.equal(out.targets[0]!.target_id, 9007199254740995n);
    assert.equal(out.tx, 44n);
  });

  test("rollback, erase", async () => {
    srv.on("POST /v1/db/ny-law/rollback", { body: `{"tx": 45, "manifest_sha256": "m"}` });
    srv.on("POST /v1/db/ny-law/erase", { body: `{"tx": 46}` });
    const db = client.database("ny-law");
    assert.equal((await db.rollback({ batch_ids: ["01JEXAMPLEBATCH"], purge: false, reason: "extractor bug" })).tx, 45n);
    assert.deepEqual(JSON.parse(srv.last().body), { batch_ids: ["01JEXAMPLEBATCH"], purge: false, reason: "extractor bug" });
    assert.equal((await db.erase({ targets: [{ type: "version", id: BIG }], reason: "court order", immediate: false })).tx, 46n);
    assert.equal(srv.last().body, `{"targets":[{"type":"version","id":9007199254740993}],"reason":"court order","immediate":false}`);
  });

  test("pins", async () => {
    const pin = `{"pin_id": "audit-2026-q4", "tx": 1021, "reason": "regulatory audit", "expires_at": null}`;
    srv.on("POST /v1/db/ny-law/pins", { status: 201, body: pin });
    srv.on("GET /v1/db/ny-law/pins", { body: `{"pins": [${pin}]}` });
    srv.on("DELETE /v1/db/ny-law/pins/audit-2026-q4", { status: 204 });
    const db = client.database("ny-law");
    const p = await db.createPin({ pin_id: "audit-2026-q4", tx: 1021n, reason: "regulatory audit", expires_at: null });
    assert.equal(p.tx, 1021n);
    assert.equal(srv.last().body, `{"pin_id":"audit-2026-q4","tx":1021,"reason":"regulatory audit","expires_at":null}`);
    const list = await db.listPins();
    assert.equal(list.length, 1);
    assert.equal(list[0]!.pin_id, "audit-2026-q4");
    srv.on("GET /v1/db/ny-law/pins", { body: `[${pin}]` });
    assert.equal((await db.listPins())[0]!.tx, 1021n);
    await db.deletePin("audit-2026-q4");
    assert.equal(srv.last().method, "DELETE");
  });

  test("pack, settings, compact, verify", async () => {
    srv.on("PUT /v1/db/ny-law/pack", { body: `{"tx": 50}` });
    srv.on("PATCH /v1/db/ny-law/settings", { body: `{"tx": 51}` });
    srv.on("POST /v1/db/ny-law/compact", { status: 202, body: `{"tx": 52, "base_tx": 9007199254740993}` });
    srv.on("POST /v1/db/ny-law/verify", { body: `{"passed": false, "tx": 9007199254740993, "checks": [{"check": "chain", "passed": false, "checked": 3, "issues": [{"rule": "C1", "target": "manifest 2", "message": "bad"}]}]}` });
    const db = client.database("ny-law");
    assert.equal((await db.updatePack("[pack]\nid = \"legal\"\n")).tx, 50n);
    assert.equal(srv.last().headers["content-type"], "application/toml");
    assert.equal(srv.last().body, "[pack]\nid = \"legal\"\n");
    await db.updateSettings({ hidden_context: "flag" });
    assert.equal(srv.last().method, "PATCH");
    assert.deepEqual(JSON.parse(srv.last().body), { hidden_context: "flag" });
    assert.equal((await db.compact()).base_tx, BIG);
    assert.equal(srv.last().body, "{}");
    await db.compact({ all: true });
    assert.deepEqual(JSON.parse(srv.last().body), { all: true });
    await db.compact({ all_segments: false, segment_ids: [1, "00000000000000ff", 0x10n] });
    assert.deepEqual(JSON.parse(srv.last().body), {
      all: false,
      segment_ids: ["0000000000000001", "00000000000000ff", "0000000000000010"],
    });
    const rep = await db.verify(["chain", "files"]);
    assert.deepEqual(JSON.parse(srv.last().body), { checks: ["chain", "files"] });
    assert.equal(rep.tx, BIG);
    assert.equal(rep.checks[0]!.issues[0]!.rule, "C1");
    await db.verify();
    assert.equal(srv.last().body, "{}");
  });
});

describe("errors", () => {
  test("NormaApiError with details, request id and tx", async () => {
    srv.on("POST /v1/db/ny-law/query", {
      status: 422,
      headers: { "x-normadb-tx": "9007199254740993", "x-normadb-request-id": "rid-1" },
      body: `{"error": {"code": "invariant_violation", "message": "two problems", "details": [{"rule": "K9", "target": {"type": "version", "ref": "v1"}, "message": "overlaps version 220101 on 2019-01-01..2020-06-30"}, {"rule": "K2", "target": {"type": "edge", "id": 9007199254740993}, "message": "dangling"}]}}`,
    });
    const err = await client.database("ny-law").query({ query: { text: "x" } }).then(
      () => assert.fail("expected an error"),
      (e: unknown) => e,
    );
    assert.ok(err instanceof NormaApiError);
    assert.equal(err.status, 422);
    assert.equal(err.code, "invariant_violation");
    assert.equal(err.message, "invariant_violation (422): two problems");
    assert.equal(err.requestId, "rid-1");
    assert.equal(err.tx, BIG);
    assert.equal(err.details.length, 2);
    assert.equal(err.details[0]!.rule, "K9");
    assert.deepEqual(err.details[0]!.target, { type: "version", ref: "v1" });
    assert.equal(err.details[1]!.target!.id, BIG);
  });

  test("non-JSON error bodies map the status to a code", async () => {
    srv.on("GET /v1/db/ny-law/head", { status: 503, body: "<html>bad gateway</html>", headers: { "content-type": "text/html" } });
    const err = await client.database("ny-law").head().catch((e: unknown) => e);
    assert.ok(err instanceof NormaApiError);
    assert.equal(err.code, "unavailable");
    assert.equal(err.body, "<html>bad gateway</html>");
  });

  test("unknown route is not_found", async () => {
    const err = await client.database("nope").head().catch((e: unknown) => e);
    assert.ok(err instanceof NormaApiError);
    assert.equal(err.status, 404);
    assert.equal(err.code, "not_found");
  });

  test("timeouts and caller aborts", async () => {
    srv.on("GET /v1/db/ny-law/head", { body: `{"tx": 1}`, delayMs: 300 });
    const c = new NormaClient({ baseUrl: srv.baseUrl, timeoutMs: 50 });
    await assert.rejects(() => c.database("ny-law").head(), NormaTimeoutError);
    const ctrl = new AbortController();
    const p = client.database("ny-law").head({ signal: ctrl.signal });
    ctrl.abort(new Error("stop"));
    await assert.rejects(p, /stop/);
    assert.equal((await c.database("ny-law").head({ timeoutMs: 2000 })).tx, 1n);
  });

  test("deleting data waits out the server's fence", async () => {
    srv.on("DELETE /v1/databases/ny-law", { body: `{"database": "ny-law", "deleted": true}`, delayMs: 300 });
    const c = new NormaClient({ baseUrl: srv.baseUrl, timeoutMs: 50 });
    await assert.rejects(() => c.deleteDatabase("ny-law"), NormaTimeoutError);
    assert.equal((await c.deleteDatabase("ny-law", true)).deleted, true);
    await assert.rejects(() => c.deleteDatabase("ny-law", true, { timeoutMs: 50 }), NormaTimeoutError);
  });

  test("network failure", async () => {
    const c = new NormaClient({ baseUrl: "http://127.0.0.1:1" });
    await assert.rejects(() => c.database("x").head(), NormaNetworkError);
  });

  test("custom fetch is used", async () => {
    const calls: string[] = [];
    const c = new NormaClient({
      baseUrl: "https://normad.example.org",
      token: "t",
      fetch: async (url, init) => {
        calls.push(`${init.method} ${url} ${new Headers(init.headers).get("authorization")}`);
        return new Response(`{"tx": 18446744073709551615}`, { status: 200, headers: { "x-normadb-tx": "18446744073709551615" } });
      },
    });
    const head = await c.database("ny-law").head();
    assert.equal(head.tx, 18446744073709551615n);
    assert.equal(responseMeta(head)?.tx, 18446744073709551615n);
    assert.deepEqual(calls, ["GET https://normad.example.org/v1/db/ny-law/head Bearer t"]);
  });
});

const H = "a1".repeat(32);
const outcomeJson = (extra = ""): string =>
  `{"tx": 9007199254740993, "manifest_sha256": "aa", "batch_id": "b", "kind": "mutate", "idempotent_replay": false, ` +
  `"assigned": {"nodes": {"/x": 7}, "versions": {"v1": 9007199254740995}, "edges": {"e1": 18446744073709551615}, "mentions": {}}, ` +
  `"state_hashes": {"versions": {"9007199254740995": "${H}"}, "edges": {}}, "triggered": 0${extra}}`;
const keyOf = (): string | undefined => {
  const v = srv.last().headers["idempotency-key"];
  return Array.isArray(v) ? v[0] : v;
};

describe("database lifecycle", () => {
  test("create with start_committer, list, listAll, get, delete, mount, unmount", async () => {
    srv.on("POST /v1/databases", { status: 201, body: `{"name": "ny-law", "tx": 1, "committer_active": true}` });
    await client.createDatabase({ name: "ny-law", pack_toml: "[pack]", start_committer: true });
    assert.deepEqual(JSON.parse(srv.last().body), { name: "ny-law", pack_toml: "[pack]", start_committer: true });

    srv.on("GET /v1/databases", (r) =>
      r.query.get("cursor") === "a"
        ? { body: `{"databases": [{"name": "b", "open": false, "committer_active": false, "configured": false, "known": true}], "next_cursor": null}` }
        : { body: `{"databases": [{"name": "a", "open": true, "committer_active": true, "configured": true, "known": true}], "next_cursor": "a"}` },
    );
    const page = await client.listDatabases({ prefix: "a", limit: 1, scan_root: true });
    assert.equal(srv.last().query.toString(), "prefix=a&limit=1&scan_root=true");
    assert.equal(page.next_cursor, "a");
    const names: string[] = [];
    for await (const d of client.listAllDatabases()) names.push(d.name);
    assert.deepEqual(names, ["a", "b"]);

    srv.on("GET /v1/databases/ny-law", {
      body: `{"database": "ny-law", "db_id": "d", "tx": 9007199254740993, "manifest_sha256": "aa", "open": true, "committer_active": true, "configured": true, "wal_entries": 2, "segments": 1, "pack": {"id": "legal", "version": "1", "sha256": "bb"}, "settings": {}}`,
    });
    const info = await client.getDatabase("ny-law");
    assert.equal(info.tx, BIG);
    assert.equal(info.pack.id, "legal");

    srv.on("DELETE /v1/databases/ny-law", {
      body: `{"database": "ny-law", "deleted": true, "data_deleted": true, "lease_released": true, "objects_deleted": 4, "resumed": false}`,
    });
    const gone = await client.deleteDatabase("ny-law", true);
    assert.deepEqual(JSON.parse(srv.last().body), { confirm_database: "ny-law", delete_data: true });
    assert.equal(gone.objects_deleted, 4);

    srv.on("POST /v1/databases/ny-law/mount", {
      body: `{"database": "ny-law", "mounted": true, "already_mounted": false, "db_id": "d", "tx": 9007199254740993, "manifest_sha256": "aa"}`,
    });
    const m = await client.mountDatabase("ny-law", { storage: "file:///srv/ny-law", cache_ring_blocks: 64 });
    assert.deepEqual(JSON.parse(srv.last().body), { storage: "file:///srv/ny-law", cache_ring_blocks: 64 });
    assert.equal(m.tx, BIG);
    await client.mountDatabase("ny-law", "s3://b/p");
    assert.deepEqual(JSON.parse(srv.last().body), { storage: "s3://b/p" });
    assert.throws(() => client.mountDatabase("ny-law", ""), TypeError);

    srv.on("POST /v1/databases/ny-law/unmount", { body: `{"database": "ny-law", "unmounted": true, "lease_released": true}` });
    const u = await client.unmountDatabase("ny-law");
    assert.equal(srv.last().body, "{}");
    assert.equal(u.unmounted, true);
  });

  test("errors propagate", async () => {
    srv.on("POST /v1/databases/nope/unmount", { status: 404, body: `{"error": {"code": "not_found", "message": "not mounted"}}` });
    await assert.rejects(() => client.unmountDatabase("nope"), (e: unknown) => e instanceof NormaApiError && e.code === "not_found");
  });
});

describe("interactive mutations", () => {
  test("mutate sends the key as a header and parses bigint outcomes", async () => {
    srv.on("POST /v1/db/ny-law/mutate", { body: outcomeJson() });
    const req: MutateRequest = {
      expected_head_tx: BIG,
      nodes: [{ uri: "/x", kind: "statute_section", scope: "us/ny" }],
      versions: [{ ref: "v1", node: "/x", text: "t", source: { uri: "u", producer: "p" }, state: { tier: "machine" }, passages: [{}] }],
    };
    const out = await client.database("ny-law").mutate(req, { idempotencyKey: "ed-7f3a" });
    assert.equal(keyOf(), "ed-7f3a");
    assert.match(srv.last().body, /"expected_head_tx":9007199254740993/);
    assert.equal(out.tx, BIG);
    assert.equal(out.assigned.versions["v1"], 9007199254740995n);
    assert.equal(out.assigned.edges["e1"], 18446744073709551615n);
    assert.equal(out.assigned.nodes["/x"], 7);
    assert.equal(out.state_hashes.versions["9007199254740995"], H);
    assert.equal(out.idempotent_replay, false);
    assert.equal(responseMeta(out)?.tx, 43n);
  });

  test("a body key becomes the header; mismatches and bad keys never reach the server", async () => {
    srv.on("POST /v1/db/ny-law/mutate", { body: outcomeJson() });
    const db = client.database("ny-law");
    const req: MutateRequest = { idempotency_key: "k1", nodes: [{ uri: "/x", kind: "k" }] };
    await db.mutate(req);
    assert.equal(keyOf(), "k1");
    await db.mutate(req, { idempotencyKey: "k1" });
    const sent = srv.requests.length;
    assert.throws(() => db.mutate(req, { idempotencyKey: "k2" }), TypeError);
    for (const bad of ["", "tab\there", "é", "k".repeat(129)]) {
      assert.throws(() => db.mutate({ nodes: [{ uri: "/x", kind: "k" }] }, { idempotencyKey: bad }), TypeError);
      assert.throws(() => validateIdempotencyKey(bad), TypeError);
    }
    assert.throws(() => db.mutate({}), TypeError);
    assert.throws(() => db.createVersion({ text: "t", source: { uri: "u", producer: "p" }, state: { tier: "machine" } }), TypeError);
    assert.throws(() => db.submitDraft("d1", { idempotencyKey: "" }), TypeError);
    assert.equal(srv.requests.length, sent);
    await db.mutate({ nodes: [{ uri: "/x", kind: "k" }] }, { idempotencyKey: "k".repeat(128) });
    assert.equal(keyOf(), "k".repeat(128));
    assert.equal(IDEMPOTENCY_HEADER, "Idempotency-Key");
  });

  test("createVersion, state patches and retractions", async () => {
    const db = client.database("ny-law");
    srv.on("POST /v1/db/ny-law/versions", { status: 201, body: outcomeJson(`, "version_id": 9007199254740995`) });
    const cv = await db.createVersion(
      { node_uri: "/x", text: "t", source: { uri: "u", producer: "p" }, state: { tier: "machine" } },
      { idempotencyKey: "cv-1" },
    );
    assert.equal(cv.version_id, 9007199254740995n);
    assert.equal(keyOf(), "cv-1");

    srv.on(`PATCH /v1/db/ny-law/versions/${BIG}/state`, { body: outcomeJson() });
    await db.updateVersionState(BIG, { set: { valid_to: "2030-01-01" }, expect_state_hash: H, idempotency_key: "p1" });
    assert.deepEqual(JSON.parse(srv.last().body), { set: { valid_to: "2030-01-01" }, expect_state_hash: H, idempotency_key: "p1" });
    assert.equal(keyOf(), "p1");

    srv.on("PATCH /v1/db/ny-law/edges/5/state", { body: outcomeJson() });
    await db.updateEdgeState(5, { set: { valid_to: null }, correction: "typo", expect_tx: BIG });
    assert.match(srv.last().body, /"expect_tx":9007199254740993/);
    assert.equal(keyOf(), undefined);

    srv.on(`POST /v1/db/ny-law/versions/${BIG}/retract`, { body: outcomeJson() });
    await db.retractVersion(BIG, { note: "withdrawn" });
    assert.deepEqual(JSON.parse(srv.last().body), { note: "withdrawn" });
    srv.on("POST /v1/db/ny-law/edges/6/retract", { body: outcomeJson() });
    await db.retractEdge(6, undefined, { idempotencyKey: "r1" });
    assert.equal(srv.last().body, "{}");
    assert.equal(keyOf(), "r1");
    assert.throws(() => db.retractEdge(-1), RangeError);
  });

  test("conflicts propagate as NormaApiError", async () => {
    srv.on("PATCH /v1/db/ny-law/versions/1/state", {
      status: 409,
      body: `{"error": {"code": "conflict", "message": "stale", "details": [{"rule": "expect_state_hash", "message": "stale"}]}}`,
    });
    await assert.rejects(
      () => client.database("ny-law").updateVersionState(1, { set: { valid_to: "2030-01-01" }, expect_state_hash: H }),
      (e: unknown) => e instanceof NormaApiError && e.status === 409 && e.details[0]?.rule === "expect_state_hash",
    );
  });

  test("reviews and erase accept keys, preconditions and node targets", async () => {
    const db = client.database("ny-law");
    srv.on("POST /v1/db/ny-law/reviews", {
      body: `{"tx": 50, "manifest_sha256": "aa", "batch_id": "b", "review_ids": [9007199254740993], "targets": [], "triggered": 0, "kind": "reviews", "idempotent_replay": true, "state_hashes": {"versions": {}, "edges": {}}, "rejected": [{"type": "edge", "id": 9007199254740993}]}`,
    });
    const rv = await db.reviews(
      { reviews: [{ target: { type: "version", id: BIG }, verdict: "approve", expect_tx: 40, expect_state_hash: H }], apply: true, expected_head_tx: 49 },
      { idempotencyKey: "rv-1" },
    );
    assert.equal(keyOf(), "rv-1");
    assert.equal(
      srv.last().body,
      `{"reviews":[{"target":{"type":"version","id":9007199254740993},"verdict":"approve","expect_tx":40,"expect_state_hash":"${H}"}],"apply":true,"expected_head_tx":49}`,
    );
    assert.equal(rv.idempotent_replay, true);
    assert.equal(rv.rejected?.[0]?.id, BIG);
    await db.reviews({ reviews: [{ target: { type: "version", id: 1 }, verdict: "approve" }] });
    assert.equal(keyOf(), undefined);

    srv.on("POST /v1/db/ny-law/erase", { body: `{"tx": 60, "manifest_sha256": "aa", "batch_id": "e", "idempotent_replay": false}` });
    await db.erase({ targets: [{ type: "node", id: 3 }, { type: "node_attrs", id: 3 }], reason: "gdpr" }, { idempotencyKey: "er-1" });
    assert.deepEqual(JSON.parse(srv.last().body).targets, [{ type: "node", id: 3 }, { type: "node_attrs", id: 3 }]);
    assert.equal(keyOf(), "er-1");
  });

  test("lookup exposes state_hash", async () => {
    srv.on("POST /v1/db/ny-law/lookup", {
      body: `{"context": ${ctxJson}, "results": [{"node": {"uri": "/x", "node_id": 1, "kind": "k", "scope": "s", "authority": 1, "redirected_from": []}, "versions": [{"version_id": 9007199254740995, "variant": "en", "title": null, "valid_from": null, "valid_to": null, "asserted_at": null, "effective_from": null, "effective_to": null, "lifecycle": "verified", "tier": "machine", "flags": [], "text_sha256": "ee", "source": {"uri": "u", "producer": "p"}, "state_hash": "${H}"}]}]}`,
    });
    const res = await client.database("ny-law").lookup({ uris: ["/x"] });
    const v = res.results[0]?.versions[0] as LookupCurrentVersion | undefined;
    assert.equal(v?.state_hash, H);
    assert.equal(v?.version_id, 9007199254740995n);
  });
});

describe("drafts", () => {
  test("CRUD, preview, preview with a query and submit", async () => {
    const db = client.database("ny-law");
    const payload: MutateRequest = { nodes: [{ uri: "/x", kind: "statute_section", scope: "us/ny" }] };
    const summary = `{"draft_id": "d1", "draft_rev": 2, "owner_principal": "alice", "acl": null, "updated_at": 1733961600000001}`;
    srv.on("POST /v1/db/ny-law/drafts", { status: 201, body: `{"draft_id": "d1", "draft_rev": 1, "owner_principal": "alice", "updated_at": 1733961600000001}` });
    srv.on("GET /v1/db/ny-law/drafts", { body: `{"drafts": [${summary}]}` });
    srv.on("GET /v1/db/ny-law/drafts/d1", { body: summary.replace(/}$/, `, "payload": ${JSON.stringify(payload)}}`) });
    srv.on("PUT /v1/db/ny-law/drafts/d1", { body: summary });
    srv.on("DELETE /v1/db/ny-law/drafts/d1", { body: `{"draft_id": "d1", "deleted": true}` });
    srv.on("POST /v1/db/ny-law/drafts/d1/preview", (r) =>
      JSON.parse(r.body).query
        ? { body: PACK_JSON }
        : { body: `{"draft_id": "d1", "draft_rev": 2, "valid": true, "violations": [], "triggered": 0, "base_tx": 9007199254740993, "assigned": {"nodes": {"/x": 9}, "versions": {}, "edges": {}, "mentions": {}}}` },
    );
    srv.on("POST /v1/db/ny-law/drafts/d1/submit", { body: outcomeJson(`, "draft_id": "d1", "draft_deleted": true`) });

    const created = await db.createDraft({ acl: { allow: ["internal"] }, payload });
    assert.deepEqual(JSON.parse(srv.last().body), { acl: { allow: ["internal"] }, payload });
    assert.equal(created.updated_at, 1733961600000001n);
    assert.equal(created.draft_rev, 1);
    const list = await db.listDrafts();
    assert.deepEqual(list.map((d) => d.draft_id), ["d1"]);
    assert.equal(responseMeta(list)?.status, 200);
    assert.deepEqual((await db.getDraft("d1")).payload, payload);
    assert.equal((await db.saveDraft("d1", { expect_rev: 1, payload })).draft_rev, 2);
    assert.equal(srv.last().method, "PUT");
    const preview = await db.previewDraft("d1");
    assert.equal(srv.last().body, "{}");
    assert.equal(preview.valid, true);
    assert.equal(preview.base_tx, BIG);
    const q: QueryRequest = { query: { text: "wages" } };
    const pack = await db.previewDraftQuery("d1", q);
    assert.deepEqual(JSON.parse(srv.last().body), { query: { query: { text: "wages" } } });
    assert.equal(pack.result_sha256, "ff");
    const sub = await db.submitDraft("d1", { idempotencyKey: "sub-1" });
    assert.equal(srv.last().body, "{}");
    assert.equal(keyOf(), "sub-1");
    assert.equal(sub.draft_deleted, true);
    await db.submitDraft("d1");
    assert.equal(keyOf(), undefined);
    assert.equal((await db.deleteDraft("d1")).deleted, true);
  });

  test("stale saves and hidden drafts reject; ids are encoded", async () => {
    const db = client.database("ny-law");
    srv.on("PUT /v1/db/ny-law/drafts/d2", {
      status: 409,
      body: `{"error": {"code": "conflict", "message": "stale", "details": [{"rule": "expect_rev", "message": "stale"}]}}`,
    });
    await assert.rejects(() => db.saveDraft("d2", { expect_rev: 7, payload: {} }), (e: unknown) => e instanceof NormaApiError && e.status === 409);
    await assert.rejects(() => db.getDraft("missing"), (e: unknown) => e instanceof NormaApiError && e.code === "not_found");
    srv.on("DELETE /v1/db/ny-law/drafts/a%2Fb", { body: `{"draft_id": "a/b", "deleted": true}` });
    await db.deleteDraft("a/b");
    assert.equal(srv.last().path, "/v1/db/ny-law/drafts/a%2Fb");
  });
});

describe("sync", () => {
  const syncJson = (tx: string, dry: boolean): string =>
    `{"tx": ${tx}, "manifest_sha256": null, "batch_id": null, "dry_run": ${dry}, "idempotent_replay": false, ` +
    `"counts": {"nodes_added": 1, "versions_added": 2, "versions_superseded": 0, "versions_state_updated": 0, "versions_retracted": 0, "versions_voided": 0, "versions_unchanged": 0, "edges_added": 0, "edges_state_updated": 0, "edges_retracted": 0, "edges_closed": 0, "edges_unchanged": 3}, ` +
    `"assigned": {"nodes": {}, "versions": {"/x#en": 9007199254740995}, "edges": {}, "mentions": {}}, ` +
    `"state_hashes": [{"target_type": "version", "target_id": 9007199254740995, "state_hash": "${H}"}], "triggered": 0, "violations": []}`;

  test("sync and syncBulk", async () => {
    const db = client.database("ny-law");
    srv.on("POST /v1/db/ny-law/sync", { body: syncJson("9007199254740993", false) });
    srv.on("POST /v1/db/ny-law/sync/bulk", { body: syncJson("null", true) });
    const req: SyncRequest = {
      mode: "scoped_reconcile",
      scope_filter: { uri_prefix: "/us/ny/lab/" },
      missing_policy: { action: "close_valid_to", valid_to: "2024-12-31" },
      items: [{ uri: "/x", kind: "statute_section", scope: "us/ny", variant: "en", text: "t" }],
    };
    const out = await db.sync(req, { idempotencyKey: "feed-1" });
    assert.deepEqual(JSON.parse(srv.last().body), req);
    assert.equal(keyOf(), "feed-1");
    assert.equal(out.tx, BIG);
    assert.equal(out.counts.versions_added, 2);
    assert.equal(out.assigned.versions["/x#en"], 9007199254740995n);
    assert.equal(out.state_hashes[0]?.target_id, 9007199254740995n);
    const bulk = await db.syncBulk({ ...req, idempotency_key: "feed-2", dry_run: true });
    assert.equal(srv.last().path, "/v1/db/ny-law/sync/bulk");
    assert.equal(keyOf(), "feed-2");
    assert.equal(bulk.tx, null);
    assert.equal(bulk.dry_run, true);
  });

  test("errors propagate and key mismatches are local", async () => {
    const db = client.database("ny-law");
    srv.on("POST /v1/db/ny-law/sync", { status: 400, body: `{"error": {"code": "invalid_request", "message": "allow_full_scan"}}` });
    await assert.rejects(() => db.sync({ mode: "scoped_reconcile", items: [] }), (e: unknown) => e instanceof NormaApiError && e.code === "invalid_request");
    assert.throws(() => db.sync({ idempotency_key: "a" }, { idempotencyKey: "b" }), TypeError);
  });
});

describe("compact vectors", () => {
  const vec = [0.5, -0.25, 0.1];

  test("vectors encode as little-endian f32 base64", () => {
    assert.equal(encodeVector([1]), "AACAPw==");
    assert.equal(encodeVector(new Float32Array([0.5, 0.25])), "AAAAPwAAgD4=");
    assert.equal(encodeVector("AACAPw=="), "AACAPw==");
    assert.deepEqual(Array.from(decodeVector("AACAPw")), [1]);
    assert.deepEqual(Array.from(decodeVector(encodeVector(vec))), vec.map(Math.fround));
    const big = Array.from({ length: 70000 }, (_, i) => i / 70000);
    assert.deepEqual(Array.from(decodeVector(encodeVector(big))), big.map(Math.fround));
    for (const bad of [[NaN], [Infinity], [1e39]]) assert.throws(() => encodeVector(bad), TypeError);
    for (const bad of ["AAAA*AAA", "AQID", "AAAAA==="]) assert.throws(() => decodeVector(bad), TypeError);
  });

  test("write payloads send passage vectors as base64", async () => {
    const db = client.database("ny-law");
    srv.on("POST /v1/db/ny-law/mutate", { body: outcomeJson() });
    srv.on("POST /v1/db/ny-law/sync", { body: outcomeJson() });
    srv.on("POST /v1/db/ny-law/drafts", { status: 201, body: `{"draft_id": "d1", "draft_rev": 1}` });
    const enc = encodeVector(vec);
    const req: MutateRequest = {
      versions: [{ ref: "v1", node: "/x", text: "t", source: { uri: "u", producer: "p" }, state: { tier: "machine" },
        passages: [{ vectors: { default: vec } }, {}] }],
      passages: [{ version: { ref: "v1" }, seq: 1, byte_start: 0, byte_len: 1, vectors: { default: new Float32Array(vec), other: enc } }],
      vectors: [{ version: 42, seq: 0, space: "late", vector: vec }],
    };
    await db.mutate(req);
    const sent = JSON.parse(srv.last().body);
    assert.deepEqual(sent.versions[0].passages, [{ vectors: { default: enc } }, {}]);
    assert.deepEqual(sent.passages[0].vectors, { default: enc, other: enc });
    assert.deepEqual(sent.vectors, [{ version: 42, seq: 0, space: "late", vector: enc }]);
    assert.deepEqual(req.versions?.[0]?.passages?.[0]?.vectors?.["default"], vec);
    await db.createDraft({ payload: req });
    assert.equal(JSON.parse(srv.last().body).payload.versions[0].passages[0].vectors.default, enc);
    const sync: SyncRequest = {
      items: [{ uri: "/x", kind: "k", scope: "", passages: [{ seq: 0, byte_start: 0, byte_len: 1, vectors: { default: vec } }] }],
    };
    await db.sync(sync);
    assert.deepEqual(JSON.parse(srv.last().body).items[0].passages[0].vectors, { default: enc });
    const before = srv.requests.length;
    assert.throws(() => db.mutate({ passages: [{ version: { ref: "v1" }, seq: 0, byte_start: 0, byte_len: 1, vectors: { default: [NaN] } }] }), TypeError);
    assert.equal(srv.requests.length, before);
  });
});
