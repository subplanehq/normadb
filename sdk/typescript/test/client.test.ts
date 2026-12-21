import { after, before, beforeEach, describe, test } from "./harness.ts";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

import {
  decode_replay_token,
  EvidencePack,
  idempotency_batch_id,
  is_history_version,
  NormaClient,
  NormaError,
  NormaNetworkError,
  NormaTimeoutError,
  sync_batch_id,
  type LookupHistoryVersion,
} from "../src/index.ts";
import { CTX_JSON as ctxJson, MockServer, PACK_JSON } from "./mock-server.ts";

const BIG = 9007199254740993n;
const srv = new MockServer();
let client: NormaClient;

before(async () => {
  await srv.start();
  client = new NormaClient({ base_url: srv.baseUrl + "/", token: "secret-token", max_retries: 0 });
});
after(() => srv.stop());
beforeEach(() => srv.reset());

const sent = (): Record<string, unknown> => JSON.parse(srv.last().body) as Record<string, unknown>;

describe("NormaClient", () => {
  test("health / ready never throw on status; metrics is text", async () => {
    srv.on("GET /v1/healthz", { body: `{"status": "ok"}` });
    srv.on("GET /v1/readyz", { status: 503, body: `{"error": {"code": "unavailable", "message": "cache warming"}}` });
    srv.on("GET /v1/metrics", { body: "normad_up 1\n", headers: { "content-type": "text/plain" } });
    assert.deepEqual(await client.health(), { ok: true, status: 200, body: { status: "ok" } });
    const r = await client.ready();
    assert.equal(r.ok, false);
    assert.equal(r.status, 503);
    assert.equal(await client.metrics(), "normad_up 1\n");
  });

  test("create_database posts JSON to /v1/databases", async () => {
    srv.on("POST /v1/databases", { status: 201, body: `{"name": "ny-law", "tx": 1}` });
    const res = await client.create_database({ name: "ny-law", pack_toml: "[pack]\nid = 'legal'", start_committer: true });
    assert.deepEqual(res, { name: "ny-law", tx: 1n });
    assert.equal(srv.last().headers["content-type"], "application/json");
    assert.deepEqual(sent(), { name: "ny-law", pack_toml: "[pack]\nid = 'legal'", start_committer: true });
    await assert.rejects(() => client.create_database({ name: "x", pack_toml: "" }), (e: unknown) => e instanceof NormaError && e.param === "pack_toml");
  });

  test("token function and custom headers; database names are encoded", async () => {
    let n = 0;
    const c = new NormaClient({ base_url: srv.baseUrl, token: async () => `t${++n}`, headers: { "x-app": "tests" } });
    srv.on("GET /v1/db/a%2Fb/head", { body: `{"tx": 1, "settings": {"hidden_context": "silent"}}` });
    assert.deepEqual(await c.database("a/b").admin.settings(), { hidden_context: "silent" });
    await c.database("a/b").admin.settings();
    assert.equal(srv.requests[0]!.headers.authorization, "Bearer t1");
    assert.equal(srv.requests[1]!.headers.authorization, "Bearer t2");
    assert.equal(srv.requests[1]!.headers["x-app"], "tests");
    assert.equal(srv.requests[1]!.path, "/v1/db/a%2Fb/head");
  });

  test("requires a base URL and a valid max_retries", () => {
    assert.throws(() => new NormaClient({ base_url: "" }), TypeError);
    assert.throws(() => new NormaClient({ base_url: "http://x", max_retries: -1 }), TypeError);
  });

  test("database lifecycle: list pages lazily, delete, mount, unmount", async () => {
    srv.on("GET /v1/databases", (r) =>
      r.query.get("cursor") === "a"
        ? { body: `{"databases": [{"name": "b", "open": false, "committer_active": false, "configured": false, "known": true}], "next_cursor": null}` }
        : { body: `{"databases": [{"name": "a", "open": true, "committer_active": true, "configured": true, "known": true}], "next_cursor": "a"}` },
    );
    const pager = client.list_databases({ prefix: "a", limit: 1, scan_root: true });
    assert.equal(srv.requests.length, 0, "lazy");
    assert.deepEqual((await pager.collect_all()).map((d) => d.name), ["a", "b"]);
    assert.equal(srv.requests[0]!.query.toString(), "prefix=a&limit=1&scan_root=true");
    assert.equal(srv.requests[1]!.query.get("cursor"), "a");

    srv.on("DELETE /v1/databases/ny-law", {
      body: `{"database": "ny-law", "deleted": true, "data_deleted": true, "lease_released": true, "objects_deleted": 4, "resumed": false}`,
    });
    const gone = await client.delete_database("ny-law", { delete_data: true });
    assert.deepEqual(sent(), { confirm_database: "ny-law", delete_data: true });
    assert.equal(gone.objects_deleted, 4);

    srv.on("POST /v1/databases/ny-law/mount", {
      body: `{"database": "ny-law", "mounted": true, "already_mounted": false, "db_id": "d", "tx": 9007199254740993, "manifest_sha256": "aa"}`,
    });
    const m = await client.mount_database("ny-law", { storage: "file:///srv/ny-law", cache_ring_blocks: 64 });
    assert.deepEqual(sent(), { storage: "file:///srv/ny-law", cache_ring_blocks: 64 });
    assert.equal(m.tx, BIG);
    await assert.rejects(() => client.mount_database("ny-law", { storage: "" }), NormaError);

    srv.on("POST /v1/databases/ny-law/unmount", { body: `{"database": "ny-law", "unmounted": true, "lease_released": true}` });
    assert.equal((await client.unmount_database("ny-law")).unmounted, true);
    assert.equal(srv.last().body, "{}");
    await assert.rejects(() => client.unmount_database("nope"), (e: unknown) => e instanceof NormaError && e.code === "not_found");
  });
});

describe("reads", () => {
  test("query: flat options, lossless body, bigint pack", async () => {
    srv.on("POST /v1/db/ny-law/query", { body: PACK_JSON });
    const db = client.database("ny-law");
    const pack = await db.query("termination without notice", {
      vector: new Float32Array([0.5, -0.25]),
      scope: "us/ny",
      top_k: 10,
      max_tokens: 6000,
      tx: BIG,
    });
    const r = srv.last();
    assert.equal(r.path, "/v1/db/ny-law/query");
    assert.equal(r.headers.authorization, "Bearer secret-token");
    assert.match(r.body, /"tx":9007199254740993[,}]/);
    assert.deepEqual(JSON.parse(r.body), {
      query: { text: "termination without notice", vectors: { default: [0.5, -0.25] } },
      tx: 9007199254740993,
      filter: { scope: ["us/ny"] },
      retrieval: { top_k: 10 },
      budget: { max_tokens: 6000 },
    });
    assert.ok(pack instanceof EvidencePack);
    assert.equal(pack.context.tx, BIG);
    const item = pack.items[0]!;
    assert.equal(item.version.version_id, 9007199254740995n);
    assert.equal(item.version.source.retrieved_at, 1733961600000001n);
    assert.equal(item.scores.final, -9223372036854775808n);
    assert.equal(item.scores.channels["lexical"]!.score, 51234567890123456789n);
    assert.equal(item.treatment[0]!.edge_id, 18446744073709551615n);
    assert.deepEqual(item.closure[0]!.via, [BIG, 650990n]);
    assert.equal(pack.omitted.undated_versions, 3);
    assert.deepEqual(Object.keys(JSON.parse(JSON.stringify(pack, (_k, v) => (typeof v === "bigint" ? 0 : v)))).sort(), [
      "attached", "budget", "context", "items", "normadb", "omitted", "replay", "request_sha256", "result_sha256",
    ]);
  });

  test("query: nested knobs, vector-only, conflicts and empty queries are local errors", async () => {
    srv.on("POST /v1/db/ny-law/query", { body: PACK_JSON });
    const db = client.database("ny-law");
    await db.query({ vectors: { default: [1], other: [2] }, filter: { kinds: ["k"] }, retrieval: { candidates: 50 }, closure: null, budget: { max_bytes: 9 } });
    assert.deepEqual(sent(), { query: { vectors: { default: [1], other: [2] } }, filter: { kinds: ["k"] }, retrieval: { candidates: 50 }, closure: null, budget: { max_bytes: 9 } });
    await db.query("x", { scope: ["a", "b"], filter: { kinds: ["k"] }, top_k: 3, retrieval: { candidates: 50 } });
    assert.deepEqual(sent(), { query: { text: "x" }, filter: { kinds: ["k"], scope: ["a", "b"] }, retrieval: { candidates: 50, top_k: 3 } });
    const before = srv.requests.length;
    await assert.rejects(() => db.query({}), (e: unknown) => e instanceof NormaError && e.code === "invalid_request" && e.status === null);
    await assert.rejects(() => db.query("x", { top_k: 1, retrieval: { top_k: 2 } }), (e: unknown) => e instanceof NormaError && e.param === "top_k");
    await assert.rejects(() => db.query({ vector: [1], vectors: { default: [2] } }), /vector is given twice/);
    await assert.rejects(() => db.query("x", { phrase: "x y" }), (e: unknown) => e instanceof NormaError && e.param === "query.phrase");
    await assert.rejects(() => db.query({ phrase: "" }), (e: unknown) => e instanceof NormaError && e.param === "query.text");
    assert.equal(srv.requests.length, before);
    await db.query({ phrase: "minimum wage", lang: "en", top_k: 3 });
    assert.deepEqual(sent(), { query: { phrase: "minimum wage", lang: "en" }, retrieval: { top_k: 3 } });
  });

  test("local read refusals name the wire member and send nothing", async () => {
    const db = client.database("ny-law");
    const many = Array.from({ length: 101 }, (_, i) => `/n${i}`);
    const cases: [string, () => Promise<unknown>][] = [
      ["uris", () => db.lookup([])],
      ["limit", () => db.traverse("/a", { direction: "out", limit: 0 })],
      ["limit", () => db.traverse("/a", { direction: "out", limit: 1001 })],
      ["query.text", () => db.query("")],
      ["query.text", () => db.query({ vectors: {} })],
      ["retrieval.top_k", () => db.query("x", { top_k: 0 })],
      ["retrieval.top_k", () => db.query("x", { retrieval: { top_k: 101 } })],
      ["as_of", () => db.at({ as_of: "2024-5-1" }).get("/a")],
      ["assertion_cutoff", () => db.query("x", { assertion_cutoff: "x" })],
      ["page.limit", async () => db.scan({ page: { limit: 0 } }).collect_all()],
      ["page.limit", async () => db.scan({ page: { limit: 1001 } }).collect_all()],
      ["mode", async () => db.scan({ include_superseded: true }).collect_all()],
      ["window", async () => db.scan({ mode: "timeline", window: { from: "2024-01-01", to: "2023-01-01" } }).collect_all()],
      ["window.from", async () => db.scan({ mode: "timeline", window: { from: "2024-1-01" } }).collect_all()],
      ["valid_from", async () => db.scan({ valid_from: { gte: "2020-01-01", gt: "2020-01-01" } }).collect_all()],
      ["text.max_bytes_per_row", async () => db.scan({ text: { max_bytes_per_row: 0 } }).collect_all()],
      ["budget.max_bytes", async () => db.scan({ budget: { max_bytes: 0 } }).collect_all()],
      ["target", async () => db.scan({ target: "edges", text: { max_bytes_per_row: 64 } }).collect_all()],
      ["target", async () => db.scan({ target: "mentions", mode: "timeline" }).collect_all()],
      ["target", async () => db.scan({ target: "edges", include_facets: true }).collect_all()],
      ["target", async () => db.scan({ target: "mentions", include_reviews: true }).collect_all()],
      ["filter", async () => db.scan({ filter: { src_uri: "/a" } }).collect_all()],
      ["filter.src_uris", async () => db.scan({ target: "edges", filter: { src_uri: "/a", src_uris: ["/b"] } }).collect_all()],
      ["filter.dst_uris", async () => db.scan({ target: "edges", filter: { dst_uris: many } }).collect_all()],
      ["filter.src_uri_prefix", async () => db.scan({ target: "edges", filter: { src_uri: "/a", src_uri_prefix: "/b" } }).collect_all()],
      ["filter.dst_uri_prefix", async () => db.scan({ target: "edges", filter: { dst_uris: ["/a"], dst_uri_prefix: "/b" } }).collect_all()],
      ["filter.src_uri_prefix", async () => db.scan({ target: "edges", filter: { src_uri_prefix: "" } }).collect_all()],
      ["filter", async () => db.scan({ filter: { dst_uri_prefix: "/a" } }).collect_all()],
      ["include_attrs", async () => db.scan({ target: "edges", include_attrs: many }).collect_all()],
      ["include_attrs", () => db.query("x", { include_attrs: many })],
      ["include_attrs", () => db.get("/a", { include_attrs: many })],
      ["include_attrs", () => db.traverse("/a", { direction: "in", include_attrs: many })],
    ];
    for (const [param, call] of cases) {
      await assert.rejects(call, (e: unknown) => e instanceof NormaError && e.status === null && e.code === "invalid_request" && e.param === param, param);
    }
    assert.equal(srv.requests.length, 0);
  });

  test("explain is attached to the pack, outside its wire members", async () => {
    const db = client.database("ny-law");
    const explain = `{"segments_total": 4, "eligible_versions": 10, "eligible_passages": 30, "candidates_per_channel": {"lexical": 5}, "lists_probed": 8, "graph_entries_read": 2, "hint_pruned_nodes": 0}`;
    srv.on("POST /v1/db/ny-law/query", { body: PACK_JSON.replace(/}\s*$/, `, "explain": ${explain}}`) });
    let pack = await db.query("x", { explain: true });
    assert.equal(pack.explain?.segments_total, 4);
    assert.equal(Object.keys(pack).includes("explain"), false);
    srv.on("POST /v1/db/ny-law/query", { body: `{"pack": ${PACK_JSON}, "explain": ${explain}}` });
    pack = await db.query("x", { explain: true });
    assert.equal(pack.explain?.lists_probed, 8);
    assert.equal(pack.context.tx, BIG);
    srv.on("POST /v1/db/ny-law/query", { body: PACK_JSON });
    assert.equal((await db.query("x")).explain, null);
  });

  test("audit_record takes no arguments, pins tx/as_of and replays", async () => {
    srv.on("POST /v1/db/ny-law/query", { body: PACK_JSON });
    srv.on("POST /v1/db/ny-law/replay", { body: `{"pack": ${PACK_JSON}, "match": true}` });
    const db = client.database("ny-law");
    const pack = await db.query("x", { assertion_cutoff: "2024-05-01" });
    const rec = pack.audit_record();
    assert.deepEqual(rec, {
      request: { query: { text: "x" }, assertion_cutoff: "2024-05-01", tx: BIG, as_of: "2024-03-01" },
      token: pack.replay.token,
      expect_result_sha256: "ff",
    });
    const rep = await db.replay(rec);
    assert.equal(rep.match, true);
    assert.ok(rep.pack instanceof EvidencePack);
    assert.equal(Object.keys(rep.pack).includes("match"), false);
    assert.deepEqual(Object.keys(sent()).sort(), ["expect_result_sha256", "request", "token"]);
    assert.match(srv.last().body, /"tx":9007199254740993/);
    assert.deepEqual(rep.pack.audit_record().request, rec.request);
    const tok = decode_replay_token(pack.replay.token);
    assert.equal(tok.tx, BIG);
    assert.equal(tok.db_id, "6f1c");

    srv.on("POST /v1/db/ny-law/replay", { body: `{"pack": ${PACK_JSON}, "match": null}` });
    const plain = await db.replay({ request: { query: { text: "x" } }, token: "t", labels: ["public"] });
    assert.equal(plain.match, null);
    assert.deepEqual(sent()["labels"], ["public"]);
  });

  test("get returns one item or null; lookup always returns the result", async () => {
    const node = `{"uri": "/us/ny/lab/s201", "node_id": 8812, "kind": "k", "scope": "us/ny", "authority": 80, "redirected_from": []}`;
    const version = `{"version_id": 9007199254740993, "variant": "en", "title": null, "valid_from": null, "valid_to": null, "asserted_at": null, "effective_from": null, "effective_to": null, "lifecycle": "verified", "tier": null, "flags": [], "text_sha256": "x", "source": {"uri": "u", "producer": "p"}, "text": "hello", "state_hash": "h"}`;
    srv.on("POST /v1/db/ny-law/lookup", (r) =>
      (JSON.parse(r.body).uris as string[]).includes("/nope") && JSON.parse(r.body).uris.length === 1
        ? { body: `{"context": ${ctxJson}, "results": [null]}` }
        : { body: `{"context": ${ctxJson}, "results": [{"node": ${node}, "versions": [${version}]}, null]}` },
    );
    const db = client.database("ny-law");
    const item = await db.get("/us/ny/lab/s201", { include_text: true, variants: ["en"] });
    assert.deepEqual(sent(), { uris: ["/us/ny/lab/s201"], include_text: true, variants: ["en"] });
    assert.equal(item?.node.node_id, 8812);
    assert.equal(item?.versions[0]!.text, "hello");
    assert.equal(item?.versions[0]!.state_hash, "h");
    assert.equal(await db.get("/nope"), null);
    const res = await db.lookup(["/us/ny/lab/s201", "/nope"], { as_of: "2024-03-01", history: false });
    assert.deepEqual(sent(), { uris: ["/us/ny/lab/s201", "/nope"], history: false, as_of: "2024-03-01" });
    assert.equal(res.results[0]!.versions[0]!.version_id, BIG);
    assert.equal(is_history_version(res.results[0]!.versions[0]!), false);
    assert.equal(res.results[1], null);
    assert.equal(res.context.tx, BIG);
  });

  test("lookup with history returns typed history versions", async () => {
    const hv = (id: string, extra: string) =>
      `{"version_id": ${id}, "variant": "en", "title": null, "valid_from": "2020-01-01", "valid_to": null, ${extra}, "lifecycle": "verified", "tier": "machine", "flags": [], "text_sha256": "x", "source": {"uri": "u", "producer": "p"}}`;
    srv.on("POST /v1/db/ny-law/lookup", {
      body: `{"context": ${ctxJson}, "results": [{"node": {"uri": "/a", "node_id": 1, "kind": "k", "scope": "s", "authority": 1, "redirected_from": []}, "versions": [` +
        `${hv("9007199254740993", `"void": false, "asserted_at": "2019-12-01", "effective": [{"from": "2020-01-01", "to": "2024-01-01"}]`)}, ` +
        `${hv("9007199254740995", `"void": true, "asserted_at": "2024-12-01", "effective": [{"from": "2024-01-01", "to": null}]`)}]}]}`,
    });
    const item = await client.database("ny-law").at({ assertion_cutoff: "2025-01-01" }).get("/a", { history: true });
    assert.deepEqual(sent(), { uris: ["/a"], history: true, assertion_cutoff: "2025-01-01" });
    const vs: LookupHistoryVersion[] = item!.versions;
    assert.ok(vs.every(is_history_version));
    assert.deepEqual(vs.map((v) => [v.version_id, v.void]), [[BIG, false], [9007199254740995n, true]]);
  });

  test("text and traverse", async () => {
    srv.on("POST /v1/db/ny-law/text", { body: `{"context": ${ctxJson}, "spans": [{"span": {"version_id": 9007199254740993, "byte_start": 0, "byte_len": 4}, "text": "abcd"}]}` });
    const db = client.database("ny-law");
    const t = await db.text(BIG, { byte_start: 0, byte_len: 4 }, { as_of: "2024-03-01" });
    assert.equal(srv.last().body, `{"spans":[{"version_id":9007199254740993,"byte_start":0,"byte_len":4}],"as_of":"2024-03-01"}`);
    assert.equal(t.spans[0]!.text, "abcd");

    const entry = `{"edge_id": 18446744073709551615, "kind": "interprets", "severity": 0, "far": {"uri": "/x", "node_id": 1, "kind": "k", "scope": "s", "authority": 1, "redirected_from": []}, "state": {"valid_from": null, "valid_to": null, "asserted_at": "2024-09-01", "end_asserted_at": null, "lifecycle": "verified", "tier": null, "flags": []}, "evidence": {"version_id": 9007199254740993, "byte_start": 1, "byte_len": 2}, "created_tx": 9007199254740993, "attrs": {"note": "ratio"}, "source": {"uri": "https://example.org/e", "producer": "p"}}`;
    srv.on("POST /v1/db/ny-law/traverse", { body: `{"context": ${ctxJson}, "node": null, "entries": [${entry}], "next_cursor": "c2"}` });
    const page = await db.traverse("/us/ny/lab/s201", { direction: "in", kinds: ["interprets"], limit: 100, cursor: "c1", include_attrs: true });
    assert.deepEqual(sent(), { node: "/us/ny/lab/s201", direction: "in", limit: 100, cursor: "c1", include_attrs: true, edge_kinds: ["interprets"] });
    assert.equal(page.entries[0]!.edge_id, 18446744073709551615n);
    assert.equal(page.entries[0]!.evidence!.version_id, BIG);
    assert.equal(page.entries[0]!.attrs!["note"], "ratio");
    assert.equal(page.entries[0]!.created_tx, BIG);
    assert.equal(page.entries[0]!.source!.uri, "https://example.org/e");
    assert.equal(page.next_cursor, "c2");
    await db.traverse("/us/ny/lab/s201", { direction: "in", include_source: true });
    assert.equal(sent()["include_source"], true);
    await db.traverse("/us/ny/lab/s201", { direction: "in", include_attrs: ["note"] });
    assert.deepEqual(sent()["include_attrs"], ["note"]);
    await db.traverse("/us/ny/lab/s201", { direction: "in" });
    assert.equal("include_source" in sent(), false);
  });

  test("scan auto-pages lazily over versions, edges and mentions", async () => {
    const nodeJson = `{"uri": "/x", "node_id": 1, "kind": "k", "scope": "s", "authority": 1, "redirected_from": []}`;
    const row = (id: string) =>
      `{"node": ${nodeJson}, "version": {"version_id": ${id}, "node_id": 1, "variant": "en", "title": null, "valid_from": "2020-01-01", "valid_to": null, "asserted_at": "2019-12-01", "effective": [], "superseded": false, "lifecycle": "verified", "tier": null, "flags": [], "text_sha256": "dd", "source": {"uri": "u"}}, "text": {"text": "ab", "truncated": true}}`;
    const state = `{"valid_from": null, "valid_to": null, "asserted_at": "2024-01-01", "end_asserted_at": null, "lifecycle": "proposed", "tier": null, "flags": []}`;
    const edge = `{"edge": {"edge_id": 9007199254740993, "kind": "amends", "src_node": 1, "dst_node": null, "dst_mention": 9007199254740993, "severity": 2, "evidence": null, "target_span": null, "attrs": {}, "source": {"uri": "s"}, "created_tx": 9007199254740993, "state": ${state}}, "src": ${nodeJson}, "dst": null}`;
    const mention = `{"mention": {"mention_id": 9007199254740993, "span": {"version_id": 7, "byte_start": 2, "byte_len": 4}, "surface": "wage", "expected_kind": null, "source": {"uri": "s"}, "created_tx": 9007199254740993, "state": {"node_id": 1, "lifecycle": "proposed", "confidence": 9000}}, "node": ${nodeJson}}`;
    srv.on("POST /v1/db/ny-law/scan", (r) => {
      const body = JSON.parse(r.body);
      const last = body.page?.cursor === "c2";
      const items = body.target === "edges" ? `"edges": [${edge}]` : body.target === "mentions" ? `"mentions": [${mention}]` : `"rows": [${last ? row("3") : `${row("9007199254740993")}, ${row("2")}`}]`;
      return {
        body: `{"normadb": "0.1", "context": ${ctxJson}, "request_sha256": "ee", "replay": {"level": "exact", "token": "t"}, "mode": "timeline", "order": "valid_from_asc", "rows": [], ${items}, "total_count": 3, "next_cursor": ${last ? "null" : `"c2"`}, "budget": {"max_bytes": 10, "used_bytes": 9}, "result_sha256": "ff"}`,
      };
    });
    const view = client.database("ny-law").at({ assertion_cutoff: "2024-05-01" });
    const pager = view.scan({ mode: "timeline", window: { from: "2024-06-01" }, page: { limit: 2 }, text: { max_bytes_per_row: 2 } });
    assert.equal(srv.requests.length, 0, "no request before iteration");
    const ids = [];
    for await (const r of pager) ids.push(r.version.version_id);
    assert.deepEqual(ids, [BIG, 2n, 3n]);
    assert.deepEqual(JSON.parse(srv.requests[0]!.body), { mode: "timeline", window: { from: "2024-06-01" }, page: { limit: 2, cursor: null }, text: { max_bytes_per_row: 2 }, assertion_cutoff: "2024-05-01" });
    assert.deepEqual(JSON.parse(srv.requests[1]!.body).page, { limit: 2, cursor: "c2" });
    assert.equal((await pager.collect_all()).length, 3, "iterating again starts over");

    const edges = await view.scan({ target: "edges", lifecycle: ["proposed"], filter: { src_uri: "/a" } }).collect_all();
    assert.deepEqual(edges.map((e) => [e.edge.edge_id, e.edge.dst_mention, e.edge.created_tx]), [[BIG, BIG, BIG], [BIG, BIG, BIG]]);
    assert.deepEqual(JSON.parse(srv.last().body).lifecycle, ["proposed"]);
    await view.scan({ target: "edges", filter: { src_uris: ["/a", "/b"], dst_uris: ["/c"] } }).collect_all();
    assert.deepEqual(JSON.parse(srv.last().body).filter, { src_uris: ["/a", "/b"], dst_uris: ["/c"] });
    await view.scan({ target: "edges", filter: { src_uri_prefix: "/us/", dst_uri_prefix: "/eu/" } }).collect_all();
    assert.deepEqual(JSON.parse(srv.last().body).filter, { src_uri_prefix: "/us/", dst_uri_prefix: "/eu/" });
    const mentions = await view.scan({ target: "mentions" }).collect_all();
    assert.deepEqual(mentions.map((m) => [m.mention.mention_id, m.mention.state.confidence, m.node!.uri]), [[BIG, 9000, "/x"], [BIG, 9000, "/x"]]);
  });

  test("version projections pass through query, get and scan", async () => {
    const details = `"attrs": {"population": "100"}, "facets": {"regulator": "fda"}, "created_by": "alice", "created_tx": 9007199254740993, "reviews": [{"review_id": 9007199254740993, "principal": "bob", "principal_class": "human", "verdict": "approve", "tier": "reviewed", "note": "checked", "tx": 9007199254740993}]`;
    srv.on("POST /v1/db/ny-law/query", {
      body: PACK_JSON.replace(`"retrieved_at": 1733961600000001}}`, `"retrieved_at": 1733961600000001}, ${details}}`),
    });
    const db = client.database("ny-law");
    const flags = { include_attrs: true, include_facets: true, include_reviews: true, include_created_by: true, include_created_tx: true };
    const qv = (await db.query("wages", flags)).items[0]!.version;
    for (const key of Object.keys(flags)) assert.equal(sent()[key], true);
    assert.deepEqual([qv.attrs, qv.facets, qv.created_by, qv.created_tx, qv.reviews![0]!.review_id], [{ population: "100" }, { regulator: "fda" }, "alice", BIG, BIG]);
    await db.query("wages");
    for (const key of Object.keys(flags)) assert.equal(key in sent(), false);
    await db.query("wages", { include_attrs: ["population", "regulator"] });
    assert.deepEqual(sent()["include_attrs"], ["population", "regulator"]);
  });

  test("changes auto-pages until caught up and stops at to_tx", async () => {
    const row = (tx: number) => `{"tx": ${tx}, "seq": 0, "op": "add", "entity": "version", "id": 9007199254740995, "uri": null, "batch_id": "b", "cause": "request"}`;
    srv.on("GET /v1/db/ny-law/changes", (r) => {
      const from = Number(r.query.get("from_tx"));
      return from < 4 ? { body: `{"changes": [${row(from + 1)}, ${row(from + 2)}], "next_from_tx": ${from + 2}}` } : { body: `{"changes": [], "next_from_tx": null}` };
    });
    const db = client.database("ny-law");
    const all = await db.changes({ from_tx: 0, limit: 2 }).collect_all();
    assert.deepEqual(all.map((c) => c.tx), [1n, 2n, 3n, 4n]);
    assert.equal(all[0]!.id, 9007199254740995n);
    assert.deepEqual(srv.requests.map((r) => r.query.toString()), ["from_tx=0&limit=2", "from_tx=2&limit=2", "from_tx=4&limit=2"]);
    assert.deepEqual((await db.changes({ from_tx: 0, to_tx: 3 }).collect_all()).map((c) => c.tx), [1n, 2n, 3n]);
    assert.deepEqual((await db.at({ tx: 2 }).changes({ from_tx: 0 }).collect_all()).map((c) => c.tx), [1n, 2n], "a pinned view stops at its tx");
  });
});

describe("read metadata", () => {
  const state = `{"valid_from": null, "valid_to": null, "asserted_at": "2024-01-01", "end_asserted_at": null, "lifecycle": "proposed", "tier": null, "flags": []}`;
  const meta = `"reviews": [{"review_id": 4, "principal": "bob", "principal_class": "human", "verdict": "approve", "tier": "reviewed", "note": null, "tx": 9007199254740993, "committed_at": 1733961600000001}], "created_by": "writer", "committed_at": 1733961600000002, "batch_id": "2KYF181AXAPYMPZBB2T15NQJBK"`;

  test("edge scans and traverse carry reviews, author, commit time and batch", async () => {
    const edge = `{"edge": {"edge_id": 9007199254740993, "kind": "amends", "src_node": 1, "dst_node": 2, "dst_mention": null, "severity": 2, "evidence": null, "target_span": null, "attrs": {}, "source": {"uri": "s"}, "created_tx": 9007199254740993, "state": ${state}, ${meta}}, "src": null, "dst": null}`;
    srv.on("POST /v1/db/ny-law/scan", {
      body: `{"normadb": "0.1", "context": ${ctxJson}, "request_sha256": "ee", "replay": {"level": "exact", "token": "t"}, "mode": "current", "order": "valid_from_asc", "rows": [], "edges": [${edge}], "total_count": 1, "next_cursor": null, "budget": {"max_bytes": 10, "used_bytes": 9}, "result_sha256": "ff"}`,
    });
    const db = client.database("ny-law");
    const flags = { include_reviews: true, include_created_by: true, include_committed_at: true, include_batch_id: true };
    const [e] = await db.scan({ target: "edges", ...flags }).collect_all();
    for (const key of Object.keys(flags)) assert.equal(sent()[key], true);
    assert.deepEqual([e!.edge.created_by, e!.edge.committed_at, e!.edge.batch_id], ["writer", 1733961600000002n, "2KYF181AXAPYMPZBB2T15NQJBK"]);
    assert.deepEqual([e!.edge.reviews![0]!.principal, e!.edge.reviews![0]!.committed_at], ["bob", 1733961600000001n]);

    const entry = `{"edge_id": 7, "kind": "interprets", "severity": 0, "far": null, "state": ${state}, "evidence": null, "created_tx": 9, ${meta}}`;
    srv.on("POST /v1/db/ny-law/traverse", { body: `{"context": ${ctxJson}, "node": null, "entries": [${entry}], "next_cursor": null}` });
    const page = await db.traverse("/a", { direction: "out", ...flags });
    for (const key of Object.keys(flags)) assert.equal(sent()[key], true);
    const t = page.entries[0]!;
    assert.deepEqual([t.created_by, t.committed_at, t.batch_id, t.reviews![0]!.verdict], ["writer", 1733961600000002n, "2KYF181AXAPYMPZBB2T15NQJBK", "approve"]);
    await db.traverse("/a", { direction: "out" });
    for (const key of Object.keys(flags)) assert.equal(key in sent(), false);
  });

  test("changes ask for created_by only when told to", async () => {
    srv.on("GET /v1/db/ny-law/changes", {
      body: `{"changes": [{"tx": 1, "seq": 0, "op": "add", "entity": "version", "id": 3, "uri": null, "batch_id": "b", "cause": "request", "created_by": "alice"}], "next_from_tx": null}`,
    });
    const db = client.database("ny-law");
    const rows = await db.changes({ from_tx: 0, include_created_by: true }).collect_all();
    assert.equal(srv.last().query.get("include_created_by"), "true");
    assert.equal(rows[0]!.created_by, "alice");
    await db.changes({ from_tx: 0 }).collect_all();
    assert.equal(srv.last().query.has("include_created_by"), false);
  });

  test("batch ids match the server derivations", () => {
    const path = join(dirname(fileURLToPath(import.meta.url)), "..", "..", "..", "conformance", "http-contract", "batch-ids.json");
    const fx = JSON.parse(readFileSync(path, "utf8")) as {
      idempotency: { principal: string; key: string; batch_id: string }[];
      sync: { key: string; batch_id: string }[];
    };
    assert.ok(fx.idempotency.length > 0 && fx.sync.length > 0);
    for (const v of fx.idempotency) assert.equal(idempotency_batch_id(v.principal, v.key), v.batch_id, `${v.principal}/${v.key}`);
    for (const v of fx.sync) assert.equal(sync_batch_id(v.key), v.batch_id, v.key);
  });
});

describe("with_raw_response", () => {
  test("reads and writes resolve to {tx, request_id, headers, data}", async () => {
    srv.on("POST /v1/db/ny-law/lookup", { body: `{"context": ${ctxJson}, "results": [null]}`, headers: { "x-normadb-tx": "9007199254740993", "x-custom": "1" } });
    srv.on("POST /v1/db/ny-law/query", { body: PACK_JSON });
    srv.on("POST /v1/db/ny-law/compact", { body: `{"tx": 52}` });
    const db = client.database("ny-law");
    const raw = await db.at({ as_of: "2024-03-01" }).with_raw_response.get("/nope");
    assert.equal(raw.tx, BIG);
    assert.match(raw.request_id ?? "", /^req-\d+$/);
    assert.equal(raw.headers.get("x-custom"), "1");
    assert.equal(raw.data, null);
    assert.deepEqual(sent(), { uris: ["/nope"], as_of: "2024-03-01" });
    const q = await db.with_raw_response.query("x");
    assert.ok(q.data instanceof EvidencePack);
    assert.equal(q.data.audit_record().request.tx, BIG);
    const c = await db.with_raw_response.admin.compact({ all: true });
    assert.equal(c.data["tx"], 52n);
    assert.equal(c.tx, 43n);
  });
});

describe("admin", () => {
  test("info, settings, pack, compact, verify, rollback, manifest, view, pins", async () => {
    srv.on("GET /v1/databases/ny-law", {
      body: `{"database": "ny-law", "db_id": "d", "tx": 9007199254740993, "manifest_sha256": "aa", "open": true, "committer_active": true, "configured": true, "wal_entries": 2, "segments": 1, "pack": {"id": "legal", "version": "1", "sha256": "bb"}, "settings": {}}`,
    });
    srv.on("PUT /v1/db/ny-law/pack", { body: `{"tx": 50}` });
    srv.on("PATCH /v1/db/ny-law/settings", { body: `{"tx": 51}` });
    srv.on("POST /v1/db/ny-law/compact", { status: 202, body: `{"tx": 52, "base_tx": 9007199254740993}` });
    srv.on("POST /v1/db/ny-law/verify", { body: `{"passed": false, "tx": 9007199254740993, "checks": [{"check": "chain", "passed": false, "checked": 3, "issues": [{"rule": "C1", "target": "manifest 2", "message": "bad"}], "warnings": [{"rule": "bucket_versioning", "target": null, "message": "versioned"}]}]}` });
    srv.on("POST /v1/db/ny-law/rollback", { body: `{"tx": 45, "manifest_sha256": "m"}` });
    srv.on("GET /v1/db/ny-law/manifests/9007199254740993", { body: `{"tx": 9007199254740993, "parent_sha256": "x"}` });
    srv.on("GET /v1/db/ny-law/views/42", { body: `{"db_id": "d", "tx": 42, "manifest_sha256": "m", "tables": {"versions": [{"path": "a.parquet", "format": "parquet", "rows": 1}]}}` });
    srv.on("GET /v1/db/ny-law/pins", { body: `{"pins": [{"pin_id": "p", "tx": 1021, "reason": "r", "expires_at": null}]}` });
    srv.on("DELETE /v1/db/ny-law/pins/p", { status: 204 });
    const { admin } = client.database("ny-law");
    const info = await admin.info();
    assert.equal(info.tx, BIG);
    assert.equal(info.pack.id, "legal");
    assert.equal((await admin.update_pack("[pack]\nid = \"legal\"\n"))["tx"], 50n);
    assert.equal(srv.last().headers["content-type"], "application/toml");
    await admin.update_settings({ hidden_context: "flag" });
    assert.equal(srv.last().method, "PATCH");
    assert.deepEqual(sent(), { hidden_context: "flag" });
    assert.equal((await admin.compact())["base_tx"], BIG);
    assert.equal(srv.last().body, "{}");
    await admin.compact({ all: false, segment_ids: [1, "00000000000000ff", 0x10n] });
    assert.deepEqual(sent(), { all: false, segment_ids: ["0000000000000001", "00000000000000ff", "0000000000000010"] });
    const rep = await admin.verify(["chain", "files"]);
    assert.deepEqual(sent(), { checks: ["chain", "files"] });
    assert.equal(rep.checks[0]!.issues[0]!.rule, "C1");
    assert.equal(rep.checks[0]!.warnings?.[0]?.rule, "bucket_versioning");
    assert.equal((await admin.rollback(["01JEXAMPLEBATCH"], { reason: "extractor bug", purge: false })).tx, 45n);
    assert.deepEqual(sent(), { batch_ids: ["01JEXAMPLEBATCH"], reason: "extractor bug", purge: false });
    assert.equal((await admin.manifest(BIG)).tx, BIG);
    assert.equal((await admin.view(42)).tables["versions"]![0]!.path, "a.parquet");
    assert.equal((await admin.pins())[0]!.tx, 1021n);
    assert.equal(await admin.delete_pin("p"), null);
    await assert.rejects(() => admin.view(-1), NormaError);
    await assert.rejects(() => admin.view(2 ** 60), NormaError);
  });
});

describe("errors", () => {
  test("enriched API errors carry status, code, rule, param, hint, details, request_id and tx", async () => {
    srv.on("POST /v1/db/ny-law/mutate", {
      status: 422,
      headers: { "x-normadb-tx": "9007199254740993", "x-normadb-request-id": "rid-1" },
      body: `{"error": {"code": "invariant_violation", "rule": "K13", "param": "state_changes[0].correction", "message": "changing valid_to needs a correction", "hint": "pass a non-empty correction", "details": [{"rule": "K13", "target": {"type": "version", "id": 9007199254740993}, "message": "m"}]}}`,
    });
    const err = await client.database("ny-law").mutate({ nodes: [{ uri: "/x", kind: "k" }] }).catch((e: unknown) => e);
    assert.ok(err instanceof NormaError);
    assert.equal(err.name, "NormaError");
    assert.deepEqual(
      [err.status, err.code, err.rule, err.param, err.message, err.hint, err.request_id, err.tx],
      [422, "invariant_violation", "K13", "state_changes[0].correction", "changing valid_to needs a correction", "pass a non-empty correction", "rid-1", BIG],
    );
    assert.equal(err.details[0]!.target!.id, BIG);
  });

  test("bodies without the new fields, non-JSON bodies and unknown routes", async () => {
    srv.on("POST /v1/db/ny-law/query", { status: 400, body: `{"error": {"code": "invalid_request", "message": "bad", "details": []}}` });
    const e1 = await client.database("ny-law").query("x").catch((e: unknown) => e);
    assert.ok(e1 instanceof NormaError);
    assert.deepEqual([e1.code, e1.rule, e1.param, e1.hint, e1.message], ["invalid_request", null, null, null, "bad"]);
    srv.on("GET /v1/db/ny-law/head", { status: 503, body: "<html>bad gateway</html>", headers: { "content-type": "text/html" } });
    const e2 = await client.database("ny-law").snapshot().catch((e: unknown) => e);
    assert.ok(e2 instanceof NormaError);
    assert.equal(e2.code, "unavailable");
    assert.equal(e2.body, "<html>bad gateway</html>");
    const e3 = await client.database("nope").admin.settings().catch((e: unknown) => e);
    assert.ok(e3 instanceof NormaError);
    assert.deepEqual([e3.status, e3.code], [404, "not_found"]);
  });

  test("timeouts and caller aborts", async () => {
    srv.on("GET /v1/db/ny-law/head", { body: `{"tx": 1}`, delayMs: 300 });
    const c = new NormaClient({ base_url: srv.baseUrl, timeout_ms: 50, max_retries: 0 });
    await assert.rejects(() => c.database("ny-law").snapshot(), (e: unknown) => e instanceof NormaTimeoutError && e.code === "timeout" && e.timeout_ms === 50);
    const ctrl = new AbortController();
    const p = client.database("ny-law").snapshot({ signal: ctrl.signal });
    ctrl.abort(new Error("stop"));
    await assert.rejects(p, /stop/);
    assert.equal((await c.database("ny-law").snapshot({ timeout_ms: 2000 })).context.tx, 1n);
  });

  test("deleting data waits out the server's fence", async () => {
    srv.on("DELETE /v1/databases/ny-law", { body: `{"database": "ny-law", "deleted": true}`, delayMs: 300 });
    const c = new NormaClient({ base_url: srv.baseUrl, timeout_ms: 50, max_retries: 0 });
    await assert.rejects(() => c.delete_database("ny-law"), NormaTimeoutError);
    assert.equal((await c.delete_database("ny-law", { delete_data: true })).deleted, true);
    await assert.rejects(() => c.delete_database("ny-law", { delete_data: true, timeout_ms: 50 }), NormaTimeoutError);
  });

  test("network failure", async () => {
    const c = new NormaClient({ base_url: "http://127.0.0.1:1", max_retries: 0 });
    await assert.rejects(() => c.database("x").snapshot(), (e: unknown) => e instanceof NormaNetworkError && e.code === "network_error" && e.status === null);
  });

  test("custom fetch is used as given", async () => {
    const calls: string[] = [];
    const c = new NormaClient({
      base_url: "https://normad.example.org",
      token: "t",
      fetch: async (url, init) => {
        calls.push(`${init.method} ${url} ${new Headers(init.headers).get("authorization")}`);
        return new Response(`{"tx": 18446744073709551615}`, { status: 200, headers: { "x-normadb-tx": "18446744073709551615" } });
      },
    });
    const snap = await c.database("ny-law").snapshot();
    assert.equal(snap.context.tx, 18446744073709551615n);
    assert.deepEqual(calls, ["GET https://normad.example.org/v1/db/ny-law/head Bearer t"]);
  });
});
