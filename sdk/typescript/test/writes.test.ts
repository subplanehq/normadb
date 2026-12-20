import { after, before, beforeEach, describe, test } from "./harness.ts";
import assert from "node:assert/strict";

import {
  ChangeSet,
  encode_vector,
  decode_vector,
  EvidencePack,
  MutationOutcome,
  NormaError,
  NormaClient,
  UNSET,
  type MutateRequest,
} from "../src/index.ts";
import { MockServer, PACK_JSON } from "./mock-server.ts";

const BIG = 9007199254740993n;
const H = "a1".repeat(32);
const srv = new MockServer();
let client: NormaClient;

before(async () => {
  await srv.start();
  client = new NormaClient({ base_url: srv.baseUrl, token: "w", max_retries: 0 });
});
after(() => srv.stop());
beforeEach(() => srv.reset());

const outcomeJson = (extra = ""): string =>
  `{"tx": 9007199254740993, "manifest_sha256": "aa", "batch_id": "b", "kind": "mutate", "idempotent_replay": false, ` +
  `"assigned": {"nodes": {"/x": 7}, "versions": {"v1": 9007199254740995}, "edges": {"e1": 18446744073709551615}, "mentions": {}}, ` +
  `"state_hashes": {"versions": {"9007199254740995": "${H}"}, "edges": {"18446744073709551615": "${"b2".repeat(32)}"}}, "triggered": 0${extra}}`;
const keyOf = (): string | undefined => {
  const v = srv.last().headers["idempotency-key"];
  return Array.isArray(v) ? v[0] : v;
};
const sent = (): Record<string, unknown> => JSON.parse(srv.last().body) as Record<string, unknown>;
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;
const source = { uri: "u", producer: "p" };

describe("mutate", () => {
  test("a change set is sent with refs, sources and inline passages; the outcome resolves refs", async () => {
    srv.on("POST /v1/db/ny-law/mutate", { body: outcomeJson() });
    const text = "Été §201.";
    const cs = new ChangeSet({ producer: "statute-extractor", producer_version: "2.0" });
    cs.node("/x", { kind: "statute_section", scope: "us/ny" });
    const v = cs.version("/x", { ref: "v1", variant: "en", text, valid_from: "2019-01-01", asserted_at: "2018-11-20", tier: "machine", source: "https://gazette.example/201", passages: [{}, { byte_start: 0, byte_len: 3, vectors: { default: [0.5] } }] });
    const e = cs.edge("interprets", "/y", "/x", { ref: "e1", tier: "machine", source: { uri: "s", producer: "other" }, evidence: { version: v, byte_start: 0, byte_len: 3 } });
    const out = await client.database("ny-law").mutate(cs, { expected_head_tx: BIG });
    assert.match(srv.last().body, /"expected_head_tx":9007199254740993/);
    assert.deepEqual(sent(), {
      producer: "statute-extractor",
      producer_version: "2.0",
      nodes: [{ uri: "/x", kind: "statute_section", scope: "us/ny" }],
      versions: [{
        ref: "v1", node: "/x", variant: "en", text,
        source: { producer: "statute-extractor", uri: "https://gazette.example/201", producer_version: "2.0" },
        state: { tier: "machine", valid_from: "2019-01-01", asserted_at: "2018-11-20" },
        passages: [{ seq: 0, byte_start: 0, byte_len: 12 }, { seq: 1, byte_start: 0, byte_len: 3, vectors: { default: encode_vector([0.5]) } }],
      }],
      edges: [{ ref: "e1", kind: "interprets", src: "/y", dst: "/x", evidence: { version: { ref: "v1" }, byte_start: 0, byte_len: 3 }, source: { uri: "s", producer: "other" }, state: { tier: "machine" } }],
      expected_head_tx: 9007199254740993,
    });
    assert.ok(out instanceof MutationOutcome);
    assert.equal(out.tx, BIG);
    assert.deepEqual(out.version(v), { id: 9007199254740995n, state_hash: H });
    assert.deepEqual(out.edge(e), { id: 18446744073709551615n, state_hash: "b2".repeat(32) });
    assert.equal(out.version("v1").id, 9007199254740995n);
    assert.throws(() => out.version({ ref: "nope" }), (err: unknown) => err instanceof NormaError && err.param === "ref");
    assert.equal(out.assigned.nodes["/x"], 7);
  });

  test("idempotency: a random UUID is generated, an explicit key wins, a body key is used, bad keys never leave", async () => {
    srv.on("POST /v1/db/ny-law/mutate", { body: outcomeJson() });
    const db = client.database("ny-law");
    const rows: MutateRequest = { nodes: [{ uri: "/x", kind: "k" }] };
    await db.mutate(rows);
    const auto1 = keyOf();
    assert.match(auto1 ?? "", UUID);
    await db.mutate(rows);
    assert.notEqual(keyOf(), auto1);
    await db.mutate(rows, { idempotency_key: "ed-7f3a" });
    assert.equal(keyOf(), "ed-7f3a");
    await db.mutate({ ...rows, idempotency_key: "k1" });
    assert.equal(keyOf(), "k1");
    const count = srv.requests.length;
    await assert.rejects(() => db.mutate({ ...rows, idempotency_key: "k1" }, { idempotency_key: "k2" }), NormaError);
    for (const bad of ["", "tab\there", "é", "k".repeat(129), " k1", "k1 ", " "]) {
      await assert.rejects(() => db.mutate(rows, { idempotency_key: bad }), (e: unknown) => e instanceof NormaError && e.param === "idempotency_key");
    }
    await assert.rejects(() => db.mutate({}), /carries no rows/);
    await assert.rejects(() => db.mutate(new ChangeSet({ producer: "p" })), /carries no rows/);
    assert.equal(srv.requests.length, count);
  });

  test("invalid change sets are rejected locally with the rule and param", async () => {
    const cs = new ChangeSet({ producer: "p" });
    cs.version("/x", { text: "Été", tier: "machine", source: "s", passages: [{ byte_start: 1, byte_len: 1 }] });
    const err = await client.database("ny-law").mutate(cs).catch((e: unknown) => e);
    assert.ok(err instanceof NormaError);
    assert.deepEqual([err.status, err.code, err.rule, err.param], [null, "invariant_violation", "K4", "versions[0].passages[0]"]);
    assert.match(err.message, /boundary/);
    assert.equal(srv.requests.length, 0);
  });

  test("write payloads send passage vectors as base64", async () => {
    srv.on("POST /v1/db/ny-law/mutate", { body: outcomeJson() });
    const vec = [0.5, -0.25, 0.1];
    const enc = encode_vector(vec);
    const req: MutateRequest = {
      versions: [{ ref: "v1", node: "/x", text: "t", source, state: { tier: "machine" }, passages: [{ vectors: { default: vec } }, {}] }],
      passages: [{ version: { ref: "v1" }, seq: 1, byte_start: 0, byte_len: 1, vectors: { default: new Float32Array(vec), other: enc } }],
      vectors: [{ version: 42, seq: 0, space: "late", vector: vec }],
    };
    await client.database("ny-law").mutate(req);
    const body = sent() as { versions: Array<{ passages: unknown }>; passages: Array<{ vectors: unknown }>; vectors: unknown };
    assert.deepEqual(body.versions[0]!.passages, [{ vectors: { default: enc } }, {}]);
    assert.deepEqual(body.passages[0]!.vectors, { default: enc, other: enc });
    assert.deepEqual(body.vectors, [{ version: 42, seq: 0, space: "late", vector: enc }]);
    assert.deepEqual(req.versions?.[0]?.passages?.[0]?.vectors?.["default"], vec, "the input is not modified");
    await assert.rejects(() => client.database("ny-law").mutate({ vectors: [{ version: 1, seq: 0, space: "s", vector: [NaN] }] }), TypeError);
  });

  test("vectors encode as little-endian f32 base64", () => {
    assert.equal(encode_vector([1]), "AACAPw==");
    assert.equal(encode_vector(new Float32Array([0.5, 0.25])), "AAAAPwAAgD4=");
    assert.equal(encode_vector("AACAPw=="), "AACAPw==");
    assert.deepEqual(Array.from(decode_vector("AACAPw")), [1]);
    const big = Array.from({ length: 70000 }, (_, i) => i / 70000);
    assert.deepEqual(Array.from(decode_vector(encode_vector(big))), big.map(Math.fround));
    for (const bad of [[NaN], [Infinity], [1e39]]) assert.throws(() => encode_vector(bad), TypeError);
    for (const bad of ["AAAA*AAA", "AQID", "AAAAA==="]) assert.throws(() => decode_vector(bad), TypeError);
  });

  test("vectors use the platform toBase64 and fromBase64 when present", () => {
    const proto = Uint8Array.prototype as unknown as Record<string, unknown>;
    const ctor = Uint8Array as unknown as Record<string, unknown>;
    const saved = [proto["toBase64"], ctor["fromBase64"]];
    const calls: string[] = [];
    proto["toBase64"] = function () {
      calls.push("to");
      return "AACAPw==";
    };
    ctor["fromBase64"] = (s: string) => {
      calls.push("from:" + s);
      return new Uint8Array([0, 0, 128, 63]);
    };
    try {
      assert.equal(encode_vector([1]), "AACAPw==");
      assert.deepEqual(Array.from(decode_vector("AACAPw==")), [1]);
    } finally {
      proto["toBase64"] = saved[0];
      ctor["fromBase64"] = saved[1];
      if (saved[0] === undefined) delete proto["toBase64"];
      if (saved[1] === undefined) delete ctor["fromBase64"];
    }
    assert.deepEqual(calls, ["to", "from:AACAPw=="]);
  });
});

describe("state writes", () => {
  test("update_version_state: omitted and UNSET keep, null clears; preconditions and keys", async () => {
    srv.on(`PATCH /v1/db/ny-law/versions/${BIG}/state`, { body: outcomeJson() });
    const db = client.database("ny-law");
    const out = await db.update_version_state(BIG, {
      valid_from: UNSET,
      valid_to: "2030-01-01",
      asserted_at: null,
      correction: "Amended by 2025 session law",
      expect_state_hash: H,
      expect_tx: BIG,
    });
    assert.deepEqual(sent(), { set: { valid_to: "2030-01-01", asserted_at: null }, correction: "Amended by 2025 session law", expect_tx: 9007199254740993, expect_state_hash: H });
    assert.equal(keyOf(), undefined, "no automatic key on state writes");
    assert.equal(out.version("v1").state_hash, H);
    await db.update_version_state(BIG, { lifecycle: "verified", flags_set: ["x"], idempotency_key: "p1" });
    assert.deepEqual(sent(), { set: { lifecycle: "verified", flags_set: ["x"] } });
    assert.equal(keyOf(), "p1");
    await assert.rejects(() => db.update_version_state(BIG, { valid_to: "2030-01-01", correction: "" }), (e: unknown) => e instanceof NormaError && e.param === "correction");
    await assert.rejects(() => db.update_version_state(BIG, { valid_to: "2030-01-01", correction: "  " }), (e: unknown) => e instanceof NormaError && e.rule === "K13");
  });

  test("update_edge_state, retractions, withdrawals; conflicts propagate", async () => {
    const db = client.database("ny-law");
    srv.on("PATCH /v1/db/ny-law/edges/5/state", { body: outcomeJson() });
    await db.update_edge_state(5, { valid_to: "2024-10-01", end_asserted_at: "2025-02-01", correction: "typo" });
    assert.deepEqual(sent(), { set: { valid_to: "2024-10-01", end_asserted_at: "2025-02-01" }, correction: "typo" });
    srv.on(`POST /v1/db/ny-law/versions/${BIG}/retract`, { body: outcomeJson() });
    await db.retract_version(BIG, { note: "repealed", expect_state_hash: H });
    assert.deepEqual(sent(), { note: "repealed", expect_state_hash: H });
    srv.on("POST /v1/db/ny-law/edges/6/retract", { body: outcomeJson() });
    await db.retract_edge(6, { idempotency_key: "r1" });
    assert.equal(srv.last().body, "{}");
    assert.equal(keyOf(), "r1");
    await assert.rejects(() => db.retract_edge(-1), (e: unknown) => e instanceof NormaError && e.param === "edge_id");
    srv.on(`PATCH /v1/db/ny-law/versions/${BIG}/state`, { body: outcomeJson() });
    await db.withdraw_version(BIG, { note: "superseded draft", expect_state_hash: H, idempotency_key: "w1" });
    assert.deepEqual(sent(), { set: { lifecycle: "rejected" }, state_note: "superseded draft", expect_state_hash: H });
    assert.equal(keyOf(), "w1");
    srv.on("PATCH /v1/db/ny-law/edges/6/state", { body: outcomeJson() });
    await db.withdraw_edge(6, { expect_tx: 3 });
    assert.deepEqual(sent(), { set: { lifecycle: "rejected" }, expect_tx: 3 });
    await assert.rejects(() => db.withdraw_edge(-1), (e: unknown) => e instanceof NormaError && e.param === "edge_id");
    srv.on("PATCH /v1/db/ny-law/versions/1/state", {
      status: 409,
      body: `{"error": {"code": "conflict", "message": "stale", "details": [{"rule": "expect_state_hash", "message": "stale"}]}}`,
    });
    await assert.rejects(
      () => db.update_version_state(1, { valid_to: "2030-01-01", expect_state_hash: H }),
      (e: unknown) => e instanceof NormaError && e.status === 409 && e.code === "conflict" && e.details[0]?.rule === "expect_state_hash",
    );
  });

  test("review, erase, resolve_mention and redirect_node", async () => {
    const db = client.database("ny-law");
    srv.on("POST /v1/db/ny-law/reviews", {
      body: `{"tx": 50, "manifest_sha256": "aa", "batch_id": "b", "review_ids": [9007199254740993], "targets": [{"target_type": "version", "target_id": 9007199254740995, "verified": true, "remaining_approvals": 0, "blocked_by_reject": false}], "triggered": 0, "idempotent_replay": true}`,
    });
    const rv = await db.review({ type: "version", id: 9007199254740995n }, { verdict: "approve", tier: "counsel", note: "checked", expect_state_hash: H, apply: true, expected_head_tx: 49, idempotency_key: "rv-1" });
    assert.equal(srv.last().body, `{"reviews":[{"target":{"type":"version","id":9007199254740995},"verdict":"approve","tier":"counsel","note":"checked","expect_state_hash":"${H}"}],"apply":true,"expected_head_tx":49}`);
    assert.equal(keyOf(), "rv-1");
    assert.deepEqual(rv.review_ids, [BIG]);
    assert.equal(rv.targets[0]!.target_id, 9007199254740995n);
    await db.review({ type: "edge", id: 1 }, { verdict: "reject" });
    assert.deepEqual(sent(), { reviews: [{ target: { type: "edge", id: 1 }, verdict: "reject" }] });
    assert.equal(keyOf(), undefined);

    srv.on("POST /v1/db/ny-law/erase", { body: `{"tx": 46, "idempotent_replay": false}` });
    assert.equal((await db.erase({ type: "node_attrs", id: 3 }, { reason: "gdpr", immediate: false, idempotency_key: "er-1" })).tx, 46n);
    assert.deepEqual(sent(), { targets: [{ type: "node_attrs", id: 3 }], reason: "gdpr", immediate: false });
    assert.equal(keyOf(), "er-1");

    srv.on("POST /v1/db/ny-law/mutate", { body: outcomeJson() });
    await db.resolve_mention(BIG, { node_uri: "/terms/employee", confidence: 900 });
    assert.match(srv.last().body, /"resolutions":\[\{"mention":9007199254740993,"node":"\/terms\/employee","confidence":900\}\]/);
    assert.match(keyOf() ?? "", UUID);
    await db.redirect_node("/old", { to_uri: "/new", idempotency_key: "rd-1" });
    assert.deepEqual(sent(), { redirects: [{ node: "/old", to: "/new" }] });
    assert.equal(keyOf(), "rd-1");
  });
});

describe("drafts", () => {
  test("create, list, get, update, preview (plain and with a query), submit, delete", async () => {
    const db = client.database("ny-law");
    const summary = `{"draft_id": "d1", "draft_rev": 2, "owner_principal": "alice", "acl": null, "updated_at": 1733961600000001}`;
    srv.on("POST /v1/db/ny-law/drafts", { status: 201, body: `{"draft_id": "d1", "draft_rev": 1, "owner_principal": "alice", "updated_at": 1733961600000001}` });
    srv.on("GET /v1/db/ny-law/drafts", { body: `{"drafts": [${summary}]}` });
    srv.on("GET /v1/db/ny-law/drafts/d1", { body: summary.replace(/}$/, `, "payload": {"nodes": [{"uri": "/x", "kind": "k"}]}}`) });
    srv.on("PUT /v1/db/ny-law/drafts/d1", { body: summary });
    srv.on("DELETE /v1/db/ny-law/drafts/d1", { body: `{"draft_id": "d1", "deleted": true}` });
    srv.on("POST /v1/db/ny-law/drafts/d1/preview", (r) =>
      JSON.parse(r.body).query
        ? { body: PACK_JSON }
        : { body: `{"draft_id": "d1", "draft_rev": 2, "valid": true, "violations": [], "base_tx": 9007199254740993}` },
    );
    srv.on("POST /v1/db/ny-law/drafts/d1/submit", { body: outcomeJson(`, "draft_id": "d1", "draft_deleted": true`) });

    const cs = new ChangeSet({ producer: "editor" });
    cs.node("/x", { kind: "k" });
    const created = await db.drafts.create(cs, { acl: { allow: ["internal"] } });
    assert.deepEqual(sent(), { acl: { allow: ["internal"] }, payload: { producer: "editor", nodes: [{ uri: "/x", kind: "k" }] } });
    assert.equal(created.updated_at, 1733961600000001n);
    assert.deepEqual((await db.drafts.list()).map((d) => d.draft_id), ["d1"]);
    assert.deepEqual((await db.drafts.get("d1")).payload.nodes, [{ uri: "/x", kind: "k" }]);
    assert.equal((await db.drafts.update("d1", { nodes: [] }, { expect_rev: 1 })).draft_rev, 2);
    assert.deepEqual(sent(), { expect_rev: 1, payload: { nodes: [] } });
    const preview = await db.drafts.preview("d1");
    assert.equal(srv.last().body, "{}");
    assert.equal(preview.base_tx, BIG);
    const pack = await db.drafts.preview("d1", "wages", { top_k: 3 });
    assert.deepEqual(sent(), { query: { query: { text: "wages" }, retrieval: { top_k: 3 } } });
    assert.ok(pack instanceof EvidencePack);
    assert.equal(pack.audit_record().request.retrieval?.top_k, 3);
    const sub = await db.drafts.submit("d1");
    assert.match(keyOf() ?? "", UUID, "submit is keyed like mutate");
    assert.equal(sub.draft_deleted, true);
    await db.drafts.submit("d1", { idempotency_key: "sub-1" });
    assert.equal(keyOf(), "sub-1");
    assert.equal((await db.drafts.delete("d1")).deleted, true);
    await assert.rejects(() => db.drafts.get(""), NormaError);
    const bad = new ChangeSet({ producer: "p" });
    bad.add("state_changes", { target: { type: "version", id: 1 }, set: {}, correction: "" });
    await assert.rejects(() => db.drafts.create(bad), (e: unknown) => e instanceof NormaError && e.rule === "K13");
  });

  test("stale saves and hidden drafts reject; ids are encoded", async () => {
    const db = client.database("ny-law");
    srv.on("PUT /v1/db/ny-law/drafts/d2", { status: 409, body: `{"error": {"code": "conflict", "message": "stale"}}` });
    await assert.rejects(() => db.drafts.update("d2", {}, { expect_rev: 7 }), (e: unknown) => e instanceof NormaError && e.status === 409);
    await assert.rejects(() => db.drafts.get("missing"), (e: unknown) => e instanceof NormaError && e.code === "not_found");
    srv.on("DELETE /v1/db/ny-law/drafts/a%2Fb", { body: `{"draft_id": "a/b", "deleted": true}` });
    await db.drafts.delete("a/b");
    assert.equal(srv.last().path, "/v1/db/ny-law/drafts/a%2Fb");
  });
});

describe("sync", () => {
  const syncJson = (tx: string, dry: boolean): string =>
    `{"tx": ${tx}, "manifest_sha256": null, "batch_id": null, "dry_run": ${dry}, "idempotent_replay": false, ` +
    `"counts": {"nodes_added": 1, "versions_added": 2, "versions_superseded": 0, "versions_state_updated": 0, "versions_retracted": 0, "versions_voided": 0, "versions_unchanged": 0, "edges_added": 0, "edges_state_updated": 0, "edges_retracted": 0, "edges_closed": 0, "edges_unchanged": 3}, ` +
    `"assigned": {"nodes": {}, "versions": {"/x#en": 9007199254740995}, "edges": {}, "mentions": {}}, ` +
    `"state_hashes": [{"target_type": "version", "target_id": 9007199254740995, "state_hash": "${H}"}], "triggered": 0, "violations": []}`;

  test("sync and bulk sync are keyed; vectors go as base64", async () => {
    const db = client.database("ny-law");
    srv.on("POST /v1/db/ny-law/sync", { body: syncJson("9007199254740993", false) });
    srv.on("POST /v1/db/ny-law/sync/bulk", { body: syncJson("null", true) });
    const items = [{ uri: "/x", kind: "statute_section", scope: "us/ny", variant: "en", text: "t", passages: [{ seq: 0, byte_start: 0, byte_len: 1, vectors: { default: [1] } }] }];
    const out = await db.sync(items, { mode: "scoped_reconcile", scope_filter: { uri_prefix: "/us/ny/lab/" }, missing_policy: { action: "close_valid_to", valid_to: "2024-12-31" }, idempotency_key: "feed-1" });
    assert.deepEqual(sent(), {
      mode: "scoped_reconcile",
      scope_filter: { uri_prefix: "/us/ny/lab/" },
      missing_policy: { action: "close_valid_to", valid_to: "2024-12-31" },
      items: [{ ...items[0], passages: [{ seq: 0, byte_start: 0, byte_len: 1, vectors: { default: encode_vector([1]) } }] }],
    });
    assert.equal(keyOf(), "feed-1");
    assert.equal(out.tx, BIG);
    assert.equal(out.state_hashes[0]?.target_id, 9007199254740995n);
    const bulk = await db.sync(items, { mode: "upsert", dry_run: true, bulk: true });
    assert.equal(srv.last().path, "/v1/db/ny-law/sync/bulk");
    assert.match(keyOf() ?? "", UUID);
    assert.equal(bulk.tx, null);
    srv.on("POST /v1/db/ny-law/sync", { status: 400, body: `{"error": {"code": "invalid_request", "message": "allow_full_scan"}}` });
    await assert.rejects(() => db.sync([], { mode: "scoped_reconcile" }), (e: unknown) => e instanceof NormaError && e.code === "invalid_request");
  });
});
