import { after, before, beforeEach, describe, test } from "./harness.ts";
import assert from "node:assert/strict";

import {
  checkSpan,
  NormaApiError,
  NormaBatchRejectedError,
  NormaClient,
  NormaTimeoutError,
  NormaValidationError,
  utf8ByteLength,
  utf8Encode,
  utf8Span,
  type InputState,
} from "../src/index.ts";
import { MockServer, type Recorded } from "./mock-server.ts";

const BIG = 9007199254740993n;
const srv = new MockServer();
let client: NormaClient;

before(async () => {
  await srv.start();
  client = new NormaClient({ baseUrl: srv.baseUrl, token: "w" });
});
after(() => srv.stop());
beforeEach(() => srv.reset());

const source = { uri: "gazette://2019/1", producer: "statute-extractor", producer_version: "3.1" };
const state: InputState = { valid_from: "2019-01-01", valid_to: null, lifecycle: "proposed", tier: "machine", flags: [], acl: { allow: ["public"], deny: [] } };
const TEXT = "Été §201 — ok 😀";

function openRoute(id = "01JEXAMPLEBATCH"): void {
  srv.on("POST /v1/db/ny-law/batches", { status: 201, body: `{"batch_id": "${id}"}` });
}

function ndjson(r: Recorded): unknown[] {
  return r.body
    .split("\n")
    .filter((l) => l !== "")
    .map((l) => JSON.parse(l));
}

describe("spans", () => {
  test("utf8 helpers", () => {
    assert.equal(utf8ByteLength(TEXT), utf8Encode(TEXT).length);
    assert.equal(utf8ByteLength("\ud800x"), utf8Encode("\ud800x").length);
    const i = TEXT.indexOf("§201");
    const s = utf8Span(TEXT, i, i + 4);
    assert.equal(new TextDecoder().decode(utf8Encode(TEXT).slice(s.byte_start, s.byte_start + s.byte_len)), "§201");
    const bytes = utf8Encode(TEXT);
    assert.equal(checkSpan(bytes, 0, bytes.length), null);
    assert.match(checkSpan(bytes, 1, 2)!, /boundary/);
    assert.match(checkSpan(bytes, 0, 1)!, /boundary/);
    assert.match(checkSpan(bytes, 0, bytes.length + 1)!, /past the text/);
    assert.match(checkSpan(bytes, -1, 1)!, /u32/);
    assert.match(checkSpan(bytes, 0.5, 1)!, /u32/);
  });
});

describe("BatchClient", () => {
  test("full flow: open, NDJSON upload per table, commit, poll to committed", async () => {
    openRoute();
    const uploads: Recorded[] = [];
    for (const t of ["nodes", "versions", "passages", "edges", "mentions"]) {
      srv.on(`PUT /v1/db/ny-law/batches/01JEXAMPLEBATCH/records/${t}`, (r) => {
        uploads.push(r);
        return { status: 204 };
      });
    }
    srv.on("POST /v1/db/ny-law/batches/01JEXAMPLEBATCH/commit", { status: 202, body: `{"batch_id": "01JEXAMPLEBATCH", "state": "queued", "tx": null, "assigned": null, "triggered": null, "error": null}` });
    let polls = 0;
    srv.on("GET /v1/db/ny-law/batches/01JEXAMPLEBATCH", () => {
      polls++;
      return polls < 3
        ? { body: `{"batch_id": "01JEXAMPLEBATCH", "state": "${polls === 1 ? "building" : "committing"}", "tx": null, "assigned": null, "triggered": null, "error": null}` }
        : {
            body: `{"batch_id": "01JEXAMPLEBATCH", "state": "committed", "tx": 9007199254740993, "assigned": {"nodes": {"/us/ny/lab/s201": 8812}, "versions": {"v1": 9007199254740995}, "edges": {"e1": 771200}, "mentions": {"m1": 18446744073709551615}}, "triggered": 3, "error": null}`,
          };
    });

    const db = client.database("ny-law");
    const b = await db.openBatch({ producer: "statute-extractor", producer_version: "3.1", note: "initial" });
    assert.equal(b.batchId, "01JEXAMPLEBATCH");
    assert.deepEqual(JSON.parse(srv.last().body), { producer: "statute-extractor", producer_version: "3.1", note: "initial" });

    const len = utf8ByteLength(TEXT);
    b.addNodes([
      { uri: "/us/ny/lab/s201", kind: "statute_section", scope: "us/ny" },
      { uri: "/us/ny/ca/1", kind: "judgment", scope: "us/ny" },
    ]);
    b.addPassages({ version: { ref: "v1" }, seq: 0, byte_start: 0, byte_len: len, vectors: { default: new Float32Array([0.5, 0.25]) } });
    const v = b.addVersion({ ref: "v1", node: "/us/ny/lab/s201", variant: "en", text: TEXT, source, state });
    assert.deepEqual(v, { ref: "v1" });
    const auto = b.addVersion({ node: "/us/ny/ca/1", text: "x", source, state });
    assert.match(auto.ref, /^v\d+$/);
    b.addEdges({ ref: "e1", kind: "interprets", src: "/us/ny/ca/1", dst: "/us/ny/lab/s201", evidence: { version: auto, byte_start: 0, byte_len: 1 }, target_span: { version: { ref: "v1" }, ...utf8Span(TEXT, 4, 8) }, source, state });
    b.addMentions({ ref: "m1", version: { id: BIG }, byte_start: 0, byte_len: 3, surface: "§201", source });
    assert.deepEqual(b.recordCounts, { nodes: 2, passages: 1, versions: 2, edges: 1, mentions: 1 });
    assert.equal(b.pendingCount, 7);

    const status = await b.commit({ pollIntervalMs: 5 });
    assert.equal(status.state, "committed");
    assert.equal(status.tx, BIG);
    assert.equal(status.assigned!.nodes["/us/ny/lab/s201"], 8812);
    assert.equal(status.assigned!.versions["v1"], 9007199254740995n);
    assert.equal(status.assigned!.edges["e1"], 771200n);
    assert.equal(status.assigned!.mentions["m1"], 18446744073709551615n);
    assert.equal(status.triggered, 3);
    assert.equal(polls, 3);
    assert.equal(b.pendingCount, 0);

    assert.deepEqual(uploads.map((u) => u.path.split("/").pop()), ["nodes", "versions", "passages", "edges", "mentions"]);
    for (const u of uploads) {
      assert.equal(u.method, "PUT");
      assert.equal(u.headers["content-type"], "application/x-ndjson");
      assert.equal(u.headers.authorization, "Bearer w");
      assert.ok(u.body.endsWith("\n"));
    }
    assert.equal(ndjson(uploads[0]!).length, 2);
    assert.deepEqual((ndjson(uploads[2]!)[0] as any).vectors, { default: [0.5, 0.25] });
    assert.match(uploads[4]!.body, /"version":\{"id":9007199254740993\}/);
    assert.equal((ndjson(uploads[1]!)[0] as any).text, TEXT);
  });

  test("rejected batch throws NormaBatchRejectedError with every violation", async () => {
    openRoute("B2");
    srv.on("POST /v1/db/ny-law/batches/B2/commit", { status: 202, body: `{"batch_id": "B2", "state": "queued", "tx": null, "assigned": null, "triggered": null, "error": null}` });
    srv.on("GET /v1/db/ny-law/batches/B2", {
      body: `{"batch_id": "B2", "state": "rejected", "tx": null, "assigned": null, "triggered": null, "error": {"code": "invariant_violation", "message": "2 violations", "details": [{"rule": "K9", "target": {"type": "version", "ref": "v1"}, "message": "overlap"}, {"rule": "K3", "target": {"type": "version", "id": 9007199254740993}, "message": "x"}]}}`,
    });
    const b = await client.database("ny-law").openBatch({ producer: "p" });
    const err = await b.commit({ pollIntervalMs: 1 }).catch((e: unknown) => e);
    assert.ok(err instanceof NormaBatchRejectedError);
    assert.equal(err.code, "invariant_violation");
    assert.equal(err.details.length, 2);
    assert.equal(err.details[1]!.target!.id, BIG);
    assert.equal(err.status.state, "rejected");

    const s = await b.commit({ pollIntervalMs: 1, throwOnReject: false });
    assert.equal(s.state, "rejected");
  });

  test("commit returns immediately when already committed (idempotent)", async () => {
    srv.on("POST /v1/db/ny-law/batches/B3/commit", { body: `{"batch_id": "B3", "state": "committed", "tx": 7, "assigned": {"nodes": {}, "versions": {}, "edges": {}, "mentions": {}}, "triggered": 0, "error": null}` });
    const s = await client.database("ny-law").batch("B3").commit();
    assert.equal(s.tx, 7n);
    assert.equal(srv.requests.length, 1);
  });

  test("commit wait timeout", async () => {
    srv.on("POST /v1/db/ny-law/batches/B4/commit", { status: 202, body: `{"batch_id": "B4", "state": "queued", "tx": null, "assigned": null, "triggered": null, "error": null}` });
    srv.on("GET /v1/db/ny-law/batches/B4", { body: `{"batch_id": "B4", "state": "building", "tx": null, "assigned": null, "triggered": null, "error": null}` });
    await assert.rejects(() => client.database("ny-law").batch("B4").commit({ pollIntervalMs: 10, waitTimeoutMs: 40 }), NormaTimeoutError);
  });

  test("build for an overlay polls until the build finishes", async () => {
    srv.on("POST /v1/db/ny-law/batches/B5/build", { status: 202, body: `{"batch_id": "B5", "state": "building", "tx": null, "assigned": null, "triggered": null, "error": null}` });
    srv.on("GET /v1/db/ny-law/batches/B5", { body: `{"batch_id": "B5", "state": "built", "tx": null, "assigned": {"nodes": {}, "versions": {"v1": 9007199254740993}, "edges": {}, "mentions": {}}, "triggered": null, "error": null}` });
    const s = await client.database("ny-law").batch("B5").build({ pollIntervalMs: 1 });
    assert.equal(s.state, "built");
    assert.equal(s.assigned!.versions["v1"], BIG);
  });

  test("status and discard", async () => {
    srv.on("GET /v1/db/ny-law/batches/B6", { body: `{"batch_id": "B6", "state": "open", "tx": null, "assigned": null, "triggered": null, "error": null}` });
    srv.on("DELETE /v1/db/ny-law/batches/B6", { status: 204 });
    const b = client.database("ny-law").batch("B6");
    assert.equal((await b.status()).state, "open");
    assert.equal(b.lastStatus?.state, "open");
    await b.discard();
    assert.equal(srv.last().method, "DELETE");
    assert.equal(srv.last().path, "/v1/db/ny-law/batches/B6");
  });

  test("withBatch commits, and discards when fill throws", async () => {
    openRoute("B7");
    srv.on("PUT /v1/db/ny-law/batches/B7/records/redirects", { status: 204 });
    srv.on("POST /v1/db/ny-law/batches/B7/commit", { body: `{"batch_id": "B7", "state": "committed", "tx": 9, "assigned": null, "triggered": 0, "error": null}` });
    const db = client.database("ny-law");
    const s = await db.withBatch({ producer: "p" }, (b) => {
      b.addRedirects({ node: "/old", to: "/new" });
    });
    assert.equal(s.tx, 9n);

    srv.reset();
    openRoute("B8");
    srv.on("DELETE /v1/db/ny-law/batches/B8", { status: 204 });
    await assert.rejects(() => db.withBatch({ producer: "p" }, () => { throw new Error("boom"); }), /boom/);
    assert.equal(srv.last().method, "DELETE");
  });

  test("large uploads are split into several NDJSON requests", async () => {
    const bodies: string[] = [];
    srv.on("PUT /v1/db/ny-law/batches/B9/records/nodes", (r) => {
      bodies.push(r.body);
      return { status: 204 };
    });
    const b = client.database("ny-law").batch("B9", { maxUploadBytes: 200 });
    for (let i = 0; i < 20; i++) b.addNodes({ uri: `/n/${i}`, kind: "k", scope: "s" });
    await b.flush();
    assert.ok(bodies.length > 1);
    const all = bodies.flatMap((x) => x.split("\n").filter(Boolean));
    assert.equal(all.length, 20);
    for (const x of bodies) assert.ok(new TextEncoder().encode(x).length <= 200);
  });

  test("failed upload keeps unsent records for a retry", async () => {
    let fail = true;
    srv.on("PUT /v1/db/ny-law/batches/B10/records/nodes", () => (fail ? { status: 503, body: `{"error": {"code": "unavailable", "message": "later"}}` } : { status: 204 }));
    const b = client.database("ny-law").batch("B10");
    b.addNodes({ uri: "/a", kind: "k" });
    await assert.rejects(() => b.flush(), NormaApiError);
    assert.equal(b.pendingCount, 1);
    fail = false;
    await b.flush();
    assert.equal(b.pendingCount, 0);
  });

  test("local span validation against UTF-8 text", () => {
    const b = client.database("ny-law").batch("BV");
    b.addVersions({ ref: "v1", node: "/a", text: TEXT, source, state });
    const len = utf8ByteLength(TEXT);

    assert.throws(
      () => b.addPassages({ version: { ref: "v1" }, seq: 0, byte_start: 1, byte_len: 2 }),
      (e: unknown) => e instanceof NormaValidationError && /boundary/.test(e.message),
    );
    assert.throws(() => b.addMentions({ version: { ref: "v1" }, byte_start: 0, byte_len: len + 1, surface: "x", source }), NormaValidationError);
    assert.throws(
      () => b.addEdges({ kind: "k", src: "/a", dst: "/b", target_span: { version: { ref: "v1" }, byte_start: 0, byte_len: len - 1 }, source, state }),
      /boundary/,
    );
    assert.equal(b.pendingCount, 1);
    b.addPassages({ version: { ref: "v1" }, seq: 0, byte_start: 0, byte_len: len });
    b.addPassages({ version: { id: 220145 }, seq: 0, byte_start: 1, byte_len: 1 });
    assert.equal(b.pendingCount, 3);
  });

  test("deferred spans are checked when the version arrives, unknown refs at flush", async () => {
    const b = client.database("ny-law").batch("BD");
    b.addPassages({ version: { ref: "later" }, seq: 0, byte_start: 0, byte_len: 99 });
    b.addVersions({ ref: "later", node: "/a", text: "short", source, state });
    await assert.rejects(() => b.flush(), (e: unknown) => e instanceof NormaValidationError && /past the text/.test(e.message));

    const c = client.database("ny-law").batch("BE");
    c.addMentions({ version: { ref: "ghost" }, byte_start: 0, byte_len: 1, surface: "x", source });
    await assert.rejects(() => c.flush(), /unknown version ref "ghost"/);
    assert.equal(srv.requests.length, 0);
  });

  test("record shape validation", () => {
    const b = client.database("ny-law").batch("BS");
    b.addVersions({ ref: "v1", node: "/a", text: "t", source, state });
    assert.throws(() => b.addVersions({ ref: "v1", node: "/a", text: "t", source, state }), /duplicate ref/);
    assert.throws(() => b.addNodes({ uri: "", kind: "k" }), /uri is required/);
    assert.throws(() => b.addEdges({ kind: "k", src: "/a", source, state }), /exactly one of dst and dst_mention/);
    assert.throws(() => b.addPassages({ version: { ref: "v1", id: 3 } as never, seq: 0, byte_start: 0, byte_len: 1 }), /exactly one of ref and id/);
    assert.throws(() => b.addStateChanges({ target: { type: "node" as never, id: 1 }, set: {} }), /type must be/);
    assert.throws(() => b.addErasures({ target: { type: "version", ref: "v1" } as never, reason: "r" }), /must be \{type, id\}/);
    assert.throws(() => b.addReviews({ target: { type: "version", ref: "v1" }, verdict: "maybe" as never }), /verdict/);
    assert.throws(() => b.addResolutions({ mention: -1 }), /mention ID/);
    assert.throws(() => b.addVersions({ node: "/a", text: "t", source, state: {} as never }), /state.tier/);
    assert.throws(() => b.add("bogus" as never, {} as never), /unknown input table/);
    b.addStateChanges({ target: { type: "version", id: BIG }, set: { lifecycle: "verified", flags_set: ["x"] }, expect_tx: BIG });
    b.addReviews({ target: { type: "version", ref: "v1" }, verdict: "approve", tier: "counsel" });
    b.addResolutions({ mention: BIG, node: "/a", confidence: 900, lifecycle: "proposed" });
    b.addErasures({ target: { type: "edge", id: 1 }, reason: "court order", immediate: true });
    assert.equal(b.pendingCount, 5);
    const raw = client.database("ny-law").batch("BR", { validate: false });
    raw.addPassages({ version: { ref: "nope" }, seq: -1, byte_start: 1, byte_len: 1 });
    assert.equal(raw.pendingCount, 1);
  });

  test("tritemporal records: asserted_at, end_asserted_at, void, correction", async () => {
    openRoute("BT");
    const uploads = new Map<string, Recorded>();
    for (const t of ["nodes", "versions", "edges", "state_changes"]) {
      srv.on(`PUT /v1/db/ny-law/batches/BT/records/${t}`, (r) => {
        uploads.set(t, r);
        return { status: 204 };
      });
    }
    const b = await client.database("ny-law").openBatch({ producer: "p" });
    b.addNodes({ uri: "/a", kind: "statute_section" });
    b.addVersion({ ref: "orig", node: "/a", text: "t", source, state: { ...state, valid_from: "2020-01-01", asserted_at: "2019-12-01" } });
    const v = b.addVoidVersion({ node: "/a", source, state: { tier: "machine", valid_from: "2023-01-01", asserted_at: "2022-11-15" } });
    b.addEdges({
      kind: "invalidates", src: "/j", dst: "/a", source,
      state: { tier: "machine", valid_from: "2019-01-01", valid_to: "2020-01-01", asserted_at: "2019-01-01", end_asserted_at: "2019-12-15" },
    });
    b.addStateChanges({ target: { type: "version", id: BIG }, set: { asserted_at: null, valid_to: "2024-01-01" }, correction: "extractor typo", expect_tx: BIG });
    b.addStateChanges({ target: { type: "edge", id: 5 }, set: { valid_to: "2024-10-01", end_asserted_at: "2025-02-01" } });
    b.addCorrection({ type: "version", id: 7 }, { valid_from: null }, "start was unknown", 41);
    b.addStateChanges({ target: { type: "edge", id: 6 }, set: { end_asserted_at: null } });
    await b.flush();

    const versions = ndjson(uploads.get("versions")!) as any[];
    assert.deepEqual(versions[0].state, { ...state, valid_from: "2020-01-01", asserted_at: "2019-12-01" });
    assert.equal(versions[1].ref, v.ref);
    assert.equal(versions[1].void, true);
    assert.equal("text" in versions[1], false);
    assert.equal("evidence" in versions[1], false);
    assert.equal("void" in versions[0], false);
    const edges = ndjson(uploads.get("edges")!) as any[];
    assert.deepEqual(edges[0].state, { tier: "machine", valid_from: "2019-01-01", valid_to: "2020-01-01", asserted_at: "2019-01-01", end_asserted_at: "2019-12-15" });
    const sc = uploads.get("state_changes")!;
    assert.match(sc.body, /"expect_tx":9007199254740993/);
    const rows = ndjson(sc) as any[];
    assert.deepEqual(rows[0], { target: { type: "version", id: Number(BIG) }, set: { asserted_at: null, valid_to: "2024-01-01" }, correction: "extractor typo", expect_tx: Number(BIG) });
    assert.deepEqual(rows[1], { target: { type: "edge", id: 5 }, set: { valid_to: "2024-10-01", end_asserted_at: "2025-02-01" } });
    assert.deepEqual(rows[2], { target: { type: "version", id: 7 }, set: { valid_from: null }, correction: "start was unknown", expect_tx: 41 });
    assert.deepEqual(rows[3], { target: { type: "edge", id: 6 }, set: { end_asserted_at: null } });
    assert.equal("correction" in rows[1], false);
  });

  test("tritemporal local validation", () => {
    const b = client.database("ny-law").batch("BTV");
    const { ref } = b.addVoidVersion({ node: "/a", source, state: { tier: "machine" } });
    assert.throws(() => b.addVersions({ node: "/a", text: "x", void: true, source, state }), /void version has empty text/);
    assert.throws(() => b.addVersions({ node: "/a", void: true, evidence: [{ version: { id: 1 }, byte_start: 0, byte_len: 0 }], source, state }), /no evidence/);
    assert.throws(() => b.addPassages({ version: { ref }, seq: 0, byte_start: 0, byte_len: 0 }), /void version .* has no passages/);
    assert.throws(() => b.addVersions({ node: "/a", void: "yes" as never, source, state }), /void must be a boolean/);
    assert.throws(() => b.addVersions({ node: "/a", source, state: { ...state, asserted_at: "2024-5-1" } }), /asserted_at must be a YYYY-MM-DD day/);
    assert.throws(() => b.addVersions({ node: "/a", source, state: { ...state, end_asserted_at: "2024-01-01" } as never }), /end_asserted_at is for edges only/);
    const edge = (st: Record<string, unknown>) => ({ kind: "k", src: "/a", dst: "/b", source, state: { tier: "machine", ...st } });
    assert.throws(() => b.addEdges(edge({ end_asserted_at: "2024-01-01" })), /K14|finite valid_to/);
    assert.throws(() => b.addEdges(edge({ valid_to: "2024-01-01", asserted_at: "2024-02-01", end_asserted_at: "2024-01-15" })), /before asserted_at/);
    b.addEdges(edge({ valid_to: "2024-01-01", asserted_at: "2023-01-01", end_asserted_at: null }));
    assert.throws(() => b.addStateChanges({ target: { type: "version", id: 1 }, set: { valid_to: "2024-01-01" }, correction: "" }), /correction must be a non-empty string/);
    assert.throws(() => b.addCorrection({ type: "version", id: 1 }, { valid_to: "2024-01-01" }, ""), /correction must be a non-empty string/);
    assert.throws(() => b.addStateChanges({ target: { type: "version", id: 1 }, set: { end_asserted_at: "2024-01-01" } }), /end_asserted_at is for edges only/);
    assert.throws(() => b.addStateChanges({ target: { type: "edge", id: 1 }, set: { asserted_at: "01/01/2024" } }), /asserted_at must be a YYYY-MM-DD day/);
    assert.throws(() => b.addStateChanges({ target: { type: "edge", id: 1 } } as never), /set is required/);
    assert.equal(b.pendingCount, 2);
  });

  test("openBatch requires a producer", async () => {
    await assert.rejects(() => client.database("ny-law").openBatch({ producer: "" }), TypeError);
  });

  test("openBatch sends import mode", async () => {
    openRoute("BIMPORT");
    const b = await client.database("ny-law").openBatch({ producer: "migration", import: true });
    assert.equal(b.batchId, "BIMPORT");
    assert.deepEqual(JSON.parse(srv.last().body), { producer: "migration", import: true });
  });
});
