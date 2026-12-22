import { after, before, beforeEach, describe, test } from "./harness.ts";
import assert from "node:assert/strict";

import {
  ChangeSet,
  NormaBatchRejectedError,
  NormaClient,
  NormaError,
  NormaTimeoutError,
  utf8_byte_length,
  utf8_span,
  type StateArgs,
} from "../src/index.ts";
import { MockServer, type Recorded } from "./mock-server.ts";

const BIG = 9007199254740993n;
const srv = new MockServer();
let client: NormaClient;

before(async () => {
  await srv.start();
  client = new NormaClient({ base_url: srv.baseUrl, token: "w", max_retries: 0 });
});
after(() => srv.stop());
beforeEach(() => srv.reset());

const source = { uri: "gazette://2019/1", producer: "statute-extractor", producer_version: "3.1" };
const state: StateArgs = { valid_from: "2019-01-01", valid_to: null, lifecycle: "proposed", tier: "machine", flags: [], acl: { allow: ["public"], deny: [] } };
const TEXT = "Été §201 — ok 😀";
const status = (id: string, st: string, extra = `"tx": null, "assigned": null, "triggered": null, "error": null`) => `{"batch_id": "${id}", "state": "${st}", ${extra}}`;

function openRoute(id = "01JEXAMPLEBATCH"): void {
  srv.on("POST /v1/db/ny-law/batches", { status: 201, body: `{"batch_id": "${id}"}` });
}

function ndjson(r: Recorded): Record<string, unknown>[] {
  return r.body.split("\n").filter((l) => l !== "").map((l) => JSON.parse(l) as Record<string, unknown>);
}

describe("BatchSession", () => {
  test("full flow: open, NDJSON upload per table with passages split out, commit, poll to committed", async () => {
    openRoute();
    const uploads: Recorded[] = [];
    for (const t of ["nodes", "versions", "passages", "edges", "mentions"]) {
      srv.on(`PUT /v1/db/ny-law/batches/01JEXAMPLEBATCH/records/${t}`, (r) => {
        uploads.push(r);
        return { status: 204 };
      });
    }
    srv.on("POST /v1/db/ny-law/batches/01JEXAMPLEBATCH/commit", { status: 202, body: status("01JEXAMPLEBATCH", "queued") });
    let polls = 0;
    srv.on("GET /v1/db/ny-law/batches/01JEXAMPLEBATCH", () => {
      polls++;
      return polls < 3
        ? { body: status("01JEXAMPLEBATCH", polls === 1 ? "building" : "committing") }
        : { body: status("01JEXAMPLEBATCH", "committed", `"tx": 9007199254740993, "assigned": {"nodes": {"/us/ny/lab/s201": 8812}, "versions": {"v1": 9007199254740995}, "edges": {"e1": 771200}, "mentions": {"m1": 18446744073709551615}}, "triggered": 3, "error": null`) };
    });

    const db = client.database("ny-law");
    const b = await db.batch({ producer: "statute-extractor", producer_version: "3.1", note: "initial" });
    assert.equal(b.batch_id, "01JEXAMPLEBATCH");
    assert.deepEqual(JSON.parse(srv.last().body), { producer: "statute-extractor", producer_version: "3.1", note: "initial" });

    const cs = new ChangeSet({ producer: "statute-extractor", producer_version: "3.1" });
    cs.node("/us/ny/lab/s201", { kind: "statute_section", scope: "us/ny" });
    cs.node("/us/ny/ca/1", { kind: "judgment", scope: "us/ny" });
    const v = cs.version("/us/ny/lab/s201", { ref: "v1", variant: "en", text: TEXT, source, ...state, passages: [{ vectors: { default: [0.5, 0.25] } }] });
    const auto = cs.version("/us/ny/ca/1", { text: "x", source, ...state });
    cs.edge("interprets", "/us/ny/ca/1", "/us/ny/lab/s201", { ref: "e1", evidence: { version: auto, byte_start: 0, byte_len: 1 }, target_span: { version: v, ...utf8_span(TEXT, 4, 8) }, source, ...state });
    cs.mention({ id: BIG }, { ref: "m1", byte_start: 0, byte_len: 3, surface: "§201", source });
    b.add_changeset(cs);
    assert.deepEqual(b.record_counts, { nodes: 2, versions: 2, passages: 1, edges: 1, mentions: 1 });
    assert.equal(b.pending_count, 7);

    const s = await b.commit({ poll_interval_ms: 5 });
    assert.equal(s.state, "committed");
    assert.equal(s.tx, BIG);
    assert.equal(s.assigned!.versions["v1"], 9007199254740995n);
    assert.equal(s.assigned!.mentions["m1"], 18446744073709551615n);
    assert.equal(polls, 3);
    assert.equal(b.pending_count, 0);
    assert.equal(b.last_status?.state, "committed");

    assert.deepEqual(uploads.map((u) => u.path.split("/").pop()), ["nodes", "versions", "passages", "edges", "mentions"]);
    for (const u of uploads) {
      assert.equal(u.headers["content-type"], "application/x-ndjson");
      assert.equal(u.headers.authorization, "Bearer w");
      assert.ok(u.body.endsWith("\n"));
    }
    assert.equal(ndjson(uploads[0]!).length, 2);
    assert.equal("passages" in ndjson(uploads[1]!)[0]!, false);
    assert.deepEqual(ndjson(uploads[2]!), [{ version: { ref: "v1" }, seq: 0, byte_start: 0, byte_len: utf8_byte_length(TEXT), vectors: { default: [0.5, 0.25] } }]);
    assert.match(uploads[4]!.body, /"version":\{"id":9007199254740993\}/);
  });

  test("change sets are validated against the ones added before", () => {
    const b = client.database("ny-law").batch({ batch_id: "BV" });
    return b.then((session) => {
      const first = new ChangeSet({ producer: "p" });
      const v = first.version("/a", { ref: "v1", text: TEXT, source, ...state });
      session.add_changeset(first);
      const later = new ChangeSet({ producer: "p" });
      later.add("passages", { version: v, seq: 0, byte_start: 1, byte_len: 2 });
      assert.throws(() => session.add_changeset(later), (e: unknown) => e instanceof NormaError && e.rule === "K4" && /boundary/.test(e.message));
      const dup = new ChangeSet({ producer: "p" });
      dup.version("/a", { ref: "v1", text: "t", source, ...state });
      assert.throws(() => session.add_changeset(dup), /duplicate ref "v1"/);
      const ok = new ChangeSet({ producer: "p" });
      ok.add("passages", { version: v, seq: 0, byte_start: 0, byte_len: utf8_byte_length(TEXT) });
      session.add_changeset(ok);
      assert.equal(session.pending_count, 2, "rejected change sets add nothing");
      assert.equal(srv.requests.length, 0, "resuming a batch by ID makes no request");
    });
  });

  test("rejected batch throws NormaBatchRejectedError with every violation", async () => {
    openRoute("B2");
    srv.on("POST /v1/db/ny-law/batches/B2/commit", { status: 202, body: status("B2", "queued") });
    srv.on("GET /v1/db/ny-law/batches/B2", {
      body: status("B2", "rejected", `"tx": null, "assigned": null, "triggered": null, "error": {"code": "invariant_violation", "rule": "K9", "message": "2 violations", "details": [{"rule": "K9", "target": {"type": "version", "ref": "v1"}, "message": "overlap"}, {"rule": "K3", "target": {"type": "version", "id": 9007199254740993}, "message": "x"}]}`),
    });
    const b = await client.database("ny-law").batch({ producer: "p" });
    const err = await b.commit({ poll_interval_ms: 1 }).catch((e: unknown) => e);
    assert.ok(err instanceof NormaBatchRejectedError);
    assert.ok(err instanceof NormaError);
    assert.deepEqual([err.code, err.rule, err.status], ["invariant_violation", "K9", null]);
    assert.equal(err.details.length, 2);
    assert.equal(err.details[1]!.target!.id, BIG);
    assert.equal(err.batch.state, "rejected");
  });

  test("a commit that failed for now throws at once and can be repeated", async () => {
    let commits = 0;
    let uploads = 0;
    srv.on("PUT /v1/db/ny-law/batches/BF/records/nodes", () => {
      uploads++;
      return { status: 204 };
    });
    srv.on("POST /v1/db/ny-law/batches/BF/commit", () => {
      commits++;
      return { status: 202, body: status("BF", "queued") };
    });
    srv.on("GET /v1/db/ny-law/batches/BF", () => ({
      body: commits === 1
        ? status("BF", "open", `"tx": null, "assigned": null, "triggered": null, "error": {"code": "unavailable", "message": "timed out", "details": []}`)
        : status("BF", "committed", `"tx": 7, "assigned": null, "triggered": 0, "error": null`),
    }));
    const b = await client.database("ny-law").batch({ batch_id: "BF" });
    const rows = (uri: string) => {
      const cs = new ChangeSet({ producer: "p" });
      cs.node(uri, { kind: "k" });
      return cs;
    };
    b.add_changeset(rows("/a"));
    const err = await b.commit({ poll_interval_ms: 1, wait_timeout_ms: 2000 }).catch((e: unknown) => e);
    assert.ok(err instanceof NormaError && !(err instanceof NormaBatchRejectedError) && !(err instanceof NormaTimeoutError));
    assert.deepEqual([err.code, err.message], ["unavailable", "batch BF not committed: timed out"]);
    assert.throws(() => b.add_changeset(rows("/late")), /commit it again or discard it/);
    assert.equal(b.pending_count, 0);
    assert.equal((await b.commit({ poll_interval_ms: 1 })).tx, 7n);
    assert.deepEqual([commits, uploads], [2, 1]);
    assert.equal(srv.requests.some((r) => r.method === "DELETE"), false);
  });

  test("commit returns at once when already committed; wait timeout; build for an overlay", async () => {
    srv.on("POST /v1/db/ny-law/batches/B3/commit", { body: status("B3", "committed", `"tx": 7, "assigned": {"nodes": {}, "versions": {}, "edges": {}, "mentions": {}}, "triggered": 0, "error": null`) });
    const db = client.database("ny-law");
    assert.equal((await (await db.batch({ batch_id: "B3" })).commit()).tx, 7n);
    assert.equal(srv.requests.length, 1);
    srv.on("POST /v1/db/ny-law/batches/B4/commit", { status: 202, body: status("B4", "queued") });
    srv.on("GET /v1/db/ny-law/batches/B4", { body: status("B4", "building") });
    await assert.rejects(async () => (await db.batch({ batch_id: "B4" })).commit({ poll_interval_ms: 10, wait_timeout_ms: 40 }), NormaTimeoutError);
    srv.on("POST /v1/db/ny-law/batches/B5/build", { status: 202, body: status("B5", "building") });
    srv.on("GET /v1/db/ny-law/batches/B5", { body: status("B5", "built", `"tx": null, "assigned": {"nodes": {}, "versions": {"v1": 9007199254740993}, "edges": {}, "mentions": {}}, "triggered": null, "error": null`) });
    const s = await (await db.batch({ batch_id: "B5" })).build({ poll_interval_ms: 1 });
    assert.equal(s.state, "built");
    assert.equal(s.assigned!.versions["v1"], BIG);
  });

  test("status and discard", async () => {
    srv.on("GET /v1/db/ny-law/batches/B6", { body: status("B6", "open") });
    srv.on("DELETE /v1/db/ny-law/batches/B6", { status: 204 });
    const b = await client.database("ny-law").batch({ batch_id: "B6" });
    assert.equal((await b.status()).state, "open");
    assert.equal(b.last_status?.state, "open");
    await b.discard();
    assert.equal(srv.last().method, "DELETE");
    assert.equal(srv.last().path, "/v1/db/ny-law/batches/B6");
  });

  test("large uploads are split; a failed upload keeps unsent rows for a retry", async () => {
    const bodies: string[] = [];
    srv.on("PUT /v1/db/ny-law/batches/B9/records/nodes", (r) => {
      bodies.push(r.body);
      return { status: 204 };
    });
    const b = await client.database("ny-law").batch({ batch_id: "B9", max_upload_bytes: 200 });
    const cs = new ChangeSet({ producer: "p" });
    for (let i = 0; i < 20; i++) cs.node(`/n/${i}`, { kind: "k", scope: "s" });
    await b.add_changeset(cs).flush();
    assert.ok(bodies.length > 1);
    assert.equal(bodies.flatMap((x) => x.split("\n").filter(Boolean)).length, 20);
    for (const x of bodies) assert.ok(new TextEncoder().encode(x).length <= 200);

    let fail = true;
    srv.on("PUT /v1/db/ny-law/batches/B10/records/nodes", () => (fail ? { status: 503, body: `{"error": {"code": "unavailable", "message": "later"}}` } : { status: 204 }));
    const c = await client.database("ny-law").batch({ batch_id: "B10" });
    const one = new ChangeSet({ producer: "p" });
    one.node("/a", { kind: "k" });
    c.add_changeset(one);
    await assert.rejects(() => c.flush(), NormaError);
    assert.equal(c.pending_count, 1);
    fail = false;
    await c.flush();
    assert.equal(c.pending_count, 0);
  });

  test("tritemporal rows: asserted_at, end_asserted_at, void, correction", async () => {
    openRoute("BT");
    const uploads = new Map<string, Recorded>();
    for (const t of ["nodes", "versions", "edges", "state_changes"]) {
      srv.on(`PUT /v1/db/ny-law/batches/BT/records/${t}`, (r) => {
        uploads.set(t, r);
        return { status: 204 };
      });
    }
    const b = await client.database("ny-law").batch({ producer: "p" });
    const cs = new ChangeSet({ producer: "p" });
    cs.node("/a", { kind: "statute_section" });
    cs.version("/a", { ref: "orig", text: "t", source, ...state, valid_from: "2020-01-01", asserted_at: "2019-12-01" });
    const v = cs.void_version("/a", { source, tier: "machine", valid_from: "2023-01-01", asserted_at: "2022-11-15" });
    cs.edge("invalidates", "/j", "/a", { source, tier: "machine", valid_from: "2019-01-01", valid_to: "2020-01-01", asserted_at: "2019-01-01", end_asserted_at: "2019-12-15" });
    cs.add("state_changes", [
      { target: { type: "version", id: BIG }, set: { asserted_at: null, valid_to: "2024-01-01" }, correction: "extractor typo", expect_tx: BIG },
      { target: { type: "edge", id: 5 }, set: { valid_to: "2024-10-01", end_asserted_at: "2025-02-01" } },
    ]);
    await b.add_changeset(cs).flush();
    const versions = ndjson(uploads.get("versions")!);
    assert.deepEqual(versions[0]!["state"], { tier: "machine", valid_from: "2020-01-01", valid_to: null, asserted_at: "2019-12-01", lifecycle: "proposed", flags: [], acl: { allow: ["public"], deny: [] } });
    assert.equal(versions[1]!["ref"], v.ref);
    assert.equal(versions[1]!["void"], true);
    assert.equal("text" in versions[1]!, false);
    assert.equal("void" in versions[0]!, false);
    assert.deepEqual(ndjson(uploads.get("edges")!)[0]!["state"], { tier: "machine", valid_from: "2019-01-01", valid_to: "2020-01-01", asserted_at: "2019-01-01", end_asserted_at: "2019-12-15" });
    const sc = uploads.get("state_changes")!;
    assert.match(sc.body, /"expect_tx":9007199254740993/);
    const rows = ndjson(sc);
    assert.deepEqual(rows[1], { target: { type: "edge", id: 5 }, set: { valid_to: "2024-10-01", end_asserted_at: "2025-02-01" } });
  });

  test("batch requires a producer and sends import mode", async () => {
    await assert.rejects(() => client.database("ny-law").batch({ producer: "" }), (e: unknown) => e instanceof NormaError && e.param === "producer");
    openRoute("BIMPORT");
    const b = await client.database("ny-law").batch({ producer: "migration", import: true });
    assert.equal(b.batch_id, "BIMPORT");
    assert.deepEqual(JSON.parse(srv.last().body), { producer: "migration", import: true });
  });
});
