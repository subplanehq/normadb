import { after, before, beforeEach, describe, test } from "./harness.ts";
import assert from "node:assert/strict";

import { NormaClient, NormaError, NormaNetworkError, NormaTimeoutError, type FetchLike } from "../src/index.ts";
import { CTX_JSON, MockServer, PACK_JSON, type Reply } from "./mock-server.ts";

const srv = new MockServer();
let client: NormaClient;

before(async () => {
  await srv.start();
  client = new NormaClient({ base_url: srv.baseUrl, token: "t" });
});
after(() => srv.stop());
beforeEach(() => srv.reset());

const OUTCOME = `{"tx": 7, "manifest_sha256": "aa", "batch_id": "b", "kind": "mutate", "idempotent_replay": false, "assigned": {"nodes": {}, "versions": {}, "edges": {}, "mentions": {}}, "state_hashes": {"versions": {}, "edges": {}}, "triggered": 0}`;
const LOOKUP = `{"context": ${CTX_JSON}, "results": [null]}`;
const err = (status: number, code: string, rule?: string): Reply => ({
  status,
  headers: { "retry-after": "0" },
  body: JSON.stringify({ error: { code, message: code, ...(rule ? { rule } : {}), details: [] } }),
});

const unclear = (rule?: string): Reply => ({ ...err(503, "unavailable", rule), headers: {} });

function failThen(failures: Reply[], ok: Reply): (r: unknown) => Reply {
  let n = 0;
  return () => failures[n++] ?? ok;
}

const keys = (): unknown[] => srv.requests.map((r) => r.headers["idempotency-key"]);

describe("retries", () => {
  test("reads retry 429, 502, 503 and 504", async () => {
    srv.on("POST /v1/db/d/lookup", failThen([err(429, "rate_limited"), err(502, "bad_gateway")], { body: LOOKUP }));
    assert.equal(await client.database("d").get("/x"), null);
    assert.equal(srv.requests.length, 3);
    srv.reset();
    srv.on("POST /v1/db/d/query", failThen([err(503, "unavailable"), err(504, "timeout")], { body: PACK_JSON }));
    assert.equal((await client.database("d").query("x")).result_sha256, "ff");
    assert.equal(srv.requests.length, 3);
    srv.reset();
    srv.on("GET /v1/db/d/head", failThen([err(503, "unavailable")], { body: `{"tx": 5}` }));
    assert.equal((await client.database("d").snapshot()).context.tx, 5n);
    assert.equal(srv.requests.length, 2);
  });

  test("a 503 without Retry-After is never retried", async () => {
    const db = client.database("d");
    for (const rule of [undefined, "wal_backpressure"]) {
      srv.reset();
      srv.on("POST /v1/db/d/lookup", failThen([unclear(rule)], { body: LOOKUP }));
      srv.on("POST /v1/db/d/mutate", failThen([unclear(rule)], { body: OUTCOME }));
      srv.on("PATCH /v1/db/d/versions/1/state", failThen([unclear(rule)], { body: OUTCOME }));
      await assert.rejects(() => db.get("/x"), (e: unknown) => e instanceof NormaError && e.status === 503 && e.retry_after === null);
      await assert.rejects(() => db.mutate({ nodes: [{ uri: "/x", kind: "k" }] }), NormaError);
      await assert.rejects(() => db.update_version_state(1, { lifecycle: "verified" }), NormaError);
      assert.equal(srv.requests.length, 3, `rule ${rule}: one attempt each`);
    }
  });

  test("health probes never retry", async () => {
    srv.on("GET /v1/readyz", failThen([err(503, "unavailable"), err(429, "rate_limited")], { body: "{}" }));
    assert.equal((await client.ready()).status, 503);
    assert.equal((await client.ready()).status, 429);
    assert.equal(srv.requests.length, 2);
  });

  test("the default allows two retries, then the last failure is thrown; 0 disables retries", async () => {
    srv.on("POST /v1/db/d/lookup", err(503, "unavailable"));
    await assert.rejects(() => client.database("d").get("/x"), (e: unknown) => e instanceof NormaError && e.status === 503 && e.retry_after === 0);
    assert.equal(srv.requests.length, 3);
    srv.requests.length = 0;
    const none = new NormaClient({ base_url: srv.baseUrl, max_retries: 0 });
    await assert.rejects(() => none.database("d").get("/x"), NormaError);
    assert.equal(srv.requests.length, 1);
  });

  test("never retried: 400, 401, 403, 404, 409, 422 and 500", async () => {
    for (const [status, code] of [[400, "invalid_request"], [401, "unauthenticated"], [403, "forbidden"], [404, "not_found"], [409, "conflict"], [422, "invariant_violation"], [500, "internal"]] as const) {
      srv.reset();
      srv.on("POST /v1/db/d/lookup", err(status, code));
      srv.on("POST /v1/db/d/mutate", err(status, code));
      await assert.rejects(() => client.database("d").get("/x"), (e: unknown) => e instanceof NormaError && e.status === status);
      await assert.rejects(() => client.database("d").mutate({ nodes: [{ uri: "/x", kind: "k" }] }), (e: unknown) => e instanceof NormaError && e.status === status);
      assert.equal(srv.requests.length, 2, `HTTP ${status} is not retried`);
    }
  });

  test("mutate retries every retryable outcome with the same generated key", async () => {
    srv.on("POST /v1/db/d/mutate", failThen([err(503, "unavailable"), err(502, "bad_gateway")], { body: OUTCOME }));
    assert.equal((await client.database("d").mutate({ nodes: [{ uri: "/x", kind: "k" }] })).tx, 7n);
    const k = keys();
    assert.equal(k.length, 3);
    assert.equal(typeof k[0], "string");
    assert.ok(k.every((x) => x === k[0]), "one key for every attempt");
    srv.reset();
    srv.on("POST /v1/db/d/mutate", { body: OUTCOME });
    await client.database("d").mutate({ nodes: [{ uri: "/x", kind: "k" }] });
    assert.notEqual(keys()[0], k[0], "a new call gets a new key");
  });

  test("writes without a key retry only 429 and 503 wal_backpressure", async () => {
    const db = client.database("d");
    for (const failure of [err(503, "unavailable"), err(502, "bad_gateway"), err(504, "timeout")]) {
      srv.reset();
      srv.on("PATCH /v1/db/d/versions/1/state", failThen([failure], { body: OUTCOME }));
      await assert.rejects(() => db.update_version_state(1, { lifecycle: "verified" }), NormaError);
      assert.equal(srv.requests.length, 1, `HTTP ${failure.status} is not retried for an unkeyed write`);
    }
    srv.reset();
    srv.on("PATCH /v1/db/d/versions/1/state", failThen([err(429, "rate_limited"), err(503, "unavailable", "wal_backpressure")], { body: OUTCOME }));
    assert.equal((await db.update_version_state(1, { lifecycle: "verified" })).tx, 7n);
    assert.equal(srv.requests.length, 3);
    srv.reset();
    srv.on("POST /v1/db/d/reviews", failThen([err(503, "unavailable")], { body: OUTCOME }));
    await db.review({ type: "version", id: 1 }, { verdict: "approve", idempotency_key: "rv" });
    assert.deepEqual(keys(), ["rv", "rv"], "a caller key makes any write safe to retry");
  });

  test("Retry-After is honoured and the wait aborts with the signal", async () => {
    srv.on("POST /v1/db/d/lookup", failThen([{ ...err(429, "rate_limited"), headers: { "retry-after": "1" } }], { body: LOOKUP }));
    const t0 = Date.now();
    await client.database("d").get("/x");
    assert.ok(Date.now() - t0 >= 950, "waited Retry-After seconds");
    srv.reset();
    srv.on("POST /v1/db/d/lookup", { ...err(429, "rate_limited"), headers: { "retry-after": "3600" } });
    const ctrl = new AbortController();
    const p = client.database("d").get("/x", { signal: ctrl.signal });
    setTimeout(() => ctrl.abort(new Error("give up")), 100);
    const t1 = Date.now();
    await assert.rejects(p, /give up/);
    assert.ok(Date.now() - t1 < 5_000, "the wait is capped by the abort");
  });

  test("transport errors and timeouts retry for safe requests only", async () => {
    let calls = 0;
    const flaky: FetchLike = async (url, init) => {
      calls++;
      if (calls === 1) throw new TypeError("connection reset");
      return fetch(url, init);
    };
    srv.on("POST /v1/db/d/lookup", { body: LOOKUP });
    srv.on("POST /v1/db/d/erase", { body: `{"tx": 9}` });
    const c = new NormaClient({ base_url: srv.baseUrl, fetch: flaky, max_retries: 1 });
    assert.equal(await c.database("d").get("/x"), null);
    assert.equal(calls, 2);
    calls = 0;
    await assert.rejects(() => c.database("d").erase({ type: "version", id: 1 }, { reason: "r" }), NormaNetworkError);
    assert.equal(calls, 1, "an unkeyed write is not resent after a transport error");

    srv.reset();
    let slow = true;
    srv.on("POST /v1/db/d/lookup", () => {
      const reply: Reply = slow ? { body: LOOKUP, delayMs: 400 } : { body: LOOKUP };
      slow = false;
      return reply;
    });
    const quick = new NormaClient({ base_url: srv.baseUrl, timeout_ms: 100, max_retries: 1 });
    assert.equal(await quick.database("d").get("/x"), null);
    assert.equal(srv.requests.length, 2);
    srv.reset();
    srv.on("POST /v1/db/d/lookup", { body: LOOKUP, delayMs: 400 });
    await assert.rejects(() => quick.database("d").get("/x"), NormaTimeoutError);
    assert.equal(srv.requests.length, 2);
  });
});
