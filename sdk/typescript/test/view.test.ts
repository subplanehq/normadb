import { after, before, beforeEach, describe, test } from "./harness.ts";
import assert from "node:assert/strict";

import { Database, NormaClient, ReadView, UNSET, type RawDatabase, type RawMethods } from "../src/index.ts";
import { CTX_JSON, MockServer } from "./mock-server.ts";

const srv = new MockServer();
let client: NormaClient;

before(async () => {
  await srv.start();
  client = new NormaClient({ base_url: srv.baseUrl, max_retries: 0 });
});
after(() => srv.stop());
beforeEach(() => srv.reset());

const sent = (): Record<string, unknown> => JSON.parse(srv.last().body) as Record<string, unknown>;

type Writes =
  | "mutate" | "sync" | "batch" | "update_version_state" | "update_edge_state" | "retract_version" | "retract_edge"
  | "withdraw_version" | "withdraw_edge"
  | "review" | "resolve_mention" | "redirect_node" | "erase" | "pin" | "drafts" | "admin" | "snapshot" | "with_overlay";
type Leaked<T> = Extract<keyof T, Writes>;
type Reads = "query" | "get" | "lookup" | "text" | "traverse" | "scan" | "changes" | "replay" | "at" | "with_raw_response";
const viewHasNoWrites: [Leaked<ReadView>] extends [never] ? true : false = true;
const rawViewHasNoWrites: [Leaked<RawMethods<ReadView>>] extends [never] ? true : false = true;
const viewHasEveryRead: [Exclude<Reads, keyof ReadView>] extends [never] ? true : false = true;
const databaseHasWrites: [Exclude<Writes, keyof Database>] extends [never] ? true : false = true;
const rawDatabaseHasNamespaces: "drafts" | "admin" extends keyof RawDatabase ? true : false = true;

describe("ReadView", () => {
  test("has no write or admin members, by type and at runtime", () => {
    assert.deepEqual([viewHasNoWrites, rawViewHasNoWrites, viewHasEveryRead, databaseHasWrites, rawDatabaseHasNamespaces], [true, true, true, true, true]);
    const view = client.database("d").at({ as_of: "2024-01-01" });
    assert.ok(view instanceof ReadView);
    assert.equal(view instanceof Database, false);
    for (const k of ["mutate", "sync", "batch", "update_version_state", "erase", "review", "pin", "drafts", "admin", "snapshot"]) {
      assert.equal(k in view, false, k);
      assert.equal(k in view.with_raw_response, false, `raw ${k}`);
    }
  });

  test("at is pure; omitted and UNSET keep the parent's value, null widens to unbounded", async () => {
    const db = client.database("d");
    const snap = db.at({ tx: 10n, as_of: "2024-03-01", assertion_cutoff: "2024-05-01", min_tier: "reviewed", lifecycle: ["verified"], labels: ["public"] });
    assert.equal(srv.requests.length, 0, "no request");
    assert.deepEqual(snap.context, { tx: 10n, as_of: "2024-03-01", assertion_cutoff: "2024-05-01", min_tier: "reviewed", lifecycle: ["verified"], labels: ["public"] });
    const kept = snap.at({ as_of: UNSET, min_tier: undefined });
    assert.deepEqual(kept.context, snap.context);
    const wide = snap.at({ assertion_cutoff: null, tx: null, as_of: "2025-01-01" });
    assert.deepEqual(wide.context, { as_of: "2025-01-01", min_tier: "reviewed", lifecycle: ["verified"], labels: ["public"] });
    assert.deepEqual(snap.context.assertion_cutoff, "2024-05-01", "the parent is unchanged");
    assert.throws(() => (snap.context as { tx?: bigint }).tx = 1n, TypeError);

    srv.on("POST /v1/db/d/lookup", { body: `{"context": ${CTX_JSON}, "results": [null]}` });
    await wide.lookup(["/a"]);
    assert.deepEqual(sent(), { uris: ["/a"], as_of: "2025-01-01", min_tier: "reviewed", lifecycle: ["verified"], labels: ["public"] });
    await snap.lookup(["/a"], { lifecycle: ["proposed"], assertion_cutoff: null });
    assert.deepEqual(sent(), { uris: ["/a"], tx: 10, as_of: "2024-03-01", min_tier: "reviewed", lifecycle: ["proposed"], labels: ["public"] }, "per-call read params apply on top");
  });

  test("snapshot reads the head once and pins tx; with_overlay sets the overlay", async () => {
    srv.on("GET /v1/db/d/head", { body: `{"tx": 9007199254740993}` });
    srv.on("POST /v1/db/d/lookup", { body: `{"context": ${CTX_JSON}, "results": [null]}` });
    const db = client.database("d");
    const snap = await db.snapshot({ as_of: "2024-03-01" });
    assert.deepEqual(snap.context, { as_of: "2024-03-01", tx: 9007199254740993n });
    await snap.get("/a");
    await snap.get("/b");
    assert.deepEqual(srv.requests.map((r) => r.path), ["/v1/db/d/head", "/v1/db/d/lookup", "/v1/db/d/lookup"]);
    assert.match(srv.last().body, /"tx":9007199254740993/);
    const overlay = db.with_overlay("01JBATCH").at({ as_of: "2024-01-01" });
    await overlay.get("/a");
    assert.deepEqual(sent(), { uris: ["/a"], overlay: "01JBATCH", as_of: "2024-01-01" });
  });
});
