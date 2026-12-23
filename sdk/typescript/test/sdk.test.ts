import assert from "node:assert/strict";
import { spawn, type ChildProcess } from "node:child_process";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { after, before, beforeEach, test } from "node:test";
import {
  Client, decodeVector, Embedder, encodeVector, entity, idOf, ImportFailed, ModelError,
  openAICompatible, passage, recordId, relation, relationId, RequestFailed,
  type Namespace, type NormaRecord,
} from "../dist/index.js";

// The Python tests' fake engine, so both SDKs are held to the same contract.
const FAKE = new URL("../../python/tests/fake.py", import.meta.url).pathname;
const retry = { attempts: 5, firstWaitMs: 1, maxWaitMs: 2, totalMs: 5_000 };
const BUSY = { status: 503, code: "not_ready" };

let engine: ChildProcess;
let url: string;
let db: Client;
let ns: Namespace;

type State = {
  applied: number;
  log: [string, string, string, { [name: string]: string }][];
  main: { [id: string]: NormaRecord };
};
const control = async (path: string, body?: unknown): Promise<State> =>
  (await fetch(url + path, body === undefined ? {} : {
    method: "POST", body: JSON.stringify(body),
  })).json() as Promise<State>;
const state = () => control("/_state");
const faults = (...list: unknown[]) => control("/_faults", list);

async function start() {
  engine = spawn("python3", [FAKE], { stdio: ["pipe", "pipe", "inherit"] });
  const port = await new Promise<string>((resolve, reject) => {
    engine.stdout!.once("data", (d) => resolve(String(d).trim()));
    engine.once("exit", () => reject(new Error("the fake engine stopped")));
  });
  url = `http://127.0.0.1:${port}`;
}
const stop = () => new Promise<void>((resolve) => {
  engine.once("exit", () => resolve());
  engine.stdin!.end();
});

before(start);
after(stop);
beforeEach(async () => {
  await stop();
  await start();
  db = new Client(url, { key: "secret", retry });
  ns = db.namespace("acme");
});

const failure = async (promise: Promise<unknown>): Promise<RequestFailed> => {
  try {
    await promise;
  } catch (e) {
    assert(e instanceof RequestFailed, String(e));
    return e;
  }
  throw new assert.AssertionError({ message: "expected a failure" });
};
const all = async <T>(items: AsyncIterable<T>): Promise<T[]> => {
  const found: T[] = [];
  for await (const i of items) found.push(i);
  return found;
};

test("IDs match the engine's spelling", () => {
  assert.equal(relationId("works_at", "Person/ann", "Company/acme"),
    "~works_at/Person%2Fann/Company%2Facme");
  assert.equal(relationId("r", "A/ü~!'()*", "B/x", "q/1"),
    "~r/A%2F%C3%BC%7E%21%27%28%29%2A/B%2Fx/q%2F1");
  assert.equal(idOf(entity("A", "a/b")), "A/a/b");
  assert.equal(idOf(entity("A")), undefined);
  assert.throws(() => entity("not a type"), TypeError);
  assert.throws(() => recordId("A", ""), TypeError);
});

test("vectors are little-endian float32", () => {
  assert.equal(encodeVector([1, -2]), "AACAPwAAAMA=");
  assert.equal(encodeVector(new Float32Array([1, -2])), "AACAPwAAAMA=");
  assert.deepEqual(decodeVector("AACAPwAAAMA="), [1, -2]);
  for (const bad of [[], [NaN], [1e300]]) assert.throws(() => encodeVector(bad), TypeError);
});

for (const fault of [
  "reset", "lose_reply", BUSY, { status: 502, raw: "<html>" },
  { status: 429, code: "slow_down", headers: { "Retry-After": "0" } },
]) {
  test(`a write is applied once: ${JSON.stringify(fault)}`, async () => {
    await faults(fault, fault);
    const answer = await ns.put([entity("Company")]);
    const { applied, main, log } = await state();
    assert.equal(applied, 1);
    assert.equal(Object.keys(main).length, 1);
    assert.equal(answer.seq, 1);
    assert.equal(ns.lastSeq, 1);
    assert.equal(log.length, 3);
    assert.equal(new Set(log.map((l) => l[2])).size, 1);
  });
}

test("a lost reply is reported and can be repeated", async () => {
  await faults("lose_reply", "reset", "reset", "reset", "reset");
  const records = [entity("Company")];
  const e = await failure(ns.put(records));
  assert.deepEqual([e.code, e.outcomeUnknown, e.attempts], ["connection", true, 5]);
  const answer = await ns.put(records, { requestId: e.requestId! });
  assert.equal(answer.replayed, true);
  assert.equal((await state()).applied, 1);
});

test("no retry when it can't help", async () => {
  const old = { status: 409, code: "base_too_old", retry: "changed" };
  await faults(old);
  let e = await failure(ns.put([entity("Company")]));
  assert.deepEqual([e.code, e.outcomeUnknown, e.attempts], ["base_too_old", false, 1]);
  await faults("reset", old);
  e = await failure(ns.put([entity("Company")]));
  assert.deepEqual([e.code, e.outcomeUnknown], ["base_too_old", true]);
});

test("a Retry-After beyond the budget gives up at once", async () => {
  await faults({ ...BUSY, headers: { "Retry-After": "60" } });
  assert.equal((await failure(ns.put([entity("Company")]))).attempts, 1);
});

test("the application can stop waiting", async () => {
  await faults({ ...BUSY, headers: { "Retry-After": "4" } });
  const signal = AbortSignal.timeout(100);
  await assert.rejects(ns.info({ signal }), { name: "TimeoutError" });
  assert.equal((await state()).log.length, 1);
});

test("a slow server times out and is asked again", async () => {
  let calls = 0;
  const server = createServer((_, res) => {
    if (++calls > 1) res.end('{"version":"1","api":1}');
  }).listen(0, "127.0.0.1");
  await new Promise((r) => server.once("listening", r));
  const { port } = server.address() as AddressInfo;
  const slow = new Client(`http://127.0.0.1:${port}/`, { timeoutMs: 100, retry });
  assert.equal((await slow.version()).api, 1);
  assert.equal(calls, 2);
  server.closeAllConnections();
  server.close();
});

test("rule violations", async () => {
  const e = await failure(ns.put([relation("works_at", "Person/x", "Company/y")]));
  assert.equal(e.violations[0]?.rule, "endpoint_missing");
  assert.equal(e.trace, "t-1");
});

test("NaN is refused instead of sent as null", async () => {
  await assert.rejects(ns.put([entity("Company", "a", { confidence: NaN })]), TypeError);
  assert.equal((await state()).log.length, 0);
});

test("base follows commits, not fast writes", async () => {
  await ns.put([entity("Company", "a")]);
  assert.equal((await ns.put([entity("Company", "b")], { mode: "fast" })).seq, null);
  await ns.put([entity("Company", "c")]);
  const bases = (await state()).log.map((l) => JSON.parse(l[2]).base);
  assert.deepEqual(bases, [undefined, 1, 1]);
});

test("callers", async () => {
  await control("/_set", { need_groups: true });
  assert.equal((await failure(db.me())).code, "groups_required");
  const me = await db.asCaller({ user: "Ann Lï", groups: ["a,b", "ü"] }).me();
  assert.deepEqual([me.user, me.groups_count], ["Ann Lï", 2]);
  assert.equal((await db.asCaller({ groups: [] }).me()).groups_count, 0);
});

test("long group lists register again after a restart", async () => {
  const groups = Array.from({ length: 1000 }, (_, i) => `group-${i}`);
  const many = db.asCaller({ groups });
  await many.me();
  assert.equal((await many.me()).groups_count, 1000);
  const registered = async () =>
    (await state()).log.filter((l) => l[1] === "/v1/callers").length;
  assert.equal(await registered(), 1);
  await control("/_set", { callers: {} });
  assert.equal((await many.me()).groups_count, 1000);
  assert.equal(await registered(), 2);
});

test("reads", async () => {
  await ns.put(Array.from({ length: 2500 }, (_, i) => entity("Company", String(i))));
  const ids = [...Array.from({ length: 2500 }, (_, i) => `Company/${i}`), "Company/none"];
  const got = await ns.get(ids);
  assert.deepEqual(got.map((r) => r && r.id), [...ids.slice(0, -1), null]);
  assert.equal((await all(ns.records({ limit: 1000 }))).length, 2500);
  const found = await ns.search({ text: "x", kinds: ["entity"], filter: { not: {
    field: "founded", op: "gt", value: 3 } } });
  assert.equal(found.complete, true);
});

test("an import splits and resumes", async () => {
  const rows = Array.from({ length: 25 }, (_, i) => entity("Company", String(i)));
  await faults("lose_reply", null, null, { status: 400, code: "bad_request", retry: "no" });
  let failed: ImportFailed | undefined;
  await ns.importRecords(rows, { maxLines: 10 }).catch((e) => { failed = e; });
  assert(failed instanceof ImportFailed);
  assert.equal(failed.part, 2);
  const report = await ns.importRecords(rows, {
    maxLines: 10, importId: failed.importId, resumeFrom: failed.part,
  });
  assert.deepEqual([report.parts, report.lines], [1, 5]);
  const { applied, main } = await state();
  assert.deepEqual([applied, Object.keys(main).length], [3, 25]);
});

test("an import stays under the size limit and counts lines", async () => {
  const text = "ü".repeat(500_000);
  const rows: NormaRecord[] =
    Array.from({ length: 20 }, (_, i) => passage("Passage", String(i), text));
  rows.push(relation("mentions", "Passage/1", "Company/no"));
  const report = await ns.importRecords(rows, { onError: "skip" });
  assert.equal(report.parts, 3);
  assert.deepEqual(report.rejected.map((r) => r.line), [21]);
});

test("export", async () => {
  await ns.put(Array.from({ length: 450 }, (_, i) => passage("Passage", String(i), "a\u2028b")));
  await faults(null, "reset");
  const rows = await all(ns.export());
  assert.equal(rows.length, 450);
  assert.equal((rows[0] as { text: string }).text, "a\u2028b");
  for await (const _ of ns.export()) break; // leaving early still deletes the export
  const { log } = await state();
  assert.equal(log.filter((l) => l[0] === "DELETE").length, 2);
});

test("branches and merges", async () => {
  await ns.createBranch("facts");
  await ns.put([entity("Company", "a")], { branch: "facts" });
  const diff = await ns.diff("facts", { min_seq: ns.lastSeq! });
  assert.deepEqual(diff.changes.map((c) => [c.id, c.change]), [["Company/a", "created"]]);
  const { source_version, target_version } = diff;
  await faults("lose_reply");
  const merged = await ns.merge("facts", { source_version, target_version });
  assert.equal(merged.replayed, true);
  assert.deepEqual(Object.keys((await state()).main), ["Company/a"]);
  await faults("lose_reply");
  await ns.deleteBranch("facts");
  assert.equal((await failure(ns.branch("a/../b?c"))).code, "branch_not_found");
  assert.throws(() => ns.branch(".."), TypeError);
});

test("nothing listens, and bad addresses", async () => {
  const nobody = new Client("http://127.0.0.1:1", { retry: { attempts: 2, firstWaitMs: 1 } });
  const e = await failure(nobody.me());
  assert.deepEqual([e.code, e.status, e.outcomeUnknown], ["connection", 0, false]);
  for (const bad of ["ftp://x", "norma.example", "https://u:p@x", "https://x?a=1"]) {
    assert.throws(() => new Client(bad), TypeError);
  }
});

test("the embedder records name and version", async () => {
  const lengths = async (texts: string[]) => texts.map((t) => [t.length, 1]);
  const options = { space: "text", name: "m", version: "1", batchSize: 2 };
  const embedder = new Embedder(lengths, options);
  const rows = [
    passage("Passage", "1", "abc"), entity("Company", "a"), passage("Passage", "2", "abcde"),
  ];
  await ns.importRecords(embedder.add(rows));
  const [one, company, two] = await ns.get(["Passage/1", "Company/a", "Passage/2"]);
  assert.deepEqual([one!.vectors!["text"]!.model, one!.vectors!["text"]!.version], ["m", "1"]);
  assert.deepEqual(decodeVector(one!.vectors!["text"]!.values), [3, 1]);
  assert.deepEqual(decodeVector(two!.vectors!["text"]!.values), [5, 1]);
  assert.equal(company!.vectors, undefined);
  assert.equal((rows[0] as NormaRecord).vectors, undefined);
  const query = await embedder.query("ab", 0.5);
  assert.deepEqual([decodeVector(query.values), query.weight], [[2, 1], 0.5]);
  await embedder.check(ns);
  await assert.rejects(new Embedder(lengths, { ...options, version: "2" }).check(ns), ModelError);
  await assert.rejects(new Embedder(async () => [[1]], options).check(ns), /2 dimensions/);
});

test("OpenAI-compatible embeddings", async () => {
  const answers: [number, unknown][] = [
    [503, {}],
    [200, { data: [{ index: 1, embedding: [2] }, { index: 0, embedding: [1] }] }],
    [200, { data: [] }],
    [401, {}],
  ];
  const server = createServer((_, res) => {
    const [status, body] = answers.shift()!;
    res.writeHead(status, { "Retry-After": "0" }).end(JSON.stringify(body));
  }).listen(0, "127.0.0.1");
  await new Promise((r) => server.once("listening", r));
  const { port } = server.address() as AddressInfo;
  const embed = openAICompatible(`http://127.0.0.1:${port}/v1`, { model: "m", key: "k" });
  assert.deepEqual(await embed(["a", "b"]), [[1], [2]]);
  await assert.rejects(embed(["a"]), ModelError);
  await assert.rejects(embed(["a"]), /401/);
  server.close();
});
