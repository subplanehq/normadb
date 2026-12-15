/**
 * Live end-to-end tests against the real `normad` binary.
 *
 * Spawns `target/debug/normad serve` on a free localhost port with a static
 * token file in a temporary directory, then drives the Legal and Clinical
 * reference packs through `NormaClient`. The binary is `$NORMAD_BIN` or
 * `<repo>/target/debug/normad`; the suite is skipped only when that file
 * does not exist (build it with `cargo build -p normad`).
 *
 * Runs under `bun test` and `node --test`.
 */

import assert from "node:assert/strict";
import { spawn, type ChildProcess } from "node:child_process";
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

import { after, before, describe, test as harnessTest } from "./harness.ts";
import {
  NormaApiError,
  NormaBatchRejectedError,
  NormaClient,
  type BatchClient,
  type DatabaseClient,
  type EvidencePack,
  type LookupCurrentVersion,
  type MutateRequest,
  type QueryRequest,
  isHistoryVersion,
} from "../src/index.ts";

const HERE = dirname(fileURLToPath(import.meta.url));
const REPO = resolve(HERE, "../../..");
const NORMAD = process.env["NORMAD_BIN"] ?? join(REPO, "target", "debug", "normad");
const HAVE_NORMAD = existsSync(NORMAD);
const LEGAL_PACK = readFileSync(join(REPO, "packs", "legal.pack.toml"), "utf8");
const CLINICAL_PACK = readFileSync(join(REPO, "packs", "clinical.pack.toml"), "utf8");

const ALL_PERMS = ["read", "write", "review", "admin", "erase", "audit"];
const TOKENS: Record<string, [token: string, principal: string, perms: string[]]> = {
  admin: ["admin-token", "alice", ALL_PERMS],
  bob: ["bob-token", "bob", ["read", "review"]],
  carol: ["carol-token", "carol", ["read", "review"]],
  reader: ["reader-token", "reader", ["read"]],
};
const ANY_LIFE = ["proposed", "verified"] as const;
const AS_OF = "2024-03-01";
const POLL = { pollIntervalMs: 20, waitTimeoutMs: 60_000 };
const TIMEOUT_MS = 120_000;

const isBun = typeof (globalThis as { Bun?: unknown }).Bun !== "undefined";

/** `test` with a long timeout; skipped when the binary is missing. */
function liveTest(name: string, fn: () => Promise<void>): void {
  const t = harnessTest as unknown as {
    (name: string, a: unknown, b?: unknown): void;
    skip: (name: string, fn: () => unknown) => void;
  };
  if (!HAVE_NORMAD) {
    t.skip(`${name} (normad not built at ${NORMAD})`, () => undefined);
  } else if (isBun) {
    t(name, fn, TIMEOUT_MS);
  } else {
    t(name, { timeout: TIMEOUT_MS }, fn);
  }
}


/** A deterministic L2-normalised vector (xorshift + Box-Muller). */
function unitVector(seed: number, dim: number): number[] {
  let s = (seed * 2654435761) >>> 0 || 1;
  const rnd = () => {
    s ^= s << 13;
    s >>>= 0;
    s ^= s >>> 17;
    s ^= s << 5;
    s >>>= 0;
    return (s + 1) / 4294967297;
  };
  const v: number[] = [];
  for (let i = 0; i < dim; i++) v.push(Math.sqrt(-2 * Math.log(rnd())) * Math.cos(2 * Math.PI * rnd()));
  const n = Math.hypot(...v);
  return v.map((x) => x / n);
}

function blend(a: number[], b: number[], w: number): number[] {
  const v = a.map((x, i) => x + w * b[i]!);
  const n = Math.hypot(...v);
  return v.map((x) => x / n);
}

const bytes = (s: string) => new TextEncoder().encode(s).length;
const span = (ref: string, byte_start: number, byte_len: number) => ({ version: { ref }, byte_start, byte_len });

function freePort(): Promise<number> {
  return new Promise((ok, fail) => {
    const srv = createServer();
    srv.once("error", fail);
    srv.listen(0, "127.0.0.1", () => {
      const addr = srv.address();
      const port = typeof addr === "object" && addr ? addr.port : 0;
      srv.close(() => ok(port));
    });
  });
}

class NormadServer {
  dir = "";
  url = "";
  proc: ChildProcess | null = null;
  log = "";

  async start(): Promise<void> {
    this.dir = mkdtempSync(join(tmpdir(), "normad-live-ts-"));
    const port = await freePort();
    this.url = `http://127.0.0.1:${port}`;
    const toml = Object.values(TOKENS)
      .map(
        ([token, principal, perms]) =>
          `[[tokens]]\ntoken = "${token}"\nprincipal = "${principal}"\nprincipal_class = "human"\n` +
          `databases = ["*"]\npermissions = [${perms.map((p) => `"${p}"`).join(", ")}]\n`,
      )
      .join("\n");
    const auth = join(this.dir, "tokens.toml");
    writeFileSync(auth, toml);
    this.proc = spawn(
      NORMAD,
      ["serve", "--listen", `127.0.0.1:${port}`, "--auth-file", auth, "--data-dir", join(this.dir, "data")],
      { stdio: ["ignore", "pipe", "pipe"] },
    );
    const keep = (b: Buffer) => {
      this.log = (this.log + b.toString()).slice(-8000);
    };
    this.proc.stdout?.on("data", keep);
    this.proc.stderr?.on("data", keep);
    const deadline = Date.now() + 30_000;
    for (;;) {
      if (this.proc.exitCode !== null) throw new Error(`normad exited (${this.proc.exitCode}):\n${this.log}`);
      try {
        const r = await fetch(`${this.url}/v1/healthz`);
        if (r.ok) return;
      } catch {
      }
      if (Date.now() > deadline) throw new Error(`normad did not become healthy:\n${this.log}`);
      await new Promise((r) => setTimeout(r, 50));
    }
  }

  client(who: keyof typeof TOKENS): NormaClient {
    return new NormaClient({ baseUrl: this.url, token: TOKENS[who]![0], timeoutMs: 60_000 });
  }

  async stop(): Promise<void> {
    const p = this.proc;
    if (p && p.exitCode === null) {
      const exited = new Promise((r) => p.once("exit", r));
      p.kill("SIGTERM");
      await Promise.race([exited, new Promise((r) => setTimeout(r, 5000))]);
      if (p.exitCode === null) p.kill("SIGKILL");
    }
    if (this.dir) rmSync(this.dir, { recursive: true, force: true });
  }
}

async function rejects(p: Promise<unknown>, status: number, code?: string): Promise<NormaApiError> {
  try {
    await p;
  } catch (e) {
    assert.ok(e instanceof NormaApiError, `expected NormaApiError, got ${String(e)}`);
    assert.equal(e.status, status, e.message);
    if (code !== undefined) assert.equal(e.code, code);
    return e;
  }
  assert.fail(`expected HTTP ${status}`);
}

const jsonText = (v: unknown): string => JSON.stringify(v, (_k, x) => (typeof x === "bigint" ? String(x) : x));

function closureRule(pack: EvidencePack, rank: number, rule: string) {
  const item = pack.items[rank]!;
  const link = item.closure.find((c) => c.rule === rule);
  assert.ok(link, `closure rule ${rule} missing on ${item.node.uri}`);
  const attached = pack.attached.find((a) => a.ref === link.ref);
  assert.ok(attached, `attached ${String(link.ref)} missing`);
  return { link, attached };
}


interface TriConfig {
  dbName: string;
  pack: string;
  dim: number;
  scope: string;
  /** A node kind with `supersession = true`. */
  kind: string;
  /** Source node of the negative edge, its kind, and the edge kind. */
  negSrc: { uri: string; kind: string; attrs?: Record<string, string>; edge: string; category: number };
}

/**
 * Approves versions as bob, then carol, until every one is `verified`
 * (a resolution-set member). The producer, alice, cannot approve her own.
 */
async function approveAll(dbName: string, ids: bigint[]): Promise<void> {
  let todo = ids;
  for (const who of ["bob", "carol"] as const) {
    if (todo.length === 0) return;
    const out = await server.client(who).database(dbName).reviews({
      reviews: todo.map((id) => ({ target: { type: "version" as const, id }, verdict: "approve" as const })),
      apply: true,
    });
    todo = out.targets.filter((t) => !t.verified).map((t) => t.target_id);
  }
  assert.deepEqual(todo, [], "every version verified");
}

/**
 * The motivating amendment (plan §6.1), a void repeal with a K13
 * correction, an edge end asserted later, and undated rows counted in
 * `omitted.undated_versions`, driven through query, lookup (both modes),
 * text, traverse and replay with unbounded and bounded `assertion_cutoff`.
 */
async function tritemporalScenario(cfg: TriConfig): Promise<void> {
  const admin = server.client("admin");
  await admin.createDatabase({ name: cfg.dbName, pack_toml: cfg.pack });
  const raw = admin.database(cfg.dbName);
  const db = Object.assign(Object.create(raw) as DatabaseClient, {
    withBatch: async (...args: Parameters<DatabaseClient["withBatch"]>) => {
      try {
        return await raw.withBatch(...args);
      } catch (e) {
        if (e instanceof NormaBatchRejectedError) throw new Error(`${e.message}: ${jsonText(e.details)}`);
        throw e;
      }
    },
  });
  const reader = server.client("reader").database(cfg.dbName);
  const S = `/tri/${cfg.dbName}/amended`;
  const R = `/tri/${cfg.dbName}/repealed`;
  const U = `/tri/${cfg.dbName}/undated`;
  const tOrig = "Original wording: notice of termination shall be given thirty days in advance.";
  const tAmend = "Amended wording: notice of termination shall be given sixty days in advance.";
  const tRep = "Repealed wording: termination notice may be given orally to the worker.";
  const tUnd = "Undated wording: termination notice obligations for seasonal workers.";
  const tNeg = "The authority holds the notice of termination provision unenforceable.";
  const vec = unitVector(4242, cfg.dim);
  const src = { uri: `https://example.org/${cfg.dbName}`, producer: "alice" };
  const ver = (b: BatchClient, ref: string, node: string, text: string, state: Record<string, unknown>, seed: number) => {
    b.addVersion({ ref, node, variant: "en", text, source: src, state: { tier: "machine", ...state } });
    b.addPassages({ version: { ref }, seq: 0, byte_start: 0, byte_len: bytes(text), vectors: { default: blend(vec, unitVector(seed, cfg.dim), 0.3) } });
  };

  const b1 = await db.withBatch({ producer: "alice", note: "original" }, (b) => {
    b.addNodes([
      { uri: S, kind: cfg.kind, scope: cfg.scope },
      { uri: R, kind: cfg.kind, scope: cfg.scope },
      { uri: U, kind: cfg.kind, scope: cfg.scope },
      { uri: cfg.negSrc.uri, kind: cfg.negSrc.kind, scope: cfg.scope, attrs: cfg.negSrc.attrs },
    ]);
    ver(b, "orig", S, tOrig, { valid_from: "2020-01-01", asserted_at: "2019-12-01" }, 1);
    ver(b, "rep", R, tRep, { valid_from: "2018-01-01", asserted_at: "2017-12-01" }, 2);
    ver(b, "und", U, tUnd, { valid_from: "2018-01-01" }, 3);
    ver(b, "neg", cfg.negSrc.uri, tNeg, { valid_from: "2010-01-01", asserted_at: "2010-01-01" }, 4);
    b.addEdges({
      ref: "neg_e", kind: cfg.negSrc.edge, src: cfg.negSrc.uri, dst: S, source: src, severity: 200,
      evidence: span("neg", 0, 20),
      state: { valid_from: "2024-03-01", asserted_at: "2024-09-01", tier: "machine" },
    });
  }, POLL);
  let voidRef = "";
  const b2 = await db.withBatch({ producer: "alice", note: "amendment" }, (b) => {
    ver(b, "amend", S, tAmend, { valid_from: "2024-01-01", asserted_at: "2024-12-01" }, 5);
    const v = b.addVoidVersion({ node: R, variant: "en", source: src,
      state: { valid_from: "2023-01-01", asserted_at: "2022-11-15", tier: "machine" } });
    voidRef = v.ref;
    assert.throws(() => b.addPassages({ version: v, seq: 0, byte_start: 0, byte_len: 0 }), /void version/);
  }, POLL);
  const vid = { ...b1.assigned!.versions, ...b2.assigned!.versions };
  const vOrig = vid["orig"]!, vAmend = vid["amend"]!, vRep = vid["rep"]!, vVoid = vid[voidRef]!;
  const eNeg = b1.assigned!.edges["neg_e"]!;
  await approveAll(cfg.dbName, [vOrig, vAmend, vRep, vVoid, vid["und"]!, vid["neg"]!]);

  const any = { lifecycle: [...ANY_LIFE] };
  const A = "2024-05-01";
  const q: QueryRequest = {
    query: { text: "notice of termination", vectors: { default: vec } },
    as_of: "2024-05-01",
    filter: { nodes: [S] },
    ...any,
  };

  const unb = await reader.query(q);
  assert.equal(unb.context.assertion_cutoff, null);
  assert.equal(unb.omitted.undated_versions, 0);
  assert.deepEqual(unb.items.map((i) => i.version.version_id), [vAmend]);
  const amendOut = unb.items[0]!.version;
  assert.deepEqual(
    [amendOut.valid_from, amendOut.valid_to, amendOut.asserted_at, amendOut.effective_from, amendOut.effective_to],
    ["2024-01-01", null, "2024-12-01", "2024-01-01", null],
  );
  const tr0 = unb.items[0]!.treatment;
  assert.equal(tr0.length, 1);
  assert.equal(tr0[0]!.edge_id, eNeg);
  assert.deepEqual([tr0[0]!.kind, tr0[0]!.category, tr0[0]!.valid_to, tr0[0]!.asserted_at, tr0[0]!.end_asserted_at],
    [cfg.negSrc.edge, cfg.negSrc.category, null, "2024-09-01", null]);

  const bnd = await reader.query({ ...q, assertion_cutoff: A });
  assert.equal(bnd.context.assertion_cutoff, A);
  assert.equal(bnd.omitted.undated_versions, 0);
  assert.deepEqual(bnd.items.map((i) => i.version.version_id), [vOrig]);
  const origOut = bnd.items[0]!.version;
  assert.deepEqual([origOut.asserted_at, origOut.effective_from, origOut.effective_to], ["2019-12-01", "2020-01-01", null]);
  assert.deepEqual(bnd.items[0]!.treatment, []);
  assert.notEqual(bnd.request_sha256, unb.request_sha256);

  const early = await reader.query({ ...q, as_of: "2023-06-01" });
  assert.deepEqual(early.items.map((i) => i.version.version_id), [vOrig]);
  assert.deepEqual([early.items[0]!.version.effective_from, early.items[0]!.version.effective_to], ["2020-01-01", "2024-01-01"]);
  assert.equal(early.items[0]!.version.valid_to, null, "valid_to stays as asserted");

  const nul = await reader.query({ ...q, assertion_cutoff: null });
  assert.equal(nul.request_sha256, unb.request_sha256);
  assert.equal(nul.result_sha256, unb.result_sha256);

  const uq: QueryRequest = { ...q, filter: { nodes: [S, U] } };
  const uUnb = await reader.query(uq);
  assert.equal(uUnb.omitted.undated_versions, 0);
  assert.ok(uUnb.items.some((i) => i.node.uri === U));
  const uBnd = await reader.query({ ...uq, assertion_cutoff: A });
  assert.equal(uBnd.omitted.undated_versions, 1);
  assert.deepEqual(uBnd.items.map((i) => i.node.uri), [S]);
  const uFar = await reader.query({ ...uq, assertion_cutoff: "2010-01-01" });
  assert.equal(uFar.omitted.undated_versions, 1, "counted even when every dated row is after the cutoff");
  assert.deepEqual(uFar.items, []);

  const rec = db.auditRecord(bnd);
  assert.equal(rec.request.assertion_cutoff, A);
  const rt = JSON.parse(JSON.stringify(rec, (_k, v) => (typeof v === "bigint" ? Number(v) : v)));
  const rp = await reader.replay(rt);
  assert.equal(rp.match, true);
  assert.equal(rp.pack.context.assertion_cutoff, A);
  assert.deepEqual(rp.pack.items.map((i) => i.version.version_id), [vOrig]);
  const rpNull = await reader.replay(db.auditRecord(nul));
  assert.equal(rpNull.match, true);
  assert.equal(rpNull.pack.request_sha256, unb.request_sha256);

  const lkReq = { uris: [S], as_of: "2024-05-01", include_text: true, ...any };
  const lu = await reader.lookup(lkReq);
  assert.equal(lu.context.assertion_cutoff, null);
  const luV = lu.results[0]!.versions;
  assert.deepEqual(luV.map((v) => v.version_id), [vAmend]);
  assert.deepEqual([luV[0]!.asserted_at, luV[0]!.effective_from, luV[0]!.effective_to, luV[0]!.text], ["2024-12-01", "2024-01-01", null, tAmend]);
  assert.equal(isHistoryVersion(luV[0]!), false);
  const lb = await reader.lookup({ ...lkReq, assertion_cutoff: A });
  assert.equal(lb.context.assertion_cutoff, A);
  assert.deepEqual(lb.results[0]!.versions.map((v) => [v.version_id, v.effective_from, v.effective_to]), [[vOrig, "2020-01-01", null]]);
  const le = await reader.lookup({ ...lkReq, as_of: "2023-06-01" });
  assert.deepEqual(le.results[0]!.versions.map((v) => [v.version_id, v.effective_to]), [[vOrig, "2024-01-01"]]);

  const hu = await reader.lookup({ uris: [S, R], as_of: "2024-05-01", history: true, ...any });
  const huS = hu.results[0]!.versions;
  assert.ok(huS.every(isHistoryVersion));
  assert.deepEqual(
    huS.map((v) => [v.version_id, v.void, v.asserted_at, v.effective]),
    [
      [vOrig, false, "2019-12-01", [{ from: "2020-01-01", to: "2024-01-01" }]],
      [vAmend, false, "2024-12-01", [{ from: "2024-01-01", to: null }]],
    ],
  );
  assert.ok(huS.every((v) => !("effective_from" in v) && !("effective_to" in v)));
  const huR = hu.results[1]!.versions;
  assert.deepEqual(
    huR.map((v) => [v.version_id, v.void, v.valid_from, v.effective]),
    [
      [vRep, false, "2018-01-01", [{ from: "2018-01-01", to: "2023-01-01" }]],
      [vVoid, true, "2023-01-01", [{ from: "2023-01-01", to: null }]],
    ],
  );
  const hb = await reader.lookup({ uris: [S, R], as_of: "2024-05-01", history: true, assertion_cutoff: A, ...any });
  assert.equal(hb.context.assertion_cutoff, A);
  assert.deepEqual(hb.results[0]!.versions.map((v) => [v.version_id, v.effective]), [[vOrig, [{ from: "2020-01-01", to: null }]]]);
  const hbR = await reader.lookup({ uris: [R], history: true, assertion_cutoff: "2022-01-01", ...any });
  assert.deepEqual(hbR.results[0]!.versions.map((v) => [v.version_id, v.void, v.effective]), [[vRep, false, [{ from: "2018-01-01", to: null }]]]);

  const rq: QueryRequest = { ...q, filter: { nodes: [R] } };
  assert.deepEqual((await reader.query(rq)).items, []);
  const rqOld = await reader.query({ ...rq, assertion_cutoff: "2022-01-01" });
  assert.deepEqual(rqOld.items.map((i) => i.version.version_id), [vRep]);
  const lr = await reader.lookup({ uris: [R], as_of: "2024-05-01", ...any });
  assert.ok(lr.results[0] === null || lr.results[0]!.versions.length === 0);

  const sp = { version_id: vAmend, byte_start: 0, byte_len: 15 };
  const txU = await reader.text({ spans: [sp], as_of: "2024-05-01", ...any });
  assert.equal(txU.context.assertion_cutoff, null);
  assert.equal(txU.spans[0]!.text, tAmend.slice(0, 15));
  const txB = await reader.text({ spans: [sp, { ...sp, version_id: vOrig }], as_of: "2024-05-01", assertion_cutoff: A, ...any });
  assert.equal(txB.context.assertion_cutoff, A);
  assert.equal(txB.spans[0], null, "the amendment is not asserted by the cutoff");
  assert.equal(txB.spans[1]!.text, tOrig.slice(0, 15));

  const trq = { node: S, direction: "in" as const, edge_kinds: [cfg.negSrc.edge], as_of: "2024-05-01", ...any };
  const trU = await reader.traverse(trq);
  assert.equal(trU.context.assertion_cutoff, null);
  assert.deepEqual(trU.entries.map((e) => e.edge_id), [eNeg]);
  const st0 = trU.entries[0]!.state;
  assert.deepEqual([st0.valid_from, st0.valid_to, st0.asserted_at, st0.end_asserted_at], ["2024-03-01", null, "2024-09-01", null]);
  const trB = await reader.traverse({ ...trq, assertion_cutoff: A });
  assert.equal(trB.context.assertion_cutoff, A);
  assert.deepEqual(trB.entries, []);

  await db.withBatch({ producer: "alice" }, (b) => {
    b.addStateChanges({ target: { type: "edge", id: eNeg }, set: { valid_to: "2024-10-01", end_asserted_at: "2025-02-01" } });
  }, POLL);
  const trq2 = { ...trq, as_of: "2024-12-01" };
  assert.deepEqual((await reader.traverse(trq2)).entries, []);
  const trEnd = await reader.traverse({ ...trq2, assertion_cutoff: "2025-01-15" });
  assert.deepEqual(trEnd.entries.map((e) => [e.edge_id, e.state.valid_to, e.state.end_asserted_at]), [[eNeg, "2024-10-01", "2025-02-01"]]);

  const noNote = await db.openBatch({ producer: "alice" });
  noNote.addStateChanges({ target: { type: "version", id: vRep }, set: { valid_to: "2023-01-01" } });
  const rj = await noNote.commit({ ...POLL, throwOnReject: false });
  assert.equal(rj.state, "rejected");
  assert.equal(rj.error?.code, "invariant_violation");
  assert.ok(rj.error?.details?.some((d) => d.rule === "K13"), jsonText(rj.error));
  const corr = await db.withBatch({ producer: "alice" }, (b) => {
    b.addCorrection({ type: "version", id: vRep }, { valid_to: "2023-01-01" }, "valid_to entered open by the extractor");
  }, POLL);
  assert.equal(corr.state, "committed");
  const rows = await db.changes({ from_tx: b2.tx!, limit: 1000 });
  assert.ok(rows.changes.some((c) => c.op === "correct" && c.entity === "version" && c.id === vRep), "logged as correct");
  const hr = await reader.lookup({ uris: [R], history: true, ...any });
  assert.deepEqual(hr.results[0]!.versions.map((v) => [v.version_id, v.valid_to]), [[vRep, "2023-01-01"], [vVoid, null]]);

  const ended = await db.withBatch({ producer: "alice" }, (b) => {
    b.addEdges({
      ref: "old", kind: cfg.negSrc.edge, src: cfg.negSrc.uri, dst: R, source: src, severity: 100,
      evidence: { version: { id: vid["neg"]! }, byte_start: 0, byte_len: 20 },
      state: { valid_from: "2019-01-01", valid_to: "2020-01-01", asserted_at: "2019-01-01", end_asserted_at: "2019-12-15", tier: "machine" },
    });
  }, POLL);
  const eOld = ended.assigned!.edges["old"]!;
  const trOldQ = { node: R, direction: "in" as const, edge_kinds: [cfg.negSrc.edge], ...any };
  const trOld = await reader.traverse({ ...trOldQ, as_of: "2019-06-01" });
  assert.deepEqual(trOld.entries.map((e) => [e.edge_id, e.state.valid_to, e.state.asserted_at, e.state.end_asserted_at]),
    [[eOld, "2020-01-01", "2019-01-01", "2019-12-15"]]);
  assert.deepEqual((await reader.traverse({ ...trOldQ, as_of: "2020-06-01" })).entries, []);
  const trOldB = await reader.traverse({ ...trOldQ, as_of: "2020-06-01", assertion_cutoff: "2019-06-01" });
  assert.deepEqual(trOldB.entries.map((e) => e.edge_id), [eOld], "an end asserted after the cutoff is ignored");
  assert.deepEqual((await reader.traverse({ ...trOldQ, as_of: "2019-06-01", assertion_cutoff: "2018-06-01" })).entries, []);

  assert.equal((await db.verify()).passed, true);
}


const server = new NormadServer();

describe("live normad", () => {
  before(async () => {
    if (HAVE_NORMAD) await server.start();
  });
  after(async () => {
    await server.stop();
  });

  liveTest("legal pack end to end", async () => {
    const admin = server.client("admin");
    const reader = server.client("reader").database("law");
    assert.equal((await admin.healthz()).ok, true);
    assert.equal((await admin.readyz()).ok, true);

    const created = await admin.createDatabase({ name: "law", pack_toml: LEGAL_PACK });
    assert.equal(created["name"], "law");
    assert.equal((created["pack"] as { id: string }).id, "legal");
    const db = admin.database("law");
    const head = await db.head();
    assert.equal(typeof head.tx, "bigint");
    assert.ok(head.tx >= 1n);
    assert.equal(head.pack?.id, "legal");

    const S1 = "/us/ny/lab/s201";
    const S2 = "/us/ny/lab/s202";
    const S3 = "/us/ny/lab/s203";
    const TERM = "/terms/employee";
    const J0 = "/j/2010-1";
    const J1 = "/j/2020-7";
    const H1 = "/h/2010-1-a";
    const tMain = "An employee shall receive a written wage statement with every payment of wages.";
    const tDef = 'In this chapter, "employee" means any individual employed by an employer.';
    const tExc = "This section does not apply to domestic employees of a household.";
    const tJ0 = "Judgment of 2010 on wage statements for seasonal workers.";
    const tH1 = "Wage statements may be delivered electronically to seasonal workers.";
    const tJ1 = "The court overrules the 2010 holding and invalidates section 201 in part.";
    const at = tDef.indexOf('"employee"');
    const dim = 1024;
    const vecMain = unitVector(201, dim);
    const m = { valid_from: "2000-01-01", tier: "machine" };
    const src = (uri: string) => ({ uri, producer: "alice", producer_version: "3.1" });

    const st = await db.withBatch(
      { producer: "alice", producer_version: "3.1", note: "seed" },
      (b) => {
        b.addNodes([
          { uri: S1, kind: "statute_section", scope: "us/ny", attrs: { instrument: "lab" } },
          { uri: S2, kind: "statute_section", scope: "us/ny" },
          { uri: S3, kind: "statute_section", scope: "us/ny" },
          { uri: TERM, kind: "defined_term", scope: "us/ny" },
          { uri: J0, kind: "judgment", scope: "us/ny", attrs: { decision_date: "2010-05-01" } },
          { uri: J1, kind: "judgment", scope: "us/ny", attrs: { decision_date: "2020-03-01" } },
          { uri: H1, kind: "holding", scope: "us/ny" },
        ]);
        const versions: Array<[string, string, string, Record<string, unknown>]> = [
          ["main", S1, tMain, { title: "Wage statements", state: m }],
          ["def", S2, tDef, { state: m }],
          ["exc", S3, tExc, { state: m }],
          ["j0", J0, tJ0, { state: { valid_from: "2010-05-01", tier: "machine" } }],
          ["h1", H1, tH1, { evidence: [span("j0", 0, 12)], state: { valid_from: "2010-05-01", tier: "machine" } }],
          ["j1", J1, tJ1, { state: { valid_from: "2020-03-01", tier: "machine" } }],
        ];
        versions.forEach(([ref, node, text, extra], i) => {
          b.addVersion({ ref, node, variant: "en", text, source: src(`https://example.org${node}`), state: m, ...extra });
          b.addPassages({
            version: { ref },
            seq: 0,
            byte_start: 0,
            byte_len: bytes(text),
            vectors: { default: ref === "main" ? vecMain : unitVector(1000 + i, dim) },
          });
        });
        const e = src("https://example.org/edges");
        b.addEdges([
          { ref: "uses", kind: "uses_term", src: S1, dst: TERM, source: e, state: m },
          { ref: "defby", kind: "defined_by", src: TERM, dst: S2, source: e, state: m,
            evidence: span("def", at, 10), target_span: span("def", at, 40) },
          { ref: "exc_to", kind: "exception_to", src: S3, dst: S1, source: e, state: m, evidence: span("exc", 0, 12) },
          { ref: "dec", kind: "decided_in", src: H1, dst: J0, source: e, evidence: span("h1", 0, 15),
            state: { valid_from: "2010-05-01", tier: "machine" } },
          { ref: "ovr", kind: "overrules", src: J1, dst: H1, source: e, severity: 255, evidence: span("j1", 0, 40),
            state: { valid_from: "2020-03-01", asserted_at: "2020-03-01", tier: "machine" } },
          { ref: "inv", kind: "invalidates", src: J1, dst: S1, source: e, severity: 200, evidence: span("j1", 0, 73),
            state: { valid_from: "2020-03-01", asserted_at: "2020-03-01", tier: "machine" } },
        ]);
      },
      POLL,
    );
    assert.equal(st.state, "committed");
    assert.equal(typeof st.tx, "bigint");
    const txSeed = st.tx!;
    const assigned = st.assigned!;
    const vidMain = assigned.versions["main"]!;
    assert.equal(typeof vidMain, "bigint");
    const eid = assigned.edges;
    for (const r of ["uses", "defby", "exc_to", "dec", "ovr", "inv"]) assert.equal(typeof eid[r], "bigint", r);

    const target = { type: "version" as const, id: vidMain };
    const own = await db.reviews({ reviews: [{ target, verdict: "approve" }], apply: true });
    assert.equal(own.targets[0]!.verified, false);
    assert.equal(own.targets[0]!.remaining_approvals, 2);
    assert.equal(typeof own.tx, "bigint");
    const bob = server.client("bob").database("law");
    let out = await bob.reviews({ reviews: [{ target, verdict: "approve", tier: "reviewed", note: "gazette" }], apply: true });
    assert.equal(out.targets[0]!.remaining_approvals, 1);
    assert.equal(out.targets[0]!.target_id, vidMain);
    out = await bob.reviews({ reviews: [{ target, verdict: "approve" }], apply: true });
    assert.equal(out.targets[0]!.verified, false, "the same reviewer twice is not two approvals");
    out = await server.client("carol").database("law").reviews({ reviews: [{ target, verdict: "approve", tier: "reviewed" }], apply: true });
    assert.equal(out.targets[0]!.verified, true);
    await rejects(reader.reviews({ reviews: [{ target, verdict: "approve" }] }), 403, "forbidden");

    const q: QueryRequest = {
      query: { text: "written wage statement", vectors: { default: blend(vecMain, unitVector(7, dim), 0.2) } },
      as_of: AS_OF,
      lifecycle: [...ANY_LIFE],
      filter: { nodes: [S1] },
    };
    const pack = await reader.query(q);
    assert.equal(pack.normadb, "0.1");
    assert.deepEqual(pack.items.map((i) => i.node.uri), [S1]);
    const item = pack.items[0]!;
    assert.equal(item.version.version_id, vidMain);
    assert.equal(typeof item.version.version_id, "bigint");
    assert.equal(item.version.lifecycle, "verified");
    assert.equal(typeof pack.context.tx, "bigint");
    assert.deepEqual(Object.keys(item.scores.channels).sort(), ["lexical", "vector:default"]);
    assert.equal(typeof item.scores.channels["lexical"]!.score, "bigint");
    assert.equal(typeof item.scores.final, "bigint");
    assert.equal(item.scores.channels["lexical"]!.rank, 1);
    const defs = closureRule(pack, 0, "definitions");
    assert.equal(defs.link.required, true);
    assert.deepEqual(defs.link.via, [eid["uses"], eid["defby"]], "2-hop definitions closure");
    assert.ok(defs.link.via.every((v) => typeof v === "bigint"));
    assert.equal(defs.attached.node.uri, S2);
    assert.equal(defs.attached.excerpt.mode, "target_span");
    assert.equal(defs.attached.excerpt.text, tDef.slice(at, at + 40));
    const exc = closureRule(pack, 0, "exceptions");
    assert.equal(exc.attached.excerpt.mode, "full");
    assert.equal(exc.attached.excerpt.text, tExc);
    assert.equal(item.verification_required, true);
    assert.ok(item.reasons.includes("negative_treatment"));
    assert.equal(item.treatment.length, 1);
    const t = item.treatment[0]!;
    assert.equal(t.edge_id, eid["inv"]);
    assert.equal(typeof t.edge_id, "bigint");
    assert.deepEqual([t.kind, t.category, t.severity, t.from.uri], ["invalidates", 3, 200, J1]);
    assert.deepEqual([t.valid_from, t.valid_to, t.asserted_at, t.end_asserted_at], ["2020-03-01", null, "2020-03-01", null]);
    assert.equal(pack.context.assertion_cutoff, null);
    assert.equal(pack.omitted.undated_versions, 0);
    assert.equal(item.version.asserted_at, null);
    assert.deepEqual([item.version.effective_from, item.version.effective_to], ["2000-01-01", null]);
    assert.ok(item.scores.final < item.scores.base);
    assert.equal((pack as unknown as Record<string, unknown>)["explain"], undefined);

    const ex = await reader.queryWithExplain({ ...q, explain: true });
    assert.ok(ex.explain, "explain report");
    assert.equal(ex.pack.result_sha256, pack.result_sha256, "explain is outside result_sha256");
    assert.equal((ex.pack as unknown as Record<string, unknown>)["explain"], undefined);

    const early = await reader.query({ ...q, as_of: "2015-01-01" });
    assert.deepEqual(early.items[0]!.treatment, []);

    const record = db.auditRecord(pack);
    const roundTripped = JSON.parse(JSON.stringify(record, (_k, v) => (typeof v === "bigint" ? Number(v) : v)));
    const replay = await reader.replay(roundTripped);
    assert.equal(replay.match, true);
    assert.equal(replay.pack.result_sha256, pack.result_sha256);
    assert.equal(replay.pack.request_sha256, pack.request_sha256);
    assert.equal(replay.pack.replay.level, "exact");
    assert.equal((replay.pack as unknown as Record<string, unknown>)["match"], undefined, "match is not part of the pack");
    const replay2 = await db.replay(record);
    assert.equal(replay2.match, true);
    const mismatch = await reader.replay({ ...record, expect_result_sha256: "00".repeat(32) });
    assert.equal(mismatch.match, false);
    await rejects(reader.replay({ ...record, labels: ["group:secret"] }), 403, "forbidden");

    const lk = await reader.lookup({ uris: [S1, "/us/ny/lab/none"], as_of: AS_OF, history: true, include_text: true, lifecycle: [...ANY_LIFE] });
    assert.equal(lk.results[1], null);
    assert.equal(lk.results[0]!.node.uri, S1);
    assert.equal(lk.results[0]!.versions[0]!.version_id, vidMain);
    assert.equal(lk.results[0]!.versions[0]!.text, tMain);
    const tx = await reader.text({ spans: [{ version_id: vidMain, byte_start: 3, byte_len: 8 }], as_of: AS_OF, lifecycle: [...ANY_LIFE] });
    assert.equal(tx.spans[0]!.text, "employee");
    const tr = await reader.traverse({ node: S1, direction: "in", edge_kinds: ["exception_to", "invalidates"], as_of: AS_OF, lifecycle: [...ANY_LIFE], limit: 10 });
    assert.deepEqual(tr.entries.map((e) => e.kind).sort(), ["exception_to", "invalidates"]);
    assert.ok(tr.entries.every((e) => typeof e.edge_id === "bigint"));
    const all: string[] = [];
    for await (const e of reader.traverseAll({ node: S1, direction: "out", as_of: AS_OF, lifecycle: [...ANY_LIFE], limit: 1 })) all.push(e.kind);
    assert.deepEqual(all, ["uses_term"]);

    const ch = await reader.changes({ from_tx: 0, limit: 1000 });
    assert.ok(ch.changes.some((c) => c.op === "add" && c.entity === "version" && c.id === vidMain));
    assert.ok(ch.changes.some((c) => c.op === "review"));
    assert.equal(typeof ch.next_from_tx, "bigint");
    assert.equal(ch.next_from_tx, ch.head_tx);
    const auditRows = await db.changes({ from_tx: 0, limit: 1000 });
    assert.ok(auditRows.changes.length >= ch.changes.length);
    assert.deepEqual((await reader.changes({ from_tx: ch.next_from_tx! })).changes, []);

    const pin = await db.createPin({ pin_id: "audit-2026-q4", tx: txSeed, reason: "regulatory audit", expires_at: null });
    assert.equal(pin.pin_id, "audit-2026-q4");
    assert.equal(pin.tx, txSeed);
    assert.ok((await db.listPins()).some((p) => p.pin_id === "audit-2026-q4"));
    const view = await db.view(txSeed);
    const vfiles = (view["tables"] as Record<string, Array<{ path: string }>>)["versions"]!;
    assert.ok(vfiles.length > 0 && vfiles.every((f) => f.path.endsWith(".parquet")));
    const manifest = await db.manifest(txSeed);
    assert.equal(manifest.tx, txSeed);
    await db.deletePin("audit-2026-q4");
    assert.ok(!(await db.listPins()).some((p) => p.pin_id === "audit-2026-q4"));
    await rejects(reader.view(txSeed), 403);
    await rejects(reader.manifest(txSeed), 403);
    await rejects(reader.listPins(), 403);

    const S4 = "/us/ny/lab/s204";
    const t4 = "Holiday pay accrues monthly for seasonal workers.";
    const fill4 = (b: BatchClient) => {
      b.addNodes({ uri: S4, kind: "statute_section", scope: "us/ny" });
      const v = b.addVersion({ node: S4, variant: "en", text: t4, source: src("https://example.org/204"), state: m });
      b.addPassages({ version: v, seq: 0, byte_start: 0, byte_len: bytes(t4), vectors: { default: unitVector(204, dim) } });
      return v;
    };
    const ob = await db.openBatch({ producer: "overlay-test" });
    fill4(ob);
    const built = await ob.build(POLL);
    assert.equal(built.state, "open");
    assert.equal(built["overlay_ready"], true);
    const op = await reader.query({ query: { text: "holiday seasonal" }, as_of: AS_OF, lifecycle: [...ANY_LIFE], overlay: ob.batchId });
    assert.equal(op.replay.level, "overlay");
    assert.equal(op.context.overlay, ob.batchId);
    assert.equal(op.items[0]!.node.uri, S4);
    await rejects(reader.replay(db.auditRecord(op)), 400, "invalid_request");
    await ob.discard();

    const settings = await db.updateSettings({ hidden_context: "flag", compaction: { fanout: 4 } });
    assert.equal((settings["settings"] as Record<string, unknown>)["hidden_context"], "flag");
    const up = await db.updatePack(LEGAL_PACK.replace('version = "1.0.0"', 'version = "1.0.1"'));
    assert.equal((up["pack"] as { version: string }).version, "1.0.1");
    let v4ref = "";
    const b2 = await db.withBatch({ producer: "statute-extractor" }, (b) => {
      v4ref = fill4(b).ref;
    }, POLL);
    const vid4 = b2.assigned!.versions[v4ref]!;
    const comp = await db.compact({ all: true });
    assert.equal(comp["compacted"], true);
    assert.ok((comp["removed_segments"] as unknown[]).length >= 2);
    const rep = await db.verify();
    assert.equal(rep.passed, true, JSON.stringify(rep, (_k, v) => (typeof v === "bigint" ? String(v) : v)));
    assert.equal(rep.checks.length, 5);
    assert.equal((await reader.replay(record)).match, true, "replay still exact after compaction");

    const rb = await db.rollback({ batch_ids: [b2.batch_id], purge: false, reason: "bad extraction" });
    assert.equal(typeof rb.tx, "bigint");
    const er = await db.erase({ targets: [{ type: "version", id: vid4 }], reason: "gdpr request", immediate: false });
    assert.ok(er.tx! > rb.tx!);
    await rejects(reader.erase({ targets: [{ type: "version", id: vidMain }], reason: "nope" }), 403);
    assert.equal((await db.verify(["chain", "files"])).passed, true);
  });

  liveTest("clinical pack end to end", async () => {
    const admin = server.client("admin");
    await admin.createDatabase({ name: "clinic", pack_toml: CLINICAL_PACK });
    const db = admin.database("clinic");
    assert.equal((await db.head()).pack?.id, "clinical");
    const DOSING = "/label/warfarin/dosing";
    const BOXED = "/label/warfarin/boxed";
    const WARF = "/substance/warfarin";
    const CI = "/ci/warfarin-pregnancy";
    const TRIAL = "/trial/1";
    const COMM = "/comm/2023-1";
    const tDose = "Individualize warfarin dosing based on INR response.";
    const tBoxed = "WARNING: BLEEDING RISK. Warfarin can cause major or fatal bleeding.";
    const tCi = "Warfarin is contraindicated in pregnancy except in women with mechanical heart valves.";
    const tTrial = "Trial result on warfarin in pregnancy.";
    const tComm = "The dosing section is withdrawn pending relabelling.";
    const dim = 768;
    const vecDose = unitVector(31, dim);
    const m = { valid_from: "2000-01-01", tier: "machine" };
    const late = { valid_from: "2023-05-01", tier: "machine" };
    const source = { uri: "https://example.org/label", producer: "label-extractor" };

    const st = await db.withBatch({ producer: "label-extractor", producer_version: "2.0" }, (b) => {
      b.addNodes([
        { uri: DOSING, kind: "label_section", scope: "us" },
        { uri: BOXED, kind: "label_section", scope: "us" },
        { uri: WARF, kind: "substance", scope: "us", attrs: { inn: "warfarin" } },
        { uri: CI, kind: "contraindication", scope: "us" },
        { uri: TRIAL, kind: "trial_result", scope: "us", attrs: { registry_id: "NCT000001" } },
        { uri: COMM, kind: "safety_communication", scope: "us" },
      ]);
      const rows: Array<[string, string, string, Record<string, unknown>]> = [
        ["dose", DOSING, tDose, {}],
        ["boxed", BOXED, tBoxed, {}],
        ["ci", CI, tCi, { evidence: [span("boxed", 0, 22)] }],
        ["trial", TRIAL, tTrial, { evidence: [span("boxed", 0, 9)] }],
        ["comm", COMM, tComm, { state: late }],
      ];
      rows.forEach(([ref, node, text, extra], i) => {
        b.addVersion({ ref, node, variant: "en", text, source, state: m, ...extra });
        b.addPassages({ version: { ref }, seq: 0, byte_start: 0, byte_len: bytes(text),
          vectors: { default: ref === "dose" ? vecDose : unitVector(500 + i, dim) } });
      });
      b.addEdges([
        { ref: "d_about", kind: "about_substance", src: DOSING, dst: WARF, source, state: m },
        { ref: "b_about", kind: "about_substance", src: BOXED, dst: WARF, source, state: m },
        { ref: "bw", kind: "boxed_warning_for", src: BOXED, dst: WARF, source, state: m, evidence: span("boxed", 0, 22) },
        { ref: "ci_about", kind: "about_substance", src: CI, dst: WARF, source, state: m },
        { ref: "ci_with", kind: "contraindicated_with", src: CI, dst: WARF, source, state: m, evidence: span("ci", 0, 30) },
        { ref: "ci_sup", kind: "supported_by", src: CI, dst: TRIAL, source, state: m, evidence: span("ci", 0, 8) },
        { ref: "wd", kind: "withdraws", src: COMM, dst: DOSING, source, state: late, severity: 200, evidence: span("comm", 0, 26) },
      ]);
    }, POLL);
    assert.equal(st.state, "committed");
    const eid = st.assigned!.edges;

    for (const who of ["bob", "carol"] as const) {
      const out = await server.client(who).database("clinic").reviews({
        reviews: [{ target: { type: "edge", id: eid["bw"]! }, verdict: "approve" }],
        apply: true,
      });
      assert.equal(out.targets[0]!.verified, who === "carol");
    }

    const reader = server.client("reader").database("clinic");
    const q: QueryRequest = {
      query: { text: "warfarin dosing INR", vectors: { default: blend(vecDose, unitVector(9, dim), 0.2) } },
      as_of: AS_OF,
      lifecycle: [...ANY_LIFE],
      filter: { nodes: [DOSING] },
    };
    const pack = await reader.query(q);
    assert.deepEqual(pack.items.map((i) => i.node.uri), [DOSING]);
    const bw = closureRule(pack, 0, "boxed_warnings");
    assert.equal(bw.link.required, true);
    assert.deepEqual(bw.link.via, [eid["d_about"], eid["bw"]], "2-hop boxed_warnings closure");
    assert.deepEqual([bw.attached.node.uri, bw.attached.excerpt.mode, bw.attached.excerpt.text], [BOXED, "full", tBoxed]);
    const ci = closureRule(pack, 0, "contraindications");
    assert.equal(ci.link.required, true);
    assert.deepEqual(ci.link.via, [eid["d_about"], eid["ci_with"]], "2-hop contraindications closure");
    assert.equal(ci.attached.excerpt.text, tCi);
    const it = pack.items[0]!;
    assert.equal(it.verification_required, true);
    assert.equal(it.reasons[0], "negative_treatment");
    assert.deepEqual([it.treatment[0]!.kind, it.treatment[0]!.category, it.treatment[0]!.severity], ["withdraws", 1, 200]);
    assert.equal(it.treatment[0]!.edge_id, eid["wd"]);
    assert.equal(it.treatment[0]!.excerpt?.text, tComm.slice(0, 26));

    const replay = await reader.replay(db.auditRecord(pack));
    assert.equal(replay.match, true);
    assert.equal(replay.pack.result_sha256, pack.result_sha256);
    const early = await reader.query({ ...q, as_of: "2022-01-01" });
    assert.deepEqual(early.items[0]!.treatment, []);
    assert.equal((await db.verify()).passed, true);
  });

  liveTest("legal pack tritemporal: amendment, void repeal, corrections, undated rows", async () => {
    await tritemporalScenario({
      dbName: "tri-law",
      pack: LEGAL_PACK,
      dim: 1024,
      scope: "us/ny",
      kind: "statute_section",
      negSrc: { uri: "/tri/j/2024-9", kind: "judgment", attrs: { decision_date: "2024-09-01" }, edge: "invalidates", category: 3 },
    });
  });

  liveTest("clinical pack tritemporal: amendment, void repeal, corrections, undated rows", async () => {
    await tritemporalScenario({
      dbName: "tri-clinic",
      pack: CLINICAL_PACK,
      dim: 768,
      scope: "us",
      kind: "label_section",
      negSrc: { uri: "/tri/comm/2024-9", kind: "safety_communication", edge: "withdraws", category: 1 },
    });
  });

  liveTest("errors carry status and code", async () => {
    await rejects(server.client("admin").database("missing-db").head(), 404, "not_found");
    await rejects(server.client("reader").createDatabase({ name: "nope", pack_toml: LEGAL_PACK }), 403, "forbidden");
    await rejects(new NormaClient({ baseUrl: server.url, token: "bad" }).database("x").head(), 401, "unauthenticated");
    await server.client("admin").createDatabase({ name: "errs", pack_toml: LEGAL_PACK });
    const db: DatabaseClient = server.client("admin").database("errs");
    await rejects(db.compact({ segment_ids: ["zz"] }), 400, "invalid_request");
  });

  liveTest("system of record: interactive writes, drafts, sync, lifecycle", async () => {
    const admin = server.client("admin");
    const created = await admin.createDatabase({ name: "sor", pack_toml: LEGAL_PACK, start_committer: true });
    assert.equal(created["name"], "sor");
    const page = await admin.listDatabases({ prefix: "so" });
    assert.ok(page.databases.some((d) => d.name === "sor"), jsonText(page));
    const all: string[] = [];
    for await (const d of admin.listAllDatabases()) all.push(d.name);
    assert.ok(all.includes("sor"));
    const info = await admin.getDatabase("sor");
    assert.equal(info.pack.id, "legal");
    assert.ok(info.tx >= 1n);

    const db = admin.database("sor");
    const bob = server.client("bob").database("sor");
    const carol = server.client("carol").database("sor");
    const [s1, s2, s3, instr] = ["/us/ny/lab/s301", "/us/ny/lab/s302", "/us/ny/lab/s303", "/us/ny/lab"] as const;
    const src = (u: string) => ({ uri: `https://example.org${u}`, producer: "extractor" });
    const m = () => ({ tier: "machine", valid_from: "2020-01-01" });
    const mutation: MutateRequest = {
      nodes: [
        { uri: s1, kind: "statute_section", scope: "us/ny" },
        { uri: instr, kind: "instrument", scope: "us/ny" },
      ],
      versions: [{ ref: "v1", node: s1, text: "Employers shall pay wages at least monthly.", source: src(s1), state: m(),
        passages: [{ vectors: { default: unitVector(301, 1024) } }] }],
      edges: [{ ref: "e1", kind: "part_of", src: s1, dst: instr, source: src(s1), state: m() }],
    };
    const out = await db.mutate(mutation, { idempotencyKey: "sor-seed" });
    assert.equal(out.idempotent_replay, false);
    const v1 = out.assigned.versions["v1"]!;
    const e1 = out.assigned.edges["e1"]!;
    const h1 = out.state_hashes.versions[String(v1)]!;
    assert.ok(h1);
    const replay = await db.mutate(mutation, { idempotencyKey: "sor-seed" });
    assert.equal(replay.idempotent_replay, true);
    assert.equal(replay.tx, out.tx);

    const looked = await db.lookup({ uris: [s1], as_of: "2024-06-01", lifecycle: [...ANY_LIFE] });
    const lv = looked.results[0]!.versions[0] as LookupCurrentVersion;
    assert.equal(lv.version_id, v1);
    assert.equal(lv.state_hash, h1);

    const cv = await db.createVersion(
      {
        node: { uri: s2, kind: "statute_section", scope: "us/ny" },
        variant: "en",
        text: "Overtime is paid at time and a half.",
        source: src(s2),
        state: m(),
      },
      { idempotencyKey: "sor-cv" },
    );
    const v2 = cv.version_id!;
    assert.ok(cv.tx > out.tx);

    const patch = { set: { valid_to: "2030-01-01" }, expect_state_hash: h1 };
    const patched = await db.updateVersionState(v1, patch);
    const h2 = patched.state_hashes.versions[String(v1)]!;
    assert.notEqual(h2, h1);
    await rejects(db.updateVersionState(v1, patch), 409, "conflict");

    const review = { reviews: [{ target: { type: "version" as const, id: v1 }, verdict: "approve" as const, expect_state_hash: h2 }], apply: true };
    const first = await bob.reviews(review, { idempotencyKey: "sor-review-bob" });
    assert.equal(first.idempotent_replay, false);
    assert.equal(first.targets[0]!.verified, false);
    const again = await bob.reviews(review, { idempotencyKey: "sor-review-bob" });
    assert.equal(again.idempotent_replay, true);
    assert.equal(again.tx, first.tx);
    const done = await carol.reviews({ reviews: [{ target: { type: "version", id: v1 }, verdict: "approve" }], apply: true });
    assert.equal(done.targets[0]!.verified, true, jsonText(done));
    const edgeOk = await bob.reviews({ reviews: [{ target: { type: "edge", id: e1 }, verdict: "approve" }], apply: true }, { idempotencyKey: "sor-edge-bob" });
    assert.equal(edgeOk.targets[0]!.verified, true, jsonText(edgeOk));

    const retracted = await db.retractVersion(v1, { note: "withdrawn" });
    assert.ok(retracted.tx > done.tx);
    await db.retractEdge(e1, { idempotency_key: "sor-re" });
    const gone = await db.lookup({ uris: [s1], as_of: "2024-06-01", lifecycle: ["retracted"] });
    assert.equal(gone.results[0]!.versions[0]!.lifecycle, "retracted");

    const erase = { targets: [{ type: "version" as const, id: v2 }], reason: "duplicate" };
    const eFirst = await db.erase(erase, { idempotencyKey: "sor-erase" });
    assert.equal(eFirst["idempotent_replay"], false);
    const eAgain = await db.erase(erase, { idempotencyKey: "sor-erase" });
    assert.equal(eAgain["idempotent_replay"], true);
    assert.equal(eAgain.tx, eFirst.tx);

    const payload = (text: string): MutateRequest => ({
      nodes: [{ uri: s3, kind: "statute_section", scope: "us/ny" }],
      versions: [{ ref: "d1", node: s3, variant: "en", text, source: src(s3), state: m(), passages: [{}] }],
    });
    const draft = await db.createDraft({ payload: payload("Rest breaks (draft)") });
    assert.equal(draft.draft_rev, 1);
    assert.ok((await db.listDrafts()).some((d) => d.draft_id === draft.draft_id));
    const saved = await db.saveDraft(draft.draft_id, { expect_rev: 1, payload: payload("Rest breaks of thirty minutes.") });
    assert.equal(saved.draft_rev, 2);
    await rejects(db.saveDraft(draft.draft_id, { expect_rev: 1, payload: payload("stale") }), 409, "conflict");
    assert.equal((await db.getDraft(draft.draft_id)).payload.nodes?.[0]?.uri, s3);
    const preview = await db.previewDraft(draft.draft_id);
    assert.equal(preview.valid, true, jsonText(preview));
    const submitted = await db.submitDraft(draft.draft_id);
    assert.equal(submitted.draft_deleted, true);
    assert.ok(submitted.assigned.versions["d1"] !== undefined);
    await rejects(db.getDraft(draft.draft_id), 404, "not_found");

    const item = (uri: string, text: string) => ({ uri, kind: "statute_section", scope: "us/ny", variant: "en", text, source: src(uri), state: m() });
    const s310 = "/us/ny/lab/s310";
    const synced = await db.sync({ mode: "upsert", items: [item(s310, "Synced text.")] }, { idempotencyKey: "sor-sync" });
    assert.equal(synced.counts.versions_added, 1, jsonText(synced));
    assert.notEqual(synced.tx, null);
    assert.ok(synced.assigned.versions[`${s310}#en`] !== undefined);
    const unchanged = await db.sync({ mode: "upsert", items: [item(s310, "Synced text.")] });
    assert.equal(unchanged.counts.versions_unchanged, 1, jsonText(unchanged));
    const dry = await db.sync({ mode: "upsert", dry_run: true, items: [item(s310, "Changed text.")] });
    assert.equal(dry.dry_run, true);
    assert.equal(dry.tx, null);
    const bulk = await db.syncBulk({ mode: "upsert", items: [item("/us/ny/lab/s311", "Bulk synced.")] });
    assert.equal(bulk.counts.versions_added, 1, jsonText(bulk));

    const storage = `file://${join(server.dir, "data", "sor")}`;
    assert.equal((await admin.unmountDatabase("sor")).unmounted, true);
    const mounted = await admin.mountDatabase("sor", storage);
    assert.equal(mounted.mounted, true);
    assert.equal(mounted.already_mounted, false);
    assert.ok(mounted.tx >= (bulk.tx ?? 0n));
    assert.equal((await admin.mountDatabase("sor", { storage })).already_mounted, true);
    const deleted = await admin.deleteDatabase("sor");
    assert.equal(deleted.deleted, true);
    assert.equal(deleted.data_deleted, false);
    await rejects(admin.unmountDatabase("sor"), 404, "not_found");
  });
});
