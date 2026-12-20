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
  ChangeSet,
  idempotency_batch_id,
  NormaBatchRejectedError,
  NormaClient,
  NormaError,
  UNSET,
  is_history_version,
  type BatchStatus,
  type Database,
  type EvidencePack,
  type QueryOptions,
  type VersionRef,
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
  wanda: ["wanda-token", "wanda", ["read", "write"]],
  walt: ["walt-token", "walt", ["read", "write"]],
  rex: ["rex-token", "rex", ["read", "write", "review"]],
};
const ANY_LIFE = ["proposed", "verified"] as const;
const AS_OF = "2024-03-01";
const POLL = { poll_interval_ms: 20, wait_timeout_ms: 60_000 };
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
    return new NormaClient({ base_url: this.url, token: TOKENS[who]![0], timeout_ms: 60_000 });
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

async function rejects(p: Promise<unknown>, status: number, code?: string): Promise<NormaError> {
  try {
    await p;
  } catch (e) {
    assert.ok(e instanceof NormaError, `expected NormaError, got ${String(e)}`);
    assert.equal(e.status, status, e.message);
    if (code !== undefined) assert.equal(e.code, code);
    return e;
  }
  assert.fail(`expected HTTP ${status}`);
}

const jsonText = (v: unknown): string => JSON.stringify(v, (_k, x) => (typeof x === "bigint" ? String(x) : x));

/**
 * Opens a batch as `producer`, adds the change set `fill` builds, and
 * commits it; a rejection fails with every violation in the message.
 */
async function commitBatch(
  db: Database,
  open: { producer: string; producer_version?: string; note?: string },
  fill: (cs: ChangeSet) => void,
): Promise<BatchStatus> {
  const cs = new ChangeSet({ producer: open.producer, producer_version: open.producer_version });
  fill(cs);
  const b = await db.batch(open);
  b.add_changeset(cs);
  try {
    return await b.commit(POLL);
  } catch (e) {
    if (e instanceof NormaBatchRejectedError) throw new Error(`${e.message}: ${jsonText(e.details)}`);
    throw e;
  }
}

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
    const db = server.client(who).database(dbName);
    const left: bigint[] = [];
    for (const id of todo) {
      const out = await db.review({ type: "version", id }, { verdict: "approve", apply: true });
      if (!out.targets[0]!.verified) left.push(id);
    }
    todo = left;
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
  await admin.create_database({ name: cfg.dbName, pack_toml: cfg.pack });
  const db = admin.database(cfg.dbName);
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
  const ver = (cs: ChangeSet, ref: string, node: string, text: string, state: Record<string, string>, seed: number) =>
    cs.version(node, { ref, variant: "en", text, source: src, tier: "machine", ...state,
      passages: [{ vectors: { default: blend(vec, unitVector(seed, cfg.dim), 0.3) } }] });

  const b1 = await commitBatch(db, { producer: "alice", note: "original" }, (cs) => {
    for (const uri of [S, R, U]) cs.node(uri, { kind: cfg.kind, scope: cfg.scope });
    cs.node(cfg.negSrc.uri, { kind: cfg.negSrc.kind, scope: cfg.scope, attrs: cfg.negSrc.attrs });
    ver(cs, "orig", S, tOrig, { valid_from: "2020-01-01", asserted_at: "2019-12-01" }, 1);
    ver(cs, "rep", R, tRep, { valid_from: "2018-01-01", asserted_at: "2017-12-01" }, 2);
    ver(cs, "und", U, tUnd, { valid_from: "2018-01-01" }, 3);
    ver(cs, "neg", cfg.negSrc.uri, tNeg, { valid_from: "2010-01-01", asserted_at: "2010-01-01" }, 4);
    cs.edge(cfg.negSrc.edge, cfg.negSrc.uri, S, {
      ref: "neg_e", source: src, severity: 200, evidence: span("neg", 0, 20),
      valid_from: "2024-03-01", asserted_at: "2024-09-01", tier: "machine",
    });
  });
  let voidRef: VersionRef = { ref: "" };
  const b2 = await commitBatch(db, { producer: "alice", note: "amendment" }, (cs) => {
    ver(cs, "amend", S, tAmend, { valid_from: "2024-01-01", asserted_at: "2024-12-01" }, 5);
    voidRef = cs.void_version(R, { variant: "en", source: src, valid_from: "2023-01-01", asserted_at: "2022-11-15", tier: "machine" });
    const bad = new ChangeSet({ producer: "alice" });
    const v = bad.void_version(R, { source: src, tier: "machine" });
    bad.add("passages", { version: v, seq: 0, byte_start: 0, byte_len: 0 });
    assert.throws(() => bad.validate(), (e: unknown) => e instanceof NormaError && e.rule === "K15");
  });
  const vid = { ...b1.assigned!.versions, ...b2.assigned!.versions };
  const vOrig = vid["orig"]!, vAmend = vid["amend"]!, vRep = vid["rep"]!, vVoid = vid[voidRef.ref]!;
  const eNeg = b1.assigned!.edges["neg_e"]!;
  await approveAll(cfg.dbName, [vOrig, vAmend, vRep, vVoid, vid["und"]!, vid["neg"]!]);

  const any = { lifecycle: [...ANY_LIFE] };
  const A = "2024-05-01";
  const live = reader.at({ as_of: "2024-05-01", ...any });
  const bounded = live.at({ assertion_cutoff: A });
  const q: QueryOptions = { text: "notice of termination", vectors: { default: vec }, filter: { nodes: [S] } };

  const unb = await live.query(q);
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
  assert.equal(unb.has_warnings, true);

  const bnd = await bounded.query(q);
  assert.equal(bnd.context.assertion_cutoff, A);
  assert.equal(bnd.omitted.undated_versions, 0);
  assert.deepEqual(bnd.items.map((i) => i.version.version_id), [vOrig]);
  const origOut = bnd.items[0]!.version;
  assert.deepEqual([origOut.asserted_at, origOut.effective_from, origOut.effective_to], ["2019-12-01", "2020-01-01", null]);
  assert.deepEqual(bnd.items[0]!.treatment, []);
  assert.notEqual(bnd.request_sha256, unb.request_sha256);

  const early = await live.query({ ...q, as_of: "2023-06-01" });
  assert.deepEqual(early.items.map((i) => i.version.version_id), [vOrig]);
  assert.deepEqual([early.items[0]!.version.effective_from, early.items[0]!.version.effective_to], ["2020-01-01", "2024-01-01"]);
  assert.equal(early.items[0]!.version.valid_to, null, "valid_to stays as asserted");

  const nul = await bounded.at({ assertion_cutoff: null }).query(q);
  assert.equal(nul.request_sha256, unb.request_sha256, "null widens the cutoff");
  assert.equal(nul.result_sha256, unb.result_sha256);
  const kept = await bounded.at({ assertion_cutoff: UNSET }).query(q);
  assert.equal(kept.request_sha256, bnd.request_sha256, "UNSET keeps the cutoff");
  assert.equal((await bounded.query({ ...q, assertion_cutoff: null })).request_sha256, unb.request_sha256);

  const uq: QueryOptions = { ...q, filter: { nodes: [S, U] } };
  const uUnb = await live.query(uq);
  assert.equal(uUnb.omitted.undated_versions, 0);
  assert.ok(uUnb.items.some((i) => i.node.uri === U));
  const uBnd = await bounded.query(uq);
  assert.equal(uBnd.omitted.undated_versions, 1);
  assert.deepEqual(uBnd.items.map((i) => i.node.uri), [S]);
  const uFar = await live.query({ ...uq, assertion_cutoff: "2010-01-01" });
  assert.equal(uFar.omitted.undated_versions, 1, "counted even when every dated row is after the cutoff");
  assert.deepEqual(uFar.items, []);

  const rec = bnd.audit_record();
  assert.equal(rec.request.assertion_cutoff, A);
  const rt = JSON.parse(JSON.stringify(rec, (_k, v) => (typeof v === "bigint" ? Number(v) : v)));
  const rp = await reader.replay(rt);
  assert.equal(rp.match, true);
  assert.equal(rp.pack.context.assertion_cutoff, A);
  assert.deepEqual(rp.pack.items.map((i) => i.version.version_id), [vOrig]);
  const rpNull = await reader.replay(nul.audit_record());
  assert.equal(rpNull.match, true);
  assert.equal(rpNull.pack.request_sha256, unb.request_sha256);

  const lu = await live.lookup([S], { include_text: true });
  assert.equal(lu.context.assertion_cutoff, null);
  const luV = lu.results[0]!.versions;
  assert.deepEqual(luV.map((v) => v.version_id), [vAmend]);
  assert.deepEqual([luV[0]!.asserted_at, luV[0]!.effective_from, luV[0]!.effective_to, luV[0]!.text], ["2024-12-01", "2024-01-01", null, tAmend]);
  assert.equal(is_history_version(luV[0]!), false);
  const lb = await bounded.lookup([S], { include_text: true });
  assert.equal(lb.context.assertion_cutoff, A);
  assert.deepEqual(lb.results[0]!.versions.map((v) => [v.version_id, v.effective_from, v.effective_to]), [[vOrig, "2020-01-01", null]]);
  const le = await live.get(S, { as_of: "2023-06-01" });
  assert.deepEqual(le!.versions.map((v) => [v.version_id, v.effective_to]), [[vOrig, "2024-01-01"]]);

  const hu = await live.lookup([S, R], { history: true });
  const huS = hu.results[0]!.versions;
  assert.ok(huS.every(is_history_version));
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
  const hb = await bounded.lookup([S, R], { history: true });
  assert.equal(hb.context.assertion_cutoff, A);
  assert.deepEqual(hb.results[0]!.versions.map((v) => [v.version_id, v.effective]), [[vOrig, [{ from: "2020-01-01", to: null }]]]);
  const hbR = await reader.get(R, { history: true, assertion_cutoff: "2022-01-01", ...any });
  assert.deepEqual(hbR!.versions.map((v) => [v.version_id, v.void, v.effective]), [[vRep, false, [{ from: "2018-01-01", to: null }]]]);

  const rq: QueryOptions = { ...q, filter: { nodes: [R] } };
  assert.deepEqual((await live.query(rq)).items, []);
  const rqOld = await live.query({ ...rq, assertion_cutoff: "2022-01-01" });
  assert.deepEqual(rqOld.items.map((i) => i.version.version_id), [vRep]);
  const lr = await live.get(R);
  assert.ok(lr === null || lr.versions.length === 0);

  const sp = { byte_start: 0, byte_len: 15 };
  const txU = await live.text(vAmend, sp);
  assert.equal(txU.context.assertion_cutoff, null);
  assert.equal(txU.spans[0]!.text, tAmend.slice(0, 15));
  const txB = await bounded.text(vAmend, sp);
  assert.equal(txB.context.assertion_cutoff, A);
  assert.equal(txB.spans[0], null, "the amendment is not asserted by the cutoff");
  assert.equal((await bounded.text(vOrig, sp)).spans[0]!.text, tOrig.slice(0, 15));

  const trq = { direction: "in" as const, kinds: [cfg.negSrc.edge] };
  const trU = await live.traverse(S, trq);
  assert.equal(trU.context.assertion_cutoff, null);
  assert.deepEqual(trU.entries.map((e) => e.edge_id), [eNeg]);
  const st0 = trU.entries[0]!.state;
  assert.deepEqual([st0.valid_from, st0.valid_to, st0.asserted_at, st0.end_asserted_at], ["2024-03-01", null, "2024-09-01", null]);
  const trB = await bounded.traverse(S, trq);
  assert.equal(trB.context.assertion_cutoff, A);
  assert.deepEqual(trB.entries, []);

  await db.update_edge_state(eNeg, { valid_to: "2024-10-01", end_asserted_at: "2025-02-01" });
  const later = reader.at({ as_of: "2024-12-01", ...any });
  assert.deepEqual((await later.traverse(S, trq)).entries, []);
  const trEnd = await later.at({ assertion_cutoff: "2025-01-15" }).traverse(S, trq);
  assert.deepEqual(trEnd.entries.map((e) => [e.edge_id, e.state.valid_to, e.state.end_asserted_at]), [[eNeg, "2024-10-01", "2025-02-01"]]);

  const noNote = await db.batch({ producer: "alice" });
  const raw = new ChangeSet({ producer: "alice" });
  raw.add("state_changes", { target: { type: "version", id: vRep }, set: { valid_to: "2023-01-01" } });
  noNote.add_changeset(raw);
  const rj = await noNote.commit(POLL).catch((e: unknown) => e);
  assert.ok(rj instanceof NormaBatchRejectedError, String(rj));
  assert.equal(rj.batch.state, "rejected");
  assert.equal(rj.code, "invariant_violation");
  assert.ok(rj.details.some((d) => d.rule === "K13"), jsonText(rj.details));
  await assert.rejects(
    db.update_version_state(vRep, { valid_to: "2023-01-01", correction: "" }),
    (e: unknown) => e instanceof NormaError && e.rule === "K13" && e.status === null,
  );
  const corr = await db.update_version_state(vRep, { valid_to: "2023-01-01", correction: "valid_to entered open by the extractor" });
  assert.ok(corr.tx > b2.tx!);
  const rows = await db.changes({ from_tx: b2.tx!, limit: 1000 }).collect_all();
  assert.ok(rows.some((c) => c.op === "correct" && c.entity === "version" && c.id === vRep), "logged as correct");
  const hr = await reader.get(R, { history: true, ...any });
  assert.deepEqual(hr!.versions.map((v) => [v.version_id, v.valid_to]), [[vRep, "2023-01-01"], [vVoid, null]]);

  const ended = await commitBatch(db, { producer: "alice" }, (cs) => {
    cs.edge(cfg.negSrc.edge, cfg.negSrc.uri, R, {
      ref: "old", source: src, severity: 100,
      evidence: { version: { id: vid["neg"]! }, byte_start: 0, byte_len: 20 },
      valid_from: "2019-01-01", valid_to: "2020-01-01", asserted_at: "2019-01-01", end_asserted_at: "2019-12-15", tier: "machine",
    });
  });
  const eOld = ended.assigned!.edges["old"]!;
  const old = reader.at(any);
  const trOld = await old.traverse(R, { ...trq, as_of: "2019-06-01" });
  assert.deepEqual(trOld.entries.map((e) => [e.edge_id, e.state.valid_to, e.state.asserted_at, e.state.end_asserted_at]),
    [[eOld, "2020-01-01", "2019-01-01", "2019-12-15"]]);
  assert.deepEqual((await old.traverse(R, { ...trq, as_of: "2020-06-01" })).entries, []);
  const trOldB = await old.traverse(R, { ...trq, as_of: "2020-06-01", assertion_cutoff: "2019-06-01" });
  assert.deepEqual(trOldB.entries.map((e) => e.edge_id), [eOld], "an end asserted after the cutoff is ignored");
  assert.deepEqual((await old.traverse(R, { ...trq, as_of: "2019-06-01", assertion_cutoff: "2018-06-01" })).entries, []);

  assert.equal((await db.admin.verify()).passed, true);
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
    assert.equal((await admin.health()).ok, true);
    assert.equal((await admin.ready()).ok, true);

    const created = await admin.create_database({ name: "law", pack_toml: LEGAL_PACK });
    assert.equal(created["name"], "law");
    assert.equal((created["pack"] as { id: string }).id, "legal");
    const db = admin.database("law");
    const head = await db.snapshot();
    assert.equal(typeof head.context.tx, "bigint");
    assert.ok(BigInt(head.context.tx!) >= 1n);
    assert.equal((await db.admin.info()).pack.id, "legal");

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
    const j10 = { valid_from: "2010-05-01", tier: "machine" };
    const j20 = { valid_from: "2020-03-01", asserted_at: "2020-03-01", tier: "machine" };

    const st = await commitBatch(db, { producer: "alice", producer_version: "3.1", note: "seed" }, (cs) => {
      cs.node(S1, { kind: "statute_section", scope: "us/ny", attrs: { instrument: "lab" } });
      cs.node(S2, { kind: "statute_section", scope: "us/ny" });
      cs.node(S3, { kind: "statute_section", scope: "us/ny" });
      cs.node(TERM, { kind: "defined_term", scope: "us/ny" });
      cs.node(J0, { kind: "judgment", scope: "us/ny", attrs: { decision_date: "2010-05-01" } });
      cs.node(J1, { kind: "judgment", scope: "us/ny", attrs: { decision_date: "2020-03-01" } });
      cs.node(H1, { kind: "holding", scope: "us/ny" });
      const versions: Array<[string, string, string, Record<string, unknown>]> = [
        ["main", S1, tMain, { title: "Wage statements", ...m }],
        ["def", S2, tDef, m],
        ["exc", S3, tExc, m],
        ["j0", J0, tJ0, { valid_from: "2010-05-01" }],
        ["h1", H1, tH1, { evidence: [span("j0", 0, 12)], valid_from: "2010-05-01" }],
        ["j1", J1, tJ1, { valid_from: "2020-03-01" }],
      ];
      versions.forEach(([ref, node, text, extra], i) => {
        cs.version(node, {
          ref, variant: "en", text, source: `https://example.org${node}`, ...m, ...extra,
          passages: [{ vectors: { default: ref === "main" ? vecMain : unitVector(1000 + i, dim) } }],
        });
      });
      const e = "https://example.org/edges";
      cs.edge("uses_term", S1, TERM, { ref: "uses", source: e, ...m });
      cs.edge("defined_by", TERM, S2, { ref: "defby", source: e, ...m, evidence: span("def", at, 10), target_span: span("def", at, 40) });
      cs.edge("exception_to", S3, S1, { ref: "exc_to", source: e, ...m, evidence: span("exc", 0, 12) });
      cs.edge("decided_in", H1, J0, { ref: "dec", source: e, evidence: span("h1", 0, 15), ...j10 });
      cs.edge("overrules", J1, H1, { ref: "ovr", source: e, severity: 255, evidence: span("j1", 0, 40), ...j20 });
      cs.edge("invalidates", J1, S1, { ref: "inv", source: e, severity: 200, evidence: span("j1", 0, 73), ...j20 });
    });
    assert.equal(st.state, "committed");
    assert.equal(typeof st.tx, "bigint");
    const txSeed = st.tx!;
    const assigned = st.assigned!;
    const vidMain = assigned.versions["main"]!;
    assert.equal(typeof vidMain, "bigint");
    const eid = assigned.edges;
    for (const r of ["uses", "defby", "exc_to", "dec", "ovr", "inv"]) assert.equal(typeof eid[r], "bigint", r);

    const target = { type: "version" as const, id: vidMain };
    const own = await db.review(target, { verdict: "approve", apply: true });
    assert.equal(own.targets[0]!.verified, false);
    assert.equal(own.targets[0]!.remaining_approvals, 2);
    assert.equal(typeof own.tx, "bigint");
    const bob = server.client("bob").database("law");
    let out = await bob.review(target, { verdict: "approve", tier: "reviewed", note: "gazette", apply: true });
    assert.equal(out.targets[0]!.remaining_approvals, 1);
    assert.equal(out.targets[0]!.target_id, vidMain);
    out = await bob.review(target, { verdict: "approve", apply: true });
    assert.equal(out.targets[0]!.verified, false, "the same reviewer twice is not two approvals");
    out = await server.client("carol").database("law").review(target, { verdict: "approve", tier: "reviewed", apply: true });
    assert.equal(out.targets[0]!.verified, true);
    await rejects(reader.review(target, { verdict: "approve" }), 403, "forbidden");

    const view = reader.at({ as_of: AS_OF, lifecycle: [...ANY_LIFE] });
    const q: QueryOptions = {
      text: "written wage statement",
      vectors: { default: blend(vecMain, unitVector(7, dim), 0.2) },
      filter: { nodes: [S1] },
    };
    const pack = await view.query(q);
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
    assert.equal(pack.explain, null);
    assert.equal(pack.needs_verification, true);
    assert.equal(pack.has_warnings, true);
    assert.ok(pack.contains(S1, vidMain));
    assert.ok(pack.contains(S2), "attached entries count");
    const ctx = pack.format_context();
    assert.ok(ctx.startsWith(`NormaDB evidence | tx ${pack.context.tx} |`), ctx);
    assert.ok(ctx.includes(tMain) && ctx.includes("[A1]"), ctx);

    const ex = await view.query({ ...q, explain: true });
    assert.ok(ex.explain, "explain report");
    assert.equal(ex.result_sha256, pack.result_sha256, "explain is outside result_sha256");
    assert.equal(Object.keys(ex).includes("explain"), false, "explain is not a pack field");

    const early = await view.query({ ...q, as_of: "2015-01-01" });
    assert.deepEqual(early.items[0]!.treatment, []);

    const record = pack.audit_record();
    const roundTripped = JSON.parse(JSON.stringify(record, (_k, v) => (typeof v === "bigint" ? Number(v) : v)));
    const replay = await reader.replay(roundTripped);
    assert.equal(replay.match, true);
    assert.equal(replay.pack.result_sha256, pack.result_sha256);
    assert.equal(replay.pack.request_sha256, pack.request_sha256);
    assert.equal(replay.pack.replay.level, "exact");
    assert.equal(Object.keys(replay.pack).includes("match"), false, "match is not part of the pack");
    const replay2 = await db.replay(record);
    assert.equal(replay2.match, true);
    const mismatch = await reader.replay({ ...record, expect_result_sha256: "00".repeat(32) });
    assert.equal(mismatch.match, false);
    await rejects(reader.replay({ ...record, labels: ["group:secret"] }), 403, "forbidden");

    const lk = await view.lookup([S1, "/us/ny/lab/none"], { history: true, include_text: true });
    assert.equal(lk.results[1], null);
    assert.equal(lk.results[0]!.node.uri, S1);
    assert.equal(lk.results[0]!.versions[0]!.version_id, vidMain);
    assert.equal(lk.results[0]!.versions[0]!.text, tMain);
    assert.equal(await view.get("/us/ny/lab/none"), null);
    const tx = await view.text(vidMain, { byte_start: 3, byte_len: 8 });
    assert.equal(tx.spans[0]!.text, "employee");
    const tr = await view.traverse(S1, { direction: "in", kinds: ["exception_to", "invalidates"], limit: 10 });
    assert.deepEqual(tr.entries.map((e) => e.kind).sort(), ["exception_to", "invalidates"]);
    assert.ok(tr.entries.every((e) => typeof e.edge_id === "bigint"));
    const first = await view.traverse(S1, { direction: "out", limit: 1 });
    assert.deepEqual(first.entries.map((e) => e.kind), ["uses_term"]);
    if (first.next_cursor) {
      const next = await view.traverse(S1, { direction: "out", limit: 1, cursor: first.next_cursor });
      assert.deepEqual(next.entries, []);
    }

    const ch = await reader.changes({ from_tx: 0, limit: 1000 }).collect_all();
    assert.ok(ch.some((c) => c.op === "add" && c.entity === "version" && c.id === vidMain));
    assert.ok(ch.some((c) => c.op === "review"));
    const paged = await reader.changes({ from_tx: 0, limit: 2 }).collect_all();
    assert.deepEqual(paged.map((c) => [c.tx, c.op, c.id]), ch.map((c) => [c.tx, c.op, c.id]), "auto-paging sees every row");
    const auditRows = await db.changes({ from_tx: 0, limit: 1000 }).collect_all();
    assert.ok(auditRows.length >= ch.length);
    const headTx = (await reader.snapshot()).context.tx!;
    assert.deepEqual(await reader.changes({ from_tx: headTx }).collect_all(), []);
    const upToSeed = await db.at({ tx: txSeed }).changes({ from_tx: 0 }).collect_all();
    assert.ok(upToSeed.length > 0 && upToSeed.every((c) => c.tx <= txSeed), "a pinned view stops at its tx");

    const pin = await db.pin({ pin_id: "audit-2026-q4", tx: txSeed, reason: "regulatory audit", expires_at: null });
    assert.equal(pin.pin_id, "audit-2026-q4");
    assert.equal(pin.tx, txSeed);
    assert.ok((await db.admin.pins()).some((p) => p.pin_id === "audit-2026-q4"));
    assert.ok(pin.tables().includes("versions"));
    const vfiles = pin.parquet_files("versions");
    assert.ok(vfiles.length > 0 && vfiles.every((f) => f.endsWith(".parquet")));
    assert.ok(pin.parquet_files("versions", "s3://bucket/root/").every((f) => f.startsWith("s3://bucket/root/") && !f.includes("root//")));
    const manifest = await db.admin.manifest(txSeed);
    assert.equal(manifest.tx, txSeed);
    await pin.release();
    await pin.release();
    assert.ok(!(await db.admin.pins()).some((p) => p.pin_id === "audit-2026-q4"));
    const headPin = await db.pin({ reason: "export" });
    assert.ok(headPin.pin_id.startsWith("sdk-"));
    assert.equal(headPin.tx, BigInt(headTx));
    await headPin.release();
    await rejects(reader.admin.view(txSeed), 403);
    await rejects(reader.admin.manifest(txSeed), 403);
    await rejects(reader.admin.pins(), 403);
    await rejects(reader.pin({ reason: "nope" }), 403);

    const S4 = "/us/ny/lab/s204";
    const t4 = "Holiday pay accrues monthly for seasonal workers.";
    const fill4 = (cs: ChangeSet): VersionRef => {
      cs.node(S4, { kind: "statute_section", scope: "us/ny" });
      return cs.version(S4, { variant: "en", text: t4, source: "https://example.org/204", ...m,
        passages: [{ vectors: { default: unitVector(204, dim) } }] });
    };
    const ob = await db.batch({ producer: "overlay-test" });
    const ocs = new ChangeSet({ producer: "overlay-test" });
    fill4(ocs);
    ob.add_changeset(ocs);
    const built = await ob.build(POLL);
    assert.equal(built.state, "open");
    assert.equal(built["overlay_ready"], true);
    const op = await reader.with_overlay(ob.batch_id).query("holiday seasonal", { as_of: AS_OF, lifecycle: [...ANY_LIFE] });
    assert.equal(op.replay.level, "overlay");
    assert.equal(op.context.overlay, ob.batch_id);
    assert.equal(op.items[0]!.node.uri, S4);
    await rejects(reader.replay(op.audit_record()), 400, "invalid_request");
    await ob.discard();

    const settings = await db.admin.update_settings({ hidden_context: "flag", compaction: { fanout: 4 } });
    assert.equal((settings["settings"] as Record<string, unknown>)["hidden_context"], "flag");
    assert.equal((await db.admin.settings())["hidden_context"], "flag");
    const up = await db.admin.update_pack(LEGAL_PACK.replace('version = "1.0.0"', 'version = "1.0.1"'));
    assert.equal((up["pack"] as { version: string }).version, "1.0.1");
    let v4ref: VersionRef = { ref: "" };
    const b2 = await commitBatch(db, { producer: "statute-extractor" }, (cs) => {
      v4ref = fill4(cs);
    });
    const vid4 = b2.assigned!.versions[v4ref.ref]!;
    const comp = await db.admin.compact({ all: true });
    assert.equal(comp["compacted"], true);
    assert.ok((comp["removed_segments"] as unknown[]).length >= 2);
    const rep = await db.admin.verify();
    assert.equal(rep.passed, true, jsonText(rep));
    assert.equal(rep.checks.length, 5);
    assert.equal((await reader.replay(record)).match, true, "replay still exact after compaction");

    const rb = await db.admin.rollback([b2.batch_id], { purge: false, reason: "bad extraction" });
    assert.equal(typeof rb.tx, "bigint");
    const er = await db.erase({ type: "version", id: vid4 }, { reason: "gdpr request", immediate: false });
    assert.ok(er.tx! > rb.tx!);
    await rejects(reader.erase({ type: "version", id: vidMain }, { reason: "nope" }), 403);
    assert.equal((await db.admin.verify(["chain", "files"])).passed, true);
  });

  liveTest("clinical pack end to end", async () => {
    const admin = server.client("admin");
    await admin.create_database({ name: "clinic", pack_toml: CLINICAL_PACK });
    const db = admin.database("clinic");
    assert.equal((await db.admin.info()).pack.id, "clinical");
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

    const st = await commitBatch(db, { producer: "label-extractor", producer_version: "2.0" }, (cs) => {
      cs.node(DOSING, { kind: "label_section", scope: "us" });
      cs.node(BOXED, { kind: "label_section", scope: "us" });
      cs.node(WARF, { kind: "substance", scope: "us", attrs: { inn: "warfarin" } });
      cs.node(CI, { kind: "contraindication", scope: "us" });
      cs.node(TRIAL, { kind: "trial_result", scope: "us", attrs: { registry_id: "NCT000001" } });
      cs.node(COMM, { kind: "safety_communication", scope: "us" });
      const rows: Array<[string, string, string, Record<string, unknown>]> = [
        ["dose", DOSING, tDose, {}],
        ["boxed", BOXED, tBoxed, {}],
        ["ci", CI, tCi, { evidence: [span("boxed", 0, 22)] }],
        ["trial", TRIAL, tTrial, { evidence: [span("boxed", 0, 9)] }],
        ["comm", COMM, tComm, late],
      ];
      rows.forEach(([ref, node, text, extra], i) => {
        cs.version(node, { ref, variant: "en", text, source, ...m, ...extra,
          passages: [{ vectors: { default: ref === "dose" ? vecDose : unitVector(500 + i, dim) } }] });
      });
      cs.edge("about_substance", DOSING, WARF, { ref: "d_about", source, ...m });
      cs.edge("about_substance", BOXED, WARF, { ref: "b_about", source, ...m });
      cs.edge("boxed_warning_for", BOXED, WARF, { ref: "bw", source, ...m, evidence: span("boxed", 0, 22) });
      cs.edge("about_substance", CI, WARF, { ref: "ci_about", source, ...m });
      cs.edge("contraindicated_with", CI, WARF, { ref: "ci_with", source, ...m, evidence: span("ci", 0, 30) });
      cs.edge("supported_by", CI, TRIAL, { ref: "ci_sup", source, ...m, evidence: span("ci", 0, 8) });
      cs.edge("withdraws", COMM, DOSING, { ref: "wd", source, ...late, severity: 200, evidence: span("comm", 0, 26) });
    });
    assert.equal(st.state, "committed");
    const eid = st.assigned!.edges;

    for (const who of ["bob", "carol"] as const) {
      const out = await server.client(who).database("clinic").review({ type: "edge", id: eid["bw"]! }, { verdict: "approve", apply: true });
      assert.equal(out.targets[0]!.verified, who === "carol");
    }

    const reader = server.client("reader").database("clinic").at({ as_of: AS_OF, lifecycle: [...ANY_LIFE] });
    const q: QueryOptions = {
      text: "warfarin dosing INR",
      vectors: { default: blend(vecDose, unitVector(9, dim), 0.2) },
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

    const replay = await reader.replay(pack.audit_record());
    assert.equal(replay.match, true);
    assert.equal(replay.pack.result_sha256, pack.result_sha256);
    const early = await reader.query({ ...q, as_of: "2022-01-01" });
    assert.deepEqual(early.items[0]!.treatment, []);
    assert.equal((await db.admin.verify()).passed, true);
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

  liveTest("errors carry status, code and request ID", async () => {
    const missing = await rejects(server.client("admin").database("missing-db").snapshot(), 404, "not_found");
    assert.ok(missing.request_id, "request ID from the response");
    await rejects(server.client("reader").create_database({ name: "nope", pack_toml: LEGAL_PACK }), 403, "forbidden");
    await rejects(new NormaClient({ base_url: server.url, token: "bad" }).database("x").snapshot(), 401, "unauthenticated");
    await server.client("admin").create_database({ name: "errs", pack_toml: LEGAL_PACK });
    const db = server.client("admin").database("errs");
    await rejects(db.admin.compact({ segment_ids: ["zz"] }), 400, "invalid_request");
    const raw = await db.with_raw_response.lookup(["/none"]);
    assert.equal(raw.data.results[0], null);
    assert.ok(raw.request_id);
    assert.equal(typeof raw.tx, "bigint");
  });

  liveTest("only the creator withdraws a proposal; a reviewer's rejection records a review", async () => {
    await server.client("admin").create_database({ name: "withdrawals", pack_toml: LEGAL_PACK });
    const [wanda, walt, rex] = (["wanda", "walt", "rex"] as const).map((w) => server.client(w).database("withdrawals"));
    const propose = async (uri: string) => {
      const cs = new ChangeSet({ producer: "drafting-desk" });
      cs.node(uri, { kind: "guidance", scope: "us/ny" });
      const v = cs.version(uri, { text: "Employers shall post the notice.", source: { uri: `https://example.org${uri}`, producer: "drafting-desk" },
        tier: "machine", valid_from: "2020-01-01" });
      return (await wanda!.mutate(cs)).version(v).id;
    };
    const reviewsOf = async (uri: string) => {
      const got = await rex!.get(uri, { as_of: "2024-06-01", lifecycle: ["rejected"], include_reviews: true });
      return got!.versions[0]!.reviews!.map((r) => [r.principal, r.verdict, r.tx]);
    };
    const a = await propose("/g/a");
    const refused = await rejects(walt!.withdraw_version(a, { note: "not mine" }), 403, "forbidden");
    assert.deepEqual([refused.rule, refused.param], ["reject_needs_review", "set.lifecycle"]);
    await wanda!.withdraw_version(a, { note: "superseded draft" });
    assert.deepEqual(await reviewsOf("/g/a"), []);
    const b = await propose("/g/b");
    const out = await rex!.withdraw_version(b);
    assert.deepEqual(await reviewsOf("/g/b"), [["rex", "reject", out.tx]]);
  });

  liveTest("system of record: interactive writes, drafts, sync, lifecycle", async () => {
    const admin = server.client("admin");
    const created = await admin.create_database({ name: "sor", pack_toml: LEGAL_PACK, start_committer: true });
    assert.equal(created["name"], "sor");
    const listed = await admin.list_databases({ prefix: "so" }).collect_all();
    assert.ok(listed.some((d) => d.name === "sor"), jsonText(listed));
    const all: string[] = [];
    for await (const d of admin.list_databases({ limit: 1 })) all.push(d.name);
    assert.ok(all.includes("sor") && all.length >= 2, jsonText(all));
    const db = admin.database("sor");
    const info = await db.admin.info();
    assert.equal(info.pack.id, "legal");
    assert.ok(info.tx >= 1n);

    const bob = server.client("bob").database("sor");
    const carol = server.client("carol").database("sor");
    const [s1, s2, s3, instr] = ["/us/ny/lab/s301", "/us/ny/lab/s302", "/us/ny/lab/s303", "/us/ny/lab"] as const;
    const src = (u: string) => ({ uri: `https://example.org${u}`, producer: "extractor" });
    const m = { tier: "machine", valid_from: "2020-01-01" };
    const seed = new ChangeSet({ producer: "extractor" });
    seed.node(s1, { kind: "statute_section", scope: "us/ny" });
    seed.node(instr, { kind: "instrument", scope: "us/ny" });
    const r1 = seed.version(s1, { text: "Employers shall pay wages at least monthly.", source: src(s1), ...m,
      passages: [{ vectors: { default: unitVector(301, 1024) } }] });
    const re1 = seed.edge("part_of", s1, instr, { source: src(s1), ...m });
    const out = await db.mutate(seed, { idempotency_key: "sor-seed" });
    assert.equal(out.idempotent_replay, false);
    const { id: v1, state_hash: h1 } = out.version(r1);
    const e1 = out.edge(re1).id;
    assert.ok(h1);
    const replay = await db.mutate(seed, { idempotency_key: "sor-seed" });
    assert.equal(replay.idempotent_replay, true);
    assert.equal(replay.tx, out.tx);
    const seedBatch = idempotency_batch_id("alice", "sor-seed");
    assert.equal(out.batch_id, seedBatch);
    const keyed = (await db.scan({ lifecycle: [...ANY_LIFE], include_batch_id: true, include_committed_at: true }).collect_all())
      .filter((r) => r.version.batch_id === seedBatch);
    assert.deepEqual(keyed.map((r) => r.version.version_id), [v1]);
    assert.equal(typeof keyed[0]!.version.committed_at, "bigint");
    const keyedEdges = await db.scan({ target: "edges", lifecycle: [...ANY_LIFE], include_batch_id: true, include_created_by: true }).collect_all();
    assert.deepEqual(keyedEdges.map((r) => [r.edge.edge_id, r.edge.batch_id, r.edge.created_by]), [[e1, seedBatch, "alice"]]);
    const adds = (await db.changes({ from_tx: 0, include_created_by: true }).collect_all()).filter((c) => c.batch_id === seedBatch && c.op === "add");
    assert.ok(adds.some((c) => c.entity === "version" && c.id === v1 && c.created_by === "alice"), jsonText(adds));

    const now = db.at({ as_of: "2024-06-01", lifecycle: [...ANY_LIFE] });
    const lv = (await now.get(s1))!.versions[0]!;
    assert.equal(lv.version_id, v1);
    assert.equal(lv.state_hash, h1);

    const one = new ChangeSet({ producer: "extractor" });
    one.node(s2, { kind: "statute_section", scope: "us/ny" });
    const r2 = one.version(s2, { variant: "en", text: "Overtime is paid at time and a half.", source: src(s2), ...m });
    const cv = await db.mutate(one);
    const v2 = cv.version(r2).id;
    assert.ok(cv.tx > out.tx);
    assert.equal((await db.mutate(one)).idempotent_replay, false, "each call gets its own key");

    const patch = { valid_to: "2030-01-01", expect_state_hash: h1 };
    const patched = await db.update_version_state(v1, patch);
    const h2 = patched.state_hashes.versions[String(v1)]!;
    assert.notEqual(h2, h1);
    await rejects(db.update_version_state(v1, patch), 409, "conflict");

    const target = { type: "version" as const, id: v1 };
    const review = { verdict: "approve" as const, expect_state_hash: h2, apply: true, idempotency_key: "sor-review-bob" };
    const first = await bob.review(target, review);
    assert.equal(first.idempotent_replay, false);
    assert.equal(first.targets[0]!.verified, false);
    const again = await bob.review(target, review);
    assert.equal(again.idempotent_replay, true);
    assert.equal(again.tx, first.tx);
    const done = await carol.review(target, { verdict: "approve", apply: true });
    assert.equal(done.targets[0]!.verified, true, jsonText(done));
    const edgeOk = await bob.review({ type: "edge", id: e1 }, { verdict: "approve", apply: true, idempotency_key: "sor-edge-bob" });
    assert.equal(edgeOk.targets[0]!.verified, true, jsonText(edgeOk));

    const retracted = await db.retract_version(v1, { note: "repealed" });
    assert.ok(retracted.tx > done.tx);
    await db.retract_edge(e1, { idempotency_key: "sor-re" });
    const gone = await db.get(s1, { as_of: "2024-06-01", lifecycle: ["retracted"] });
    assert.equal(gone!.versions[0]!.lifecycle, "retracted");

    const erase = [{ type: "version" as const, id: v2 }, { reason: "duplicate", idempotency_key: "sor-erase" }] as const;
    const eFirst = await db.erase(...erase);
    assert.equal(eFirst["idempotent_replay"], false);
    const eAgain = await db.erase(...erase);
    assert.equal(eAgain["idempotent_replay"], true);
    assert.equal(eAgain.tx, eFirst.tx);

    const payload = (text: string): ChangeSet => {
      const cs = new ChangeSet({ producer: "extractor" });
      cs.node(s3, { kind: "statute_section", scope: "us/ny" });
      cs.version(s3, { ref: "d1", variant: "en", text, source: src(s3), ...m, passages: [{}] });
      return cs;
    };
    const draft = await db.drafts.create(payload("Rest breaks (draft)"));
    assert.equal(draft.draft_rev, 1);
    assert.ok((await db.drafts.list()).some((d) => d.draft_id === draft.draft_id));
    const saved = await db.drafts.update(draft.draft_id, payload("Rest breaks of thirty minutes."), { expect_rev: 1 });
    assert.equal(saved.draft_rev, 2);
    await rejects(db.drafts.update(draft.draft_id, payload("stale"), { expect_rev: 1 }), 409, "conflict");
    assert.equal((await db.drafts.get(draft.draft_id)).payload.nodes?.[0]?.uri, s3);
    const preview = await db.drafts.preview(draft.draft_id);
    assert.equal(preview.valid, true, jsonText(preview));
    const submitted = await db.drafts.submit(draft.draft_id);
    assert.equal(submitted.draft_deleted, true);
    assert.equal(typeof submitted.version("d1").id, "bigint");
    await rejects(db.drafts.get(draft.draft_id), 404, "not_found");

    const item = (uri: string, text: string) => ({ uri, kind: "statute_section", scope: "us/ny", variant: "en", text, source: src(uri), state: m });
    const s310 = "/us/ny/lab/s310";
    const synced = await db.sync([item(s310, "Synced text.")], { mode: "upsert", idempotency_key: "sor-sync" });
    assert.equal(synced.counts.versions_added, 1, jsonText(synced));
    assert.notEqual(synced.tx, null);
    assert.ok(synced.assigned.versions[`${s310}#en`] !== undefined);
    const unchanged = await db.sync([item(s310, "Synced text.")], { mode: "upsert" });
    assert.equal(unchanged.counts.versions_unchanged, 1, jsonText(unchanged));
    const dry = await db.sync([item(s310, "Changed text.")], { mode: "upsert", dry_run: true });
    assert.equal(dry.dry_run, true);
    assert.equal(dry.tx, null);
    const bulk = await db.sync([item("/us/ny/lab/s311", "Bulk synced.")], { mode: "upsert", bulk: true });
    assert.equal(bulk.counts.versions_added, 1, jsonText(bulk));

    const storage = `file://${join(server.dir, "data", "sor")}`;
    assert.equal((await admin.unmount_database("sor")).unmounted, true);
    const mounted = await admin.mount_database("sor", { storage });
    assert.equal(mounted.mounted, true);
    assert.equal(mounted.already_mounted, false);
    assert.ok(mounted.tx >= (bulk.tx ?? 0n));
    assert.equal((await admin.mount_database("sor", { storage })).already_mounted, true);
    const deleted = await admin.delete_database("sor");
    assert.equal(deleted.deleted, true);
    assert.equal(deleted.data_deleted, false);
    await rejects(admin.unmount_database("sor"), 404, "not_found");
  });
});
