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
  NormaClient,
  NormaError,
  utf8_byte_length,
  type Lifecycle,
  type NormaErrorCode,
} from "../src/index.ts";

interface SeedNode {
  uri: string;
  kind: string;
  scope: string;
}

interface SeedSource {
  uri: string;
  producer: string;
}

interface SeedVersion {
  ref: string;
  variant: string;
  title: string;
  text: string;
  byte_len: number;
  valid_from: string;
  asserted_at: string;
  tier: string;
  source: SeedSource;
}

interface SeedPassage {
  seq: number;
  byte_start: number;
  byte_len: number;
}

interface SeedFixture {
  idempotency_key: string;
  node: SeedNode;
  version: SeedVersion;
  passage: SeedPassage;
}

interface QueryFixture {
  text: string;
  top_k: number;
}

interface ErrorCaseFixture {
  name: string;
  operation: "query" | "lookup" | "compact" | "update_version_state" | "mutate_state_change";
  database: string;
  status: number;
  code: NormaErrorCode;
  rule?: string | null;
  param?: string | null;
  segment_ids?: string[];
  valid_to?: string;
}

interface ContractFixture {
  contract: string;
  database: string;
  pack_path: string;
  pack_id: string;
  producer: string;
  api_version: string;
  lifecycle: Lifecycle[];
  as_of: string;
  assertion_cutoff: string;
  seed: SeedFixture;
  query: QueryFixture;
  errors: ErrorCaseFixture[];
}

const HERE = dirname(fileURLToPath(import.meta.url));
const REPO = resolve(HERE, "../../..");
const NORMAD = process.env["NORMAD_BIN"] ?? join(REPO, "target", "debug", "normad");
const HAVE_NORMAD = existsSync(NORMAD);
const FIXTURE = JSON.parse(
  readFileSync(join(REPO, "conformance", "http-contract", "fixtures.json"), "utf8"),
) as ContractFixture;
const TOKEN = "admin-token";
const TIMEOUT_MS = 120_000;
const isBun = typeof (globalThis as { Bun?: unknown }).Bun !== "undefined";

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
    this.dir = mkdtempSync(join(tmpdir(), "normad-contract-ts-"));
    const port = await freePort();
    this.url = `http://127.0.0.1:${port}`;
    const toml =
      `[[tokens]]\ntoken = "${TOKEN}"\nprincipal = "alice"\nprincipal_class = "human"\n` +
      `databases = ["*"]\npermissions = ["read", "write", "review", "admin", "erase", "audit"]\n`;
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

  client(): NormaClient {
    return new NormaClient({ base_url: this.url, token: TOKEN, timeout_ms: 60_000 });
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

async function expectApiError(p: Promise<unknown>, expected: ErrorCaseFixture): Promise<void> {
  const label = expected.name;
  try {
    await p;
  } catch (e) {
    assert.ok(e instanceof NormaError, `${label}: expected NormaError, got ${String(e)}`);
    assert.equal(e.status, expected.status, `${label}: status`);
    assert.equal(e.code, expected.code, `${label}: code`);
    if (expected.rule !== undefined) assert.equal(e.rule, expected.rule, `${label}: rule`);
    if (expected.param !== undefined) assert.equal(e.param, expected.param, `${label}: param`);
    return;
  }
  assert.fail(`${label}: expected HTTP ${expected.status} ${expected.code}`);
}

const server = new NormadServer();

async function runContract(): Promise<void> {
  const fixture = FIXTURE;
  assert.equal(fixture.contract, "http-v1");
  const packToml = readFileSync(join(REPO, fixture.pack_path), "utf8");
  const admin = server.client();
  const created = await admin.create_database({
    name: fixture.database,
    pack_toml: packToml,
    start_committer: true,
  });
  assert.equal(created["name"], fixture.database);
  const createdPack = created["pack"] as { id?: string } | undefined;
  assert.equal(createdPack?.id, fixture.pack_id);
  const db = admin.database(fixture.database);

  const txBefore = (await db.snapshot()).context.tx!;
  assert.ok(BigInt(txBefore) >= 1n);
  assert.equal((await db.admin.info()).pack.id, fixture.pack_id);

  const seed = fixture.seed;
  const node = seed.node;
  const version = seed.version;
  const passage = seed.passage;
  const source = version.source;
  const changes = new ChangeSet({ producer: fixture.producer });
  changes.node(node.uri, { kind: node.kind, scope: node.scope });
  const ref = changes.version(node.uri, {
    ref: version.ref,
    variant: version.variant,
    title: version.title,
    text: version.text,
    source: { uri: source.uri, producer: source.producer },
    tier: version.tier,
    valid_from: version.valid_from,
    asserted_at: version.asserted_at,
    passages: [{ byte_start: passage.byte_start, byte_len: passage.byte_len }],
  });
  assert.equal(passage.seq, 0);
  const first = await db.mutate(changes, { idempotency_key: seed.idempotency_key });
  assert.equal(first.idempotent_replay, false);
  assert.ok(first.tx > BigInt(txBefore));
  const handle = first.version(ref);
  assert.equal(typeof handle.id, "bigint");
  assert.ok(handle.state_hash);
  const versionId = handle.id;
  const stateHash = handle.state_hash;

  const txAfter = (await db.snapshot()).context.tx!;
  assert.ok(BigInt(txAfter) >= first.tx);
  const again = await db.mutate(changes, { idempotency_key: seed.idempotency_key });
  assert.equal(again.idempotent_replay, true);
  assert.equal(again.tx, first.tx);
  assert.equal(again.version(ref).id, versionId);
  assert.equal((await db.snapshot()).context.tx, txAfter);

  const asOf = fixture.as_of;
  const cutoff = fixture.assertion_cutoff;
  const lifecycle = fixture.lifecycle;
  const view = db.at({ as_of: asOf, assertion_cutoff: cutoff, lifecycle });

  const looked = await view.lookup([node.uri], { include_text: true });
  assert.equal(looked.context.as_of, asOf);
  assert.equal(looked.context.assertion_cutoff, cutoff);
  assert.equal(looked.results.length, 1);
  const entry = (await view.get(node.uri, { include_text: true }))!;
  assert.deepEqual(entry, looked.results[0]);
  assert.equal(entry.node.uri, node.uri);
  assert.equal(entry.versions.length, 1);
  const found = entry.versions[0]!;
  assert.equal(found.version_id, versionId);
  assert.equal(found.variant, version.variant);
  assert.equal(found.title, version.title);
  assert.equal(found.valid_from, version.valid_from);
  assert.equal(found.asserted_at, version.asserted_at);
  assert.equal(found.lifecycle, "proposed");
  assert.equal(found.tier, version.tier);
  assert.equal(found.source.uri, source.uri);
  assert.equal(found.source.producer, source.producer);
  assert.equal(found.state_hash, stateHash);
  assert.equal(found.text, version.text);

  const fetched = await view.text(versionId, { byte_start: passage.byte_start, byte_len: passage.byte_len });
  assert.equal(fetched.context.as_of, asOf);
  assert.equal(fetched.spans.length, 1);
  const span = fetched.spans[0]!;
  assert.equal(span.span.version_id, versionId);
  assert.equal(span.span.byte_start, passage.byte_start);
  assert.equal(span.span.byte_len, passage.byte_len);
  assert.equal(span.text, version.text);
  assert.equal(utf8_byte_length(span.text), version.byte_len);

  const pack = await view.query(fixture.query.text, {
    filter: { nodes: [node.uri] },
    top_k: fixture.query.top_k,
  });
  assert.equal(pack.normadb, fixture.api_version);
  assert.equal(pack.context.as_of, asOf);
  assert.equal(pack.context.assertion_cutoff, cutoff);
  assert.equal(pack.items.length, 1);
  assert.ok(pack.contains(node.uri, versionId));
  const item = pack.items[0]!;
  assert.equal(item.node.uri, node.uri);
  assert.equal(item.version.version_id, versionId);
  assert.equal(item.version.lifecycle, "proposed");
  const replay = await db.replay(pack.audit_record());
  assert.equal(replay.match, true);
  assert.equal(replay.pack.result_sha256, pack.result_sha256);

  const queryText = fixture.query.text;
  for (const errorCase of fixture.errors) {
    const target = admin.database(errorCase.database).at({ as_of: asOf, lifecycle });
    const targetDb = admin.database(errorCase.database);
    if (errorCase.operation === "query") {
      await expectApiError(target.query(queryText), errorCase);
    } else if (errorCase.operation === "lookup") {
      await expectApiError(target.lookup([node.uri]), errorCase);
    } else if (errorCase.operation === "compact") {
      await expectApiError(targetDb.admin.compact({ all: false, segment_ids: errorCase.segment_ids ?? [] }), errorCase);
    } else if (errorCase.operation === "update_version_state") {
      await expectApiError(targetDb.update_version_state(versionId, { valid_to: errorCase.valid_to ?? null }), errorCase);
    } else if (errorCase.operation === "mutate_state_change") {
      const change = new ChangeSet({ producer: fixture.producer });
      change.add("state_changes", { target: { type: "version", id: versionId }, set: { valid_to: errorCase.valid_to ?? null } });
      await expectApiError(targetDb.mutate(change), errorCase);
    } else {
      assert.fail("unknown error operation");
    }
  }
}

describe("http contract", () => {
  before(async () => {
    if (HAVE_NORMAD) await server.start();
  });
  after(async () => {
    await server.stop();
  });

  liveTest("shared fixture executes identically across SDKs", async () => {
    await runContract();
  });
});
