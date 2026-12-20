import { describe, test } from "./harness.ts";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

import { EvidencePack, parse_norma_json, type EvidencePackData } from "../src/index.ts";
import { PACK_JSON } from "./mock-server.ts";

const node = (uri: string) => ({ uri, node_id: 1, kind: "k", scope: "s", authority: 1, redirected_from: [] });
const version = (id: number | bigint, extra: Record<string, unknown> = {}) => ({
  version_id: BigInt(id),
  variant: "en",
  title: null,
  valid_from: "2019-01-01",
  valid_to: null,
  asserted_at: null,
  effective_from: "2019-01-01",
  effective_to: null,
  lifecycle: "verified",
  tier: "reviewed",
  flags: [],
  text_sha256: "x",
  source: { uri: "https://gazette.example/201", producer: "p" },
  ...extra,
});
const scores = { final: 1n, base: 1n, rrf: 1n, channels: {} };

function pack(over: Partial<EvidencePackData> = {}): EvidencePack {
  const data = {
    normadb: "0.1",
    context: { db_id: "d", tx: 9007199254740993n, manifest_sha256: "m", pack: { id: "legal", version: "1.0.0", sha256: "s" }, as_of: "2024-03-01", assertion_cutoff: null, lifecycle: ["verified"], min_tier: null, labels_sha256: "l", overlay: null },
    request_sha256: "r",
    replay: { level: "exact", token: "t" },
    items: [],
    attached: [],
    omitted: { items: [], closure: [], undated_versions: 0 },
    budget: { max_bytes: 10, used_bytes: 1 },
    result_sha256: "ff",
    ...over,
  } as EvidencePackData;
  return new EvidencePack(data, { query: { text: "q" } });
}

const FULL = pack({
  context: { db_id: "d", tx: 42n, manifest_sha256: "m", pack: { id: "legal", version: "1.0.0", sha256: "s" }, as_of: "2024-03-01", assertion_cutoff: "2024-05-01", lifecycle: ["verified"], min_tier: null, labels_sha256: "l", overlay: null },
  items: [
    {
      rank: 2,
      node: node("/us/ny/lab/s202"),
      version: version(8, { variant: "es", valid_from: null, effective_from: null, tier: null, source: { uri: "src2", producer: "p" } }),
      passages: [{ seq: 0, span: { byte_start: 0, byte_len: 3 }, text: "uno", truncated: false }],
      scores,
      verification_required: false,
      reasons: [],
      treatment: [],
      closure: [],
      variants: [],
      restricted_context_omitted: true,
    },
    {
      rank: 1,
      node: node("/us/ny/lab/s201"),
      version: version(9007199254740995n, { valid_to: "2030-01-01", effective_to: "2024-01-01", source: { uri: "https://gazette.example/201", locator: "p. 14", producer: "p" } }),
      passages: [
        { seq: 1, span: { byte_start: 10, byte_len: 5 }, text: "second", truncated: true },
        { seq: 0, span: { byte_start: 0, byte_len: 9 }, text: "first line\nsecond line", truncated: false },
      ],
      scores,
      verification_required: true,
      reasons: ["negative_treatment", "context_omitted"],
      treatment: [
        { edge_id: 5n, kind: "invalidates", category: 3, severity: 200, valid_from: null, valid_to: null, asserted_at: null, end_asserted_at: null, from: { uri: "/j/2020-7", kind: "judgment", version_id: null }, excerpt: null },
        { edge_id: 6n, kind: "overrules", category: 4, severity: 0, valid_from: null, valid_to: null, asserted_at: null, end_asserted_at: null, from: { uri: "/j/2021-1", kind: "judgment", version_id: null }, excerpt: null },
      ],
      closure: [],
      variants: [],
      restricted_context_omitted: false,
    },
  ],
  attached: [
    {
      ref: "a1",
      node: node("/us/ny/lab/s100"),
      version: version(3),
      excerpt: { mode: "target_span", span: { version_id: 3n, byte_start: 0, byte_len: 4 }, text: "def", truncated: true },
      treatment: [],
      verification_required: true,
      reasons: [],
    },
  ],
  omitted: {
    items: [{ rank: 3, uri: "/x", node_id: 1, version_id: 1n, scores }],
    closure: [
      { rank: 1, rule: "definitions", required: true, uri: "/terms/wage", node_id: 2, version_id: 2n, reason: "budget" },
      { rank: 1, rule: "related", required: false, uri: "/terms/other", node_id: 3, version_id: 3n, reason: "max_nodes" },
    ],
    undated_versions: 2,
  },
} as Partial<EvidencePackData>);

describe("EvidencePack", () => {
  test("format_context renders the contract template exactly", () => {
    assert.equal(
      FULL.format_context(),
      [
        "NormaDB evidence | tx 42 | as_of 2024-03-01 | assertion_cutoff 2024-05-01 | pack legal@1.0.0",
        "",
        "[1] /us/ny/lab/s201 | version 9007199254740995 | en | valid 2019-01-01..2030-01-01 | effective 2019-01-01..2024-01-01 | tier reviewed | verified",
        "source: https://gazette.example/201 (p. 14)",
        "WARNING: 3 by /j/2020-7 (invalidates, 200)",
        "WARNING: 4 by /j/2021-1 (overrules, 0)",
        "VERIFICATION REQUIRED: negative_treatment; context_omitted",
        "> first line",
        "> second line",
        "> second",
        "> [truncated]",
        "",
        "[2] /us/ny/lab/s202 | version 8 | es | valid -..open | effective -..open | tier - | verified",
        "source: src2",
        "NOTE: restricted context omitted",
        "> uno",
        "",
        "[A1] /us/ny/lab/s100 | version 3 | en | valid 2019-01-01..open | effective 2019-01-01..open | tier reviewed | verified",
        "source: https://gazette.example/201",
        "VERIFICATION REQUIRED: -",
        "> def",
        "> [truncated]",
        "",
        "OMITTED: 1 ranked, 2 closure, 2 undated",
        "- /terms/wage: budget",
      ].join("\n"),
    );
  });

  test("an empty pack is its header line; unbounded context reads none", () => {
    assert.equal(pack().format_context(), "NormaDB evidence | tx 9007199254740993 | as_of 2024-03-01 | assertion_cutoff none | pack legal@1.0.0");
  });

  test("inspection helpers", () => {
    const empty = pack();
    assert.deepEqual([empty.has_warnings, empty.has_omissions, empty.needs_verification], [false, false, false]);
    assert.deepEqual([FULL.has_warnings, FULL.has_omissions, FULL.needs_verification], [true, true, true]);
    assert.equal(FULL.contains("/us/ny/lab/s201"), true);
    assert.equal(FULL.contains("/us/ny/lab/s201", 9007199254740995n), true);
    assert.equal(FULL.contains("/us/ny/lab/s201", 8), false);
    assert.equal(FULL.contains("/us/ny/lab/s100", 3), true, "attached entries count");
    assert.equal(FULL.contains("/x"), false, "omitted entries do not");
    const wire = new EvidencePack(parse_norma_json<EvidencePackData>(PACK_JSON), { query: { text: "x" } });
    assert.deepEqual([wire.has_warnings, wire.has_omissions, wire.needs_verification], [true, true, true]);
    const onlyUndated = pack({ omitted: { items: [], closure: [], undated_versions: 4 } });
    assert.equal(onlyUndated.has_omissions, true, "undated versions left out are an omission");
    assert.equal(onlyUndated.format_context().endsWith("OMITTED: 0 ranked, 0 closure, 4 undated"), true);
  });

  test("audit_record keeps an explicit tx or as_of_tx_time", () => {
    const p = new EvidencePack(parse_norma_json<EvidencePackData>(PACK_JSON), { query: { text: "x" }, as_of_tx_time: 5n, as_of: "2020-01-01" });
    assert.deepEqual(p.audit_record().request, { query: { text: "x" }, as_of_tx_time: 5n, as_of: "2020-01-01" });
  });
});

describe("format_context golden", () => {
  test("renders the shared cross-SDK fixture exactly", () => {
    const path = join(dirname(fileURLToPath(import.meta.url)), "..", "..", "..", "conformance", "http-contract", "format-context.json");
    const fx = parse_norma_json<{ pack: EvidencePackData; expected: string[] }>(readFileSync(path, "utf8"));
    assert.equal(new EvidencePack(fx.pack, { query: { text: "x" } }).format_context(), fx.expected.join("\n"));
  });
});
