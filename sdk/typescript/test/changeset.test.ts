import { describe, test } from "./harness.ts";
import assert from "node:assert/strict";

import {
  ChangeSet,
  chunk_paragraphs,
  chunk_text,
  check_span,
  NormaError,
  utf8_byte_length,
  utf8_encode,
  utf8_span,
  type ChunkedPassage,
} from "../src/index.ts";

const TEXT = "Été §201 — ok 😀";
const source = { uri: "gazette://2019/1", producer: "x" };
const decode = (text: string, p: ChunkedPassage): string => new TextDecoder().decode(utf8_encode(text).slice(p.byte_start, p.byte_start + p.byte_len));

function violation(cs: ChangeSet): NormaError {
  try {
    cs.validate();
  } catch (e) {
    assert.ok(e instanceof NormaError, String(e));
    return e;
  }
  assert.fail("expected a local validation error");
}

describe("utf8 helpers", () => {
  test("lengths, spans and boundaries", () => {
    assert.equal(utf8_byte_length(TEXT), utf8_encode(TEXT).length);
    assert.equal(utf8_byte_length("\ud800x"), utf8_encode("\ud800x").length);
    const i = TEXT.indexOf("§201");
    const s = utf8_span(TEXT, i, i + 4);
    assert.equal(decode(TEXT, s), "§201");
    const bytes = utf8_encode(TEXT);
    assert.equal(check_span(bytes, 0, bytes.length), null);
    assert.match(check_span(bytes, 1, 2)!, /boundary/);
    assert.match(check_span(bytes, 0, 1)!, /boundary/);
    assert.match(check_span(bytes, 0, bytes.length + 1)!, /past the text/);
    assert.match(check_span(bytes, -1, 1)!, /u32/);
    assert.match(check_span(bytes, 0.5, 1)!, /u32/);
  });
});

describe("chunkers", () => {
  test("chunk_paragraphs splits on blank lines and trims each paragraph", () => {
    const text = "  Été one\nstill one.  \n\n\t\n Deux §2 😀\r\n\r\n\n\nthree   ";
    const ps = chunk_paragraphs(text);
    assert.deepEqual(ps.map((p) => decode(text, p)), ["Été one\nstill one.", "Deux §2 😀", "three"]);
    assert.deepEqual(ps[0], { byte_start: 2, byte_len: utf8_byte_length("Été one\nstill one.") });
    assert.deepEqual(chunk_paragraphs(""), []);
    assert.deepEqual(chunk_paragraphs(" \n\n "), []);
    assert.deepEqual(chunk_paragraphs("one"), [{ byte_start: 0, byte_len: 3 }]);
  });

  test("embedders attach vectors; an async embedder yields a promise", async () => {
    const seen: string[] = [];
    const ps = chunk_paragraphs("a\n\nbb", { embed: (t) => (seen.push(t), [t.length]) });
    assert.deepEqual(seen, ["a", "bb"]);
    assert.deepEqual(ps, [{ byte_start: 0, byte_len: 1, vectors: { default: [1] } }, { byte_start: 3, byte_len: 2, vectors: { default: [2] } }]);
    const multi = chunk_paragraphs("a", { embed: () => ({ dense: [1], sparse: [0] }) });
    assert.deepEqual(multi[0]!.vectors, { dense: [1], sparse: [0] });
    const later = chunk_paragraphs("a\n\nb", { embed: async (t) => [t.charCodeAt(0)] });
    assert.ok(later instanceof Promise);
    assert.deepEqual((await later).map((p) => p.vectors), [{ default: [97] }, { default: [98] }]);
  });

  test("chunk_text cuts at most max_bytes on character boundaries", () => {
    const ps = chunk_text(TEXT, 5);
    assert.ok(ps.every((p) => p.byte_len <= 5 && p.byte_len > 0));
    assert.equal(ps.map((p) => decode(TEXT, p)).join(""), TEXT);
    assert.equal(ps.reduce((n, p) => n + p.byte_len, 0), utf8_byte_length(TEXT));
    ps.forEach((p, i) => i > 0 && assert.equal(p.byte_start, ps[i - 1]!.byte_start + ps[i - 1]!.byte_len));
    assert.deepEqual(chunk_text("abcdef", 4, { embed: (t) => [t.length] }), [
      { byte_start: 0, byte_len: 4, vectors: { default: [4] } },
      { byte_start: 4, byte_len: 2, vectors: { default: [2] } },
    ]);
    assert.throws(() => chunk_text("x", 3), RangeError);
  });
});

describe("ChangeSet", () => {
  test("builds rows with refs, flattened state and attributed sources", () => {
    const cs = new ChangeSet({ producer: "ex", producer_version: "2" });
    assert.equal(cs.is_empty, true);
    assert.equal(cs.node("/a", { kind: "k", scope: "s" }), "/a");
    const v = cs.version("/a", { text: TEXT, tier: "machine", valid_from: "2020-01-01", valid_to: null, source: "https://g/1", passages: chunk_paragraphs(TEXT) });
    const voidv = cs.void_version("/a", { tier: "machine", valid_from: "2023-01-01", asserted_at: "2022-11-15", source: { uri: "https://g/2" } });
    const m = cs.mention(v, { byte_start: 0, byte_len: 2, surface: "Ét", source });
    const e = cs.edge("cites", "/b", m, { tier: "machine", source, valid_to: "2024-01-01", end_asserted_at: "2024-02-01" });
    assert.match(v.ref, /^~v\d+$/);
    assert.notEqual(v.ref, voidv.ref);
    assert.match(m.ref, /^~m\d+$/);
    assert.match(e.ref, /^~e\d+$/);
    assert.throws(() => cs.version("/a", { ref: "~v1", text: "t", tier: "machine", source }), (err: unknown) => err instanceof NormaError && err.param === "ref" && /reserved/.test(err.message));
    cs.validate();
    const req = cs.to_request();
    assert.deepEqual(req.versions?.[0], {
      ref: v.ref, node: "/a", text: TEXT,
      source: { producer: "ex", uri: "https://g/1", producer_version: "2" },
      state: { tier: "machine", valid_from: "2020-01-01", valid_to: null },
      passages: [{ seq: 0, byte_start: 0, byte_len: utf8_byte_length(TEXT) }],
    });
    assert.deepEqual(req.versions?.[1], { ref: voidv.ref, node: "/a", void: true, source: { producer: "ex", uri: "https://g/2", producer_version: "2" }, state: { tier: "machine", valid_from: "2023-01-01", asserted_at: "2022-11-15" } });
    assert.deepEqual(req.edges?.[0]?.dst_mention, { ref: m.ref });
    assert.deepEqual(req.edges?.[0]?.source, source, "an explicit producer is kept");
    assert.equal(req.producer, "ex");
    assert.throws(() => new ChangeSet({ producer: "" }), NormaError);
  });

  test("K4: spans must lie inside the text, on character boundaries, against known refs", () => {
    const cs = new ChangeSet({ producer: "p" });
    const v = cs.version("/a", { text: TEXT, tier: "machine", source, passages: [{ byte_start: 1, byte_len: 2 }] });
    cs.add("passages", { version: v, seq: 1, byte_start: 0, byte_len: 99 });
    cs.mention({ ref: "ghost" }, { byte_start: 0, byte_len: 1, surface: "x", source });
    cs.edge("k", "/a", "/b", { tier: "machine", source, target_span: { version: v, byte_start: 0, byte_len: 1 } });
    cs.add("passages", { version: { id: 220145 }, seq: 0, byte_start: 1, byte_len: 1 });
    const e = violation(cs);
    assert.deepEqual([e.status, e.code, e.rule, e.param], [null, "invariant_violation", "K4", "versions[0].passages[0]"]);
    assert.deepEqual(
      e.details.map((d) => [d.rule, d.param]),
      [["K4", "versions[0].passages[0]"], ["K4", "edges[0].target_span"], ["K4", "passages[0]"], [undefined, "mentions[0].version"]],
    );
    assert.match(e.details[2]!.message, /past the text/);
    assert.match(e.details[3]!.message, /unknown version ref "ghost"/);
  });

  test("K13: a correction note must be non-empty", () => {
    const cs = new ChangeSet({ producer: "p" });
    cs.add("state_changes", { target: { type: "version", id: 1 }, set: { valid_to: "2024-01-01" }, correction: "" });
    const e = violation(cs);
    assert.deepEqual([e.code, e.rule, e.param], ["invariant_violation", "K13", "state_changes[0].correction"]);
    const ok = new ChangeSet({ producer: "p" });
    ok.add("state_changes", { target: { type: "version", id: 1 }, set: { valid_to: "2024-01-01" }, correction: "typo" });
    ok.add("state_changes", { target: { type: "version", id: 2 }, set: { valid_to: "2024-01-01" } });
    ok.validate();
    const blank = new ChangeSet({ producer: "p" });
    blank.add("state_changes", { target: { type: "version", id: 1 }, set: {}, correction: " \t" });
    assert.equal(violation(blank).rule, "K13", "a blank note is no note, as on the server");
  });

  test("K14: edge end bounds", () => {
    const edge = (state: Record<string, unknown>) => {
      const cs = new ChangeSet({ producer: "p" });
      cs.edge("k", "/a", "/b", { tier: "machine", source, ...state });
      return cs;
    };
    assert.equal(violation(edge({ end_asserted_at: "2024-01-01" })).rule, "K14");
    assert.match(violation(edge({ valid_to: "2024-01-01", asserted_at: "2024-02-01", end_asserted_at: "2024-01-15" })).message, /before asserted_at/);
    edge({ valid_to: "2024-01-01", asserted_at: "2023-01-01", end_asserted_at: null }).validate();
    const sc = new ChangeSet({ producer: "p" });
    sc.add("state_changes", { target: { type: "version", id: 1 }, set: { end_asserted_at: "2024-01-01" } });
    assert.match(violation(sc).message, /edges only/);
    const vs = new ChangeSet({ producer: "p" });
    vs.add("versions", { node: "/a", source, state: { tier: "machine", end_asserted_at: "2024-01-01" } as never });
    assert.equal(violation(vs).rule, "K14");
  });

  test("K15: void versions have no text, passages or evidence", () => {
    const cs = new ChangeSet({ producer: "p" });
    const v = cs.void_version("/a", { tier: "machine", source });
    cs.add("passages", { version: v, seq: 0, byte_start: 0, byte_len: 0 });
    cs.add("versions", { node: "/a", text: "x", void: true, source, state: { tier: "machine" } });
    cs.add("versions", { node: "/a", void: true, evidence: [{ version: { id: 1 }, byte_start: 0, byte_len: 0 }], source, state: { tier: "machine" } });
    const e = violation(cs);
    assert.deepEqual(e.details.map((d) => [d.rule, d.param]), [["K15", "versions[1].text"], ["K15", "versions[2].evidence"], ["K15", "passages[0]"]]);
    assert.match(e.details[2]!.message, /void version .* has no passages/);
  });

  test("shapes are invalid_request", () => {
    const cs = new ChangeSet({ producer: "p" });
    cs.version("/a", { ref: "v1", text: "t", tier: "machine", source });
    cs.version("/a", { ref: "v1", text: "t", tier: "machine", source });
    cs.add("nodes", { uri: "", kind: "k" });
    cs.add("edges", { kind: "k", src: "/a", source, state: { tier: "machine" } });
    cs.add("reviews", { target: { type: "version", ref: "v1" }, verdict: "maybe" as never });
    cs.add("resolutions", { mention: -1 });
    cs.add("erasures", { target: { type: "version", ref: "v1" } as never, reason: "r" });
    cs.add("versions", { node: "/a", source, state: { tier: "machine", asserted_at: "2024-5-1" } });
    const e = violation(cs);
    assert.equal(e.code, "invalid_request");
    const messages = e.details.map((d) => `${d.param}: ${d.message}`);
    for (const want of [/duplicate ref "v1"/, /nodes\[0\].uri: uri is required/, /exactly one of dst and dst_mention/, /verdict must be/, /mention ID/, /must be \{type, id\}/, /asserted_at: must be a YYYY-MM-DD day/]) {
      assert.ok(messages.some((m) => want.test(m)), `${want} in ${messages.join(" | ")}`);
    }
    assert.throws(() => cs.add("bogus" as never, {} as never), /unknown input table/);
  });
});
