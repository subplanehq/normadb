import { describe, test } from "./harness.ts";
import assert from "node:assert/strict";

import {
  bigint_key_predicate,
  NormaJsonSyntaxError,
  parse_norma_json,
  stringify_norma_json,
} from "../src/index.ts";

const BIG = 2n ** 53n + 1n;
const U64_MAX = 18446744073709551615n;
const I64_MIN = -9223372036854775808n;

describe("parse_norma_json", () => {
  test("64-bit keys become exact bigints above 2^53", () => {
    const v = parse_norma_json<Record<string, unknown>>(
      `{"tx": 9007199254740993, "version_id": 18446744073709551615, "edge_id": 9007199254740992,` +
        `"mention_id": 1, "review_id": 2, "from_tx": 3, "next_from_tx": null, "committed_at": 1733961600000000}`,
    );
    assert.equal(v["tx"], BIG);
    assert.equal(v["version_id"], U64_MAX);
    assert.equal(v["edge_id"], 9007199254740992n);
    assert.equal(v["mention_id"], 1n);
    assert.equal(v["review_id"], 2n);
    assert.equal(v["from_tx"], 3n);
    assert.equal(v["next_from_tx"], null);
    assert.equal(v["committed_at"], 1733961600000000n);
  });

  test("tritemporal members: days stay strings, undated_versions is a number", () => {
    const v = parse_norma_json<any>(
      `{"context": {"tx": 5, "assertion_cutoff": "2024-05-01"}, "omitted": {"items": [], "closure": [], "undated_versions": 12},` +
        `"version": {"version_id": 9007199254740993, "asserted_at": null, "effective_from": "2020-01-01", "effective_to": null,` +
        `"void": true, "effective": [{"from": "2020-01-01", "to": null}]}}`,
    );
    assert.equal(v.context.tx, 5n);
    assert.equal(v.context.assertion_cutoff, "2024-05-01");
    assert.equal(v.omitted.undated_versions, 12);
    assert.equal(v.version.version_id, BIG);
    assert.deepEqual(v.version.effective, [{ from: "2020-01-01", to: null }]);
    assert.equal(v.version.void, true);
  });

  test("other integers stay numbers", () => {
    const v = parse_norma_json<Record<string, unknown>>(`{"rank": 1, "node_id": 8812, "byte_start": 0, "byte_len": 612, "seq": 3}`);
    assert.deepEqual(v, { rank: 1, node_id: 8812, byte_start: 0, byte_len: 612, seq: 3 });
  });

  test("negative i64 scores and nested channel scores", () => {
    const v = parse_norma_json<any>(
      `{"scores": {"final": -9223372036854775808, "base": 9223372036854775807, "rrf": -1,` +
        `"channels": {"lexical": {"rank": 3, "score": 51234567890123456789}, "vector:default": {"rank": 1, "score": -9120}}}}`,
    );
    assert.equal(v.scores.final, I64_MIN);
    assert.equal(v.scores.base, 9223372036854775807n);
    assert.equal(v.scores.rrf, -1n);
    assert.equal(v.scores.channels.lexical.score, 51234567890123456789n);
    assert.equal(v.scores.channels.lexical.rank, 3);
    assert.equal(v.scores.channels["vector:default"].score, -9120n);
  });

  test("arrays at 64-bit keys: via, review_ids", () => {
    const v = parse_norma_json<any>(`{"closure": [{"rule": "d", "ref": "a1", "required": true, "via": [9007199254740993, 650990]}], "review_ids": [1, 18446744073709551615]}`);
    assert.deepEqual(v.closure[0].via, [BIG, 650990n]);
    assert.deepEqual(v.review_ids, [1n, U64_MAX]);
  });

  test("assigned.versions/edges/mentions map values are bigint; nodes are numbers", () => {
    const v = parse_norma_json<any>(
      `{"batch_id": "01J", "state": "committed", "tx": 43, "assigned": {"nodes": {"/us/ny/lab/s201": 8812},` +
        `"versions": {"v1": 9007199254740993}, "edges": {"e1": 771200}, "mentions": {"m1": 5}}, "triggered": 3, "error": null}`,
    );
    assert.equal(v.tx, 43n);
    assert.equal(v.assigned.nodes["/us/ny/lab/s201"], 8812);
    assert.equal(v.assigned.versions.v1, BIG);
    assert.equal(v.assigned.edges.e1, 771200n);
    assert.equal(v.assigned.mentions.m1, 5n);
    assert.equal(v.triggered, 3);
  });

  test("`id` in targets and error details", () => {
    const v = parse_norma_json<any>(`{"error": {"code": "invariant_violation", "message": "x", "details": [{"rule": "K9", "target": {"type": "version", "id": 9007199254740993}, "message": "m"}]}}`);
    assert.equal(v.error.details[0].target.id, BIG);
  });

  test("digits inside strings are untouched, escapes decoded", () => {
    const v = parse_norma_json<any>(
      `{"tx": "9007199254740993", "text": "tx: 9007199254740993 \\"quoted\\" \\u00e9\\n\\\\", "uri": "/us/ny/123"}`,
    );
    assert.equal(v.tx, "9007199254740993");
    assert.equal(v.text, 'tx: 9007199254740993 "quoted" é\n\\');
    assert.equal(v.uri, "/us/ny/123");
  });

  test("floats at 64-bit keys stay numbers; vectors are numbers", () => {
    const v = parse_norma_json<any>(`{"score": 1.5, "tx": 1e3, "vectors": {"default": [0.013, -0.021, 1, -2E-3]}}`);
    assert.equal(v.score, 1.5);
    assert.equal(v.tx, 1000);
    assert.deepEqual(v.vectors.default, [0.013, -0.021, 1, -0.002]);
  });

  test("matches JSON.parse on ordinary documents", () => {
    const docs = [
      `{}`,
      `[]`,
      `null`,
      ` {"a": [1, 2.5, -0, true, false, null, "s", {"b": []}], "c": {"d": "e"}} `,
      `"\\ud83d\\ude00 emoji 😀"`,
      `[1e308, -1e-308, 0.1, 123456789012]`,
    ];
    for (const d of docs) assert.deepEqual(parse_norma_json(d, []), JSON.parse(d), d);
  });

  test("__proto__ is an own property, not a prototype", () => {
    const v = parse_norma_json<any>(`{"__proto__": {"polluted": true}}`);
    assert.equal(({} as any).polluted, undefined);
    assert.equal(Object.getPrototypeOf(v), Object.prototype);
    assert.deepEqual(Object.keys(v), ["__proto__"]);
  });

  test("custom keys and predicates", () => {
    assert.deepEqual(parse_norma_json(`{"n": 9007199254740993, "tx": 1}`, ["n"]), { n: BIG, tx: 1 });
    assert.deepEqual(parse_norma_json(`{"a": {"b": [7]}}`, ["a.b.*"]), { a: { b: [7n] } });
    assert.deepEqual(parse_norma_json(`[1, 2]`, (p) => p[0] === 1), [1, 2n]);
    const pred = bigint_key_predicate(["x.*.y"]);
    assert.equal(pred(["x", "k", "y"]), true);
    assert.equal(pred(["x", "y"]), false);
  });

  test("rejects malformed JSON", () => {
    for (const bad of [``, `{`, `{"a" 1}`, `[1,]`, `01`, `1.`, `-`, `"abc`, `{"a":1}x`, `tru`, `"\u0001"`, `"\\x"`, `{'a':1}`, `1e`]) {
      assert.throws(() => parse_norma_json(bad), NormaJsonSyntaxError, JSON.stringify(bad));
    }
  });
});

describe("stringify_norma_json", () => {
  test("bigint is a bare integer literal", () => {
    assert.equal(stringify_norma_json({ tx: BIG }), `{"tx":9007199254740993}`);
    assert.equal(stringify_norma_json([U64_MAX, I64_MIN]), `[18446744073709551615,-9223372036854775808]`);
  });

  test("round-trips 64-bit values bit for bit", () => {
    const doc = { tx: BIG, version_id: U64_MAX, scores: { final: I64_MIN, base: 0n, rrf: -1n }, via: [BIG, 1n], text: "9007199254740993" };
    const back = parse_norma_json(stringify_norma_json(doc));
    assert.deepEqual(back, doc);
  });

  test("follows JSON.stringify for ordinary values", () => {
    const vals: unknown[] = [
      { a: 1, b: undefined, c: () => 1, d: [undefined, () => 1, NaN, Infinity], e: "é\n\"", f: null, g: new Date(0) },
      "x",
      0,
      -0,
      true,
      [],
      { nested: { deep: [1, { x: "y" }] } },
      { toJSON: () => ({ replaced: true }) },
    ];
    for (const v of vals) assert.equal(stringify_norma_json(v), JSON.stringify(v));
  });

  test("typed arrays are arrays", () => {
    assert.equal(stringify_norma_json({ v: new Float32Array([0.5, -1]) }), `{"v":[0.5,-1]}`);
    assert.equal(stringify_norma_json(new BigInt64Array([BIG])), `[9007199254740993]`);
  });

  test("throws on cycles and top-level undefined", () => {
    const o: any = {};
    o.self = o;
    assert.throws(() => stringify_norma_json(o), TypeError);
    assert.throws(() => stringify_norma_json(undefined), TypeError);
  });
});
