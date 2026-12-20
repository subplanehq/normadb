/**
 * Lossless JSON for NormaDB (spec 08 §1, §10).
 *
 * 64-bit IDs, transaction numbers, timestamps and fixed-point scores are
 * JSON numbers on the wire. `JSON.parse` would round any of them above
 * 2^53 through an IEEE-754 double, so this module carries its own
 * recursive-descent parser: integer literals found at a 64-bit key are
 * converted straight from their source text to `bigint` and never pass
 * through `number`. Every other value parses exactly as `JSON.parse` would.
 *
 * The serializer writes `bigint` values as bare JSON integer literals
 * (never quoted strings), so a `bigint` round-trips bit for bit.
 *
 * Only ECMAScript built-ins are used; the module runs in every browser,
 * edge runtime, Deno, Bun and Node 20+.
 */

/** One step of the path from the document root to a value. */
export type PathSegment = string | number;

/**
 * Decides whether the integer at `path` is a 64-bit value. `path` is the
 * list of object keys and array indexes leading to the value; it is
 * reused between calls and must not be retained.
 */
export type BigintPredicate = (path: readonly PathSegment[]) => boolean;

/**
 * The 64-bit members of every NormaDB request and response.
 *
 * A plain name matches a member with that key, and every element of an
 * array (at any nesting depth) held by such a member, e.g. `via`.
 * A dotted name is a path suffix in which `*` matches any one segment,
 * e.g. `assigned.versions.*`.
 */
export const DEFAULT_BIGINT_KEYS: readonly string[] = Object.freeze([
  "tx",
  "from_tx",
  "next_from_tx",
  "expect_tx",
  "expected_head_tx",
  "base_tx",
  "head_tx",
  "tx_min",
  "tx_max",
  "output_tx_max",
  "committed_at",
  "created_at",
  "updated_at",
  "expires_at",
  "retrieved_at",
  "planned_at",
  "as_of_tx_time",
  "id",
  "version_id",
  "edge_id",
  "mention_id",
  "review_id",
  "review_ids",
  "target_id",
  "via",
  "score",
  "base",
  "final",
  "rrf",
  "assigned.versions.*",
  "assigned.edges.*",
  "assigned.mentions.*",
  "edges.*.edge.dst_mention",
  "edges.*.edge.created_tx",
  "mentions.*.mention.created_tx",
]);

/** Compiles a list of key names and dotted patterns into a predicate. */
export function bigint_key_predicate(keys: Iterable<string>): BigintPredicate {
  const plain = new Set<string>();
  const patterns: string[][] = [];
  for (const k of keys) {
    if (k.includes(".")) patterns.push(k.split("."));
    else plain.add(k);
  }
  return (path) => {
    for (let i = path.length - 1; i >= 0; i--) {
      const seg = path[i];
      if (typeof seg === "string") {
        if (plain.has(seg)) return true;
        break;
      }
    }
    for (const p of patterns) {
      if (p.length > path.length) continue;
      let ok = true;
      for (let j = 0; j < p.length; j++) {
        const want = p[p.length - 1 - j];
        const got = path[path.length - 1 - j];
        if (want !== "*" && want !== String(got)) {
          ok = false;
          break;
        }
      }
      if (ok) return true;
    }
    return false;
  };
}

const DEFAULT_PREDICATE: BigintPredicate = bigint_key_predicate(DEFAULT_BIGINT_KEYS);

/** Thrown on malformed JSON text. */
export class NormaJsonSyntaxError extends SyntaxError {
  /** Offset of the offending character in the input. */
  readonly position: number;
  constructor(message: string, position: number) {
    super(`${message} at position ${position}`);
    this.name = "NormaJsonSyntaxError";
    this.position = position;
  }
}

/**
 * Parses JSON text, converting integers at 64-bit keys to `bigint`.
 *
 * @param text The JSON document.
 * @param bigintKeys Key names / dotted patterns (see
 *   {@link DEFAULT_BIGINT_KEYS}) or a predicate. Defaults to the NormaDB
 *   key set.
 */
export function parse_norma_json<T = unknown>(
  text: string,
  bigintKeys?: Iterable<string> | BigintPredicate,
): T {
  const isBig =
    bigintKeys === undefined
      ? DEFAULT_PREDICATE
      : typeof bigintKeys === "function"
        ? bigintKeys
        : bigint_key_predicate(bigintKeys);
  return new Parser(text, isBig).parseDocument() as T;
}

const CHAR_OPEN_BRACE = 0x7b;
const CHAR_OPEN_BRACKET = 0x5b;
const CHAR_QUOTE = 0x22;
const CHAR_LOWER_T = 0x74;
const CHAR_LOWER_F = 0x66;
const CHAR_LOWER_N = 0x6e;

const isWs = (c: number): boolean => c === 0x20 || c === 0x0a || c === 0x0d || c === 0x09;

class Parser {
  private pos = 0;
  private readonly path: PathSegment[] = [];
  private readonly text: string;
  private readonly isBig: BigintPredicate;

  constructor(text: string, isBig: BigintPredicate) {
    this.text = text;
    this.isBig = isBig;
  }

  parseDocument(): unknown {
    if (this.text.charCodeAt(0) === 0xfeff) this.pos = 1;
    this.ws();
    const v = this.value(0);
    this.ws();
    if (this.pos !== this.text.length) this.fail("Unexpected trailing data");
    return v;
  }

  private fail(msg: string): never {
    throw new NormaJsonSyntaxError(msg, this.pos);
  }

  private ws(): void {
    const t = this.text;
    while (this.pos < t.length && isWs(t.charCodeAt(this.pos))) this.pos++;
  }

  private value(depth: number): unknown {
    if (depth > 10_000) this.fail("Nesting too deep");
    const t = this.text;
    const c = t.charCodeAt(this.pos);
    switch (c) {
      case CHAR_OPEN_BRACE:
        return this.object(depth);
      case CHAR_OPEN_BRACKET:
        return this.array(depth);
      case CHAR_QUOTE:
        return this.string();
      case CHAR_LOWER_T:
        return this.literal("true", true);
      case CHAR_LOWER_F:
        return this.literal("false", false);
      case CHAR_LOWER_N:
        return this.literal("null", null);
      default:
        if (c === 0x2d || (c >= 0x30 && c <= 0x39)) return this.number();
        if (Number.isNaN(c)) this.fail("Unexpected end of JSON input");
        this.fail(`Unexpected character ${JSON.stringify(t[this.pos])}`);
    }
  }

  private literal<V>(word: string, v: V): V {
    if (this.text.startsWith(word, this.pos)) {
      this.pos += word.length;
      return v;
    }
    this.fail("Invalid literal");
  }

  private object(depth: number): Record<string, unknown> {
    const t = this.text;
    const out: Record<string, unknown> = {};
    this.pos++;
    this.ws();
    if (t.charCodeAt(this.pos) === 0x7d) {
      this.pos++;
      return out;
    }
    for (;;) {
      if (t.charCodeAt(this.pos) !== 0x22) this.fail("Expected string key");
      const key = this.string();
      this.ws();
      if (t.charCodeAt(this.pos) !== 0x3a) this.fail("Expected ':'");
      this.pos++;
      this.ws();
      this.path.push(key);
      const v = this.value(depth + 1);
      this.path.pop();
      if (key === "__proto__") {
        Object.defineProperty(out, key, { value: v, enumerable: true, writable: true, configurable: true });
      } else {
        out[key] = v;
      }
      this.ws();
      const c = t.charCodeAt(this.pos);
      if (c === 0x2c) {
        this.pos++;
        this.ws();
        continue;
      }
      if (c === 0x7d) {
        this.pos++;
        return out;
      }
      this.fail("Expected ',' or '}'");
    }
  }

  private array(depth: number): unknown[] {
    const t = this.text;
    const out: unknown[] = [];
    this.pos++;
    this.ws();
    if (t.charCodeAt(this.pos) === 0x5d) {
      this.pos++;
      return out;
    }
    for (let i = 0; ; i++) {
      this.path.push(i);
      out.push(this.value(depth + 1));
      this.path.pop();
      this.ws();
      const c = t.charCodeAt(this.pos);
      if (c === 0x2c) {
        this.pos++;
        this.ws();
        continue;
      }
      if (c === 0x5d) {
        this.pos++;
        return out;
      }
      this.fail("Expected ',' or ']'");
    }
  }

  private string(): string {
    const t = this.text;
    const start = this.pos;
    let i = start + 1;
    let escaped = false;
    for (;;) {
      if (i >= t.length) {
        this.pos = i;
        this.fail("Unterminated string");
      }
      const c = t.charCodeAt(i);
      if (c === 0x22) break;
      if (c === 0x5c) {
        escaped = true;
        i += 2;
        continue;
      }
      if (c < 0x20) {
        this.pos = i;
        this.fail("Control character in string");
      }
      i++;
    }
    this.pos = i + 1;
    if (!escaped) return t.slice(start + 1, i);
    try {
      return JSON.parse(t.slice(start, i + 1)) as string;
    } catch {
      this.pos = start;
      this.fail("Invalid string escape");
    }
  }

  private number(): number | bigint {
    const t = this.text;
    const start = this.pos;
    let i = start;
    let integer = true;
    if (t.charCodeAt(i) === 0x2d) i++;
    const d0 = t.charCodeAt(i);
    if (d0 === 0x30) {
      i++;
    } else if (d0 >= 0x31 && d0 <= 0x39) {
      while (isDigit(t.charCodeAt(i))) i++;
    } else {
      this.pos = i;
      this.fail("Invalid number");
    }
    if (t.charCodeAt(i) === 0x2e) {
      integer = false;
      i++;
      if (!isDigit(t.charCodeAt(i))) {
        this.pos = i;
        this.fail("Invalid number");
      }
      while (isDigit(t.charCodeAt(i))) i++;
    }
    const e = t.charCodeAt(i);
    if (e === 0x65 || e === 0x45) {
      integer = false;
      i++;
      const s = t.charCodeAt(i);
      if (s === 0x2b || s === 0x2d) i++;
      if (!isDigit(t.charCodeAt(i))) {
        this.pos = i;
        this.fail("Invalid number");
      }
      while (isDigit(t.charCodeAt(i))) i++;
    }
    this.pos = i;
    const src = t.slice(start, i);
    if (integer && this.isBig(this.path)) return BigInt(src);
    return Number(src);
  }
}

function isDigit(c: number): boolean {
  return c >= 0x30 && c <= 0x39;
}

/**
 * Serializes a value to JSON, writing `bigint` as a bare integer literal.
 *
 * Otherwise it follows `JSON.stringify`: `toJSON` is honoured, `undefined`,
 * functions and symbols are dropped from objects and become `null` in
 * arrays, non-finite numbers become `null`. Typed arrays (e.g. a
 * `Float32Array` query vector) are written as arrays of numbers.
 */
export function stringify_norma_json(value: unknown): string {
  const out: string[] = [];
  const seen = new Set<object>();
  const ok = write(value, "", out, seen);
  if (!ok) throw new TypeError("Value is not JSON-serializable");
  return out.join("");
}

function write(value: unknown, key: string, out: string[], seen: Set<object>): boolean {
  if (value !== null && typeof value === "object" && typeof (value as { toJSON?: unknown }).toJSON === "function") {
    value = (value as { toJSON: (k: string) => unknown }).toJSON(key);
  }
  switch (typeof value) {
    case "string":
      out.push(JSON.stringify(value));
      return true;
    case "number":
      out.push(Number.isFinite(value) ? String(value) : "null");
      return true;
    case "bigint":
      out.push(value.toString());
      return true;
    case "boolean":
      out.push(value ? "true" : "false");
      return true;
    case "undefined":
    case "function":
    case "symbol":
      return false;
  }
  if (value === null) {
    out.push("null");
    return true;
  }
  const obj = value as object;
  if (seen.has(obj)) throw new TypeError("Converting circular structure to JSON");
  seen.add(obj);
  try {
    if (ArrayBuffer.isView(obj) && !(obj instanceof DataView)) {
      const arr = obj as unknown as ArrayLike<number | bigint>;
      out.push("[");
      for (let i = 0; i < arr.length; i++) {
        if (i > 0) out.push(",");
        const x = arr[i];
        out.push(typeof x === "bigint" ? x.toString() : Number.isFinite(x) ? String(x) : "null");
      }
      out.push("]");
      return true;
    }
    if (Array.isArray(obj)) {
      out.push("[");
      for (let i = 0; i < obj.length; i++) {
        if (i > 0) out.push(",");
        if (!write(obj[i], String(i), out, seen)) out.push("null");
      }
      out.push("]");
      return true;
    }
    if (obj instanceof Number || obj instanceof String || obj instanceof Boolean) {
      return write(obj.valueOf(), key, out, seen);
    }
    out.push("{");
    let first = true;
    for (const k of Object.keys(obj)) {
      const mark = out.length;
      if (!first) out.push(",");
      out.push(JSON.stringify(k), ":");
      if (write((obj as Record<string, unknown>)[k], k, out, seen)) {
        first = false;
      } else {
        out.length = mark;
      }
    }
    out.push("}");
    return true;
  } finally {
    seen.delete(obj);
  }
}
