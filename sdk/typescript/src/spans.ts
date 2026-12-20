/**
 * UTF-8 span helpers and client-side passage chunkers. Spans are byte
 * ranges over a version's UTF-8 text; every helper here is pure.
 */

import type { Vector } from "./types.ts";

const encoder = new TextEncoder();
const decoder = new TextDecoder();

/** Encodes text as UTF-8. */
export function utf8_encode(text: string): Uint8Array {
  return encoder.encode(text);
}

/** The UTF-8 byte length of `text`. */
export function utf8_byte_length(text: string): number {
  let n = 0;
  for (let i = 0; i < text.length; i++) {
    const c = text.charCodeAt(i);
    if (c < 0x80) n += 1;
    else if (c < 0x800) n += 2;
    else if (c >= 0xd800 && c <= 0xdbff && i + 1 < text.length) {
      const d = text.charCodeAt(i + 1);
      if (d >= 0xdc00 && d <= 0xdfff) {
        n += 4;
        i++;
      } else n += 3;
    } else n += 3;
  }
  return n;
}

/** A byte span inside one text. */
export interface ByteSpan {
  byte_start: number;
  byte_len: number;
}

/**
 * The byte span of `text.slice(start, end)` (UTF-16 indexes) within
 * `text`.
 */
export function utf8_span(text: string, start: number, end: number = text.length): ByteSpan {
  return { byte_start: utf8_byte_length(text.slice(0, start)), byte_len: utf8_byte_length(text.slice(start, end)) };
}

/** True when `offset` is a character boundary of the UTF-8 `bytes`. */
export function is_char_boundary(bytes: Uint8Array, offset: number): boolean {
  if (offset === 0 || offset === bytes.length) return true;
  if (offset < 0 || offset > bytes.length) return false;
  return ((bytes[offset] as number) & 0xc0) !== 0x80;
}

/**
 * Checks a span against UTF-8 text. Returns a description of the problem,
 * or `null` when the span is valid: integral, non-negative, inside the
 * text, and starting and ending on character boundaries.
 */
export function check_span(bytes: Uint8Array, byte_start: unknown, byte_len: unknown): string | null {
  if (!Number.isInteger(byte_start) || (byte_start as number) < 0 || (byte_start as number) > 0xffffffff) {
    return `byte_start ${String(byte_start)} is not a u32`;
  }
  if (!Number.isInteger(byte_len) || (byte_len as number) < 0 || (byte_len as number) > 0xffffffff) {
    return `byte_len ${String(byte_len)} is not a u32`;
  }
  const s = byte_start as number;
  const end = s + (byte_len as number);
  if (end > bytes.length) return `span ${s}+${byte_len as number} ends past the text (${bytes.length} bytes)`;
  if (!is_char_boundary(bytes, s)) return `byte_start ${s} is not on a UTF-8 character boundary`;
  if (!is_char_boundary(bytes, end)) return `span end ${end} is not on a UTF-8 character boundary`;
  return null;
}

/** A passage computed by a chunker: its span and, with `embed`, its vectors. */
export interface ChunkedPassage extends ByteSpan {
  vectors?: Record<string, Vector>;
}

/** What an embedder returns: one vector (the `default` space) or one per space. */
export type Embedding = Vector | Record<string, Vector>;

/** Options of the chunkers. */
export interface ChunkOptions<E> {
  /** Computes each passage's vectors from its text. */
  embed?: (text: string) => E;
}

function is_ws(b: number): boolean {
  return b === 0x20 || b === 0x09 || b === 0x0a || b === 0x0d || b === 0x0b || b === 0x0c;
}

function paragraph_end(b: Uint8Array, from: number): number {
  for (let j = from; j < b.length; j++) {
    if (b[j] !== 0x0a) continue;
    let k = j + 1;
    while (k < b.length && (b[k] === 0x20 || b[k] === 0x09 || b[k] === 0x0d)) k++;
    if (k < b.length && b[k] === 0x0a) return j;
  }
  return b.length;
}

function paragraph_spans(b: Uint8Array): ByteSpan[] {
  const out: ByteSpan[] = [];
  let i = 0;
  while (i < b.length) {
    while (i < b.length && is_ws(b[i] as number)) i++;
    if (i >= b.length) break;
    const end = paragraph_end(b, i);
    let e = end;
    while (e > i && is_ws(b[e - 1] as number)) e--;
    out.push({ byte_start: i, byte_len: e - i });
    i = end;
  }
  return out;
}

function fixed_spans(b: Uint8Array, max_bytes: number): ByteSpan[] {
  if (!Number.isInteger(max_bytes) || max_bytes < 4) throw new RangeError("chunk_text: max_bytes must be an integer of at least 4");
  const out: ByteSpan[] = [];
  for (let i = 0; i < b.length; ) {
    let end = Math.min(i + max_bytes, b.length);
    while (!is_char_boundary(b, end)) end--;
    out.push({ byte_start: i, byte_len: end - i });
    i = end;
  }
  return out;
}

function vectors_of(e: Embedding): Record<string, Vector> {
  return Array.isArray(e) || ArrayBuffer.isView(e) ? { default: e as Vector } : (e as Record<string, Vector>);
}

function embed_spans<E>(b: Uint8Array, spans: ByteSpan[], embed: ((text: string) => E) | undefined): unknown {
  if (!embed) return spans;
  const results = spans.map((s) => embed(decoder.decode(b.subarray(s.byte_start, s.byte_start + s.byte_len))));
  const attach = (es: Embedding[]): ChunkedPassage[] => spans.map((s, i) => ({ ...s, vectors: vectors_of(es[i] as Embedding) }));
  if (results.some((r) => typeof (r as { then?: unknown } | null)?.then === "function")) {
    return Promise.all(results).then((es) => attach(es as Embedding[]));
  }
  return attach(results as Embedding[]);
}

/**
 * Splits `text` into paragraphs (separated by one or more blank lines) and
 * returns their exact UTF-8 spans, each excluding the paragraph's leading
 * and trailing whitespace. With `embed`, each passage carries the vectors
 * of its text; an async embedder makes the result a promise.
 */
export function chunk_paragraphs(text: string): ChunkedPassage[];
export function chunk_paragraphs(text: string, opts: ChunkOptions<Promise<Embedding>>): Promise<ChunkedPassage[]>;
export function chunk_paragraphs(text: string, opts: ChunkOptions<Embedding>): ChunkedPassage[];
export function chunk_paragraphs(text: string, opts: ChunkOptions<Embedding | Promise<Embedding>> = {}): ChunkedPassage[] | Promise<ChunkedPassage[]> {
  const b = utf8_encode(text);
  return embed_spans(b, paragraph_spans(b), opts.embed) as ChunkedPassage[] | Promise<ChunkedPassage[]>;
}

/**
 * Splits `text` into consecutive chunks of at most `max_bytes` UTF-8
 * bytes, each ending on a character boundary, and returns their spans.
 * With `embed`, each passage carries the vectors of its text.
 */
export function chunk_text(text: string, max_bytes: number): ChunkedPassage[];
export function chunk_text(text: string, max_bytes: number, opts: ChunkOptions<Promise<Embedding>>): Promise<ChunkedPassage[]>;
export function chunk_text(text: string, max_bytes: number, opts: ChunkOptions<Embedding>): ChunkedPassage[];
export function chunk_text(
  text: string,
  max_bytes: number,
  opts: ChunkOptions<Embedding | Promise<Embedding>> = {},
): ChunkedPassage[] | Promise<ChunkedPassage[]> {
  const b = utf8_encode(text);
  return embed_spans(b, fixed_spans(b, max_bytes), opts.embed) as ChunkedPassage[] | Promise<ChunkedPassage[]>;
}
