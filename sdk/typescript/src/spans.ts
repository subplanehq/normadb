/** UTF-8 span helpers. Spans are byte ranges over a version's UTF-8 text. */

const encoder = new TextEncoder();

/** Encodes text as UTF-8. */
export function utf8Encode(text: string): Uint8Array {
  return encoder.encode(text);
}

/** The UTF-8 byte length of `text`. */
export function utf8ByteLength(text: string): number {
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

/**
 * The byte span of `text.slice(start, end)` (UTF-16 indexes) within
 * `text`, as `{byte_start, byte_len}`.
 */
export function utf8Span(text: string, start: number, end: number = text.length): { byte_start: number; byte_len: number } {
  const byte_start = utf8ByteLength(text.slice(0, start));
  return { byte_start, byte_len: utf8ByteLength(text.slice(start, end)) };
}

/** True when `offset` is a character boundary of the UTF-8 `bytes`. */
export function isCharBoundary(bytes: Uint8Array, offset: number): boolean {
  if (offset === 0 || offset === bytes.length) return true;
  if (offset < 0 || offset > bytes.length) return false;
  return ((bytes[offset] as number) & 0xc0) !== 0x80;
}

/**
 * Checks a span against UTF-8 text. Returns a description of the problem,
 * or `null` when the span is valid: integral, non-negative, inside the
 * text, and starting and ending on character boundaries.
 */
export function checkSpan(bytes: Uint8Array, byteStart: unknown, byteLen: unknown): string | null {
  if (!Number.isInteger(byteStart) || (byteStart as number) < 0 || (byteStart as number) > 0xffffffff) {
    return `byte_start ${String(byteStart)} is not a u32`;
  }
  if (!Number.isInteger(byteLen) || (byteLen as number) < 0 || (byteLen as number) > 0xffffffff) {
    return `byte_len ${String(byteLen)} is not a u32`;
  }
  const s = byteStart as number;
  const end = s + (byteLen as number);
  if (end > bytes.length) {
    return `span ${s}+${byteLen as number} ends past the text (${bytes.length} bytes)`;
  }
  if (!isCharBoundary(bytes, s)) return `byte_start ${s} is not on a UTF-8 character boundary`;
  if (!isCharBoundary(bytes, end)) return `span end ${end} is not on a UTF-8 character boundary`;
  return null;
}
