/**
 * Compact wire form of passage vectors (spec 08 §6.2).
 *
 * The write endpoints accept a vector as a JSON array of numbers or as a
 * base64 string of little-endian `f32` values, about half the size; the
 * server stores both forms identically. `mutate`, `sync`, `drafts.create`,
 * and `drafts.update` send passage vectors in the base64
 * form; a vector already given as a string is sent as is.
 */

import type { Vector } from "./types.ts";

const F32 = 4;
const CHUNK = 0x8000;
const LITTLE_ENDIAN = new Uint8Array(new Uint32Array([1]).buffer)[0] === 1;

type NativeBase64 = {
  to_base64?: (this: Uint8Array) => string;
  from_base64?: (s: string) => Uint8Array;
};

function to_base64(bytes: Uint8Array): string {
  const native = (bytes as Uint8Array & NativeBase64).to_base64;
  if (native) return native.call(bytes);
  let binary = "";
  for (let i = 0; i < bytes.length; i += CHUNK) {
    binary += String.fromCharCode(...bytes.subarray(i, i + CHUNK));
  }
  return btoa(binary);
}

function from_base64(encoded: string): Uint8Array {
  const native = (Uint8Array as unknown as NativeBase64).from_base64;
  if (native) return native(encoded);
  const body = encoded.replace(/=+$/, "");
  const binary = atob(body + "=".repeat((4 - (body.length % 4)) % 4));
  const bytes = new Uint8Array(binary.length);
  for (let i = 0; i < binary.length; i++) bytes[i] = binary.charCodeAt(i);
  return bytes;
}

/**
 * Encodes `vector` as standard, padded base64 of little-endian `f32`
 * values. A string is taken as already encoded and returned unchanged.
 *
 * @throws TypeError when a value is not a finite number in the `f32` range.
 */
export function encode_vector(vector: Vector | string, what = "vector"): string {
  if (typeof vector === "string") return vector;
  const f32 = vector instanceof Float32Array ? vector : new Float32Array(vector.length);
  for (let i = 0; i < vector.length; i++) {
    const x = vector[i];
    if (typeof x !== "number" || !Number.isFinite(x)) {
      throw new TypeError(`${what}: values must be finite numbers (no NaN or infinity)`);
    }
    f32[i] = x;
    if (!Number.isFinite(f32[i])) throw new TypeError(`${what}: a value is outside the f32 range`);
  }
  if (LITTLE_ENDIAN) return to_base64(new Uint8Array(f32.buffer, f32.byteOffset, f32.byteLength));
  const view = new DataView(new ArrayBuffer(f32.byteLength));
  f32.forEach((x, i) => view.setFloat32(i * F32, x, true));
  return to_base64(new Uint8Array(view.buffer));
}

/**
 * Decodes a base64 vector (padding optional) to its `f32` values.
 *
 * @throws TypeError when `encoded` is not base64 or does not hold a whole
 * number of `f32` values.
 */
export function decode_vector(encoded: string): Float32Array {
  if (!/^[A-Za-z0-9+/]*={0,2}$/.test(encoded)) throw new TypeError("vector is not valid base64");
  let bytes: Uint8Array;
  try {
    bytes = from_base64(encoded);
  } catch {
    throw new TypeError("vector is not valid base64");
  }
  if (bytes.length % F32 !== 0) {
    throw new TypeError(`base64 vector decodes to ${bytes.length} bytes, not a multiple of ${F32}`);
  }
  if (LITTLE_ENDIAN && bytes.byteOffset % F32 === 0) {
    return new Float32Array(bytes.buffer, bytes.byteOffset, bytes.length / F32);
  }
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  return Float32Array.from({ length: bytes.length / F32 }, (_, i) => view.getFloat32(i * F32, true));
}

type Row = Record<string, unknown>;

function is_row(v: unknown): v is Row {
  return typeof v === "object" && v !== null && !Array.isArray(v);
}

function encode_passages(rows: unknown, what: string): unknown {
  if (!Array.isArray(rows)) return rows;
  return rows.map((p: unknown, i) => {
    if (!is_row(p) || !is_row(p["vectors"])) return p;
    const vectors: Record<string, string> = {};
    for (const [space, v] of Object.entries(p["vectors"])) {
      vectors[space] = encode_vector(v as Vector | string, `${what}[${i}].vectors[${JSON.stringify(space)}]`);
    }
    return { ...p, vectors };
  });
}

/**
 * A copy of a mutate, version, sync or draft payload with every passage
 * vector, and every `vectors` row, in base64; the input is not modified.
 */
export function encode_request_vectors<T>(request: T): T {
  if (!is_row(request)) return request;
  const body: Row = { ...request };
  if ("passages" in body) body["passages"] = encode_passages(body["passages"], "passages");
  const vectors = body["vectors"];
  if (Array.isArray(vectors)) {
    body["vectors"] = vectors.map((row: unknown, i) =>
      is_row(row) && "vector" in row
        ? { ...row, vector: encode_vector(row["vector"] as Vector | string, `vectors[${i}].vector`) }
        : row,
    );
  }
  for (const key of ["versions", "items"]) {
    const rows = body[key];
    if (!Array.isArray(rows)) continue;
    body[key] = rows.map((row: unknown, i) =>
      is_row(row) && Array.isArray(row["passages"])
        ? { ...row, passages: encode_passages(row["passages"], `${key}[${i}].passages`) }
        : row,
    );
  }
  return body as T;
}
