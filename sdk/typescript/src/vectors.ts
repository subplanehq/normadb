/**
 * Compact wire form of passage vectors (spec 08 §6.2).
 *
 * The write endpoints accept a vector as a JSON array of numbers or as a
 * base64 string of little-endian `f32` values, about half the size; the
 * server stores both forms identically. `mutate`, `createVersion`, `sync`,
 * `syncBulk`, `createDraft` and `saveDraft` send passage vectors in the
 * base64 form; a vector already given as a string is sent as is.
 */

import type { Vector } from "./types.ts";

const F32 = 4;
const CHUNK = 0x8000;

/**
 * Encodes `vector` as standard, padded base64 of little-endian `f32`
 * values. A string is taken as already encoded and returned unchanged.
 *
 * @throws TypeError when a value is not a finite number in the `f32` range.
 */
export function encodeVector(vector: Vector | string, what = "vector"): string {
  if (typeof vector === "string") return vector;
  const n = vector.length;
  const view = new DataView(new ArrayBuffer(n * F32));
  for (let i = 0; i < n; i++) {
    const x = vector[i];
    if (typeof x !== "number" || !Number.isFinite(x)) {
      throw new TypeError(`${what}: values must be finite numbers (no NaN or infinity)`);
    }
    const f = Math.fround(x);
    if (!Number.isFinite(f)) throw new TypeError(`${what}: a value is outside the f32 range`);
    view.setFloat32(i * F32, f, true);
  }
  const bytes = new Uint8Array(view.buffer);
  let binary = "";
  for (let i = 0; i < bytes.length; i += CHUNK) {
    binary += String.fromCharCode(...bytes.subarray(i, i + CHUNK));
  }
  return btoa(binary);
}

/**
 * Decodes a base64 vector (padding optional) to its `f32` values.
 *
 * @throws TypeError when `encoded` is not base64 or does not hold a whole
 * number of `f32` values.
 */
export function decodeVector(encoded: string): Float32Array {
  if (!/^[A-Za-z0-9+/]*={0,2}$/.test(encoded)) throw new TypeError("vector is not valid base64");
  const body = encoded.replace(/=+$/, "");
  let binary: string;
  try {
    binary = atob(body + "=".repeat((4 - (body.length % 4)) % 4));
  } catch {
    throw new TypeError("vector is not valid base64");
  }
  if (binary.length % F32 !== 0) {
    throw new TypeError(`base64 vector decodes to ${binary.length} bytes, not a multiple of ${F32}`);
  }
  const view = new DataView(new ArrayBuffer(binary.length));
  for (let i = 0; i < binary.length; i++) view.setUint8(i, binary.charCodeAt(i));
  const out = new Float32Array(binary.length / F32);
  for (let i = 0; i < out.length; i++) out[i] = view.getFloat32(i * F32, true);
  return out;
}

type Row = Record<string, unknown>;

function isRow(v: unknown): v is Row {
  return typeof v === "object" && v !== null && !Array.isArray(v);
}

function encodePassages(rows: unknown, what: string): unknown {
  if (!Array.isArray(rows)) return rows;
  return rows.map((p: unknown, i) => {
    if (!isRow(p) || !isRow(p["vectors"])) return p;
    const vectors: Record<string, string> = {};
    for (const [space, v] of Object.entries(p["vectors"])) {
      vectors[space] = encodeVector(v as Vector | string, `${what}[${i}].vectors[${JSON.stringify(space)}]`);
    }
    return { ...p, vectors };
  });
}

/**
 * A copy of a mutate, version, sync or draft payload with every passage
 * vector in base64; the input is not modified.
 */
export function encodeRequestVectors<T>(request: T): T {
  if (!isRow(request)) return request;
  const body: Row = { ...request };
  if ("passages" in body) body["passages"] = encodePassages(body["passages"], "passages");
  for (const key of ["versions", "items"]) {
    const rows = body[key];
    if (!Array.isArray(rows)) continue;
    body[key] = rows.map((row: unknown, i) =>
      isRow(row) && Array.isArray(row["passages"])
        ? { ...row, passages: encodePassages(row["passages"], `${key}[${i}].passages`) }
        : row,
    );
  }
  return body as T;
}
