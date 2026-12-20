/**
 * The batch IDs the server derives from idempotency keys. The server never
 * stores or returns a key, but the batch a keyed write commits under is a
 * pure function of the key, so a client that replays writes with stable
 * keys finds what a key wrote by reading `batch_id` (`include_batch_id`)
 * or filtering `changes()` by it.
 */

import { utf8_encode } from "./spans.ts";
import type { BatchId } from "./types.ts";

const CROCKFORD = "0123456789ABCDEFGHJKMNPQRSTVWXYZ";

const K = new Uint32Array([
  0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be,
  0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa,
  0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85,
  0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3,
  0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f,
  0x682e6ff3, 0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
]);

function rotr(x: number, n: number): number {
  return (x >>> n) | (x << (32 - n));
}

function sha256(msg: Uint8Array): Uint8Array {
  const len = msg.length;
  const padded = new Uint8Array((((len + 8) >> 6) + 1) << 6);
  padded.set(msg);
  padded[len] = 0x80;
  const view = new DataView(padded.buffer);
  view.setUint32(padded.length - 8, Math.floor(len / 0x20000000));
  view.setUint32(padded.length - 4, (len << 3) >>> 0);
  const h = new Uint32Array([0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19]);
  const w = new Uint32Array(64);
  for (let off = 0; off < padded.length; off += 64) {
    for (let i = 0; i < 16; i++) w[i] = view.getUint32(off + i * 4);
    for (let i = 16; i < 64; i++) {
      const a = w[i - 15] ?? 0;
      const b = w[i - 2] ?? 0;
      const s0 = rotr(a, 7) ^ rotr(a, 18) ^ (a >>> 3);
      const s1 = rotr(b, 17) ^ rotr(b, 19) ^ (b >>> 10);
      w[i] = ((w[i - 16] ?? 0) + s0 + (w[i - 7] ?? 0) + s1) >>> 0;
    }
    let [a, b, c, d, e, f, g, hh] = [h[0] ?? 0, h[1] ?? 0, h[2] ?? 0, h[3] ?? 0, h[4] ?? 0, h[5] ?? 0, h[6] ?? 0, h[7] ?? 0];
    for (let i = 0; i < 64; i++) {
      const t1 = (hh + (rotr(e, 6) ^ rotr(e, 11) ^ rotr(e, 25)) + ((e & f) ^ (~e & g)) + (K[i] ?? 0) + (w[i] ?? 0)) >>> 0;
      const t2 = ((rotr(a, 2) ^ rotr(a, 13) ^ rotr(a, 22)) + ((a & b) ^ (a & c) ^ (b & c))) >>> 0;
      [hh, g, f, e, d, c, b, a] = [g, f, e, (d + t1) >>> 0, c, b, a, (t1 + t2) >>> 0];
    }
    const add = [a, b, c, d, e, f, g, hh];
    for (let i = 0; i < 8; i++) h[i] = ((h[i] ?? 0) + (add[i] ?? 0)) >>> 0;
  }
  const out = new Uint8Array(32);
  const ov = new DataView(out.buffer);
  for (let i = 0; i < 8; i++) ov.setUint32(i * 4, h[i] ?? 0);
  return out;
}

function canonical_ulid(key: string): boolean {
  return key.length === 26 && "01234567".includes(key[0] ?? "") && [...key].every((c) => CROCKFORD.includes(c));
}

function ulid_of(...parts: Uint8Array[]): BatchId {
  const total = parts.reduce((n, p) => n + p.length, 0);
  const material = new Uint8Array(total);
  let at = 0;
  for (const p of parts) {
    material.set(p, at);
    at += p.length;
  }
  let n = 0n;
  for (const byte of sha256(material).subarray(0, 16)) n = (n << 8n) | BigInt(byte);
  let out = "";
  for (let i = 25; i >= 0; i--) out += CROCKFORD[Number((n >> BigInt(5 * i)) & 31n)];
  return out;
}

/**
 * The `batch_id` of an interactive write (`mutate`, `review`) that
 * `principal` sends with idempotency key `key`: the key itself when it is a
 * canonical uppercase ULID, else the ULID of the first 16 bytes of
 * `SHA-256("normadb:idempotency:v1\n" + principal + "\n" + key)`.
 */
export function idempotency_batch_id(principal: string, key: string): BatchId {
  if (canonical_ulid(key)) return key;
  return ulid_of(utf8_encode("normadb:idempotency:v1\n"), utf8_encode(principal), utf8_encode("\n"), utf8_encode(key));
}

/**
 * The `batch_id` of a `sync` with `idempotency_key` `key`: the key itself
 * when it is a canonical uppercase ULID, else the ULID of the first 16
 * bytes of `SHA-256("normadb-sync\0" + key)`. The principal is not part of it.
 */
export function sync_batch_id(key: string): BatchId {
  if (canonical_ulid(key)) return key;
  return ulid_of(utf8_encode("normadb-sync\0"), utf8_encode(key));
}
