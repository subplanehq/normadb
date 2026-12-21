#!/usr/bin/env node
import { writeFileSync } from "node:fs";

const MASK = (1n << 64n) - 1n;
let state = 0x2545f4914f6cdd1dn;
function next() {
  state ^= (state << 13n) & MASK;
  state ^= state >> 7n;
  state ^= (state << 17n) & MASK;
  return state;
}

const view = new DataView(new ArrayBuffer(8));
function fromBits(bits) {
  view.setBigUint64(0, bits);
  return view.getFloat64(0);
}
function bitsOf(x) {
  view.setFloat64(0, x);
  return view.getBigUint64(0);
}

const seen = new Set();
const vectors = [];
function add(x) {
  if (!Number.isFinite(x)) return;
  const bits = bitsOf(x);
  const key = bits.toString(16);
  if (seen.has(key)) return;
  seen.add(key);
  vectors.push([`0x${bits.toString(16).padStart(16, "0")}`, String(x)]);
}

for (let i = 0; i < 400; i++) {
  const bits = next();
  add(fromBits(bits));
  add(Math.fround(fromBits(bits)));
  add(fromBits(bits & 0x000fffffffffffffn));
}
for (let e = -324; e <= 308; e++) {
  const p = Number(`1e${e}`);
  add(p);
  if (p > 0) {
    add(fromBits(bitsOf(p) + 1n));
    add(fromBits(bitsOf(p) - 1n));
  }
}
for (const b of [1e21, 1e-7, 1e-6, 1e20, 1e-5, 2 ** 53]) {
  for (let s = 0n; s < 16n; s++) {
    add(fromBits(bitsOf(b) + s));
    add(fromBits(bitsOf(b) - s));
  }
}
for (let n = 1; n < 400; n++) {
  add(n / 1000);
  add(n * 0.1);
  add(Math.fround(n / 1000));
}
add(-0);
add(Number.MIN_VALUE);
add(Number.MAX_VALUE);

const out = new URL("./ecmascript_numbers.json", import.meta.url);
const lines = vectors.map((v) => JSON.stringify(v)).join(",\n");
writeFileSync(out, `{"generator": "ecmascript_numbers.mjs", "node": "${process.version}", "vectors": [\n${lines}\n]}\n`);
