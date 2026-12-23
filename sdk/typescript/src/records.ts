import type { Entity, NormaRecord, Passage, Relation } from "./types.js";

const TYPE = /^[A-Za-z][A-Za-z0-9_]{0,63}$/;
const CONTROL = /[\u0000-\u001f\u007f-\u009f]/;
const utf8 = new TextEncoder();

/** A random ID that names one write, however often it is sent. */
export function newRequestId(): string {
  const bytes = crypto.getRandomValues(new Uint8Array(16));
  return Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join("");
}

function checkType(type: string): void {
  if (!TYPE.test(type)) throw new TypeError(`not a type name: ${JSON.stringify(type)}`);
}

/** The public ID of an entity or passage. */
export function recordId(type: string, key: string): string {
  checkType(type);
  const size = utf8.encode(key).length;
  if (size < 1 || size > 512 || CONTROL.test(key)) {
    throw new TypeError(`a key is 1 to 512 bytes without control characters: ${JSON.stringify(key)}`);
  }
  return `${type}/${key}`;
}

// encodeURIComponent leaves these alone, but the engine wants them encoded.
const encodePart = (s: string) =>
  encodeURIComponent(s).replace(
    /[!'()*~]/g, (c) => `%${c.charCodeAt(0).toString(16).toUpperCase()}`,
  );

/** The public ID of a relation. */
export function relationId(type: string, from: string, to: string, qualifier?: string): string {
  checkType(type);
  const parts = qualifier === undefined ? [from, to] : [from, to, qualifier];
  return `~${type}/${parts.map(encodePart).join("/")}`;
}

/** The public ID of a record, or undefined if the engine will generate its key. */
export function idOf(record: NormaRecord): string | undefined {
  if (record.id) return record.id;
  if (record.kind === "relation") {
    return relationId(record.type, record.from, record.to, record.qualifier);
  }
  return record.key === undefined ? undefined : recordId(record.type, record.key);
}

type Rest<T, K extends keyof T> = Omit<T, "kind" | "type" | K>;

export function entity(type: string, key?: string, fields: Rest<Entity, "key"> = {}): Entity {
  checkType(type);
  return { kind: "entity", type, ...(key === undefined ? {} : { key }), ...fields };
}

export function passage(
  type: string, key: string | undefined, text: string, fields: Rest<Passage, "key" | "text"> = {},
): Passage {
  checkType(type);
  return { kind: "passage", type, ...(key === undefined ? {} : { key }), text, ...fields };
}

export function relation(
  type: string, from: string, to: string, fields: Rest<Relation, "from" | "to"> = {},
): Relation {
  checkType(type);
  return { kind: "relation", type, from, to, ...fields };
}

/** Base64 of little-endian float32, about a third of the size of JSON numbers. */
export function encodeVector(values: ArrayLike<number>): string {
  if (values.length === 0) throw new TypeError("a vector must not be empty");
  const view = new DataView(new ArrayBuffer(values.length * 4));
  for (let i = 0; i < values.length; i++) {
    const value = Math.fround(values[i]!);
    if (!Number.isFinite(value)) throw new TypeError("a vector must hold finite float32 values");
    view.setFloat32(i * 4, value, true);
  }
  let text = "";
  for (let i = 0; i < view.byteLength; i++) text += String.fromCharCode(view.getUint8(i));
  return btoa(text);
}

/** The opposite of `encodeVector`. Arrays pass through. */
export function decodeVector(values: string | number[]): number[] {
  if (typeof values !== "string") return values;
  const text = atob(values);
  if (text.length % 4 !== 0) throw new TypeError("not a float32 vector");
  const view = new DataView(new ArrayBuffer(text.length));
  for (let i = 0; i < text.length; i++) view.setUint8(i, text.charCodeAt(i));
  return Array.from({ length: text.length / 4 }, (_, i) => view.getFloat32(i * 4, true));
}
