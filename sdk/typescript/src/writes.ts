/** Shared preparation of write requests: payload validation, IDs and idempotency keys. */

import { ChangeSet } from "./changeset.ts";
import { invalid, local_error } from "./errors.ts";
import { IDEMPOTENCY_HEADER, type CallOptions } from "./http.ts";
import { check_tables } from "./validate.ts";
import { encode_request_vectors } from "./vectors.ts";
import { INPUT_TABLES, type IdInput, type MutateRequest } from "./types.ts";

const MAX_IDEMPOTENCY_KEY = 128;

/** Options of every write that can be replayed by key. */
export interface WriteOptions extends CallOptions {
  /**
   * 1 to 128 printable ASCII characters, not starting or ending with a
   * space, sent as the `Idempotency-Key`
   * header: a retry with the same key returns the original commit.
   */
  idempotency_key?: string;
}

/** @internal A path segment for a 64-bit ID. */
export function id_segment(v: IdInput, what: string): string {
  const ok = typeof v === "bigint" ? v >= 0n : Number.isSafeInteger(v) && v >= 0;
  if (!ok) throw invalid(`${what} must be a non-negative safe integer or a bigint`, what);
  return String(v);
}

/** @internal A path segment for a string ID. */
export function name_segment(v: string, what: string): string {
  if (typeof v !== "string" || v === "") throw invalid(`${what} is required`, what);
  return encodeURIComponent(v);
}

/**
 * @internal The call options with the `Idempotency-Key` header: the key
 * given in the options or the body (they must agree), else a fresh UUID
 * when `auto`.
 */
export function keyed(call: CallOptions, given: string | undefined, body_key: string | undefined, auto: boolean): CallOptions {
  if (given !== undefined && body_key !== undefined && given !== body_key) {
    throw invalid("idempotency_key differs from the body's idempotency_key", "idempotency_key");
  }
  const key = given ?? body_key ?? (auto ? crypto.randomUUID() : undefined);
  if (key === undefined) return call;
  if (typeof key !== "string" || key.length > MAX_IDEMPOTENCY_KEY || !/^[\x21-\x7e](?:[\x20-\x7e]*[\x21-\x7e])?$/.test(key)) {
    throw invalid(`idempotency_key must be 1 to ${MAX_IDEMPOTENCY_KEY} printable ASCII characters that do not start or end with a space`, "idempotency_key");
  }
  return { ...call, headers: { ...(call.headers ?? {}), [IDEMPOTENCY_HEADER]: key } };
}

/** @internal The validated wire payload of a change set or a raw `mutate` request. */
export function payload_of(changes: ChangeSet | MutateRequest): MutateRequest {
  const req = changes instanceof ChangeSet ? changes.to_request() : changes;
  if (!req || typeof req !== "object") throw invalid("a change set is required");
  const { details } = check_tables(req);
  if (details.length > 0) throw local_error(details);
  return encode_request_vectors(req);
}

/** @internal Like {@link payload_of}, refusing a payload without rows. */
export function rows_of(changes: ChangeSet | MutateRequest): MutateRequest {
  const req = payload_of(changes);
  if (!INPUT_TABLES.some((t) => Array.isArray(req[t]) && (req[t] as unknown[]).length > 0)) throw invalid("the change set carries no rows");
  return req;
}
