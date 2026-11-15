/** Audit records and replay tokens (spec 06 §9). */

import { parseNormaJson } from "./json.ts";
import type { AuditRecord, EvidencePack, QueryRequest, ReplayToken } from "./types.ts";

const requestByPack = new WeakMap<object, QueryRequest>();

/** @internal Remembers the request a pack answered. */
export function rememberRequest(pack: EvidencePack, request: QueryRequest): void {
  requestByPack.set(pack, request);
}

/** The request a pack returned by `DatabaseClient.query` answered. */
export function requestOf(pack: EvidencePack): QueryRequest | undefined {
  return requestByPack.get(pack);
}

/** Options of {@link toAuditRecord}. */
export interface AuditRecordOptions {
  /**
   * Pin `tx` and `as_of` to the values the server resolved (from
   * `pack.context`) when the request left them to defaults, so the record
   * replays the same read. Default true.
   */
  pinContext?: boolean;
  /** Labels to replay with (audit callers only). */
  labels?: string[];
}

/**
 * Builds what a client stores to prove later what the database returned:
 * the request, `replay.token` and `result_sha256`. The record is a valid
 * replay request: pass it to `DatabaseClient.replay`.
 *
 * @param request The request the pack answered; may be omitted for packs
 *   returned by `DatabaseClient.query`.
 */
export function toAuditRecord(pack: EvidencePack, request?: QueryRequest, opts: AuditRecordOptions = {}): AuditRecord {
  const req = request ?? requestByPack.get(pack);
  if (!req) throw new TypeError("toAuditRecord: the query request is required for a pack not returned by DatabaseClient.query");
  let recorded: QueryRequest = { ...req };
  if (opts.pinContext ?? true) {
    if (recorded.tx === undefined && recorded.as_of_tx_time === undefined) recorded = { ...recorded, tx: pack.context.tx };
    if (recorded.as_of === undefined) recorded = { ...recorded, as_of: pack.context.as_of };
  }
  const record: AuditRecord = {
    request: recorded,
    token: pack.replay.token,
    expect_result_sha256: pack.result_sha256,
  };
  if (opts.labels !== undefined) record.labels = opts.labels;
  return record;
}

/** Decodes a `replay.token` (base64url of canonical JSON). */
export function decodeReplayToken(token: string): ReplayToken {
  let b64 = token.replace(/-/g, "+").replace(/_/g, "/");
  while (b64.length % 4 !== 0) b64 += "=";
  const bin = atob(b64);
  const bytes = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i++) bytes[i] = bin.charCodeAt(i);
  return parseNormaJson<ReplayToken>(new TextDecoder().decode(bytes));
}
