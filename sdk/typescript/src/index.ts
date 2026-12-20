/**
 * `@normadb/client`: a typed, dependency-free client for the NormaDB v1
 * HTTP API (spec 08 §10). Runs in Node 18+, Bun, Deno, edge runtimes and
 * browsers; needs nothing beyond `fetch`.
 */

export {
  NormaClient,
  DatabaseClient,
  DELETE_DATA_TIMEOUT_MS,
  IDEMPOTENCY_HEADER,
  MAX_IDEMPOTENCY_KEY,
  validateIdempotencyKey,
  type NormaClientOptions,
} from "./client.ts";
export { BatchClient, type BatchOptions, type InputVoidVersion, type WaitOptions } from "./batch.ts";
export { responseMeta, type FetchLike, type RequestOptions, type TokenSource } from "./http.ts";
export {
  NormaError,
  NormaApiError,
  NormaTimeoutError,
  NormaNetworkError,
  NormaValidationError,
  NormaBatchRejectedError,
} from "./errors.ts";
export {
  parseNormaJson,
  stringifyNormaJson,
  bigintKeyPredicate,
  DEFAULT_BIGINT_KEYS,
  NormaJsonSyntaxError,
  type BigintPredicate,
  type PathSegment,
} from "./json.ts";
export { toAuditRecord, decodeReplayToken, requestOf, type AuditRecordOptions } from "./audit.ts";
export { utf8ByteLength, utf8Span, utf8Encode, isCharBoundary, checkSpan } from "./spans.ts";
export { encodeVector, decodeVector, encodeRequestVectors } from "./vectors.ts";
export * from "./types.ts";
export * from "./scan.ts";
