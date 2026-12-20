/**
 * `@normadb/client`: a typed, dependency-free client for the NormaDB v1
 * HTTP API. Runs in Node 20+, Bun, Deno, edge runtimes and browsers;
 * needs nothing beyond `fetch`.
 */

export { NormaClient, type NormaClientOptions } from "./client.ts";
export {
  Database,
  type BatchArgs,
  type EdgeStateUpdate,
  type Preconditions,
  type RawDatabase,
  type RetractOptions,
  type ReviewOptions,
  type StateUpdate,
  type SyncOptions,
} from "./database.ts";
export {
  ReadView,
  Pager,
  UNSET,
  type AtOptions,
  type ChangesOptions,
  type GetOptions,
  type LookupOptions,
  type QueryOptions,
  type ReadContext,
  type ScanOptions,
  type Settable,
  type TraverseOptions,
} from "./view.ts";
export { Drafts, Admin } from "./namespaces.ts";
export { PinnedSnapshot, type PinOptions } from "./pin.ts";
export { BatchSession, type BatchOptions, type WaitOptions } from "./batch.ts";
export {
  ChangeSet,
  MutationOutcome,
  type ChangeSetOptions,
  type EdgeArgs,
  type EdgeRef,
  type ItemHandle,
  type MentionArgs,
  type MentionRef,
  type PassageArg,
  type SourceArg,
  type StateArgs,
  type VersionArgs,
  type VersionRef,
  type VoidVersionArgs,
} from "./changeset.ts";
export { EvidencePack, decode_replay_token, type ReplayResult } from "./evidence.ts";
export type { WriteOptions } from "./writes.ts";
export { type CallOptions, type FetchLike, type RawMethods, type RawResponse, type TokenSource } from "./http.ts";
export { NormaError, NormaTimeoutError, NormaNetworkError, NormaBatchRejectedError, type NormaErrorInit } from "./errors.ts";
export {
  parse_norma_json,
  stringify_norma_json,
  bigint_key_predicate,
  DEFAULT_BIGINT_KEYS,
  NormaJsonSyntaxError,
  type BigintPredicate,
  type PathSegment,
} from "./json.ts";
export {
  chunk_paragraphs,
  chunk_text,
  check_span,
  is_char_boundary,
  utf8_byte_length,
  utf8_encode,
  utf8_span,
  type ByteSpan,
  type ChunkedPassage,
  type ChunkOptions,
  type Embedding,
} from "./spans.ts";
export { encode_vector, decode_vector } from "./vectors.ts";
export { idempotency_batch_id, sync_batch_id } from "./batch_ids.ts";
export * from "./types.ts";
export * from "./scan.ts";
