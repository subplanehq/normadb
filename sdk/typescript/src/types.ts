/**
 * Types of the NormaDB v1 HTTP API (spec 06 §2, §8–§10; spec 08 §4–§8).
 *
 * Member names are the exact wire names. 64-bit values (`Tx`, `VersionId`,
 * `EdgeId`, `MentionId`, `ReviewId`, timestamps and i64 scores) are
 * `bigint` in every response. Requests accept `bigint` or a safe-integer
 * `number` for them ({@link IdInput}).
 */

/** A commit number. */
export type Tx = bigint;
/** A permanent version ID. */
export type VersionId = bigint;
/** A permanent edge ID. */
export type EdgeId = bigint;
/** A permanent mention ID. */
export type MentionId = bigint;
/** A permanent review ID. */
export type ReviewId = bigint;
/** A node ID (32-bit). */
export type NodeId = number;
/** Microseconds since the Unix epoch. */
export type TimestampUs = bigint;
/** An ISO 8601 day, `YYYY-MM-DD`. */
export type Day = string;
/** A lowercase hex SHA-256. */
export type Sha256 = string;
/** A batch ID (also the idempotency key of a batch). */
export type BatchId = string;

/** A 64-bit value in a request: a `bigint`, or a safe-integer `number`. */
export type IdInput = bigint | number;

/** Lifecycle state of a version, edge or mention (spec 01 §7). */
export type Lifecycle = "proposed" | "verified" | "rejected" | "retracted";
/** The kind of a reviewable / stateful item. */
export type TargetType = "version" | "edge" | "mention";
/** A review outcome. */
export type Verdict = "approve" | "reject";
/** A traverse direction. */
export type Direction = "in" | "out";

/** Provenance of a version, edge or mention (spec 01 §10). */
export interface Source {
  uri: string;
  locator?: string;
  retrieved_at?: TimestampUs;
  sha256?: Sha256;
  producer: string;
  producer_version?: string;
}

/** {@link Source} as written in a request. */
export interface SourceInput extends Omit<Source, "retrieved_at"> {
  retrieved_at?: IdInput;
}

/** A span over a version's text, inside that version. */
export interface LocalSpan {
  byte_start: number;
  byte_len: number;
}

/** A span over a version's text. */
export interface Span extends LocalSpan {
  version_id: VersionId;
}

/** {@link Span} as written in a request. */
export interface SpanInput extends LocalSpan {
  version_id: IdInput;
}

/** The read-context fields every read request accepts. */
export interface ReadParams {
  /** The commit to read; default the head when the request arrives. */
  tx?: IdInput;
  /** The valid-time day; default the server's current UTC date. */
  as_of?: Day;
  /**
   * The assertion-time cutoff: only rows asserted at or before this day
   * are visible, and supersession considers only such rows. Absent or
   * `null` means unbounded (spec 08 §5); under a bounded cutoff, rows whose
   * `asserted_at` is unknown are excluded.
   */
  assertion_cutoff?: Day | null;
  /** A transaction-time timestamp to resolve to a commit instead of `tx`. */
  as_of_tx_time?: IdInput;
  /** The lifecycle filter; default `["verified"]`. */
  lifecycle?: Lifecycle[];
  /** The minimum tier; default none. */
  min_tier?: string;
  /** A subset of the caller's labels, to narrow what the request may see. */
  labels?: string[];
  /** A built, uncommitted batch to evaluate on top of `tx` (spec 08 §7). */
  overlay?: BatchId;
}

/** A query vector: plain numbers or a typed array. */
export type Vector = number[] | Float32Array | Float64Array;

/** `query` of a query request. At least one of `text` and `vectors`. */
export interface QueryInput {
  /** Enables the lexical channel. */
  text?: string;
  /** Selects per-variant analyzers. */
  lang?: string;
  /** One query vector per vector space; each enables a vector channel. */
  vectors?: Record<string, Vector>;
}

/** `filter` of a query request. Each list is a union; filters intersect. */
export interface QueryFilter {
  scope?: string[];
  kinds?: string[];
  variants?: string[];
  facets?: Record<string, string[]>;
  /** URIs; restricts retrieval to these nodes. */
  nodes?: string[];
  /** Edge scans only: exact source node URI. */
  src_uri?: string;
  /** Edge scans only: exact destination node URI. */
  dst_uri?: string;
  exclude_flags?: string[];
}

/** `retrieval` of a query request. */
export interface RetrievalConfig {
  /** 1 to 100; default 10. */
  top_k?: number;
  /** Per-channel candidates, `top_k` to 2,000; default 200. */
  candidates?: number;
  /** Default `auto`. */
  vector_mode?: "auto" | "exact";
  /** IVF lists probed; default `clamp(k div 16, 8, 256)`. */
  nprobe?: number | null;
  /** Default 3. */
  passages_per_version?: number;
  /** Default true. */
  collapse_variants?: boolean;
}

/** `closure`: a profile, by name or as `{profile}`. */
export type ClosureRef = { profile: string } | string;

/** `budget` of a query request. */
export interface BudgetConfig {
  /** Limit on the UTF-8 bytes of returned text. */
  max_bytes?: number;
  /** Limit in tokens, converted with `bytes_per_token_milli`. */
  max_tokens?: number;
  /** Bytes per token × 1000; default 4000. */
  bytes_per_token_milli?: number;
}

/** A query request (spec 06 §2). */
export interface QueryRequest extends ReadParams {
  query: QueryInput;
  filter?: QueryFilter;
  retrieval?: RetrievalConfig;
  /** Absent: the pack's `default` profile; `null`: no closure. */
  closure?: ClosureRef | null;
  budget?: BudgetConfig;
  /** Return per-stage counts (outside `result_sha256`). */
  explain?: boolean;
}

/** The pack in force. */
export interface PackEcho {
  id: string;
  version: string;
  sha256: Sha256;
}

/** The resolved read context, echoed in every read response. */
export interface EvidenceContext {
  db_id: string;
  tx: Tx;
  manifest_sha256: Sha256;
  pack: PackEcho;
  as_of: Day;
  /** The resolved assertion cutoff; `null` when unbounded. */
  assertion_cutoff: Day | null;
  lifecycle: Lifecycle[];
  min_tier: string | null;
  labels_sha256: Sha256;
  overlay: BatchId | null;
}

/** Alias of {@link EvidenceContext}, used by every read response. */
export type ResponseContext = EvidenceContext;

/** `replay` of an EvidencePack. */
export interface ReplayInfo {
  level: "exact" | "reconstructed" | "overlay";
  /** base64url of `{db_id, tx, manifest_sha256, request_sha256, labels_sha256}`. */
  token: string;
}

/** The decoded content of a replay token (spec 06 §9). */
export interface ReplayToken {
  db_id: string;
  tx: Tx;
  manifest_sha256: Sha256;
  request_sha256: Sha256;
  labels_sha256: Sha256;
}

/** A node as presented in a response (the survivor's identity). */
export interface NodeOut {
  uri: string;
  node_id: NodeId;
  kind: string;
  scope: string;
  authority: number;
  redirected_from: string[];
}

/** Fields every version in a response carries. */
export interface VersionBase {
  version_id: VersionId;
  variant: string;
  title: string | null;
  /** As asserted; `null` for `DAY_MIN`. */
  valid_from: Day | null;
  /** As asserted (not truncated by supersession); `null` for `DAY_MAX`. */
  valid_to: Day | null;
  /** The assertion day; `null` when unknown. */
  asserted_at: Day | null;
  lifecycle: Lifecycle;
  tier: string | null;
  flags: string[];
  text_sha256: Sha256;
  source: Source;
}

/**
 * A version as presented in a response (`EvidenceItem`, `AttachedItem`,
 * `lookup` with `history: false`).
 */
export interface VersionOut extends VersionBase {
  /**
   * Start of the maximal interval around `as_of` on which this is the
   * effective version under the read context; `null` for `DAY_MIN`.
   */
  effective_from: Day | null;
  /** End (exclusive) of that interval; `null` for `DAY_MAX`. */
  effective_to: Day | null;
}

/** A half-open day interval `[from, to)`; `null` ends are `DAY_MIN` / `DAY_MAX`. */
export interface EffectiveInterval {
  from: Day | null;
  to: Day | null;
}

/** A returned passage. */
export interface PassageOut {
  seq: number;
  span: LocalSpan;
  text: string;
  truncated: boolean;
}

/** One channel's view of an item. */
export interface ChannelScore {
  rank: number;
  score: bigint;
}

/** Scores of an item (fixed-point i64). */
export interface ScoresOut {
  final: bigint;
  base: bigint;
  rrf: bigint;
  /** Keys `vector:<space>` and `lexical`. */
  channels: Record<string, ChannelScore>;
}

/** An excerpt with its span. */
export interface ExcerptOut {
  span: Span;
  text: string;
  truncated: boolean;
}

/** A negative treatment (spec 06 §6.1). */
export interface TreatmentItem {
  edge_id: EdgeId;
  kind: string;
  category: number;
  severity: number;
  valid_from: Day | null;
  /** `null` for `DAY_MAX`. */
  valid_to: Day | null;
  /** The edge's assertion day; `null` when unknown. */
  asserted_at: Day | null;
  /** The day the edge's end became known; `null` when open or ended in the original assertion. */
  end_asserted_at: Day | null;
  from: { uri: string; kind: string; version_id: VersionId | null };
  excerpt: ExcerptOut | null;
}

/** A closure reference of an item. */
export interface ClosureEntry {
  rule: string;
  /** `a<n>` (attached), `s<rank>` (seed), or `null` when omitted. */
  ref: string | null;
  required: boolean;
  /** Edges followed, in order. */
  via: EdgeId[];
}

/** Another eligible version of a collapsed node. */
export interface VariantOut {
  version_id: VersionId;
  variant: string;
  final: bigint;
}

/** Reasons an item needs verification. */
export type VerificationReason = "negative_treatment" | "reverify_needed" | "context_omitted" | (string & {});

/** A seed item. */
export interface EvidenceItem {
  rank: number;
  node: NodeOut;
  version: VersionOut;
  passages: PassageOut[];
  scores: ScoresOut;
  verification_required: boolean;
  reasons: VerificationReason[];
  treatment: TreatmentItem[];
  closure: ClosureEntry[];
  variants: VariantOut[];
  restricted_context_omitted: boolean;
}

/** The excerpt of an attached node. */
export interface AttachedExcerpt {
  mode: "target_span" | "first_passage" | "full";
  span: Span;
  text: string;
  truncated: boolean;
}

/** An attached closure node. */
export interface AttachedItem {
  /** `a<n>`. */
  ref: string;
  node: NodeOut;
  version: VersionOut;
  excerpt: AttachedExcerpt;
  treatment: TreatmentItem[];
  verification_required: boolean;
  reasons: VerificationReason[];
}

/** A seed listed without text. */
export interface OmittedItem {
  rank: number;
  uri: string;
  node_id: NodeId;
  version_id: VersionId;
  scores: ScoresOut;
}

/** Closure context listed without text. */
export interface OmittedClosure {
  rank: number;
  rule: string;
  required: boolean;
  uri: string;
  node_id: NodeId;
  version_id: VersionId;
  /** `budget` or `max_nodes`. */
  reason: string;
}

/** `omitted` of an EvidencePack. */
export interface OmittedInfo {
  items: OmittedItem[];
  closure: OmittedClosure[];
  /**
   * Stage 1 candidate versions excluded under a bounded `assertion_cutoff`
   * because their `asserted_at` is unknown (after fixed filters, `as_of`,
   * lifecycle, tier, ACL and `!void`); `0` when unbounded.
   */
  undated_versions: number;
}

/** `budget` of an EvidencePack. */
export interface BudgetReport {
  max_bytes: number;
  used_bytes: number;
}

/** The query response document (spec 06 §8). */
export interface EvidencePack {
  /** `"0.1"`. */
  normadb: string;
  context: EvidenceContext;
  request_sha256: Sha256;
  replay: ReplayInfo;
  items: EvidenceItem[];
  attached: AttachedItem[];
  omitted: OmittedInfo;
  budget: BudgetReport;
  /** SHA-256 of the canonical pack without this member. */
  result_sha256: Sha256;
}

/** Per-stage counts (spec 06 §10); outside `result_sha256`. */
export interface ExplainReport {
  segments_total: number;
  segments_pruned: number;
  eligible_versions: number;
  eligible_passages: number;
  candidates_per_channel: Record<string, number>;
  lists_probed: number;
  graph_entries_read: number;
  hint_pruned_nodes: number;
}

/** A query result with its explain report, when one was requested. */
export interface QueryResult {
  pack: EvidencePack;
  explain?: ExplainReport;
}

/**
 * What a client stores to prove later what the database returned
 * (spec 06 §9). It is a valid {@link ReplayRequest}.
 */
export interface AuditRecord {
  /** The request, with `tx` and `as_of` pinned to the resolved values. */
  request: QueryRequest;
  /** `replay.token` of the pack. */
  token: string;
  /** `result_sha256` of the pack. */
  expect_result_sha256: Sha256;
  /** Labels to replay with (audit callers only). */
  labels?: string[];
}

/** A lookup request (spec 08 §5.2). */
export interface LookupRequest extends ReadParams {
  /** URIs (canonical or alias) to resolve. */
  uris?: string[];
  /** Node IDs to resolve. */
  node_ids?: NodeId[];
  /** Restrict to these variants; empty for all. */
  variants?: string[];
  /**
   * Return every visible version asserted at or before the cutoff, void
   * versions included, each with its `effective` intervals
   * ({@link LookupHistoryVersion}).
   */
  history?: boolean;
  /** Return each version's full text. */
  include_text?: boolean;
}

/** One version of a lookup with `history: false`: the effective version. */
export interface LookupCurrentVersion extends VersionOut {
  /** Present with `include_text`. */
  text?: string;
  state_hash?: Sha256;
  /** Never present without `history`. */
  effective?: never;
}

/**
 * One version of a lookup with `history: true`. It has no
 * `effective_from` / `effective_to`; instead `effective` lists the
 * intervals on which it is unsuperseded under the cutoff (for a void
 * version, where the void itself is unsuperseded).
 */
export interface LookupHistoryVersion extends VersionBase {
  /** `true` for a void version (a repeal, annulment or suspension). */
  void: boolean;
  effective: EffectiveInterval[];
  /** Present with `include_text`. */
  text?: string;
  state_hash?: Sha256;
  effective_from?: never;
  effective_to?: never;
}

/**
 * One version in a lookup result: {@link LookupCurrentVersion} with
 * `history: false`, {@link LookupHistoryVersion} with `history: true`.
 * Narrow with {@link isHistoryVersion}.
 */
export type LookupVersion = LookupCurrentVersion | LookupHistoryVersion;

/** Whether a lookup version comes from a `history: true` lookup. */
export function isHistoryVersion(v: LookupVersion): v is LookupHistoryVersion {
  return Array.isArray((v as { effective?: unknown }).effective);
}

/** One resolved node of a lookup. */
export interface LookupResult<V extends LookupVersion = LookupVersion> {
  node: NodeOut;
  versions: V[];
}

/** A lookup response. */
export interface LookupResponse<V extends LookupVersion = LookupVersion> {
  context: EvidenceContext;
  /** One per URI, then per node ID; `null` when the caller can see none. */
  results: (LookupResult<V> | null)[];
}

/** A lookup request with `history: true`. */
export type LookupHistoryRequest = LookupRequest & { history: true };
/** A lookup request without `history` (or with `history: false`). */
export type LookupCurrentRequest = LookupRequest & { history?: false };

/** A text request (spec 08 §5.3). */
export interface TextRequest extends ReadParams {
  spans: SpanInput[];
}

/** One fetched span. */
export interface TextSpanOut {
  span: Span;
  text: string;
}

/** A text response. */
export interface TextResponse {
  context: EvidenceContext;
  /** One per requested span; `null` when the version is not eligible. */
  spans: (TextSpanOut | null)[];
}

/** A traverse request (spec 08 §5.3). */
export interface TraverseRequest extends ReadParams {
  /** The node's URI. */
  node: string;
  direction: Direction;
  /** Edge kinds; empty for all. */
  edge_kinds?: string[];
  /** Page size, at most 1,000; default 100. */
  limit?: number | null;
  /** The previous page's `next_cursor`. */
  cursor?: string | null;
  /** Include each edge's `attrs` on its entry. */
  include_attrs?: boolean;
}

/** The state of an edge, as returned by traverse. */
export interface EdgeStateOut {
  valid_from: Day | null;
  /** `null` for `DAY_MAX`. */
  valid_to: Day | null;
  /** The edge's assertion day; `null` when unknown. */
  asserted_at: Day | null;
  /** The day the edge's end became known; `null` when open or ended in the original assertion. */
  end_asserted_at: Day | null;
  lifecycle: Lifecycle;
  tier: string | null;
  flags: string[];
}

/** One traversable entry. */
export interface TraverseEntry {
  edge_id: EdgeId;
  kind: string;
  severity: number;
  far: NodeOut;
  state: EdgeStateOut;
  evidence: Span | null;
  /** Present with `include_attrs`. */
  attrs?: Record<string, string>;
}

/** A traverse response. */
export interface TraverseResponse {
  context: EvidenceContext;
  node: NodeOut | null;
  entries: TraverseEntry[];
  next_cursor: string | null;
}

export type ScanMode = "in_force" | "timeline";

export type ScanOrder = "valid_from_asc" | "valid_from_desc";

/** What a scan lists; `versions` when absent. */
export type ScanTarget = "versions" | "edges" | "mentions";

export interface ScanWindow {
  from?: Day | null;
  to?: Day | null;
}

export interface ValidFromRange {
  gte?: Day;
  gt?: Day;
  lte?: Day;
  lt?: Day;
}

export interface ScanPage {
  limit?: number | null;
  cursor?: string | null;
}

export interface ScanRequest extends ReadParams {
  target?: ScanTarget;
  mode?: ScanMode;
  window?: ScanWindow | null;
  valid_from?: ValidFromRange | null;
  include_superseded?: boolean;
  order?: ScanOrder;
  filter?: QueryFilter;
  page?: ScanPage;
  count?: boolean;
  text?: { max_bytes_per_row?: number | null } | null;
  budget?: { max_bytes?: number | null };
}

export interface ScanVersionOut {
  version_id: VersionId;
  node_id: NodeId;
  variant: string;
  title: string | null;
  valid_from: Day | null;
  valid_to: Day | null;
  asserted_at: Day | null;
  effective: EffectiveInterval[];
  superseded: boolean;
  lifecycle: Lifecycle;
  tier: string | null;
  flags: string[];
  text_sha256: Sha256;
  source: Source;
}

export interface ScanText {
  text: string;
  truncated: boolean;
}

export interface ScanRow {
  node: NodeOut;
  version: ScanVersionOut;
  text?: ScanText;
}

/** An edge as listed by an edge scan. */
export interface ScanEdgeOut {
  edge_id: EdgeId;
  kind: string;
  src_node: NodeId;
  dst_node: NodeId | null;
  dst_mention: MentionId | null;
  severity: number;
  evidence: Span | null;
  target_span: Span | null;
  attrs: Record<string, string>;
  source: Source;
  created_tx: Tx;
  state: EdgeStateOut;
}

/** One row of an edge scan; `dst` is `null` for an unresolved mention target. */
export interface ScanEdgeRow {
  edge: ScanEdgeOut;
  src: NodeOut;
  dst: NodeOut | null;
}

/** The state of a mention. */
export interface MentionStateOut {
  node_id: NodeId | null;
  lifecycle: Lifecycle;
  confidence: number;
}

/** A mention as listed by a mention scan. */
export interface ScanMentionOut {
  mention_id: MentionId;
  span: Span;
  surface: string;
  expected_kind: string | null;
  source: Source;
  created_tx: Tx;
  state: MentionStateOut;
}

/** One row of a mention scan; `node` is the resolved node, if any. */
export interface ScanMentionRow {
  mention: ScanMentionOut;
  node: NodeOut | null;
}

export interface ScanResponse {
  normadb: string;
  context: EvidenceContext;
  request_sha256: Sha256;
  replay: ReplayInfo;
  target?: Exclude<ScanTarget, "versions">;
  mode: ScanMode;
  order: ScanOrder;
  rows: ScanRow[];
  edges?: ScanEdgeRow[];
  mentions?: ScanMentionRow[];
  total_count: number | null;
  next_cursor: string | null;
  budget: BudgetReport;
  result_sha256: Sha256;
}

/** A replay request (spec 08 §5.4). */
export interface ReplayRequest {
  request: QueryRequest;
  token: string;
  labels?: string[];
  expect_result_sha256?: Sha256;
}

/** A replay response. */
export interface ReplayResponse {
  pack: EvidencePack;
  /** Set when `expect_result_sha256` was given. */
  match: boolean | null;
}

/** `GET /head`. */
export interface HeadResponse {
  tx: Tx;
  manifest_sha256?: Sha256;
  committed_at?: TimestampUs;
  pack?: PackEcho;
  settings?: Record<string, unknown>;
  [extra: string]: unknown;
}

/** A change-log row (spec 03 §9). */
export interface ChangeRow {
  tx: Tx;
  seq: number;
  op: "add" | "state" | "correct" | "review" | "resolve" | "redirect" | "erase" | "withdraw" | (string & {});
  entity: "node" | "version" | "edge" | "mention" | (string & {});
  id: bigint;
  uri: string | null;
  batch_id: BatchId;
  /** `request`, `trigger:<name>` or `rollback`. */
  cause: string;
}

/** `GET /changes`. */
export interface ChangesResponse {
  changes: ChangeRow[];
  /** Cursor for the next call, or `null` when caught up. */
  next_from_tx: Tx | null;
  /** The head commit when the page was read. */
  head_tx?: Tx;
}

/** Options of `changes()`. */
export interface ChangesOptions {
  from_tx?: IdInput;
  limit?: number;
}

/** A manifest (spec 03); returned as parsed JSON. */
export type Manifest = Record<string, unknown> & { tx?: Tx };

/** `GET /views/{tx}`: canonical file list for external engines. */
export interface ViewResponse {
  tx?: Tx;
  [extra: string]: unknown;
}

/** A reference to an item: batch-local `{ref}` or existing `{id}`. */
export type ItemRef = { ref: string; id?: never } | { id: IdInput; ref?: never };

/** A version, edge or mention by ID. */
export interface TargetId {
  type: TargetType;
  id: IdInput;
}

/** A version, edge or mention by ID or batch-local ref. */
export type TargetRef =
  | { type: TargetType; id: IdInput; ref?: never }
  | { type: TargetType; ref: string; id?: never };

/** A span naming its version by reference. */
export interface InputSpan {
  version: ItemRef;
  byte_start: number;
  byte_len: number;
}

/** An ACL on a new item. */
export interface InputAcl {
  allow: string[];
  deny?: string[];
}

/** `state` of a new version (or edge, see {@link InputEdgeState}). */
export interface InputState {
  valid_from?: Day | null;
  valid_to?: Day | null;
  /**
   * When the outside authority published, issued or filed the item;
   * `null` (the default) when unknown. Never derived. A pack may require
   * it per kind (K8).
   */
  asserted_at?: Day | null;
  /** Default `proposed`. */
  lifecycle?: Lifecycle;
  tier: string;
  flags?: string[];
  acl?: InputAcl;
}

/** `state` of a new edge: the version state plus `end_asserted_at`. */
export interface InputEdgeState extends InputState {
  /**
   * The day the edge's end became known; `null` (the default) when the
   * end was part of the original assertion or the edge is open (K14).
   */
  end_asserted_at?: Day | null;
}

/**
 * `set` of a state change. Fields not named keep their value; an explicit
 * `null` is sent as `null` (e.g. `asserted_at: null` clears it to unknown).
 */
export interface InputStatePatchSet {
  valid_from?: Day | null;
  valid_to?: Day | null;
  /** Sets the assertion day; `null` clears it. Needs `correction` on a dated item (K13). */
  asserted_at?: Day | null;
  /** Edges only: the day the edge's end became known (K13, K14). */
  end_asserted_at?: Day | null;
  lifecycle?: Lifecycle;
  tier?: string;
  acl?: InputAcl;
  flags_set?: string[];
  flags_clear?: string[];
}

/** A row of the `nodes` table. */
export interface InputNode {
  uri: string;
  kind: string;
  scope?: string;
  attrs?: Record<string, string>;
  aliases?: string[];
}

/** A row of the `versions` table. */
export interface InputVersion {
  ref?: string;
  /** The node's URI. */
  node: string;
  variant?: string;
  title?: string | null;
  text?: string;
  attrs?: Record<string, string>;
  evidence?: InputSpan[];
  source: SourceInput;
  /**
   * Immutable. `true` records that the version key has no content over the
   * valid interval (repeal, annulment, suspension). A void version has
   * empty text and no passages, vectors or evidence (K15).
   */
  void?: boolean;
  state: InputState;
}

/** A row of the `passages` table. */
export interface InputPassage {
  version: ItemRef;
  seq: number;
  byte_start: number;
  byte_len: number;
  vectors?: Record<string, Vector | string>;
}

/**
 * A row of the `vectors` table: a vector for a passage of an existing
 * version, in a space where the passage has none yet. An existing vector
 * is never replaced.
 */
export interface InputVector {
  /** The existing version's ID. */
  version: IdInput;
  seq: number;
  space: string;
  vector: Vector | string;
}

/** A row of the `edges` table. */
export interface InputEdge {
  ref?: string;
  kind: string;
  /** Source node URI. */
  src: string;
  /** Destination node URI (or use `dst_mention`). */
  dst?: string | null;
  dst_mention?: ItemRef | null;
  severity?: number;
  evidence?: InputSpan | null;
  target_span?: InputSpan | null;
  attrs?: Record<string, string>;
  source: SourceInput;
  state: InputEdgeState;
}

/** `resolution` of a new mention. */
export interface InputMentionResolution {
  node?: string | null;
  confidence?: number;
  lifecycle?: Lifecycle;
}

/** A row of the `mentions` table. */
export interface InputMention {
  ref?: string;
  version: ItemRef;
  byte_start: number;
  byte_len: number;
  surface: string;
  expected_kind?: string | null;
  source: SourceInput;
  resolution?: InputMentionResolution | null;
}

/** A row of the `state_changes` table. */
export interface InputStateChange {
  target: TargetId;
  set: InputStatePatchSet;
  /** The `tx` of the state row the client last saw. */
  expect_tx?: IdInput | null;
  /**
   * A non-empty note explaining a change to a time coordinate. Required
   * (K13) to change `valid_from`, `valid_to`, `asserted_at` or
   * `end_asserted_at` of an item whose previous `asserted_at` is known.
   */
  correction?: string;
}

/** A row of the `reviews` table. */
export interface InputReview {
  target: TargetRef;
  verdict: Verdict;
  tier?: string | null;
  note?: string | null;
}

/** A row of the `resolutions` table. */
export interface InputResolution {
  /** Mention ID. */
  mention: IdInput;
  /** Node URI, or `null` to unresolve. */
  node?: string | null;
  confidence?: number | null;
  lifecycle?: Lifecycle | null;
}

/** A row of the `redirects` table. */
export interface InputRedirect {
  node: string;
  to?: string | null;
}

/** A row of the `erasures` table. */
export interface InputErasure {
  target: TargetId;
  reason: string;
  immediate?: boolean;
}

/** Record type of each input table. */
export interface InputTables {
  nodes: InputNode;
  versions: InputVersion;
  passages: InputPassage;
  vectors: InputVector;
  edges: InputEdge;
  mentions: InputMention;
  state_changes: InputStateChange;
  reviews: InputReview;
  resolutions: InputResolution;
  redirects: InputRedirect;
  erasures: InputErasure;
}

/** The name of an input table. */
export type InputTableName = keyof InputTables;

/** Every input table, in staging order. */
export const INPUT_TABLES: readonly InputTableName[] = Object.freeze([
  "nodes",
  "versions",
  "passages",
  "vectors",
  "edges",
  "mentions",
  "state_changes",
  "reviews",
  "resolutions",
  "redirects",
  "erasures",
] as const);

/** `POST /batches`. */
export interface OpenBatchRequest {
  producer: string;
  producer_version?: string;
  note?: string;
  /** Import mode: allow new items to start `rejected` (K7); requires admin. */
  import?: boolean;
}

/** The response of `POST /batches`. */
export interface OpenBatchResponse {
  batch_id: BatchId;
}

/** IDs assigned to batch-local names. */
export interface AssignedIds {
  nodes: Record<string, NodeId>;
  versions: Record<string, VersionId>;
  edges: Record<string, EdgeId>;
  mentions: Record<string, MentionId>;
}

/** The state of a batch. */
export type BatchState = "open" | "queued" | "building" | "built" | "committing" | "committed" | "rejected";

/** `GET /batches/{id}`. */
export interface BatchStatus {
  batch_id: BatchId;
  state: BatchState | (string & {});
  tx: Tx | null;
  assigned: AssignedIds | null;
  triggered: number | null;
  error: NormaErrorBody["error"] | null;
  [extra: string]: unknown;
}

/** `POST /reviews` (spec 08 §6.3). */
export interface ReviewsRequest {
  reviews: InteractiveReview[];
  /** Move targets to `verified` when the review rules are satisfied. */
  apply?: boolean;
  idempotency_key?: string;
  expected_head_tx?: IdInput;
}

export interface InteractiveReview extends InputReview {
  expect_tx?: IdInput | null;
  expect_state_hash?: Sha256 | null;
}

/** What happened to one reviewed target. */
export interface ReviewTargetOutcome {
  target_type: TargetType;
  target_id: bigint;
  verified: boolean;
  remaining_approvals: number;
  blocked_by_reject: boolean;
}

/** The result of `POST /reviews`. */
export interface ReviewsOutcome {
  tx: Tx;
  manifest_sha256: Sha256;
  batch_id: BatchId;
  review_ids: ReviewId[];
  targets: ReviewTargetOutcome[];
  triggered: number;
  kind?: string;
  idempotent_replay?: boolean;
  state_hashes?: StateHashes;
  rejected?: Array<{ type: TargetType; id: bigint }>;
}

/** `POST /rollback`. */
export interface RollbackRequest {
  batch_ids: BatchId[];
  purge?: boolean;
  reason: string;
}

/** `POST /erase`. */
export interface EraseRequest {
  targets: EraseTarget[];
  reason: string;
  immediate?: boolean;
  idempotency_key?: string;
}

export type EraseTargetType = TargetType | "node" | "node_attrs";

export interface EraseTarget {
  type: EraseTargetType;
  id: IdInput;
}

/** The result of a commit made by an admin endpoint. */
export interface CommitResult {
  tx: Tx;
  manifest_sha256?: Sha256;
  [extra: string]: unknown;
}

/** `POST /pins`. */
export interface CreatePinRequest {
  pin_id: string;
  tx: IdInput;
  reason: string;
  /** Microseconds since the epoch, or `null` for no expiry. */
  expires_at?: IdInput | null;
}

/** A pin. */
export interface Pin {
  pin_id: string;
  tx: Tx;
  reason: string;
  expires_at: TimestampUs | null;
  created_at?: TimestampUs;
  [extra: string]: unknown;
}

/** `POST /compact`. */
export interface CompactRequest {
  /** Compact every live segment into one. */
  all?: boolean;
  /** @deprecated Alias of `all`, renamed on the wire. */
  all_segments?: boolean;
  /** Compact these segments (16 hex digits each; numbers are converted). */
  segment_ids?: Array<string | number | bigint>;
}

/** A verification check. */
export type VerifyCheck = "chain" | "files" | "rebuild" | "invariants" | "oracle";

/** One issue found by a check. */
export interface VerifyIssue {
  rule: string;
  target: string | null;
  message: string;
}

/** The result of one check. */
export interface CheckResult {
  check: VerifyCheck;
  passed: boolean;
  checked: number;
  issues: VerifyIssue[];
}

/** The result of `POST /verify`. */
export interface VerifyReport {
  passed: boolean;
  tx: Tx;
  checks: CheckResult[];
}

/** `POST /v1/databases`. */
export interface CreateDatabaseRequest {
  name: string;
  /** The pack (TOML source); sent as `pack_toml`. */
  pack_toml?: string;
  /** @deprecated Alias of `pack_toml`, renamed on the wire. */
  pack?: string;
  /** Storage URL (`file:///…`, `s3://…`); default the server's `data_dir`. */
  storage_url?: string;
  settings?: Record<string, unknown>;
  start_committer?: boolean;
}
/** Liveness / readiness result. */
export interface HealthStatus {
  ok: boolean;
  status: number;
  body: unknown;
}

/** An error code. */
export type NormaErrorCode =
  | "invalid_request"
  | "unauthenticated"
  | "forbidden"
  | "not_found"
  | "conflict"
  | "invariant_violation"
  | "review_required"
  | "pack_change_forbidden"
  | "trigger_too_large"
  | "replay_unavailable"
  | "reconstruction_limit"
  | "not_committer"
  | "unavailable"
  | "corrupt"
  | (string & {});

/** One violation in an error. */
export interface NormaErrorDetail {
  rule?: string;
  target?: { type: TargetType | (string & {}); id?: bigint; ref?: string } | null;
  message: string;
  [extra: string]: unknown;
}

/** An error body. */
export interface NormaErrorBody {
  error: {
    code: NormaErrorCode;
    message: string;
    details?: NormaErrorDetail[];
  };
}

/** Metadata of an HTTP response (spec 08 §1). */
export interface ResponseMeta {
  status: number;
  /** `x-normadb-tx`: the commit served. */
  tx: Tx | null;
  /** `x-normadb-request-id`. */
  requestId: string | null;
}

export interface WriteOptions {
  signal?: AbortSignal;
  timeoutMs?: number;
  headers?: Record<string, string>;
  idempotencyKey?: string;
}

export interface ListDatabasesOptions {
  prefix?: string;
  cursor?: string;
  limit?: number;
  scan_root?: boolean;
}

export interface DatabaseEntry {
  name: string;
  open: boolean;
  committer_active: boolean;
  configured: boolean;
  known: boolean;
  [extra: string]: unknown;
}

export interface DatabaseList {
  databases: DatabaseEntry[];
  next_cursor: string | null;
}

export interface DatabaseInfo {
  database: string;
  db_id: string;
  tx: Tx;
  manifest_sha256: Sha256 | null;
  open: boolean;
  committer_active: boolean;
  configured: boolean;
  wal_entries: number;
  segments: number;
  pack: PackEcho;
  settings: Record<string, unknown>;
  [extra: string]: unknown;
}

export interface DatabaseDeleted {
  database: string;
  deleted: boolean;
  data_deleted: boolean;
  lease_released: boolean;
  objects_deleted: number;
  resumed: boolean;
  [extra: string]: unknown;
}

export interface MountDatabaseRequest {
  storage: string;
  cache_ring_blocks?: number;
  cache_small_file_limit?: number;
  ring_dir?: string;
  max_cached_commits?: number;
}

export interface DatabaseMounted {
  database: string;
  mounted: boolean;
  already_mounted: boolean;
  db_id: string;
  tx: Tx;
  manifest_sha256: Sha256 | null;
  [extra: string]: unknown;
}

export interface DatabaseUnmounted {
  database: string;
  unmounted: boolean;
  lease_released: boolean;
  [extra: string]: unknown;
}

export interface InlinePassage {
  seq?: number;
  byte_start?: number;
  byte_len?: number;
  vectors?: Record<string, Vector | string>;
}

export interface MutateVersion extends InputVersion {
  passages?: InlinePassage[];
}

export interface MutateStateChange extends InputStateChange {
  state_note?: string;
  expect_state_hash?: Sha256;
}

export interface MutateRequest {
  idempotency_key?: string;
  expected_head_tx?: IdInput;
  producer?: string;
  producer_version?: string;
  nodes?: InputNode[];
  versions?: MutateVersion[];
  passages?: InputPassage[];
  vectors?: InputVector[];
  edges?: InputEdge[];
  mentions?: InputMention[];
  state_changes?: MutateStateChange[];
  reviews?: InputReview[];
  resolutions?: InputResolution[];
  redirects?: InputRedirect[];
  erasures?: InputErasure[];
}

export interface CreateVersionRequest extends Omit<InputVersion, "node" | "ref"> {
  idempotency_key?: string;
  expected_head_tx?: IdInput;
  producer?: string;
  producer_version?: string;
  node?: InputNode;
  node_uri?: string;
  passages?: InlinePassage[];
}

export interface StatePatchRequest {
  set: InputStatePatchSet;
  correction?: string;
  state_note?: string;
  expect_tx?: IdInput;
  expect_state_hash?: Sha256;
  expected_head_tx?: IdInput;
  idempotency_key?: string;
}

export interface RetractRequest {
  note?: string;
  expect_tx?: IdInput;
  expect_state_hash?: Sha256;
  expected_head_tx?: IdInput;
  idempotency_key?: string;
}

export interface StateHashes {
  versions: Record<string, Sha256>;
  edges: Record<string, Sha256>;
}

export interface MutationOutcome {
  tx: Tx;
  manifest_sha256: Sha256;
  batch_id: BatchId;
  kind: string;
  idempotent_replay: boolean;
  assigned: AssignedIds;
  state_hashes: StateHashes;
  triggered: number;
  version_id?: VersionId;
  draft_id?: string;
  draft_deleted?: boolean;
  [extra: string]: unknown;
}

export interface CreateDraftRequest {
  draft_id?: string;
  acl?: InputAcl | null;
  payload: MutateRequest;
}

export interface SaveDraftRequest {
  expect_rev: number;
  acl?: InputAcl | null;
  payload: MutateRequest;
}

export interface DraftCreated {
  draft_id: string;
  draft_rev: number;
  owner_principal: string;
  updated_at: TimestampUs;
}

export interface DraftSummary extends DraftCreated {
  acl: InputAcl | null;
}

export interface Draft extends DraftSummary {
  payload: MutateRequest;
}

export interface DraftDeleted {
  draft_id: string;
  deleted: boolean;
}

export interface DraftPreview {
  draft_id: string;
  draft_rev: number;
  valid: boolean;
  code?: NormaErrorCode;
  message?: string;
  violations: NormaErrorDetail[];
  triggered?: number;
  base_tx?: Tx;
  assigned?: AssignedIds;
  [extra: string]: unknown;
}

export type SyncMode = "upsert" | "scoped_reconcile";
export type MatchBy = "text_sha256" | "text_and_attrs" | "source_sha256";
export type UpdateStrategy = "supersede" | "close_and_replace" | "retract_and_replace";
export type NodeAttrsMismatch = "error" | "ignore";

export type MissingPolicy =
  | { action: "ignore" }
  | { action: "retract" }
  | { action: "void"; valid_from: Day; asserted_at?: Day | null }
  | { action: "close_valid_to"; valid_to: Day; end_asserted_at?: Day | null; correction?: string };

export interface SyncScopeFilter {
  uri_prefix?: string;
  variant?: string;
  node_kinds?: string[];
  scope?: string;
  source_producer?: string;
  allow_full_scan?: boolean;
}

export interface SyncPassage {
  seq: number;
  byte_start: number;
  byte_len: number;
  vectors?: Record<string, Vector | string>;
}

export interface SyncItem {
  uri: string;
  kind: string;
  scope: string;
  node_attrs?: Record<string, string>;
  aliases?: string[];
  variant?: string;
  title?: string | null;
  text?: string;
  attrs?: Record<string, string>;
  evidence?: InputSpan[];
  source?: SourceInput;
  void?: boolean;
  state?: InputState;
  passages?: SyncPassage[];
  correction?: string;
  state_note?: string;
}

export interface SyncEdge {
  kind: string;
  src_uri: string;
  dst_uri: string;
  severity?: number;
  evidence?: InputSpan | null;
  target_span?: InputSpan | null;
  attrs?: Record<string, string>;
  source: SourceInput;
  state: InputEdgeState;
  sync_key?: string;
  correction?: string;
  state_note?: string;
}

export interface SyncRequest {
  idempotency_key?: string;
  mode?: SyncMode;
  dry_run?: boolean;
  expected_head_tx?: IdInput;
  scope_filter?: SyncScopeFilter;
  match_by?: MatchBy;
  update_strategy?: UpdateStrategy;
  node_attrs_mismatch?: NodeAttrsMismatch;
  missing_policy?: MissingPolicy;
  correction?: string;
  state_note?: string;
  producer?: string;
  producer_version?: string;
  items?: SyncItem[];
  edges?: SyncEdge[];
}

export interface SyncCounts {
  nodes_added: number;
  versions_added: number;
  versions_superseded: number;
  versions_state_updated: number;
  versions_retracted: number;
  versions_voided: number;
  versions_unchanged: number;
  edges_added: number;
  edges_state_updated: number;
  edges_retracted: number;
  edges_closed: number;
  edges_unchanged: number;
}

export interface StateHashEntry {
  target_type: TargetType;
  target_id: bigint;
  state_hash: Sha256;
}

export interface SyncOutcome {
  tx: Tx | null;
  manifest_sha256: Sha256 | null;
  batch_id: BatchId | null;
  dry_run: boolean;
  idempotent_replay: boolean;
  counts: SyncCounts;
  assigned: AssignedIds;
  state_hashes: StateHashEntry[];
  triggered: number;
  violations: NormaErrorDetail[];
  [extra: string]: unknown;
}
