// The shapes of docs/api.md. Answers may have more fields and enum values than
// these, so string types from the engine stay open where that can happen.

export type Kind = "entity" | "passage" | "relation";
export type Right =
  | "read" | "write" | "branch" | "merge" | "snapshot" | "permissions" | "ontology"
  | "purge" | "declare_destroyed" | "admin";

/** Known values help the editor, and unknown ones are still allowed. */
type Open<T extends string> = T | (string & {});

export interface ReadAt {
  /** Default `main`. */
  branch?: string;
  /** A retained snapshot. Not together with `branch`. */
  snapshot?: string;
  at_seq?: number;
  /** At least this commit. Use it to read your own writes. */
  min_seq?: number;
  latest?: boolean;
}
export interface SnapshotRef { branch: string | null; seq: number; name?: string }
export interface Warning { code: string; message: string }

// Records

export type Value = string | number | boolean | string[] | number[] | boolean[];
export interface Source { uri?: string; document?: string; passage?: string; note?: string }
/** `values` as a string is base64 of little-endian float32. See `encodeVector`. */
export interface DenseVector { values: number[] | string; model?: string; version?: string }
export interface SparseVector {
  indices: number[]; weights: number[]; model?: string; version?: string;
}
export interface MultiVector {
  values: number[][] | string; count?: number; model?: string; version?: string;
}

interface Common {
  id?: string;
  type: string;
  properties?: { [name: string]: Value };
  source?: Source;
  /** 0 to 1. */
  confidence?: number;
  /** Inclusive, RFC 3339 in UTC. */
  valid_from?: string;
  /** Exclusive, RFC 3339 in UTC. */
  valid_to?: string;
  /** Name of an access list. */
  acl?: string;
  vectors?: { [space: string]: DenseVector };
  sparse?: { [space: string]: SparseVector };
  tokens?: { [space: string]: MultiVector };
}
export interface Entity extends Common { kind: "entity"; key?: string; aliases?: string[] }
export interface Passage extends Common {
  kind: "passage"; key?: string; text: string; document?: string; position?: number;
  mentions?: string[];
}
export interface Relation extends Common {
  kind: "relation"; from: string; to: string; qualifier?: string;
}
/** `Record` in docs/api.md. TypeScript already uses that name. */
export type NormaRecord = Entity | Passage | Relation;
/** A record from an answer, which always has its ID. */
export type Stored<T extends NormaRecord = NormaRecord> = T & { id: string };

// Search

export type Filter =
  | { and: Filter[] }
  | { or: Filter[] }
  | { not: Filter }
  | {
      field: string; op: "eq" | "ne" | "lt" | "lte" | "gt" | "gte";
      value: string | number | boolean;
    }
  | { field: string; op: "in"; value: (string | number | boolean)[] }
  | { field: string; op: "contains"; value: string | number | boolean }
  | { field: string; op: "exists"; value?: boolean };

export interface Weights {
  text?: number; vector?: number; sparse?: number; alias?: number; graph?: number;
}
export interface Include {
  properties?: boolean | string[];
  text?: boolean;
  vectors?: boolean;
  evidence?: boolean;
  parent?: boolean;
  linked?: number;
}
export interface VectorQuery { space: string; values: number[] | string; weight?: number }

export interface SearchRequest extends ReadAt {
  text?: string | { query: string; fields?: { [name: string]: number }; match?: "any" | "all" };
  vectors?: VectorQuery[];
  sparse?: { space: string; indices: number[]; weights: number[]; weight?: number }[];
  aliases?: boolean;
  start?: string[];

  kinds?: Kind[];
  types?: string[];
  filter?: Filter;
  valid_at?: string;
  min_confidence?: number;
  within?: { ids: string[]; hops: 1 | 2; relations?: string[] };

  /** Off by default. `^` before a relation follows it backwards. */
  expand?: {
    method?: "typed" | "pagerank";
    hops?: 1 | 2;
    relations?: string[];
    per_node?: number;
    intermediates?: number;
    damping?: number;
  };
  follow_chains?: { relations: string[]; max_steps?: number };
  relation_weights?: { [type: string]: number };
  answer_types?: { type: string; weight?: number }[];
  answer_types_only?: boolean;

  fusion?: { method: "rrf"; k?: number; weights?: Weights } | { method: "linear"; weights: Weights };
  maxsim?: { space: string; values: number[][] | string; count?: number; candidates?: number };
  exact?: boolean;
  effort?: number;

  limit?: number;
  include?: Include;
  explain?: boolean;
  deadline_ms?: number;
}

export interface Step {
  from: string; relation: string; type: string; to: string; backwards: boolean;
}
/** `implied` marks a chain. Its steps are the stored relations behind it. */
export interface Path { score: number; implied: boolean; steps: Step[] }
export interface Evidence {
  found_by: {
    search: Open<"text" | "vector" | "sparse" | "alias" | "graph" | "maxsim">;
    space?: string; rank: number; score?: number;
  }[];
  paths: Path[];
  source?: Source;
  confidence?: number;
  valid_from?: string;
  valid_to?: string;
  restored_from?: Open<"deleted">;
}
export interface Hit {
  id: string;
  /** Compare only within one answer. */
  score: number;
  record: Stored;
  evidence?: Evidence;
  parent?: Stored;
  linked?: { relation: string; record: Stored }[];
}
export interface Explain {
  plan: {
    vector: Open<"none" | "scan" | "clusters">;
    permitted: number | string;
    text: Open<"none" | "skip" | "exhaustive">;
    shards: number;
  };
  stages: {
    name: string; took_ms: number; candidates?: number;
    detail?: { [key: string]: number | string | boolean };
  }[];
  terms?: { term: string; documents: number; weight: number }[];
  hits: {
    id: string; parts: { search: string; rank: number; raw?: number; contribution: number }[];
  }[];
}
export interface SearchResponse {
  snapshot: SnapshotRef;
  results: Hit[];
  /** False if a limit cut the search. `warnings` says which. */
  complete: boolean;
  warnings: Warning[];
  took_ms: number;
  explain?: Explain;
}

// Reading and exploring

export interface ListRequest extends ReadAt {
  types?: string[];
  kinds?: Kind[];
  filter?: Filter;
  valid_at?: string;
  /** Page size, at most 1,000. */
  limit?: number;
  include?: Include;
}
export interface CountRequest extends ReadAt {
  types?: string[]; kinds?: Kind[]; filter?: Filter; valid_at?: string; by?: string;
}
export interface CountResponse {
  snapshot: SnapshotRef; count: number; groups?: { value: Value; count: number }[];
}
export interface NeighborsRequest extends ReadAt {
  id: string; relations?: string[]; valid_at?: string; limit?: number; cursor?: string;
  include?: Include;
}
export interface NeighborGroup {
  type: string;
  backwards: boolean;
  total: number;
  items: { relation: Stored<Relation>; record: Stored }[];
  next_cursor: string | null;
}
export interface NeighborsResponse {
  snapshot: SnapshotRef; node: Stored; groups: NeighborGroup[];
}
export interface DuplicatePair { a: string; b: string; score: number; reasons: string[] }

// Writes

export type Operation =
  | { op: "put"; record: NormaRecord }
  | { op: "create"; record: NormaRecord }
  | { op: "patch"; id: string; set?: Partial<NormaRecord>; unset?: string[] }
  | { op: "delete"; id: string }
  | { op: "combine"; from: string; into: string }
  | { op: "uncombine"; id: string };

export interface WriteResponse {
  request_id: string;
  status: Open<"committed" | "confirmed">;
  /** Null in fast mode. */
  seq: number | null;
  /** One per operation. */
  ids: string[];
  /** True if this request ID was already applied. */
  replayed: boolean;
  upload_lag_ms?: number;
  warnings: Warning[];
}
export interface Violation {
  operation?: number; id: string; rule: string; message: string; field?: string;
}
export interface Rejected { line: number; code: string; message: string }
export interface Changed { request_id: string; seq: number; replayed: boolean }

export interface ExportRequest {
  branch?: string;
  snapshot?: string;
  kinds?: Kind[];
  types?: string[];
  filter?: Filter;
  include_vectors?: boolean;
  expires_in_s?: number;
}

// Branches, merges and snapshots

export interface Branch {
  name: string; parent: string | null; created_at: string; seq: number; version: number;
}
export interface Counts { created: number; changed: number; deleted: number }
export type Direction = "to_parent" | "from_parent";
export interface DiffRequest {
  direction?: Direction;
  types?: string[];
  kinds?: Kind[];
  changes?: ("created" | "changed" | "deleted")[];
  only_conflicts?: boolean;
  /** Of the source's record. The upper bound isn't included. */
  min_confidence?: number;
  max_confidence?: number;
  /** This many random changes of those that match, at most 1,000. The same seed gives the same ones. */
  sample?: number;
  seed?: number;
  min_seq?: number;
  limit?: number;
  cursor?: string;
}
export interface Change {
  id: string;
  change: "created" | "changed" | "deleted";
  base: Stored | null;
  source: Stored | null;
  target: Stored | null;
  fields: string[];
  conflicts: string[];
  /** Someone could newly see this record. */
  widens_access: boolean;
}
/** `counts` and `conflicts` cover every change that matches the request, on all pages. */
export interface Diff {
  source_version: number;
  target_version: number;
  counts: Counts;
  conflicts: number;
  /** Settings of the schema that both sides changed. Settle one with the ID `@schema/<path>`. */
  schema_conflicts: string[];
  changes: Change[];
  next_cursor: string | null;
}
export type Resolution =
  | { id: string; field?: string; take: "source" | "target" }
  | { id: string; field?: string; take: "value"; value: unknown };
export interface MergeRequest {
  direction?: Direction;
  /** The two versions that were reviewed. */
  source_version: number;
  target_version: number;
  resolutions?: Resolution[];
  message?: string;
}
export interface MergeCheck {
  source_version: number;
  target_version: number;
  counts: Counts;
  unresolved: { id: string; field: string }[];
  violations: Violation[];
  can_merge: boolean;
}
export interface RetainedSnapshot {
  name: string; branch: string | null; seq: number; created_at: string; expires_at: string | null;
}

// Permissions and purges

export interface Acl { name: string; allow: string[]; deny: string[]; version: number }
export interface Purge {
  id: string;
  state: Open<
    | "started" | "hidden" | "rewriting" | "waiting" | "complete" | "complete_declared" | "blocked"
  >;
  records: number;
  created_at: string;
  hidden_at: string | null;
  completed_at: string | null;
  waiting_for: string[];
  open_nodes: string[];
  left_without_link: number;
  declared: { node: string; by: string | null; at: string }[];
}

// Ontology

export interface Property {
  name: string;
  type: Open<"string" | "text" | "int" | "float" | "bool" | "date" | "datetime">;
  list: boolean;
  required: boolean;
  unique: boolean;
  indexed: boolean;
}
export interface CompiledOntology {
  entities: {
    name: string; parents: string[]; subtypes: string[]; properties: Property[]; label?: string;
    description?: string;
  }[];
  passages: { name: string; parents: string[]; properties: Property[] }[];
  relations: {
    name: string; parents: string[]; from: string[]; to: string[]; inverse?: string;
    chain: boolean; weight: number; max_from?: number; max_to?: number; properties: Property[];
    label?: string; description?: string;
  }[];
}
export interface Ontology {
  snapshot: SnapshotRef; version: number; source: string; compiled: CompiledOntology;
}
export interface OntologyCheck {
  ok: boolean;
  errors: { line: number; column: number; message: string }[];
  violations: Violation[];
  violation_count: number;
  changes: string[];
}

// Namespaces

export interface VectorSpace {
  name: string; kind: "dense" | "sparse" | "multi"; dimensions?: number;
  distance?: "cosine" | "dot" | "l2";
}
export interface NamespaceSettings {
  /** Whether records need an access list. Can't be changed later. */
  permissions: boolean;
  strict_bm25?: boolean;
  vector_spaces?: VectorSpace[];
  ontology?: string;
}
export interface NamespaceInfo extends NamespaceSettings {
  name: string; created_at: string; seq: number;
}
export interface NamespaceStatus {
  writer: { node: string; epoch: number } | null;
  seq: number;
  unfolded_records: number;
  shards: number;
  branches: number;
  snapshots: number;
  open_nodes: string[];
}
export interface Usage {
  records: number; bytes_stored: number; writes: number; queries: number; since: string;
}
export interface Me {
  user: string | null; groups_count: number | null; rights: Right[]; namespaces: string[];
}

export type ErrorCode = Open<
  | "connection" | "bad_answer"
  | "bad_json" | "bad_request" | "unknown_field" | "bad_id" | "bad_cursor" | "bad_vector"
  | "not_indexed" | "groups_required" | "groups_mismatch" | "too_many_groups" | "limit_exceeded"
  | "bad_key" | "unknown_caller" | "right_required" | "caller_not_allowed" | "review_forbidden"
  | "not_found" | "namespace_not_found" | "branch_not_found" | "snapshot_not_found" | "no_route"
  | "method_not_allowed" | "already_exists" | "version_changed" | "merge_conflict"
  | "branch_has_children" | "request_id_reused" | "request_expired" | "base_too_old" | "purged"
  | "snapshot_expired" | "export_expired" | "too_large" | "bad_content_type" | "rule_violation"
  | "slow_down" | "internal" | "damaged_object" | "refused_after_crash" | "not_ready"
  | "shutting_down" | "overloaded" | "not_writer" | "storage_unavailable" | "permissions_stale"
  | "behind" | "outcome_unknown" | "deadline_exceeded"
>;
