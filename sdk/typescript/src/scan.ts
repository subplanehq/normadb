/** Scan requests and responses. */

import type { EdgeDetails, VersionDetails, VersionProjection } from "./projection.ts";
import type {
  BudgetReport,
  Day,
  EdgeId,
  EdgeStateOut,
  EffectiveInterval,
  EvidenceContext,
  Lifecycle,
  MentionId,
  NodeId,
  NodeOut,
  QueryFilter,
  ReadParams,
  ReplayInfo,
  Sha256,
  Source,
  Span,
  Tx,
  VersionId,
} from "./types.ts";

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

export interface ScanRequest extends ReadParams, VersionProjection {
  target?: ScanTarget;
  mode?: ScanMode;
  window?: ScanWindow | null;
  valid_from?: ValidFromRange | null;
  include_superseded?: boolean;
  order?: ScanOrder;
  filter?: QueryFilter;
  page?: ScanPage;
  count?: boolean;
  /** 1 to 65,536; default 4,096; null is rejected. */
  text?: { max_bytes_per_row?: number } | null;
  budget?: { max_bytes?: number | null };
}

export interface ScanVersionOut extends VersionDetails {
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

/** An edge as listed by an edge scan: `attrs` and `created_tx` always, the `EdgeDetails` fields with their `include_*` flags. */
export interface ScanEdgeOut extends EdgeDetails {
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
