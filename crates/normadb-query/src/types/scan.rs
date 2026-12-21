use std::collections::BTreeMap;

use normadb_types::{
    Assertion, BatchId, Day, EdgeId, Lifecycle, MentionId, NodeId, NormaError, Result, Sha256,
    Source, Span, TimestampUs, Tx, VersionId,
};
use serde::{Deserialize, Deserializer, Serialize};

use super::lookup::EffectiveInterval;
use super::pack::{BudgetReport, NodeOut, ReplayInfo, ResponseContext};
use super::projection::{EdgeDetails, VersionDetails, VersionProjection};
use super::query::{impl_read_params, QueryFilter};
use super::traverse::EdgeStateOut;

/// The largest scan page.
pub const MAX_SCAN_PAGE: u32 = 1_000;
/// The default scan page.
pub const DEFAULT_SCAN_PAGE: u32 = 100;
/// The default byte budget of a scan page.
pub const DEFAULT_SCAN_MAX_BYTES: u32 = 4_194_304;
/// The default `text.max_bytes_per_row` of a scan.
pub const DEFAULT_SCAN_TEXT_BYTES: u32 = 4_096;
/// The largest `text.max_bytes_per_row` of a scan.
pub const MAX_SCAN_TEXT_BYTES: u32 = normadb_types::limits::MAX_TEXT_BLOCK_BYTES_U32;
/// The most URIs in `filter.src_uris` or `filter.dst_uris` of an edge scan.
pub const MAX_SCAN_ENDPOINT_URIS: usize = 100;

/// The most UTF-8 bytes of a scan row's text prefix, 1 to 65,536; default 4,096.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub struct ScanTextMaxBytes(u32);

impl Default for ScanTextMaxBytes {
    fn default() -> Self {
        Self(DEFAULT_SCAN_TEXT_BYTES)
    }
}

impl ScanTextMaxBytes {
    /// A limit of `bytes` UTF-8 bytes per row.
    #[must_use]
    pub const fn new(bytes: u32) -> Self {
        Self(bytes)
    }

    /// The limit in bytes.
    #[must_use]
    pub const fn get(self) -> u32 {
        self.0
    }
}

impl From<u32> for ScanTextMaxBytes {
    fn from(bytes: u32) -> Self {
        Self(bytes)
    }
}

impl<'de> Deserialize<'de> for ScanTextMaxBytes {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        match u32::deserialize(d) {
            Ok(bytes) => Ok(Self(bytes)),
            Err(_) => Err(serde::de::Error::custom(format!(
                "text.max_bytes_per_row must be 1 to {MAX_SCAN_TEXT_BYTES}; null is not allowed"
            ))),
        }
    }
}

/// `mode` of a scan request.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScanMode {
    /// The versions eligible on `as_of` (the Stage 1 set).
    #[default]
    InForce,
    /// The versions eligible on at least one day of `window`.
    Timeline,
}

/// `target` of a scan request: what the scan lists.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScanTarget {
    /// Versions, in `rows`.
    #[default]
    Versions,
    /// Edges, in `edges`, by `edge_id`.
    Edges,
    /// Mentions, in `mentions`, by `mention_id`.
    Mentions,
}

impl ScanTarget {
    /// Whether this is the default target, `versions`.
    #[must_use]
    #[inline]
    pub const fn is_versions(&self) -> bool {
        matches!(self, Self::Versions)
    }
}

/// `order` of a scan request.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScanOrder {
    /// By `(valid_from, node_id, version_id)` ascending.
    #[default]
    ValidFromAsc,
    /// By `(valid_from, node_id, version_id)` descending.
    ValidFromDesc,
}

/// `window` of a timeline scan: the half-open day interval `[from, to)`;
/// an absent end is unbounded.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScanWindow {
    /// Inclusive start.
    #[serde(default)]
    pub from: Option<Day>,
    /// Exclusive end.
    #[serde(default)]
    pub to: Option<Day>,
}

/// `valid_from` of a scan request: bounds on each version's `valid_from`.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ValidFromRange {
    /// `valid_from ≥ gte`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gte: Option<Day>,
    /// `valid_from > gt`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gt: Option<Day>,
    /// `valid_from ≤ lte`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lte: Option<Day>,
    /// `valid_from < lt`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lt: Option<Day>,
}

/// `page` of a scan request.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScanPage {
    /// Rows per page, 1 to 1,000; default 100.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
    /// The `next_cursor` of the previous page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
}

/// `text` of a scan request: return a prefix of each version's text.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScanTextOptions {
    /// The most UTF-8 bytes per row, 1 to 65,536; default 4,096; `null` is rejected.
    #[serde(default)]
    pub max_bytes_per_row: ScanTextMaxBytes,
}

/// `budget` of a scan or traverse request.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScanBudget {
    /// The most bytes of canonical row JSON per page; default 4 MiB.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bytes: Option<u32>,
}

impl ScanBudget {
    /// The page's byte budget: `max_bytes`, default
    /// [`DEFAULT_SCAN_MAX_BYTES`].
    ///
    /// # Errors
    ///
    /// `invalid_request` for a `max_bytes` of 0.
    pub fn resolved(self) -> Result<u32> {
        match self.max_bytes.unwrap_or(DEFAULT_SCAN_MAX_BYTES) {
            0 => Err(NormaError::invalid_request(
                "budget.max_bytes must be at least 1",
            )),
            n => Ok(n),
        }
    }
}

/// A scan request (spec 06 §10.1, spec 08 §5.5).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScanRequest {
    /// The commit to read.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tx: Option<Tx>,
    /// The valid-time day.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub as_of: Option<String>,
    /// The assertion cutoff; absent or `null` is unbounded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assertion_cutoff: Option<Day>,
    /// A transaction-time timestamp to resolve to a commit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub as_of_tx_time: Option<TimestampUs>,
    /// The lifecycle filter.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lifecycle: Option<Vec<Lifecycle>>,
    /// The minimum tier.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_tier: Option<String>,
    /// A subset of the caller's labels.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub labels: Option<Vec<String>>,
    /// A built, uncommitted batch to evaluate on top of `tx`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub overlay: Option<BatchId>,
    /// `versions` (default), `edges` or `mentions`.
    #[serde(default, skip_serializing_if = "ScanTarget::is_versions")]
    pub target: ScanTarget,
    /// `in_force` (default) or `timeline`.
    #[serde(default)]
    pub mode: ScanMode,
    /// The day window of a timeline scan; unbounded when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window: Option<ScanWindow>,
    /// Bounds on `valid_from`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub valid_from: Option<ValidFromRange>,
    /// Timeline only: also return versions superseded on every day of the
    /// window, flagged `superseded`.
    #[serde(default)]
    pub include_superseded: bool,
    /// Row order.
    #[serde(default)]
    pub order: ScanOrder,
    /// Filters.
    #[serde(default)]
    pub filter: QueryFilter,
    /// Paging.
    #[serde(default)]
    pub page: ScanPage,
    /// Return the exact number of matching rows.
    #[serde(default)]
    pub count: bool,
    /// Return a text prefix per row.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<ScanTextOptions>,
    /// The page byte budget.
    #[serde(default)]
    pub budget: ScanBudget,
    /// Opt-in metadata projection of versions and edges.
    #[serde(flatten)]
    pub projection: VersionProjection,
}

impl_read_params!(ScanRequest);

/// A version as returned by a scan.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScanVersionOut {
    /// Version ID.
    pub version_id: VersionId,
    /// The version's own node (before redirects).
    pub node_id: NodeId,
    /// Variant.
    pub variant: String,
    /// Title.
    pub title: Option<String>,
    /// Start of validity (`null` for `DAY_MIN`).
    pub valid_from: Day,
    /// End of validity (`null` for `DAY_MAX`), as asserted.
    pub valid_to: Day,
    /// Assertion day (`null` when unknown).
    pub asserted_at: Assertion,
    /// The maximal intervals on which the version is unsuperseded under
    /// `(T, A)`, sorted by `from`.
    pub effective: Vec<EffectiveInterval>,
    /// Whether the version is effective on no day of the window (only with
    /// `include_superseded`).
    pub superseded: bool,
    /// Lifecycle state.
    pub lifecycle: Lifecycle,
    /// Tier, or `null`.
    pub tier: Option<String>,
    /// Names of the flags set.
    pub flags: Vec<String>,
    /// SHA-256 of the text.
    pub text_sha256: Sha256,
    /// Provenance.
    pub source: Source,
    /// Projected version metadata.
    #[serde(flatten)]
    pub details: VersionDetails,
}

/// The text prefix of a scan row.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScanText {
    /// The text, cut on a character boundary.
    pub text: String,
    /// Whether the text was cut.
    pub truncated: bool,
}

/// One scan row.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScanRow {
    /// The node (survivor identity).
    pub node: NodeOut,
    /// The version.
    pub version: ScanVersionOut,
    /// The text prefix, with `text`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<ScanText>,
}

/// An edge as returned by a scan.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScanEdgeOut {
    /// Edge ID.
    pub edge_id: EdgeId,
    /// Edge kind.
    pub kind: String,
    /// The source node (before redirects).
    pub src_node: NodeId,
    /// The target node (before redirects), when the edge has one.
    pub dst_node: Option<NodeId>,
    /// The target mention, when the edge has one.
    pub dst_mention: Option<MentionId>,
    /// Severity.
    pub severity: u8,
    /// Supporting excerpt.
    pub evidence: Option<Span>,
    /// The part of the target the edge refers to.
    pub target_span: Option<Span>,
    /// Attributes, always: every attribute, or only the keys of an
    /// `include_attrs` key list.
    pub attrs: BTreeMap<String, String>,
    /// Provenance.
    pub source: Source,
    /// The commit that created the edge.
    pub created_tx: Tx,
    /// The edge's state at the commit.
    pub state: EdgeStateOut,
    /// Projected edge metadata.
    #[serde(flatten)]
    pub details: EdgeDetails,
}

/// One edge row of a scan.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScanEdgeRow {
    /// The edge.
    pub edge: ScanEdgeOut,
    /// The source node (survivor identity).
    pub src: NodeOut,
    /// The target node (survivor identity); for a mention target, the
    /// node the mention resolves to at the commit, `null` when none.
    pub dst: Option<NodeOut>,
}

/// The state of a mention at the commit.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MentionStateOut {
    /// The resolved node (before redirects), or `null`.
    pub node_id: Option<NodeId>,
    /// Lifecycle.
    pub lifecycle: Lifecycle,
    /// Resolution confidence, in basis points.
    pub confidence: u16,
}

/// A mention as returned by a scan.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScanMentionOut {
    /// Mention ID.
    pub mention_id: MentionId,
    /// Where it occurs.
    pub span: Span,
    /// The surface text.
    pub surface: String,
    /// The expected node kind, or `null`.
    pub expected_kind: Option<String>,
    /// Provenance.
    pub source: Source,
    /// The commit that created the mention.
    pub created_tx: Tx,
    /// The mention's state at the commit.
    pub state: MentionStateOut,
}

/// One mention row of a scan.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScanMentionRow {
    /// The mention.
    pub mention: ScanMentionOut,
    /// The node it resolves to (survivor identity), or `null`.
    pub node: Option<NodeOut>,
}

/// A scan response.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScanResponse {
    /// `"0.1"`.
    pub normadb: String,
    /// The resolved read context.
    pub context: ResponseContext,
    /// SHA-256 of the canonical normalized request (without the cursor).
    pub request_sha256: Sha256,
    /// Replay level and token.
    pub replay: ReplayInfo,
    /// The scan mode.
    pub mode: ScanMode,
    /// The row order.
    pub order: ScanOrder,
    /// What the scan lists; absent for `versions`.
    #[serde(default, skip_serializing_if = "ScanTarget::is_versions")]
    pub target: ScanTarget,
    /// The version rows of this page, in order (empty for another target).
    pub rows: Vec<ScanRow>,
    /// The edge rows of this page, in order, for `target: edges`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub edges: Option<Vec<ScanEdgeRow>>,
    /// The mention rows of this page, in order, for `target: mentions`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mentions: Option<Vec<ScanMentionRow>>,
    /// The number of matching rows over every page, with `count`.
    pub total_count: Option<u64>,
    /// Cursor of the next page, or `null`.
    pub next_cursor: Option<String>,
    /// Page byte budget.
    pub budget: BudgetReport,
    /// SHA-256 of the canonical response without this member.
    pub result_sha256: Sha256,
}
