use std::collections::BTreeMap;

use normadb_pack::model::Direction;
use normadb_types::{Assertion, BatchId, Day, EdgeId, Lifecycle, Source, Span, TimestampUs, Tx};
use serde::{Deserialize, Serialize};

use super::pack::{NodeOut, ResponseContext};
use super::projection::{EdgeDetails, VersionProjection};
use super::query::impl_read_params;
use super::scan::ScanBudget;

/// The largest traverse page.
pub const MAX_TRAVERSE_PAGE: u32 = 1_000;
/// The default traverse page.
pub const DEFAULT_TRAVERSE_PAGE: u32 = 100;

/// A traverse request (spec 06 §10, spec 08 §5.3).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TraverseRequest {
    /// The commit to read.
    #[serde(default)]
    pub tx: Option<Tx>,
    /// The valid-time day.
    #[serde(default)]
    pub as_of: Option<String>,
    /// The assertion cutoff; absent or `null` is unbounded.
    #[serde(default)]
    pub assertion_cutoff: Option<Day>,
    /// A transaction-time timestamp to resolve to a commit.
    #[serde(default)]
    pub as_of_tx_time: Option<TimestampUs>,
    /// The lifecycle filter.
    #[serde(default)]
    pub lifecycle: Option<Vec<Lifecycle>>,
    /// The minimum tier.
    #[serde(default)]
    pub min_tier: Option<String>,
    /// A subset of the caller's labels.
    #[serde(default)]
    pub labels: Option<Vec<String>>,
    /// A built, uncommitted batch to evaluate on top of `tx`.
    #[serde(default)]
    pub overlay: Option<BatchId>,
    /// The node's URI.
    pub node: String,
    /// `in` or `out`.
    pub direction: Direction,
    /// Edge kinds; empty for all.
    #[serde(default)]
    pub edge_kinds: Vec<String>,
    /// Page size, at most 1,000.
    #[serde(default)]
    pub limit: Option<u32>,
    /// The cursor of the previous page.
    #[serde(default)]
    pub cursor: Option<String>,
    /// Include each edge's `source` on its entry.
    #[serde(default)]
    pub include_source: bool,
    /// The page's byte budget: entries count toward `max_bytes` at their
    /// canonical JSON length, as edge scan rows do, so a page ends early
    /// (with a cursor) when the next entry would not fit; a page always
    /// holds at least one entry.
    #[serde(default)]
    pub budget: ScanBudget,
    /// Opt-in edge metadata: `include_attrs` adds `attrs`, and
    /// `include_reviews`, `include_created_by`, `include_committed_at` and
    /// `include_batch_id` add the [`EdgeDetails`] fields; every entry carries
    /// `created_tx`, so `include_created_tx` changes nothing, and edges have
    /// no facets.
    #[serde(flatten)]
    pub projection: VersionProjection,
}

impl_read_params!(TraverseRequest);

/// The state of an edge, as returned by traverse.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EdgeStateOut {
    /// Start of validity.
    pub valid_from: Day,
    /// End of validity as stored (`null` for `DAY_MAX`).
    pub valid_to: Day,
    /// Assertion day (`null` when unknown).
    pub asserted_at: Assertion,
    /// Assertion day of the end (`null` when none).
    pub end_asserted_at: Assertion,
    /// Lifecycle.
    pub lifecycle: Lifecycle,
    /// Tier, or `null`.
    pub tier: Option<String>,
    /// Flag names.
    pub flags: Vec<String>,
}

/// One traversable entry.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TraverseEntry {
    /// The edge.
    pub edge_id: EdgeId,
    /// Its kind.
    pub kind: String,
    /// Severity.
    pub severity: u8,
    /// The far node (survivor identity).
    pub far: NodeOut,
    /// The edge's state.
    pub state: EdgeStateOut,
    /// The edge's evidence span.
    pub evidence: Option<Span>,
    /// The commit that created the edge.
    pub created_tx: Tx,
    /// The edge's attributes, with `include_attrs`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attrs: Option<BTreeMap<String, String>>,
    /// The edge's provenance, with `include_source`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<Source>,
    /// Projected edge metadata.
    #[serde(flatten)]
    pub details: EdgeDetails,
}

/// A traverse response.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TraverseResponse {
    /// The resolved read context.
    pub context: ResponseContext,
    /// The node, or `null` if the caller cannot see it.
    pub node: Option<NodeOut>,
    /// Entries in priority order.
    pub entries: Vec<TraverseEntry>,
    /// Cursor of the next page, or `null`.
    pub next_cursor: Option<String>,
}
