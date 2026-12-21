//! Exhaustive scan request and response types.

use std::collections::BTreeMap;

use serde::{Deserialize, Deserializer, Serialize};

use crate::common::{
    is_false, Day, EdgeId, Lifecycle, MentionId, NodeId, ReadParams, Source, Span, Tx, VersionId,
};
use crate::lookup::{EdgeStateOut, EffectiveInterval};
use crate::pack::{BudgetReport, NodeOut, ReplayInfo, ResponseContext};
use crate::projection::{EdgeDetails, VersionDetails, VersionProjection};
use crate::query::QueryFilter;

/// The default `text.max_bytes_per_row` of a scan.
pub const DEFAULT_SCAN_TEXT_BYTES: u32 = 4_096;
/// The largest `text.max_bytes_per_row` of a scan.
pub const MAX_SCAN_TEXT_BYTES: u32 = 65_536;

/// The most UTF-8 bytes of a scan row's text prefix, 1 to 65,536; default 4,096.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum ScanMode {
    /// The versions eligible on `as_of`.
    #[default]
    InForce,
    /// The versions eligible on at least one day of the window.
    Timeline,
}

/// `target` of a scan request: what the scan lists.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum ScanTarget {
    /// Versions, in `rows`.
    #[default]
    Versions,
    /// Edges, in `edges`, by edge ID.
    Edges,
    /// Mentions, in `mentions`, by mention ID.
    Mentions,
}

/// `order` of a scan request: by `(valid_from, node_id, version_id)`.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum ScanOrder {
    /// Ascending.
    #[default]
    ValidFromAsc,
    /// Descending.
    ValidFromDesc,
}

/// `window` of a timeline scan: `[from, to)`; `None` ends are unbounded.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct ScanWindow {
    /// Inclusive start.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from: Option<Day>,
    /// Exclusive end.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub to: Option<Day>,
}

/// `valid_from` of a scan request: bounds on each version's `valid_from`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct ScanPage {
    /// Rows per page, 1 to 1,000; default 100.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
    /// The previous page's `next_cursor`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
}

/// `text` of a scan request.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct ScanTextOptions {
    /// The most UTF-8 bytes per row, 1 to 65,536; default 4,096; `null` is rejected.
    #[serde(default)]
    pub max_bytes_per_row: ScanTextMaxBytes,
}

/// `budget` of a scan request.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct ScanBudget {
    /// The most bytes of canonical row JSON per page; default 4 MiB.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bytes: Option<u32>,
}

/// A scan request (spec 08 §5.5): every matching version, ordered and
/// paged.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct ScanRequest {
    /// The read context.
    #[serde(flatten)]
    pub read: ReadParams,
    /// `versions` (default), `edges` or `mentions`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<ScanTarget>,
    /// `in_force` (default) or `timeline`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<ScanMode>,
    /// The window of a timeline scan.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window: Option<ScanWindow>,
    /// Bounds on `valid_from`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub valid_from: Option<ValidFromRange>,
    /// Timeline only: keep versions superseded on the whole window.
    #[serde(default, skip_serializing_if = "is_false")]
    pub include_superseded: bool,
    /// Row order.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub order: Option<ScanOrder>,
    /// Filters.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter: Option<QueryFilter>,
    /// Paging.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page: Option<ScanPage>,
    /// Return `total_count`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub count: bool,
    /// Return a text prefix per row.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<ScanTextOptions>,
    /// The page byte budget.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub budget: Option<ScanBudget>,
    /// Opt-in version metadata projection.
    #[serde(flatten)]
    pub projection: VersionProjection,
}

read_builders!(ScanRequest);
projection_builders!(ScanRequest);

impl ScanRequest {
    /// An `in_force` scan.
    pub fn in_force() -> Self {
        Self::default()
    }

    /// A `timeline` scan over `[from, to)`.
    pub fn timeline<S: Into<String>>(from: Option<S>, to: Option<S>) -> Self {
        let window = (from.is_some() || to.is_some()).then(|| ScanWindow {
            from: from.map(Into::into),
            to: to.map(Into::into),
        });
        Self {
            mode: Some(ScanMode::Timeline),
            window,
            ..Default::default()
        }
    }

    /// Lists `target` instead of versions.
    #[must_use]
    pub fn target(mut self, target: ScanTarget) -> Self {
        self.target = Some(target);
        self
    }

    /// Sets `include_superseded`.
    #[must_use]
    pub fn include_superseded(mut self, on: bool) -> Self {
        self.include_superseded = on;
        self
    }

    /// Sets the order.
    #[must_use]
    pub fn order(mut self, order: ScanOrder) -> Self {
        self.order = Some(order);
        self
    }

    /// Sets the `valid_from` bounds.
    #[must_use]
    pub fn valid_from(mut self, range: ValidFromRange) -> Self {
        self.valid_from = Some(range);
        self
    }

    /// Sets the filter.
    #[must_use]
    pub fn filter(mut self, filter: QueryFilter) -> Self {
        self.filter = Some(filter);
        self
    }

    /// Restricts an edge scan to edges from `uri`.
    #[must_use]
    pub fn src_uri(mut self, uri: impl Into<String>) -> Self {
        self.filter.get_or_insert_with(Default::default).src_uri = Some(uri.into());
        self
    }

    /// Restricts an edge scan to edges to `uri`.
    #[must_use]
    pub fn dst_uri(mut self, uri: impl Into<String>) -> Self {
        self.filter.get_or_insert_with(Default::default).dst_uri = Some(uri.into());
        self
    }

    /// Restricts an edge scan to edges from any of `uris`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn src_uris<S: Into<String>>(mut self, uris: impl IntoIterator<Item = S>) -> Self {
        self.filter.get_or_insert_with(Default::default).src_uris =
            uris.into_iter().map(Into::into).collect();
        self
    }

    /// Restricts an edge scan to edges to any of `uris`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn dst_uris<S: Into<String>>(mut self, uris: impl IntoIterator<Item = S>) -> Self {
        self.filter.get_or_insert_with(Default::default).dst_uris =
            uris.into_iter().map(Into::into).collect();
        self
    }

    /// Restricts an edge scan to edges from nodes with a URI or alias
    /// starting with `prefix`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn src_uri_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.filter
            .get_or_insert_with(Default::default)
            .src_uri_prefix = Some(prefix.into());
        self
    }

    /// Restricts an edge scan to edges to nodes with a URI or alias
    /// starting with `prefix`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn dst_uri_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.filter
            .get_or_insert_with(Default::default)
            .dst_uri_prefix = Some(prefix.into());
        self
    }

    /// Sets the page size.
    #[must_use]
    pub fn limit(mut self, n: u32) -> Self {
        self.page.get_or_insert_with(Default::default).limit = Some(n);
        self
    }

    /// Sets the cursor of the next page.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn cursor(mut self, cursor: impl Into<String>) -> Self {
        self.page.get_or_insert_with(Default::default).cursor = Some(cursor.into());
        self
    }

    /// Sets `count`.
    #[must_use]
    pub fn count(mut self, on: bool) -> Self {
        self.count = on;
        self
    }

    /// Returns a text prefix of at most `max_bytes_per_row` bytes per row.
    #[must_use]
    pub fn text(mut self, max_bytes_per_row: u32) -> Self {
        self.text = Some(ScanTextOptions {
            max_bytes_per_row: ScanTextMaxBytes::new(max_bytes_per_row),
        });
        self
    }

    /// Sets `budget.max_bytes`.
    #[must_use]
    pub fn max_bytes(mut self, n: u32) -> Self {
        self.budget = Some(ScanBudget { max_bytes: Some(n) });
        self
    }
}

/// A version as returned by a scan.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct ScanVersionOut {
    /// Version ID.
    pub version_id: VersionId,
    /// The version's own node, before redirects.
    pub node_id: NodeId,
    /// Variant.
    pub variant: String,
    /// Title.
    #[serde(default)]
    pub title: Option<String>,
    /// As asserted; `None` for `DAY_MIN`.
    #[serde(default)]
    pub valid_from: Option<Day>,
    /// As asserted; `None` for `DAY_MAX`.
    #[serde(default)]
    pub valid_to: Option<Day>,
    /// The assertion day; `None` when unknown.
    #[serde(default)]
    pub asserted_at: Option<Day>,
    /// The intervals on which it is unsuperseded under the cutoff.
    pub effective: Vec<EffectiveInterval>,
    /// Effective on no day of the window (only with `include_superseded`).
    pub superseded: bool,
    /// Lifecycle.
    pub lifecycle: Lifecycle,
    /// Tier.
    #[serde(default)]
    pub tier: Option<String>,
    /// Flags.
    #[serde(default)]
    pub flags: Vec<String>,
    /// SHA-256 of the text.
    pub text_sha256: String,
    /// Provenance.
    pub source: Source,
    /// Projected version metadata.
    #[serde(flatten)]
    pub details: VersionDetails,
}

/// The text prefix of a scan row.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct ScanText {
    /// The text, cut on a character boundary.
    pub text: String,
    /// Whether it was cut.
    pub truncated: bool,
}

/// One scan row.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct ScanRow {
    /// The node (survivor identity).
    pub node: NodeOut,
    /// The version.
    pub version: ScanVersionOut,
    /// The text prefix, when requested.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<ScanText>,
}

/// An edge as returned by a scan.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct ScanEdgeOut {
    /// Edge ID.
    pub edge_id: EdgeId,
    /// Edge kind.
    pub kind: String,
    /// The source node, before redirects.
    pub src_node: NodeId,
    /// The target node, before redirects.
    #[serde(default)]
    pub dst_node: Option<NodeId>,
    /// The target mention.
    #[serde(default)]
    pub dst_mention: Option<MentionId>,
    /// Severity.
    pub severity: u8,
    /// Supporting excerpt.
    #[serde(default)]
    pub evidence: Option<Span>,
    /// The part of the target the edge refers to.
    #[serde(default)]
    pub target_span: Option<Span>,
    /// Attributes; an edge scan row always carries them.
    #[serde(default)]
    pub attrs: BTreeMap<String, String>,
    /// Provenance.
    pub source: Source,
    /// The commit that created the edge.
    pub created_tx: Tx,
    /// The edge's state.
    pub state: EdgeStateOut,
    /// Projected edge metadata.
    #[serde(flatten)]
    pub details: EdgeDetails,
}

/// One edge row of a scan.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct ScanEdgeRow {
    /// The edge.
    pub edge: ScanEdgeOut,
    /// The source node (survivor identity).
    pub src: NodeOut,
    /// The target node (survivor identity), or the node a mention target
    /// resolves to.
    #[serde(default)]
    pub dst: Option<NodeOut>,
}

/// The state of a mention.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct MentionStateOut {
    /// The resolved node, before redirects.
    #[serde(default)]
    pub node_id: Option<NodeId>,
    /// Lifecycle.
    pub lifecycle: Lifecycle,
    /// Confidence in basis points.
    pub confidence: u16,
}

/// A mention as returned by a scan.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct ScanMentionOut {
    /// Mention ID.
    pub mention_id: MentionId,
    /// Where it occurs.
    pub span: Span,
    /// The surface text.
    pub surface: String,
    /// The expected node kind.
    #[serde(default)]
    pub expected_kind: Option<String>,
    /// Provenance.
    pub source: Source,
    /// The commit that created the mention.
    pub created_tx: Tx,
    /// The mention's state.
    pub state: MentionStateOut,
}

/// One mention row of a scan.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct ScanMentionRow {
    /// The mention.
    pub mention: ScanMentionOut,
    /// The resolved node (survivor identity).
    #[serde(default)]
    pub node: Option<NodeOut>,
}

/// A scan response (spec 08 §5.5).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct ScanResponse {
    /// `"0.1"`.
    pub normadb: String,
    /// The resolved read context.
    pub context: ResponseContext,
    /// Hash of the normalized request, without the cursor.
    pub request_sha256: String,
    /// Replay level and token.
    pub replay: ReplayInfo,
    /// The scan mode.
    pub mode: ScanMode,
    /// The row order.
    pub order: ScanOrder,
    /// What the scan lists.
    #[serde(default)]
    pub target: ScanTarget,
    /// The version rows of this page.
    pub rows: Vec<ScanRow>,
    /// The edge rows of this page (`target: edges`).
    #[serde(default)]
    pub edges: Option<Vec<ScanEdgeRow>>,
    /// The mention rows of this page (`target: mentions`).
    #[serde(default)]
    pub mentions: Option<Vec<ScanMentionRow>>,
    /// The number of matching rows over every page, with `count`.
    #[serde(default)]
    pub total_count: Option<u64>,
    /// Cursor of the next page.
    #[serde(default)]
    pub next_cursor: Option<String>,
    /// Page byte budget.
    pub budget: BudgetReport,
    /// Hash of the canonical response without this member.
    pub result_sha256: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scan_text_max_bytes_defaults_and_rejects_null() {
        let absent: ScanTextOptions = serde_json::from_str("{}").unwrap();
        assert_eq!(
            serde_json::to_value(absent).unwrap(),
            serde_json::json!({"max_bytes_per_row": 4096})
        );
        for bad in ["null", "\"x\"", "-1", "1.5"] {
            let raw = format!(r#"{{"max_bytes_per_row": {bad}}}"#);
            let err = serde_json::from_str::<ScanTextOptions>(&raw)
                .unwrap_err()
                .to_string();
            assert!(err.contains("text.max_bytes_per_row"), "{err}");
            assert!(err.contains("65536"), "{err}");
        }
        let value: ScanTextOptions = serde_json::from_str(r#"{"max_bytes_per_row": 3}"#).unwrap();
        assert_eq!(
            serde_json::to_value(value).unwrap(),
            serde_json::json!({"max_bytes_per_row": 3})
        );
    }

    #[test]
    fn edge_scan_endpoint_filters_round_trip() {
        let r: ScanRequest =
            serde_json::from_str(r#"{"target":"edges","filter":{"src_uri":"/a","dst_uri":"/b"}}"#)
                .unwrap();
        let filter = serde_json::to_value(r.filter.as_ref().unwrap()).unwrap();
        assert_eq!(filter["src_uri"], "/a");
        assert_eq!(filter["dst_uri"], "/b");
        let built = ScanRequest::in_force()
            .target(ScanTarget::Edges)
            .src_uri("/a")
            .dst_uri("/b");
        let wire = serde_json::to_value(&built).unwrap();
        assert_eq!(
            wire["filter"],
            serde_json::json!({"src_uri": "/a", "dst_uri": "/b"})
        );
        let lists = ScanRequest::in_force()
            .target(ScanTarget::Edges)
            .src_uris(["/a", "/b"])
            .dst_uris(vec!["/c".to_owned()]);
        let wire = serde_json::to_value(&lists).unwrap();
        assert_eq!(
            wire["filter"],
            serde_json::json!({"src_uris": ["/a", "/b"], "dst_uris": ["/c"]})
        );
        let back: ScanRequest = serde_json::from_value(wire).unwrap();
        assert_eq!(back, lists);
        let prefixes = ScanRequest::in_force()
            .target(ScanTarget::Edges)
            .src_uri_prefix("/us/")
            .dst_uri_prefix("/eu/");
        let wire = serde_json::to_value(&prefixes).unwrap();
        assert_eq!(
            wire["filter"],
            serde_json::json!({"src_uri_prefix": "/us/", "dst_uri_prefix": "/eu/"})
        );
        let back: ScanRequest = serde_json::from_value(wire).unwrap();
        assert_eq!(back, prefixes);
    }

    #[test]
    fn include_created_tx_is_opt_in() {
        let on = ScanRequest::in_force().include_created_tx(true);
        assert_eq!(
            serde_json::to_value(&on).unwrap()["include_created_tx"],
            true
        );
        let off = serde_json::to_value(ScanRequest::in_force()).unwrap();
        assert!(off.get("include_created_tx").is_none());
        let row: ScanVersionOut = serde_json::from_value(serde_json::json!({
            "version_id": 1, "node_id": 2, "variant": "en", "effective": [],
            "superseded": false, "lifecycle": "verified", "flags": [],
            "text_sha256": "00", "source": {"uri": "s", "producer": "p"}, "created_tx": 5
        }))
        .unwrap();
        assert_eq!(row.details.created_tx, Some(5));
    }
}
