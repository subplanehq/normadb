//! Lookup, text fetch and traverse request and response types.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::common::{
    is_false, Day, Direction, EdgeId, Lifecycle, NodeId, ReadParams, Source, Span, Tx, VersionId,
};
use crate::pack::{NodeOut, ResponseContext, VersionOut};
use crate::projection::{EdgeDetails, VersionDetails, VersionProjection};
use crate::scan::ScanBudget;

/// A lookup request (spec 08 §5.2).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct LookupRequest {
    /// The read context.
    #[serde(flatten)]
    pub read: ReadParams,
    /// URIs (canonical or alias).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub uris: Vec<String>,
    /// Node IDs.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub node_ids: Vec<NodeId>,
    /// Restrict to these variants.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub variants: Vec<String>,
    /// Every visible version asserted at or before the cutoff.
    #[serde(default, skip_serializing_if = "is_false")]
    pub history: bool,
    /// Return each version's full text.
    #[serde(default, skip_serializing_if = "is_false")]
    pub include_text: bool,
    /// Opt-in version metadata projection.
    #[serde(flatten)]
    pub projection: VersionProjection,
}

read_builders!(LookupRequest);
projection_builders!(LookupRequest);

impl LookupRequest {
    /// A lookup of these URIs.
    pub fn uris<S: Into<String>>(uris: impl IntoIterator<Item = S>) -> Self {
        Self {
            uris: uris.into_iter().map(Into::into).collect(),
            ..Default::default()
        }
    }

    /// Sets `include_text`.
    #[must_use]
    pub fn include_text(mut self, on: bool) -> Self {
        self.include_text = on;
        self
    }

    /// Sets `history`.
    #[must_use]
    pub fn history(mut self, on: bool) -> Self {
        self.history = on;
        self
    }
}

/// A half-open day interval `[from, to)`; `None` ends are `DAY_MIN`/`DAY_MAX`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct EffectiveInterval {
    /// Start; `None` for `DAY_MIN`.
    #[serde(default)]
    pub from: Option<Day>,
    /// End (exclusive); `None` for `DAY_MAX`.
    #[serde(default)]
    pub to: Option<Day>,
}

impl EffectiveInterval {
    /// An interval.
    pub fn new(from: Option<&str>, to: Option<&str>) -> Self {
        Self {
            from: from.map(str::to_owned),
            to: to.map(str::to_owned),
        }
    }
}

/// One version of a lookup with `history: false`: an effective version.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct LookupCurrentVersion {
    /// The version, with `effective_from` / `effective_to`.
    #[serde(flatten)]
    pub version: VersionOut,
    /// Present with `include_text`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    /// The current state hash, for `expect_state_hash` (head reads only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_hash: Option<String>,
}

/// One version of a lookup with `history: true` (spec 06 §10).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct LookupHistoryVersion {
    /// Version ID.
    pub version_id: VersionId,
    /// Variant.
    pub variant: String,
    /// Title.
    #[serde(default)]
    pub title: Option<String>,
    /// `true` for a void version (a repeal, annulment or suspension).
    pub void: bool,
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
    /// Present with `include_text`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    /// The current state hash, for `expect_state_hash` (head reads only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_hash: Option<String>,
}

/// One version in a lookup result.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(untagged)]
pub enum LookupVersion {
    /// From a `history: true` lookup (has `void` and `effective`).
    History(LookupHistoryVersion),
    /// From a `history: false` lookup.
    Current(LookupCurrentVersion),
}

impl LookupVersion {
    /// The version ID.
    #[must_use]
    pub fn version_id(&self) -> VersionId {
        match self {
            Self::Current(v) => v.version.version_id,
            Self::History(v) => v.version_id,
        }
    }

    /// The assertion day.
    #[must_use]
    pub fn asserted_at(&self) -> Option<&str> {
        match self {
            Self::Current(v) => v.version.asserted_at.as_deref(),
            Self::History(v) => v.asserted_at.as_deref(),
        }
    }

    /// The text, when requested.
    #[must_use]
    pub fn text(&self) -> Option<&str> {
        match self {
            Self::Current(v) => v.text.as_deref(),
            Self::History(v) => v.text.as_deref(),
        }
    }

    /// The current state hash, present on reads at the head.
    #[must_use]
    pub fn state_hash(&self) -> Option<&str> {
        match self {
            Self::Current(v) => v.state_hash.as_deref(),
            Self::History(v) => v.state_hash.as_deref(),
        }
    }

    /// Whether it came from a `history: true` lookup.
    #[must_use]
    pub fn is_history(&self) -> bool {
        matches!(self, Self::History(_))
    }

    /// As a current version.
    #[must_use]
    pub fn as_current(&self) -> Option<&LookupCurrentVersion> {
        match self {
            Self::Current(v) => Some(v),
            Self::History(_) => None,
        }
    }

    /// As a history version.
    #[must_use]
    pub fn as_history(&self) -> Option<&LookupHistoryVersion> {
        match self {
            Self::History(v) => Some(v),
            Self::Current(_) => None,
        }
    }
}

/// One resolved node of a lookup.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct LookupResult<V = LookupVersion> {
    /// The node.
    pub node: NodeOut,
    /// Its versions.
    pub versions: Vec<V>,
}

/// A lookup response.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct LookupResponse<V = LookupVersion> {
    /// The resolved read context.
    pub context: ResponseContext,
    /// One per URI, then per node ID; `None` when the caller can see none.
    pub results: Vec<Option<LookupResult<V>>>,
}

/// A text request (spec 08 §5.3).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct TextRequest {
    /// The read context.
    #[serde(flatten)]
    pub read: ReadParams,
    /// The spans.
    pub spans: Vec<Span>,
}

read_builders!(TextRequest);

impl TextRequest {
    /// A request for these spans.
    pub fn spans(spans: impl IntoIterator<Item = Span>) -> Self {
        Self {
            spans: spans.into_iter().collect(),
            ..Default::default()
        }
    }
}

/// One fetched span.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct TextSpanOut {
    /// The span.
    pub span: Span,
    /// Its exact text.
    pub text: String,
}

/// A text response.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct TextResponse {
    /// The resolved read context.
    pub context: ResponseContext,
    /// One per span; `None` when the version is not eligible.
    pub spans: Vec<Option<TextSpanOut>>,
}

/// A traverse request (spec 08 §5.3).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct TraverseRequest {
    /// The read context.
    #[serde(flatten)]
    pub read: ReadParams,
    /// The node's URI.
    pub node: String,
    /// The direction.
    pub direction: Direction,
    /// Edge kinds; empty for all.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub edge_kinds: Vec<String>,
    /// Page size, at most 1,000; default 100.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
    /// The previous page's `next_cursor`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    /// Include each edge's `source` on its entry.
    #[serde(default, skip_serializing_if = "is_false")]
    pub include_source: bool,
    /// The page's byte budget: entries count toward `max_bytes` at their
    /// canonical JSON length, as edge scan rows do; default 4 MiB.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub budget: Option<ScanBudget>,
    /// Opt-in edge metadata: `include_attrs` adds `attrs`, and
    /// `include_reviews`, `include_created_by`, `include_committed_at` and
    /// `include_batch_id` add the [`EdgeDetails`] fields. Every entry carries
    /// `created_tx`; `include_facets` is rejected (edges have no facets).
    #[serde(flatten)]
    pub projection: VersionProjection,
}

read_builders!(TraverseRequest);
projection_builders!(TraverseRequest);

impl TraverseRequest {
    /// A traverse of `node` in `direction`.
    pub fn new(node: impl Into<String>, direction: Direction) -> Self {
        Self {
            node: node.into(),
            direction,
            ..Default::default()
        }
    }

    /// Restricts to these edge kinds.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn edge_kinds<S: Into<String>>(mut self, kinds: impl IntoIterator<Item = S>) -> Self {
        self.edge_kinds = kinds.into_iter().map(Into::into).collect();
        self
    }

    /// Sets `budget.max_bytes`.
    #[must_use]
    pub fn max_bytes(mut self, n: u32) -> Self {
        self.budget = Some(ScanBudget { max_bytes: Some(n) });
        self
    }

    /// Sets the page size.
    #[must_use]
    pub fn limit(mut self, n: u32) -> Self {
        self.limit = Some(n);
        self
    }

    /// Returns each edge's `source` with its entry.
    #[must_use]
    pub fn include_source(mut self, on: bool) -> Self {
        self.include_source = on;
        self
    }
}

/// The state of an edge, as returned by traverse.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct EdgeStateOut {
    /// Start of validity.
    #[serde(default)]
    pub valid_from: Option<Day>,
    /// End of validity; `None` for `DAY_MAX`.
    #[serde(default)]
    pub valid_to: Option<Day>,
    /// The edge's assertion day; `None` when unknown.
    #[serde(default)]
    pub asserted_at: Option<Day>,
    /// The day the edge's end became known.
    #[serde(default)]
    pub end_asserted_at: Option<Day>,
    /// Lifecycle.
    pub lifecycle: Lifecycle,
    /// Tier.
    #[serde(default)]
    pub tier: Option<String>,
    /// Flags.
    #[serde(default)]
    pub flags: Vec<String>,
}

/// One traversable entry.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct TraverseEntry {
    /// The edge.
    pub edge_id: EdgeId,
    /// Its kind.
    pub kind: String,
    /// Severity.
    pub severity: u8,
    /// The far node.
    pub far: NodeOut,
    /// The edge's state.
    pub state: EdgeStateOut,
    /// Its evidence span.
    #[serde(default)]
    pub evidence: Option<Span>,
    /// The commit that created the edge.
    pub created_tx: Tx,
    /// Its attributes, with `include_attrs`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attrs: Option<BTreeMap<String, String>>,
    /// Its provenance, with `include_source`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<Source>,
    /// Projected edge metadata.
    #[serde(flatten)]
    pub details: EdgeDetails,
}

/// A traverse response.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct TraverseResponse {
    /// The resolved read context.
    pub context: ResponseContext,
    /// The node, or `None` if the caller cannot see it.
    #[serde(default)]
    pub node: Option<NodeOut>,
    /// Entries in priority order.
    pub entries: Vec<TraverseEntry>,
    /// Cursor of the next page.
    #[serde(default)]
    pub next_cursor: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::projection::AttrSelection;

    #[test]
    fn traverse_include_attrs_is_opt_in() {
        let r: TraverseRequest =
            serde_json::from_str(r#"{"node":"/a","direction":"in","include_attrs":true}"#).unwrap();
        assert_eq!(r.projection.include_attrs, AttrSelection::All);
        let wire = serde_json::to_value(&r).unwrap();
        assert_eq!(wire["include_attrs"], true);
        let plain: TraverseRequest =
            serde_json::from_str(r#"{"node":"/a","direction":"in"}"#).unwrap();
        assert!(plain.projection.include_attrs.is_none());
        let keys = TraverseRequest::new("/a", Direction::In).include_attr_keys(["b", "a", "b"]);
        assert_eq!(
            serde_json::to_value(&keys).unwrap()["include_attrs"],
            serde_json::json!(["a", "b"])
        );
        assert!(serde_json::to_value(&plain)
            .unwrap()
            .get("include_attrs")
            .is_none());
        let entry: TraverseEntry = serde_json::from_value(serde_json::json!({
            "edge_id": 1, "kind": "amends", "severity": 0,
            "far": {"uri": "/b", "node_id": 2, "kind": "statute_section", "scope": "us/ny", "authority": 1},
            "state": {"lifecycle": "verified"},
            "evidence": null, "created_tx": 7, "attrs": {"k": "v"}
        }))
        .unwrap();
        let wire = serde_json::to_value(&entry).unwrap();
        assert_eq!(wire["attrs"]["k"], "v");
        assert_eq!(wire["created_tx"], 7);
        assert!(wire.get("source").is_none());
        assert_eq!(
            entry.attrs.and_then(|a| a.get("k").cloned()),
            Some("v".to_owned())
        );
    }

    #[test]
    fn traverse_include_source_is_opt_in() {
        let r = TraverseRequest::new("/a", Direction::Out).include_source(true);
        let wire = serde_json::to_value(&r).unwrap();
        assert_eq!(wire["include_source"], true);
        let plain = serde_json::to_value(TraverseRequest::new("/a", Direction::Out)).unwrap();
        assert!(plain.get("include_source").is_none());
        let entry: TraverseEntry = serde_json::from_value(serde_json::json!({
            "edge_id": 1, "kind": "amends", "severity": 0,
            "far": {"uri": "/b", "node_id": 2, "kind": "statute_section", "scope": "us/ny", "authority": 1},
            "state": {"lifecycle": "verified"}, "evidence": null, "created_tx": 9007199254740993_u64,
            "source": {"uri": "https://example.org/e", "producer": "p"}
        }))
        .unwrap();
        assert_eq!(entry.created_tx, 9_007_199_254_740_993);
        assert_eq!(
            entry.source.map(|s| s.uri),
            Some("https://example.org/e".to_owned())
        );
    }
}
