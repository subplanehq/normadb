use normadb_types::{
    Assertion, BatchId, Day, Lifecycle, NodeId, Sha256, Source, Span, TimestampUs, Tx, VersionId,
};
use serde::{Deserialize, Serialize};

use super::pack::{NodeOut, ResponseContext, VersionOut};
use super::projection::{VersionDetails, VersionProjection};
use super::query::impl_read_params;

/// A lookup request (spec 06 §10, spec 08 §5.2).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LookupRequest {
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
    /// URIs (canonical or alias) to resolve.
    #[serde(default)]
    pub uris: Vec<String>,
    /// Node IDs to resolve.
    #[serde(default)]
    pub node_ids: Vec<NodeId>,
    /// Restrict to these variants; empty for all.
    #[serde(default)]
    pub variants: Vec<String>,
    /// Return every visible version with its valid interval.
    #[serde(default)]
    pub history: bool,
    /// Return each version's full text.
    #[serde(default)]
    pub include_text: bool,
    /// Opt-in version metadata projection.
    #[serde(flatten)]
    pub projection: VersionProjection,
}

/// A text request (spec 06 §10, spec 08 §5.3).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TextRequest {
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
    /// The spans to fetch.
    pub spans: Vec<Span>,
}

impl_read_params!(LookupRequest);
impl_read_params!(TextRequest);

/// One version in a lookup result: [`LookupVersion::Current`] with
/// `history: false`, [`LookupVersion::History`] with `history: true`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum LookupVersion {
    /// A visible version at any time (spec 06 §10, `history: true`). Listed
    /// first so that deserialization, which needs `void` and `effective`,
    /// tries it before the more permissive current shape.
    History(LookupHistoryVersion),
    /// An eligible version on `as_of` (spec 08 §5.2, `history: false`).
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

    /// The variant.
    #[must_use]
    pub fn variant(&self) -> &str {
        match self {
            Self::Current(v) => &v.version.variant,
            Self::History(v) => &v.variant,
        }
    }

    /// The returned text, with `include_text`.
    #[must_use]
    pub fn text(&self) -> Option<&str> {
        match self {
            Self::Current(v) => v.text.as_deref(),
            Self::History(v) => v.text.as_deref(),
        }
    }

    /// The `history: false` shape, if this is one.
    #[must_use]
    pub fn as_current(&self) -> Option<&LookupCurrentVersion> {
        match self {
            Self::Current(v) => Some(v),
            Self::History(_) => None,
        }
    }

    /// The `history: true` shape, if this is one.
    #[must_use]
    pub fn as_history(&self) -> Option<&LookupHistoryVersion> {
        match self {
            Self::Current(_) => None,
            Self::History(v) => Some(v),
        }
    }
}

/// A lookup version with `history: false`: the regular version shape.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LookupCurrentVersion {
    /// The version.
    #[serde(flatten)]
    pub version: VersionOut,
    /// Its text, with `include_text`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
}

/// One unsuperseded interval of a version under `(T, A)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EffectiveInterval {
    /// Inclusive start; `null` for `DAY_MIN`.
    pub from: Option<Day>,
    /// Exclusive end; `null` for `DAY_MAX`.
    pub to: Option<Day>,
}

/// A lookup version with `history: true` (spec 06 §10): no
/// `effective_from`/`effective_to`, but `void` and the list of `effective`
/// intervals.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LookupHistoryVersion {
    /// Version ID.
    pub version_id: VersionId,
    /// Variant.
    pub variant: String,
    /// Title.
    pub title: Option<String>,
    /// Whether this is a void version.
    pub void: bool,
    /// Start of validity (`null` for `DAY_MIN`), as asserted.
    pub valid_from: Day,
    /// End of validity (`null` for `DAY_MAX`), as asserted.
    pub valid_to: Day,
    /// Assertion day (`null` when unknown).
    pub asserted_at: Assertion,
    /// The maximal intervals on which the version (for a void version: the
    /// void itself) is unsuperseded under `(T, A)`, sorted by `from`.
    pub effective: Vec<EffectiveInterval>,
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
    /// Its text, with `include_text`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
}

/// One resolved node of a lookup.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LookupResult {
    /// The node (survivor identity).
    pub node: NodeOut,
    /// Eligible (or, with `history`, visible) versions.
    pub versions: Vec<LookupVersion>,
}

/// A lookup response.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LookupResponse {
    /// The resolved read context.
    pub context: ResponseContext,
    /// One entry per requested URI, then per requested node ID; `null`
    /// when the caller can see no version.
    pub results: Vec<Option<LookupResult>>,
}

/// One fetched span.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TextSpanOut {
    /// The span.
    pub span: Span,
    /// Exact text.
    pub text: String,
}

/// A text response.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TextResponse {
    /// The resolved read context.
    pub context: ResponseContext,
    /// One entry per requested span; `null` when the version is not
    /// eligible (indistinguishable from one that does not exist).
    pub spans: Vec<Option<TextSpanOut>>,
}
