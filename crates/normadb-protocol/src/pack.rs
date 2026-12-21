//! Evidence pack, response context and item projection types.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::common::{
    Day, EdgeId, Lifecycle, LocalSpan, NodeId, PackEcho, Source, Span, Tx, VersionId,
};
use crate::projection::VersionDetails;

/// The resolved read context, echoed in every read response.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct ResponseContext {
    /// The database ID.
    pub db_id: String,
    /// The commit served.
    pub tx: Tx,
    /// Its manifest hash.
    pub manifest_sha256: String,
    /// The pack in force.
    pub pack: PackEcho,
    /// The resolved valid-time day.
    pub as_of: Day,
    /// The resolved assertion cutoff; `None` when unbounded.
    #[serde(default)]
    pub assertion_cutoff: Option<Day>,
    /// The lifecycle filter.
    pub lifecycle: Vec<Lifecycle>,
    /// The minimum tier.
    #[serde(default)]
    pub min_tier: Option<String>,
    /// Hash of the effective labels.
    pub labels_sha256: String,
    /// The overlay batch, if any.
    #[serde(default)]
    pub overlay: Option<String>,
}

/// `replay` of an `EvidencePack`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct ReplayInfo {
    /// `exact`, `reconstructed` or `overlay`.
    pub level: String,
    /// The replay token.
    pub token: String,
}

/// A node as presented in a response.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct NodeOut {
    /// Canonical URI.
    pub uri: String,
    /// Node ID.
    pub node_id: NodeId,
    /// Kind.
    pub kind: String,
    /// Scope.
    pub scope: String,
    /// Authority of the kind.
    pub authority: u16,
    /// URIs redirected to this node.
    #[serde(default)]
    pub redirected_from: Vec<String>,
}

/// A version as presented in a response (`EvidenceItem`, `AttachedItem`,
/// `lookup` with `history: false`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct VersionOut {
    /// Version ID.
    pub version_id: VersionId,
    /// Variant.
    pub variant: String,
    /// Title.
    #[serde(default)]
    pub title: Option<String>,
    /// As asserted; `None` for `DAY_MIN`.
    #[serde(default)]
    pub valid_from: Option<Day>,
    /// As asserted (not truncated by supersession); `None` for `DAY_MAX`.
    #[serde(default)]
    pub valid_to: Option<Day>,
    /// The assertion day; `None` when unknown.
    #[serde(default)]
    pub asserted_at: Option<Day>,
    /// Start of the maximal effective interval around `as_of`.
    #[serde(default)]
    pub effective_from: Option<Day>,
    /// End (exclusive) of that interval; `None` for `DAY_MAX`.
    #[serde(default)]
    pub effective_to: Option<Day>,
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

/// A returned passage.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct PassageOut {
    /// Sequence number.
    pub seq: u32,
    /// Span inside the version.
    pub span: LocalSpan,
    /// Text.
    pub text: String,
    /// Whether the budget truncated it.
    pub truncated: bool,
}

/// One channel's view of an item.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct ChannelScore {
    /// Rank in the channel.
    pub rank: u32,
    /// Fixed-point score.
    pub score: i64,
}

/// Scores of an item (fixed-point i64).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct ScoresOut {
    /// Final score.
    #[serde(rename = "final")]
    pub final_score: i64,
    /// Base score.
    pub base: i64,
    /// RRF score.
    pub rrf: i64,
    /// Keys `vector:<space>` and `lexical`.
    #[serde(default)]
    pub channels: BTreeMap<String, ChannelScore>,
}

/// An excerpt with its span.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct ExcerptOut {
    /// The span.
    pub span: Span,
    /// Its text.
    pub text: String,
    /// Whether truncated.
    pub truncated: bool,
}

/// The source of a treatment.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct TreatmentFrom {
    /// URI.
    pub uri: String,
    /// Kind.
    pub kind: String,
    /// Its effective version, if any.
    #[serde(default)]
    pub version_id: Option<VersionId>,
}

/// A negative treatment (spec 06 §6.1).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct Treatment {
    /// The edge.
    pub edge_id: EdgeId,
    /// Edge kind.
    pub kind: String,
    /// Category.
    pub category: u8,
    /// Severity.
    pub severity: u8,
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
    /// Where it comes from.
    pub from: TreatmentFrom,
    /// The evidence excerpt.
    #[serde(default)]
    pub excerpt: Option<ExcerptOut>,
}

/// A closure reference of an item.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct ClosureEntry {
    /// The rule.
    pub rule: String,
    /// `a<n>`, `s<rank>`, or `None` when omitted.
    #[serde(rename = "ref", default)]
    pub reference: Option<String>,
    /// Whether required.
    pub required: bool,
    /// Edges followed.
    #[serde(default)]
    pub via: Vec<EdgeId>,
}

/// Another eligible version of a collapsed node.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct VariantOut {
    /// Version ID.
    pub version_id: VersionId,
    /// Variant.
    pub variant: String,
    /// Final score.
    #[serde(rename = "final")]
    pub final_score: i64,
}

/// A seed item.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct EvidenceItem {
    /// Rank.
    pub rank: u32,
    /// The node.
    pub node: NodeOut,
    /// The effective version.
    pub version: VersionOut,
    /// Passages.
    #[serde(default)]
    pub passages: Vec<PassageOut>,
    /// Scores.
    pub scores: ScoresOut,
    /// Whether it needs verification.
    pub verification_required: bool,
    /// Why.
    #[serde(default)]
    pub reasons: Vec<String>,
    /// Negative treatments.
    #[serde(default)]
    pub treatment: Vec<Treatment>,
    /// Closure links.
    #[serde(default)]
    pub closure: Vec<ClosureEntry>,
    /// Other variants.
    #[serde(default)]
    pub variants: Vec<VariantOut>,
    /// Whether restricted context was omitted.
    #[serde(default)]
    pub restricted_context_omitted: bool,
}

/// The excerpt of an attached node.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct AttachedExcerpt {
    /// `target_span`, `first_passage` or `full`.
    pub mode: String,
    /// The span.
    pub span: Span,
    /// Its text.
    pub text: String,
    /// Whether truncated.
    pub truncated: bool,
}

/// An attached closure node.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct AttachedItem {
    /// `a<n>`.
    #[serde(rename = "ref")]
    pub reference: String,
    /// The node.
    pub node: NodeOut,
    /// The effective version.
    pub version: VersionOut,
    /// The excerpt.
    pub excerpt: AttachedExcerpt,
    /// Negative treatments.
    #[serde(default)]
    pub treatment: Vec<Treatment>,
    /// Whether it needs verification.
    pub verification_required: bool,
    /// Why.
    #[serde(default)]
    pub reasons: Vec<String>,
}

/// A seed listed without text.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct OmittedItem {
    /// Rank.
    pub rank: u32,
    /// URI.
    pub uri: String,
    /// Node ID.
    pub node_id: NodeId,
    /// Version ID.
    pub version_id: VersionId,
    /// Scores.
    pub scores: ScoresOut,
}

/// Closure context listed without text.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct OmittedClosure {
    /// Rank of the seed.
    pub rank: u32,
    /// Rule.
    pub rule: String,
    /// Whether required.
    pub required: bool,
    /// URI.
    pub uri: String,
    /// Node ID.
    pub node_id: NodeId,
    /// Version ID.
    pub version_id: VersionId,
    /// `budget` or `max_nodes`.
    pub reason: String,
}

/// `omitted` of an `EvidencePack`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct Omitted {
    /// Seeds without text.
    #[serde(default)]
    pub items: Vec<OmittedItem>,
    /// Closure context without text.
    #[serde(default)]
    pub closure: Vec<OmittedClosure>,
    /// Candidate versions excluded under a bounded `assertion_cutoff`
    /// because their `asserted_at` is unknown; `0` when unbounded.
    #[serde(default)]
    pub undated_versions: u64,
}

/// `budget` of an `EvidencePack`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct BudgetReport {
    /// The limit.
    pub max_bytes: u32,
    /// Bytes used.
    pub used_bytes: u32,
}

/// The query response document (spec 06 §8).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct EvidencePack {
    /// `"0.1"`.
    pub normadb: String,
    /// The resolved read context.
    pub context: ResponseContext,
    /// SHA-256 of the canonical request.
    pub request_sha256: String,
    /// Replay information.
    pub replay: ReplayInfo,
    /// Seed items.
    #[serde(default)]
    pub items: Vec<EvidenceItem>,
    /// Attached closure nodes.
    #[serde(default)]
    pub attached: Vec<AttachedItem>,
    /// What was left out.
    #[serde(default)]
    pub omitted: Omitted,
    /// Budget used.
    pub budget: BudgetReport,
    /// SHA-256 of the canonical pack without this member.
    pub result_sha256: String,
}

/// Per-stage counts (spec 06 §10); outside `result_sha256`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct ExplainReport {
    /// Live segments; reported to `audit` or `admin` callers only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub segments_total: Option<u64>,
    /// Pruned segments; reported to `audit` or `admin` callers only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub segments_pruned: Option<u64>,
    /// Eligible versions.
    #[serde(default)]
    pub eligible_versions: u64,
    /// Eligible passages.
    #[serde(default)]
    pub eligible_passages: u64,
    /// Candidates per channel.
    #[serde(default)]
    pub candidates_per_channel: BTreeMap<String, u64>,
    /// IVF lists probed; reported to `audit` or `admin` callers only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lists_probed: Option<u64>,
    /// Traversable graph entries read; hidden entries never count.
    #[serde(default)]
    pub graph_entries_read: u64,
    /// Nodes checked for negative treatment that have none visible.
    #[serde(default)]
    pub hint_pruned_nodes: u64,
}
