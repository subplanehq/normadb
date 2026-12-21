use std::collections::BTreeMap;

use normadb_types::jcs::CanonicalObject;
use normadb_types::{
    Assertion, BatchId, Day, DbId, EdgeId, Lifecycle, LocalSpan, NodeId, Sha256, Source, Span, Tx,
    VersionId,
};
use serde::{Deserialize, Serialize};

use super::projection::VersionDetails;
use super::query::QueryRequest;

/// The pack in force, as echoed in a response.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PackEcho {
    /// Pack id.
    pub id: String,
    /// Pack version.
    pub version: String,
    /// Pack hash.
    pub sha256: Sha256,
}

/// The resolved read context, echoed in every response (spec 06 §1, §8).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResponseContext {
    /// Database.
    pub db_id: DbId,
    /// Pinned commit.
    pub tx: Tx,
    /// Hash of the pinned manifest.
    pub manifest_sha256: Sha256,
    /// Pack in force.
    pub pack: PackEcho,
    /// Valid-time day.
    pub as_of: Day,
    /// The resolved assertion cutoff; `null` when unbounded.
    pub assertion_cutoff: Option<Day>,
    /// Lifecycle filter, in code order.
    pub lifecycle: Vec<Lifecycle>,
    /// Minimum tier, or `null`.
    pub min_tier: Option<String>,
    /// SHA-256 of the caller's sorted labels joined by line feeds.
    pub labels_sha256: Sha256,
    /// The overlay batch, or `null`.
    pub overlay: Option<BatchId>,
}

/// `replay.level`.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReplayLevel {
    /// Served from the pinned manifest and the files it names.
    Exact,
    /// Served from the head with state history (spec 06 §11).
    Reconstructed,
    /// Served with an uncommitted overlay (spec 03 §13).
    Overlay,
}

/// `replay` of an `EvidencePack`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplayInfo {
    /// How the response was served.
    pub level: ReplayLevel,
    /// base64url of the canonical JSON of
    /// `{db_id, tx, manifest_sha256, request_sha256, labels_sha256}`.
    pub token: String,
}

/// The decoded content of a replay token (spec 06 §9).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReplayToken {
    /// Database.
    pub db_id: DbId,
    /// Pinned commit.
    pub tx: Tx,
    /// Hash of the pinned manifest.
    pub manifest_sha256: Sha256,
    /// Hash of the normalized request.
    pub request_sha256: Sha256,
    /// Hash of the caller's labels.
    pub labels_sha256: Sha256,
}

/// A node as presented in a response: the survivor's identity.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeOut {
    /// Canonical URI.
    pub uri: String,
    /// Node ID.
    pub node_id: NodeId,
    /// Node kind.
    pub kind: String,
    /// Scope path.
    pub scope: String,
    /// Authority level of the kind.
    pub authority: u16,
    /// URIs of the nodes redirected to this one, sorted.
    pub redirected_from: Vec<String>,
}

/// A version as presented in a response.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct VersionOut {
    /// Version ID.
    pub version_id: VersionId,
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
    /// Start of the maximal interval around `as_of` on which this is the
    /// effective version under `(T, A)`; `null` for `DAY_MIN`.
    pub effective_from: Option<Day>,
    /// End (exclusive) of that interval; `null` for `DAY_MAX`.
    pub effective_to: Option<Day>,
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

/// A day as presented in a response: `None` for the sentinels `DAY_MIN`
/// and `DAY_MAX`.
#[must_use]
pub fn day_or_null(d: Day) -> Option<Day> {
    (!d.is_sentinel()).then_some(d)
}

/// A returned passage.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PassageOut {
    /// Order within the version.
    pub seq: u32,
    /// The passage's span.
    pub span: LocalSpan,
    /// Exact text (possibly cut on a character boundary).
    pub text: String,
    /// Whether `text` was cut to fit the budget.
    pub truncated: bool,
}

/// One channel's view of an item.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChannelScore {
    /// Version rank in the channel, 1-based.
    pub rank: u32,
    /// The best passage's channel score.
    pub score: i64,
}

/// Scores of an item.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScoresOut {
    /// Score after negative treatment.
    #[serde(rename = "final")]
    pub final_score: i64,
    /// Score before negative treatment.
    pub base: i64,
    /// Fused reciprocal-rank score.
    pub rrf: i64,
    /// Per channel: `vector:<space>` and `lexical`.
    pub channels: BTreeMap<String, ChannelScore>,
}

/// An excerpt with its span.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExcerptOut {
    /// The span of the excerpt.
    pub span: Span,
    /// Exact text (possibly cut).
    pub text: String,
    /// Whether `text` was cut.
    pub truncated: bool,
}

/// The treating node of a treatment.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TreatmentFrom {
    /// URI of the treating node.
    pub uri: String,
    /// Its kind.
    pub kind: String,
    /// The treating version.
    pub version_id: Option<VersionId>,
}

/// A negative treatment (spec 06 §6.1).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TreatmentOut {
    /// The negative edge.
    pub edge_id: EdgeId,
    /// Its kind.
    pub kind: String,
    /// Its negative category.
    pub category: u8,
    /// Its severity.
    pub severity: u8,
    /// Its start of validity.
    pub valid_from: Day,
    /// Its end of validity as stored (`null` for `DAY_MAX`).
    pub valid_to: Option<Day>,
    /// Its assertion day (`null` when unknown).
    pub asserted_at: Assertion,
    /// The assertion day of its end (`null` when none).
    pub end_asserted_at: Assertion,
    /// The treating node and version.
    pub from: TreatmentFrom,
    /// The evidence excerpt, if the version holding it is eligible.
    pub excerpt: Option<ExcerptOut>,
}

/// A closure reference of an item.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClosureOut {
    /// The rule.
    pub rule: String,
    /// `a<n>` for an attached node, `s<rank>` for a seed, `null` when the
    /// context was omitted.
    #[serde(rename = "ref")]
    pub reference: Option<String>,
    /// Whether the rule is required.
    pub required: bool,
    /// Edges followed, in order.
    pub via: Vec<EdgeId>,
}

/// Another eligible version of a collapsed node.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct VariantOut {
    /// Version ID.
    pub version_id: VersionId,
    /// Variant.
    pub variant: String,
    /// Its final score.
    #[serde(rename = "final")]
    pub final_score: i64,
}

/// A seed item.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EvidenceItem {
    /// Rank, 1-based.
    pub rank: u32,
    /// The node.
    pub node: NodeOut,
    /// The version.
    pub version: VersionOut,
    /// Returned passages.
    pub passages: Vec<PassageOut>,
    /// Scores.
    pub scores: ScoresOut,
    /// True when `reasons` is not empty.
    pub verification_required: bool,
    /// `negative_treatment`, `reverify_needed`, `context_omitted`.
    pub reasons: Vec<String>,
    /// Negative treatments.
    pub treatment: Vec<TreatmentOut>,
    /// Closure references.
    pub closure: Vec<ClosureOut>,
    /// Other versions of the node.
    pub variants: Vec<VariantOut>,
    /// Required context hidden by permissions (`hidden_context = flag`).
    pub restricted_context_omitted: bool,
}

/// The excerpt of an attached node.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttachedExcerpt {
    /// `target_span`, `first_passage` or `full`.
    pub mode: String,
    /// The span.
    pub span: Span,
    /// Exact text (possibly cut).
    pub text: String,
    /// Whether `text` was cut.
    pub truncated: bool,
}

/// An attached closure node.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttachedItem {
    /// `a<n>`.
    #[serde(rename = "ref")]
    pub reference: String,
    /// The node.
    pub node: NodeOut,
    /// The attached version.
    pub version: VersionOut,
    /// The excerpt.
    pub excerpt: AttachedExcerpt,
    /// Negative treatment of the node (at most one; no excerpt).
    pub treatment: Vec<TreatmentOut>,
    /// True when `reasons` is not empty.
    pub verification_required: bool,
    /// `negative_treatment`, `reverify_needed`.
    pub reasons: Vec<String>,
}

/// A seed listed without text.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OmittedItem {
    /// Rank, 1-based.
    pub rank: u32,
    /// Node URI.
    pub uri: String,
    /// Node ID.
    pub node_id: NodeId,
    /// Version ID.
    pub version_id: VersionId,
    /// Scores.
    pub scores: ScoresOut,
}

/// Closure context listed without text.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OmittedClosure {
    /// Rank of the seed it belongs to.
    pub rank: u32,
    /// The rule.
    pub rule: String,
    /// Whether the rule is required.
    pub required: bool,
    /// Node URI.
    pub uri: String,
    /// Node ID.
    pub node_id: NodeId,
    /// The version that would have been attached.
    pub version_id: VersionId,
    /// `budget` or `max_nodes`.
    pub reason: String,
}

/// `omitted` of an `EvidencePack`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct OmittedInfo {
    /// Seeds without text.
    pub items: Vec<OmittedItem>,
    /// Closure context without text.
    pub closure: Vec<OmittedClosure>,
    /// Stage 1 versions excluded under a bounded cutoff only because their
    /// `asserted_at` is unknown (`0` when unbounded).
    pub undated_versions: u64,
}

/// `budget` of an `EvidencePack`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BudgetReport {
    /// The byte limit.
    pub max_bytes: u32,
    /// UTF-8 bytes of returned text, plus the JCS bytes of returned
    /// `attrs` with `include_attrs`.
    pub used_bytes: u32,
}

/// The query response document (spec 06 §8).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EvidencePack {
    /// `"0.1"`.
    pub normadb: String,
    /// The resolved read context.
    pub context: ResponseContext,
    /// SHA-256 of the canonical normalized request.
    pub request_sha256: Sha256,
    /// Replay level and token.
    pub replay: ReplayInfo,
    /// Seeds in rank order.
    pub items: Vec<EvidenceItem>,
    /// Attached closure nodes.
    pub attached: Vec<AttachedItem>,
    /// What was listed without text.
    pub omitted: OmittedInfo,
    /// Text budget.
    pub budget: BudgetReport,
    /// SHA-256 of the canonical pack without this member.
    pub result_sha256: Sha256,
}

/// Per-stage counts (spec 06 §10); outside `result_sha256`.
///
/// The storage-layout counts (`segments_total`, `segments_pruned`,
/// `lists_probed`) depend on rows the caller may not see, so they are
/// reported only to callers with the `audit` or `admin` permission
/// (G-ACL); every other count covers only what the read context sees.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExplainReport {
    /// Live segments; `audit` or `admin` callers only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub segments_total: Option<u64>,
    /// Segments skipped by zone map or scope; `audit` or `admin` callers
    /// only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub segments_pruned: Option<u64>,
    /// Versions in `G`, summed over segments.
    pub eligible_versions: u64,
    /// Eligible passages.
    pub eligible_passages: u64,
    /// Candidates per channel.
    pub candidates_per_channel: BTreeMap<String, u64>,
    /// IVF lists probed; `audit` or `admin` callers only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lists_probed: Option<u64>,
    /// Traversable graph entries read in stages 3 and 4; entries the read
    /// context cannot see are never counted.
    pub graph_entries_read: u64,
    /// Nodes checked for negative treatment that have none the read
    /// context can see, whether hints or an adjacency read ruled it out.
    pub hint_pruned_nodes: u64,
}

/// What a query returns: the pack, and explain counts when requested.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueryResponse {
    /// The evidence pack.
    pub pack: EvidencePack,
    /// Explain counts, when `explain` was set.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub explain: Option<ExplainReport>,
    /// The pack's canonical members, serialised once for both
    /// `result_sha256` and a response body.
    #[serde(skip)]
    pub canonical: CanonicalObject,
}

/// A replay request (spec 08 §5.4).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReplayRequest {
    /// The original query request.
    pub request: QueryRequest,
    /// The recorded `replay.token`.
    pub token: String,
    /// The labels to replay with (an `audit` caller may supply labels it
    /// does not hold).
    #[serde(default)]
    pub labels: Option<Vec<String>>,
    /// The recorded `result_sha256`.
    #[serde(default)]
    pub expect_result_sha256: Option<Sha256>,
}

/// A replay response (spec 08 §5.4).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplayResponse {
    /// The re-run pack.
    pub pack: EvidencePack,
    /// Whether `result_sha256` equals `expect_result_sha256`, when given.
    #[serde(rename = "match")]
    pub matches: Option<bool>,
    /// The pack's canonical members, as [`QueryResponse::canonical`].
    #[serde(skip)]
    pub canonical: CanonicalObject,
}
