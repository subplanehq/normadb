//! Request and response models of the NormaDB v1 HTTP API (spec 06 §2,
//! §8–§10; spec 08 §4–§8; `schemas/*.json`).
//!
//! Field names are the exact wire names. 64-bit IDs are `u64` and parsed
//! losslessly. Days are ISO `YYYY-MM-DD` strings; `None` on a response day
//! means `null` (`DAY_MIN` / `DAY_MAX` / unknown, as documented per field).
//! Response types ignore unknown fields (spec 08 §11).

use std::collections::BTreeMap;

use serde::de::Deserializer;
use serde::ser::Serializer;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::error::ErrorBody;
use crate::system_of_record::StateHashes;

/// A commit number.
pub type Tx = u64;
/// A permanent version ID.
pub type VersionId = u64;
/// A permanent edge ID.
pub type EdgeId = u64;
/// A permanent mention ID.
pub type MentionId = u64;
/// A node ID (32-bit).
pub type NodeId = u32;
/// Microseconds since the Unix epoch.
pub type TimestampUs = i64;
/// An ISO 8601 day, `YYYY-MM-DD`.
pub type Day = String;

fn is_false(b: &bool) -> bool {
    !*b
}

/// A field that distinguishes "omitted" from an explicit `null` and from a
/// value, as `state_changes.set` (spec 08 §6.2) and `closure` (spec 06 §2)
/// require.
///
/// Use it with `#[serde(default, skip_serializing_if = "PatchField::is_unset")]`:
/// `Unset` is left out of the JSON, `Null` is sent as `null`, `Set(v)` as `v`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum PatchField<T> {
    /// Omitted: the field keeps its value (or takes its default).
    #[default]
    Unset,
    /// An explicit `null` (e.g. `asserted_at: null` clears it to unknown).
    Null,
    /// An explicit value.
    Set(T),
}

impl<T> PatchField<T> {
    /// Whether the field is omitted.
    pub fn is_unset(&self) -> bool {
        matches!(self, Self::Unset)
    }

    /// The value, if set.
    pub fn as_set(&self) -> Option<&T> {
        match self {
            Self::Set(v) => Some(v),
            _ => None,
        }
    }

    /// `Set(v)` for `Some(v)`, `Null` for `None`.
    pub fn from_option(v: Option<T>) -> Self {
        match v {
            Some(v) => Self::Set(v),
            None => Self::Null,
        }
    }
}

impl<T> From<T> for PatchField<T> {
    fn from(v: T) -> Self {
        Self::Set(v)
    }
}

impl From<&str> for PatchField<String> {
    fn from(v: &str) -> Self {
        Self::Set(v.to_owned())
    }
}

impl<T: Serialize> Serialize for PatchField<T> {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Set(v) => v.serialize(s),
            Self::Null | Self::Unset => s.serialize_none(),
        }
    }
}

impl<'de, T: Deserialize<'de>> Deserialize<'de> for PatchField<T> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        Ok(Self::from_option(Option::<T>::deserialize(d)?))
    }
}

/// Lifecycle state of a version, edge or mention (spec 01 §7).
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Lifecycle {
    /// Proposed (the default for new items).
    Proposed,
    /// Verified.
    Verified,
    /// Rejected.
    Rejected,
    /// Retracted.
    Retracted,
}

/// The kind of a reviewable or stateful item, or of an erasure target.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TargetType {
    /// A version.
    Version,
    /// An edge.
    Edge,
    /// A mention.
    Mention,
    /// A node (erasure targets only).
    Node,
    /// The attributes of a node (erasure targets only).
    NodeAttrs,
}

/// A review outcome.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Verdict {
    /// Approve.
    Approve,
    /// Reject.
    Reject,
}

/// A traverse direction.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Direction {
    /// Edges into the node.
    #[default]
    In,
    /// Edges out of the node.
    Out,
}

/// A verification check (`POST /verify`).
#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VerifyCheck {
    /// Manifest hash chain.
    Chain,
    /// File sizes and hashes.
    Files,
    /// Rebuild of derived files.
    Rebuild,
    /// Kernel invariants.
    Invariants,
    /// Oracle comparison.
    Oracle,
}

/// The state of a batch (spec 08 §6.1).
#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BatchState {
    /// Accepting uploads.
    Open,
    /// Waiting for the committer.
    Queued,
    /// Being built.
    Building,
    /// Built (overlay ready).
    Built,
    /// Being committed.
    Committing,
    /// Committed.
    Committed,
    /// Rejected; `error` says why.
    Rejected,
    /// A state this SDK does not know.
    #[serde(other)]
    Unknown,
}

/// Provenance of a version, edge or mention (spec 01 §10).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Source {
    /// Where it came from.
    pub uri: String,
    /// A locator inside the source.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub locator: Option<String>,
    /// When it was retrieved (µs since the epoch).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retrieved_at: Option<TimestampUs>,
    /// SHA-256 of the source document.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sha256: Option<String>,
    /// The producer.
    pub producer: String,
    /// The producer's version.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub producer_version: Option<String>,
}

impl Source {
    /// A source with just `uri` and `producer`.
    pub fn new(uri: impl Into<String>, producer: impl Into<String>) -> Self {
        Self {
            uri: uri.into(),
            producer: producer.into(),
            ..Default::default()
        }
    }
}

/// A span inside one version's text.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LocalSpan {
    /// Start, in UTF-8 bytes.
    pub byte_start: u32,
    /// Length, in UTF-8 bytes.
    pub byte_len: u32,
}

/// A span over a version's text.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Span {
    /// The version.
    pub version_id: VersionId,
    /// Start, in UTF-8 bytes.
    pub byte_start: u32,
    /// Length, in UTF-8 bytes.
    pub byte_len: u32,
}

impl Span {
    /// A span.
    #[must_use]
    pub fn new(version_id: VersionId, byte_start: u32, byte_len: u32) -> Self {
        Self {
            version_id,
            byte_start,
            byte_len,
        }
    }
}

/// The pack in force.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct PackEcho {
    /// Pack ID, e.g. `legal`.
    pub id: String,
    /// Pack version.
    pub version: String,
    /// SHA-256 of the pack.
    pub sha256: String,
}

/// The read-context fields every read request accepts.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ReadParams {
    /// The commit to read; default the head.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tx: Option<Tx>,
    /// The valid-time day; default the server's current UTC date.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub as_of: Option<Day>,
    /// The assertion-time cutoff (`YYYY-MM-DD`). `None` (absent) and `null`
    /// both mean unbounded and hash the same (spec 08 §5.4).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assertion_cutoff: Option<Day>,
    /// A transaction-time timestamp to resolve to a commit instead of `tx`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub as_of_tx_time: Option<TimestampUs>,
    /// The lifecycle filter; default `["verified"]`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lifecycle: Option<Vec<Lifecycle>>,
    /// The minimum tier.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_tier: Option<String>,
    /// A subset of the caller's labels.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub labels: Option<Vec<String>>,
    /// A built, uncommitted batch to read on top of `tx` (spec 08 §7).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub overlay: Option<String>,
}

/// Builder methods for the read context, on every read request.
macro_rules! read_builders {
    ($t:ty) => {
        impl $t {
            /// Sets `tx`.
            #[must_use = "builder methods return the modified value; chain or assign it"]
            pub fn tx(mut self, tx: Tx) -> Self {
                self.read.tx = Some(tx);
                self
            }
            /// Sets `as_of`.
            #[must_use = "builder methods return the modified value; chain or assign it"]
            pub fn as_of(mut self, day: impl Into<String>) -> Self {
                self.read.as_of = Some(day.into());
                self
            }
            /// Sets `assertion_cutoff` (`None`: unbounded).
            #[must_use = "builder methods return the modified value; chain or assign it"]
            pub fn assertion_cutoff<S: Into<String>>(mut self, day: Option<S>) -> Self {
                self.read.assertion_cutoff = day.map(Into::into);
                self
            }
            /// Sets the lifecycle filter.
            #[must_use = "builder methods return the modified value; chain or assign it"]
            pub fn lifecycle(mut self, l: impl IntoIterator<Item = Lifecycle>) -> Self {
                self.read.lifecycle = Some(l.into_iter().collect());
                self
            }
            /// Sets `min_tier`.
            #[must_use = "builder methods return the modified value; chain or assign it"]
            pub fn min_tier(mut self, tier: impl Into<String>) -> Self {
                self.read.min_tier = Some(tier.into());
                self
            }
            /// Narrows the caller's labels.
            #[must_use = "builder methods return the modified value; chain or assign it"]
            pub fn labels<S: Into<String>>(mut self, l: impl IntoIterator<Item = S>) -> Self {
                self.read.labels = Some(l.into_iter().map(Into::into).collect());
                self
            }
            /// Reads on top of a built batch.
            #[must_use = "builder methods return the modified value; chain or assign it"]
            pub fn overlay(mut self, batch_id: impl Into<String>) -> Self {
                self.read.overlay = Some(batch_id.into());
                self
            }
        }
    };
}

/// `query` of a query request. At least one of `text` and `vectors`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct QueryInput {
    /// Enables the lexical channel.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    /// Selects per-variant analyzers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lang: Option<String>,
    /// One query vector per vector space.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub vectors: BTreeMap<String, Vec<f32>>,
}

/// `filter` of a query request.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct QueryFilter {
    /// Scope paths.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub scope: Vec<String>,
    /// Node kinds.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub kinds: Vec<String>,
    /// Variants.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub variants: Vec<String>,
    /// Facets.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub facets: BTreeMap<String, Vec<String>>,
    /// Node URIs; restricts retrieval to these nodes.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub nodes: Vec<String>,
    /// Flags to exclude.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub exclude_flags: Vec<String>,
}

/// `retrieval` of a query request.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct RetrievalConfig {
    /// 1 to 100; default 10.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub top_k: Option<u32>,
    /// Per-channel candidates; default 200.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub candidates: Option<u32>,
    /// `auto` or `exact`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vector_mode: Option<String>,
    /// IVF lists probed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nprobe: Option<u32>,
    /// Default 3.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub passages_per_version: Option<u32>,
    /// Default true.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub collapse_variants: Option<bool>,
}

/// `closure`: a profile by name or as `{profile}`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ClosureRef {
    /// `"name"`.
    Name(String),
    /// `{"profile": "name"}`.
    Profile {
        /// The profile name.
        profile: String,
    },
}

/// `budget` of a query request.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BudgetConfig {
    /// Limit on the UTF-8 bytes of returned text.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bytes: Option<u32>,
    /// Limit in tokens.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_tokens: Option<u32>,
    /// Bytes per token × 1000; default 4000.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bytes_per_token_milli: Option<u32>,
}

/// A query request (spec 06 §2).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct QueryRequest {
    /// The read context.
    #[serde(flatten)]
    pub read: ReadParams,
    /// The query.
    pub query: QueryInput,
    /// Filters.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter: Option<QueryFilter>,
    /// Retrieval settings.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retrieval: Option<RetrievalConfig>,
    /// `Unset`: the pack's `default` profile; `Null`: no closure.
    #[serde(default, skip_serializing_if = "PatchField::is_unset")]
    pub closure: PatchField<ClosureRef>,
    /// Budget.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub budget: Option<BudgetConfig>,
    /// Return per-stage counts (outside `result_sha256`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub explain: Option<bool>,
}

read_builders!(QueryRequest);

impl QueryRequest {
    /// A lexical query.
    pub fn text(text: impl Into<String>) -> Self {
        Self {
            query: QueryInput {
                text: Some(text.into()),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    /// Adds a query vector for `space`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn vector(mut self, space: impl Into<String>, v: Vec<f32>) -> Self {
        self.query.vectors.insert(space.into(), v);
        self
    }

    /// Restricts retrieval to these node URIs.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn nodes<S: Into<String>>(mut self, uris: impl IntoIterator<Item = S>) -> Self {
        self.filter.get_or_insert_with(Default::default).nodes =
            uris.into_iter().map(Into::into).collect();
        self
    }

    /// Sets `retrieval.top_k`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn top_k(mut self, k: u32) -> Self {
        self.retrieval.get_or_insert_with(Default::default).top_k = Some(k);
        self
    }

    /// Sets `budget.max_tokens`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn max_tokens(mut self, t: u32) -> Self {
        self.budget.get_or_insert_with(Default::default).max_tokens = Some(t);
        self
    }

    /// Sets `explain`.
    #[must_use]
    pub fn explain(mut self, on: bool) -> Self {
        self.explain = Some(on);
        self
    }
}

/// The resolved read context, echoed in every read response.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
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
pub struct ReplayInfo {
    /// `exact`, `reconstructed` or `overlay`.
    pub level: String,
    /// The replay token.
    pub token: String,
}

/// A node as presented in a response.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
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
}

/// A returned passage.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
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
pub struct ChannelScore {
    /// Rank in the channel.
    pub rank: u32,
    /// Fixed-point score.
    pub score: i64,
}

/// Scores of an item (fixed-point i64).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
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
pub struct BudgetReport {
    /// The limit.
    pub max_bytes: u32,
    /// Bytes used.
    pub used_bytes: u32,
}

/// The query response document (spec 06 §8).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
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
pub struct ExplainReport {
    /// Live segments.
    #[serde(default)]
    pub segments_total: u64,
    /// Pruned segments.
    #[serde(default)]
    pub segments_pruned: u64,
    /// Eligible versions.
    #[serde(default)]
    pub eligible_versions: u64,
    /// Eligible passages.
    #[serde(default)]
    pub eligible_passages: u64,
    /// Candidates per channel.
    #[serde(default)]
    pub candidates_per_channel: BTreeMap<String, u64>,
    /// IVF lists probed.
    #[serde(default)]
    pub lists_probed: u64,
    /// Graph entries read.
    #[serde(default)]
    pub graph_entries_read: u64,
    /// Nodes pruned by hints.
    #[serde(default)]
    pub hint_pruned_nodes: u64,
}

/// A query result with its explain report, when one was requested.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct QueryResult {
    /// The pack.
    #[serde(flatten)]
    pub pack: EvidencePack,
    /// The explain report.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub explain: Option<ExplainReport>,
}

/// What a client stores to prove later what the database returned
/// (spec 06 §9). Replay it with `DatabaseClient::replay_audit`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AuditRecord {
    /// The request, with `tx` and `as_of` pinned to the resolved values.
    pub request: QueryRequest,
    /// `replay.token` of the pack.
    pub token: String,
    /// `result_sha256` of the pack.
    pub expect_result_sha256: String,
    /// Labels to replay with (audit callers only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub labels: Option<Vec<String>>,
}

impl AuditRecord {
    /// The audit record of `pack`, which answered `request`. `tx` and
    /// `as_of` are pinned to the resolved values when the request left
    /// them to defaults.
    #[must_use]
    pub fn new(pack: &EvidencePack, request: &QueryRequest) -> Self {
        let mut req = request.clone();
        if req.read.tx.is_none() && req.read.as_of_tx_time.is_none() {
            req.read.tx = Some(pack.context.tx);
        }
        if req.read.as_of.is_none() {
            req.read.as_of = Some(pack.context.as_of.clone());
        }
        Self {
            request: req,
            token: pack.replay.token.clone(),
            expect_result_sha256: pack.result_sha256.clone(),
            labels: None,
        }
    }

    /// As a replay request.
    #[must_use]
    pub fn to_replay_request(&self) -> ReplayRequest {
        ReplayRequest {
            request: self.request.clone(),
            token: self.token.clone(),
            labels: self.labels.clone(),
            expect_result_sha256: Some(self.expect_result_sha256.clone()),
        }
    }
}

impl From<AuditRecord> for ReplayRequest {
    /// As [`AuditRecord::to_replay_request`], without cloning.
    fn from(record: AuditRecord) -> Self {
        Self {
            request: record.request,
            token: record.token,
            labels: record.labels,
            expect_result_sha256: Some(record.expect_result_sha256),
        }
    }
}

/// A lookup request (spec 08 §5.2).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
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
}

read_builders!(LookupRequest);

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
    /// Present with `include_text`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    /// The current state hash, for `expect_state_hash` (head reads only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_hash: Option<String>,
}

/// One version in a lookup result.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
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
pub struct LookupResult<V = LookupVersion> {
    /// The node.
    pub node: NodeOut,
    /// Its versions.
    pub versions: Vec<V>,
}

/// A lookup response.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct LookupResponse<V = LookupVersion> {
    /// The resolved read context.
    pub context: ResponseContext,
    /// One per URI, then per node ID; `None` when the caller can see none.
    pub results: Vec<Option<LookupResult<V>>>,
}

/// A text request (spec 08 §5.3).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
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
pub struct TextSpanOut {
    /// The span.
    pub span: Span,
    /// Its exact text.
    pub text: String,
}

/// A text response.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TextResponse {
    /// The resolved read context.
    pub context: ResponseContext,
    /// One per span; `None` when the version is not eligible.
    pub spans: Vec<Option<TextSpanOut>>,
}

/// A traverse request (spec 08 §5.3).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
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
}

read_builders!(TraverseRequest);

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

    /// Sets the page size.
    #[must_use]
    pub fn limit(mut self, n: u32) -> Self {
        self.limit = Some(n);
        self
    }
}

/// The state of an edge, as returned by traverse.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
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
}

/// A traverse response.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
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

/// `mode` of a scan request.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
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
pub struct ScanTextOptions {
    /// The most UTF-8 bytes per row, 1 to 65,536; default 4,096.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bytes_per_row: Option<u32>,
}

/// `budget` of a scan request.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScanBudget {
    /// The most bytes of canonical row JSON per page; default 4 MiB.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bytes: Option<u32>,
}

/// A scan request (spec 08 §5.5): every matching version, ordered and
/// paged.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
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
}

read_builders!(ScanRequest);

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
            max_bytes_per_row: Some(max_bytes_per_row),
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
}

/// The text prefix of a scan row.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScanText {
    /// The text, cut on a character boundary.
    pub text: String,
    /// Whether it was cut.
    pub truncated: bool,
}

/// One scan row.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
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
    /// Attributes.
    #[serde(default)]
    pub attrs: BTreeMap<String, String>,
    /// Provenance.
    pub source: Source,
    /// The commit that created the edge.
    pub created_tx: Tx,
    /// The edge's state.
    pub state: EdgeStateOut,
}

/// One edge row of a scan.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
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
pub struct ScanMentionRow {
    /// The mention.
    pub mention: ScanMentionOut,
    /// The resolved node (survivor identity).
    #[serde(default)]
    pub node: Option<NodeOut>,
}

/// A scan response (spec 08 §5.5).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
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

/// A replay request (spec 08 §5.4).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ReplayRequest {
    /// The original query request.
    pub request: QueryRequest,
    /// The replay token.
    pub token: String,
    /// Labels to replay with (audit callers only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub labels: Option<Vec<String>>,
    /// The expected `result_sha256`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect_result_sha256: Option<String>,
}

/// A replay response.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ReplayResponse {
    /// The re-run pack.
    #[serde(flatten)]
    pub pack: EvidencePack,
    /// Set when `expect_result_sha256` was given.
    #[serde(rename = "match", default, skip_serializing_if = "Option::is_none")]
    pub matches: Option<bool>,
}

/// `GET /head`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct HeadResponse {
    /// The database ID.
    #[serde(default)]
    pub db_id: Option<String>,
    /// The head commit.
    pub tx: Tx,
    /// Its manifest hash.
    #[serde(default)]
    pub manifest_sha256: Option<String>,
    /// When it was committed (µs).
    #[serde(default)]
    pub committed_at: Option<TimestampUs>,
    /// Layout epoch.
    #[serde(default)]
    pub layout_epoch: Option<u64>,
    /// The pack in force.
    #[serde(default)]
    pub pack: Option<PackEcho>,
    /// The settings in force.
    #[serde(default)]
    pub settings: Option<Value>,
    /// Number of live segments.
    #[serde(default)]
    pub segments: Option<u64>,
    /// Other members.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

/// A change-log row (spec 03 §9).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ChangeRow {
    /// The commit.
    pub tx: Tx,
    /// Order within it.
    pub seq: u64,
    /// `add`, `state`, `correct`, `review`, `resolve`, `redirect`, `erase`,
    /// `withdraw`.
    pub op: String,
    /// `node`, `version`, `edge`, `mention`.
    pub entity: String,
    /// The item's ID.
    pub id: u64,
    /// The node URI, if any.
    #[serde(default)]
    pub uri: Option<String>,
    /// The batch.
    pub batch_id: String,
    /// `request`, `trigger:<name>` or `rollback`.
    pub cause: String,
}

/// `GET /changes`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ChangesResponse {
    /// Rows.
    pub changes: Vec<ChangeRow>,
    /// Cursor for the next call.
    #[serde(default)]
    pub next_from_tx: Option<Tx>,
    /// The head when the page was read.
    #[serde(default)]
    pub head_tx: Option<Tx>,
}

/// The input tables, in staging order.
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum InputTable {
    /// `nodes`.
    Nodes,
    /// `versions`.
    Versions,
    /// `passages`.
    Passages,
    /// `vectors`: vectors for passages of existing versions.
    Vectors,
    /// `edges`.
    Edges,
    /// `mentions`.
    Mentions,
    /// `state_changes`.
    StateChanges,
    /// `reviews`.
    Reviews,
    /// `resolutions`.
    Resolutions,
    /// `redirects`.
    Redirects,
    /// `erasures`.
    Erasures,
}

impl InputTable {
    /// Every table, in staging order.
    pub const ALL: [Self; 11] = [
        Self::Nodes,
        Self::Versions,
        Self::Passages,
        Self::Vectors,
        Self::Edges,
        Self::Mentions,
        Self::StateChanges,
        Self::Reviews,
        Self::Resolutions,
        Self::Redirects,
        Self::Erasures,
    ];

    /// The wire name.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::Nodes => "nodes",
            Self::Versions => "versions",
            Self::Passages => "passages",
            Self::Vectors => "vectors",
            Self::Edges => "edges",
            Self::Mentions => "mentions",
            Self::StateChanges => "state_changes",
            Self::Reviews => "reviews",
            Self::Resolutions => "resolutions",
            Self::Redirects => "redirects",
            Self::Erasures => "erasures",
        }
    }

    /// The table with this wire name.
    #[must_use]
    pub fn parse(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|t| t.name() == name)
    }
}

/// A reference to an item: batch-local `{ref}` or existing `{id}`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ItemRef {
    /// `{"ref": "v1"}`.
    Ref {
        /// The batch-local ref.
        #[serde(rename = "ref")]
        reference: String,
    },
    /// `{"id": 220145}`.
    Id {
        /// The permanent ID.
        id: u64,
    },
}

impl ItemRef {
    /// A batch-local reference.
    pub fn local(r: impl Into<String>) -> Self {
        Self::Ref {
            reference: r.into(),
        }
    }

    /// A reference to an existing item.
    #[must_use]
    pub fn id(id: u64) -> Self {
        Self::Id { id }
    }

    /// The batch-local ref, if any.
    #[must_use]
    pub fn as_ref_str(&self) -> Option<&str> {
        match self {
            Self::Ref { reference } => Some(reference),
            Self::Id { .. } => None,
        }
    }
}

/// A version, edge or mention by ID.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TargetId {
    /// The item type.
    #[serde(rename = "type")]
    pub target_type: TargetType,
    /// Its ID.
    pub id: u64,
}

impl TargetId {
    /// A version target.
    #[must_use]
    pub fn version(id: VersionId) -> Self {
        Self {
            target_type: TargetType::Version,
            id,
        }
    }
    /// An edge target.
    #[must_use]
    pub fn edge(id: EdgeId) -> Self {
        Self {
            target_type: TargetType::Edge,
            id,
        }
    }
    /// A mention target.
    #[must_use]
    pub fn mention(id: MentionId) -> Self {
        Self {
            target_type: TargetType::Mention,
            id,
        }
    }
    /// A node erasure target.
    #[must_use]
    pub fn node(id: NodeId) -> Self {
        Self {
            target_type: TargetType::Node,
            id: u64::from(id),
        }
    }
    /// An erasure target for the attributes of a node.
    #[must_use]
    pub fn node_attrs(id: NodeId) -> Self {
        Self {
            target_type: TargetType::NodeAttrs,
            id: u64::from(id),
        }
    }
}

/// A version, edge or mention by ID or batch-local ref (reviews).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TargetRef {
    /// The item type.
    #[serde(rename = "type")]
    pub target_type: TargetType,
    /// Its ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<u64>,
    /// Its batch-local ref.
    #[serde(rename = "ref", default, skip_serializing_if = "Option::is_none")]
    pub reference: Option<String>,
}

impl From<TargetId> for TargetRef {
    fn from(t: TargetId) -> Self {
        Self {
            target_type: t.target_type,
            id: Some(t.id),
            reference: None,
        }
    }
}

/// A span naming its version by reference.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct InputSpan {
    /// The version.
    pub version: ItemRef,
    /// Start, in UTF-8 bytes.
    pub byte_start: u32,
    /// Length, in UTF-8 bytes.
    pub byte_len: u32,
}

impl InputSpan {
    /// A span.
    #[must_use]
    pub fn new(version: ItemRef, byte_start: u32, byte_len: u32) -> Self {
        Self {
            version,
            byte_start,
            byte_len,
        }
    }
}

/// An ACL on a new item.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct InputAcl {
    /// Labels any of which grants access.
    pub allow: Vec<String>,
    /// Labels any of which denies access.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub deny: Vec<String>,
}

/// `state` of a new version or edge.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct InputState {
    /// Start of validity; `None`: `DAY_MIN`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub valid_from: Option<Day>,
    /// End of validity; `None`: `DAY_MAX` (open).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub valid_to: Option<Day>,
    /// When the outside authority published the item; `None`: unknown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub asserted_at: Option<Day>,
    /// Edges only: the day the edge's end became known (K14).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_asserted_at: Option<Day>,
    /// Default `proposed`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lifecycle: Option<Lifecycle>,
    /// The tier (required).
    pub tier: String,
    /// Flags.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub flags: Vec<String>,
    /// ACL.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acl: Option<InputAcl>,
}

impl InputState {
    /// A state with this tier.
    pub fn tier(tier: impl Into<String>) -> Self {
        Self {
            tier: tier.into(),
            ..Default::default()
        }
    }
    /// Sets `valid_from`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn valid_from(mut self, d: impl Into<String>) -> Self {
        self.valid_from = Some(d.into());
        self
    }
    /// Sets `valid_to`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn valid_to(mut self, d: impl Into<String>) -> Self {
        self.valid_to = Some(d.into());
        self
    }
    /// Sets `asserted_at`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn asserted_at(mut self, d: impl Into<String>) -> Self {
        self.asserted_at = Some(d.into());
        self
    }
    /// Sets `end_asserted_at` (edges only).
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn end_asserted_at(mut self, d: impl Into<String>) -> Self {
        self.end_asserted_at = Some(d.into());
        self
    }
    /// Sets `lifecycle`.
    #[must_use]
    pub fn lifecycle(mut self, l: Lifecycle) -> Self {
        self.lifecycle = Some(l);
        self
    }
}

/// `set` of a state change. `Unset` fields keep their value; `Null` is
/// sent as `null`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct StatePatchSet {
    /// Start of validity.
    #[serde(default, skip_serializing_if = "PatchField::is_unset")]
    pub valid_from: PatchField<Day>,
    /// End of validity (`Null`: open).
    #[serde(default, skip_serializing_if = "PatchField::is_unset")]
    pub valid_to: PatchField<Day>,
    /// The assertion day (`Null`: unknown). Needs `correction` on a dated
    /// item (K13).
    #[serde(default, skip_serializing_if = "PatchField::is_unset")]
    pub asserted_at: PatchField<Day>,
    /// Edges only: the day the edge's end became known (K13, K14).
    #[serde(default, skip_serializing_if = "PatchField::is_unset")]
    pub end_asserted_at: PatchField<Day>,
    /// Lifecycle.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lifecycle: Option<Lifecycle>,
    /// Tier.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tier: Option<String>,
    /// ACL.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acl: Option<InputAcl>,
    /// Flags to set.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub flags_set: Vec<String>,
    /// Flags to clear.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub flags_clear: Vec<String>,
}

impl StatePatchSet {
    /// Whether it changes a time coordinate.
    #[must_use]
    pub fn changes_time(&self) -> bool {
        !(self.valid_from.is_unset()
            && self.valid_to.is_unset()
            && self.asserted_at.is_unset()
            && self.end_asserted_at.is_unset())
    }
}

/// A row of the `nodes` table.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct InputNode {
    /// URI.
    pub uri: String,
    /// Kind.
    pub kind: String,
    /// Scope.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
    /// Attributes.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub attrs: BTreeMap<String, String>,
    /// Aliases.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub aliases: Vec<String>,
}

impl InputNode {
    /// A node.
    pub fn new(uri: impl Into<String>, kind: impl Into<String>, scope: impl Into<String>) -> Self {
        Self {
            uri: uri.into(),
            kind: kind.into(),
            scope: Some(scope.into()),
            ..Default::default()
        }
    }

    /// Adds an attribute.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn attr(mut self, k: impl Into<String>, v: impl Into<String>) -> Self {
        self.attrs.insert(k.into(), v.into());
        self
    }
}

/// A row of the `versions` table.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct InputVersion {
    /// Batch-local ref (assigned by `add_version` when `None`).
    #[serde(rename = "ref", default, skip_serializing_if = "Option::is_none")]
    pub reference: Option<String>,
    /// The node's URI.
    pub node: String,
    /// Variant.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub variant: Option<String>,
    /// Title.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// Text (empty for a void version).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    /// Attributes.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub attrs: BTreeMap<String, String>,
    /// Evidence spans.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub evidence: Vec<InputSpan>,
    /// Provenance.
    pub source: Source,
    /// `true` for a void version (K15). Immutable.
    #[serde(default, skip_serializing_if = "is_false")]
    pub void: bool,
    /// State.
    pub state: InputState,
}

impl InputVersion {
    /// A version of `node` with `text`.
    pub fn new(
        node: impl Into<String>,
        text: impl Into<String>,
        source: Source,
        state: InputState,
    ) -> Self {
        Self {
            node: node.into(),
            text: Some(text.into()),
            source,
            state,
            ..Default::default()
        }
    }

    /// A void version of `node` (no text).
    pub fn void(node: impl Into<String>, source: Source, state: InputState) -> Self {
        Self {
            node: node.into(),
            source,
            state,
            void: true,
            ..Default::default()
        }
    }

    /// Sets the ref.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn with_ref(mut self, r: impl Into<String>) -> Self {
        self.reference = Some(r.into());
        self
    }

    /// Sets the variant.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn variant(mut self, v: impl Into<String>) -> Self {
        self.variant = Some(v.into());
        self
    }

    /// Sets the title.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn title(mut self, t: impl Into<String>) -> Self {
        self.title = Some(t.into());
        self
    }

    /// Adds an evidence span.
    #[must_use]
    pub fn evidence(mut self, span: InputSpan) -> Self {
        self.evidence.push(span);
        self
    }
}

/// A row of the `vectors` table: a vector for a passage of an existing
/// version, in a space where the passage has none yet. An existing vector
/// is never replaced.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct InputVector {
    /// The existing version's ID.
    pub version: u64,
    /// The passage's sequence number.
    pub seq: u32,
    /// The vector space.
    pub space: String,
    /// The vector, sent as base64 ([`encode_vector_base64`](crate::encode_vector_base64)).
    #[serde(
        serialize_with = "crate::vector::serialize_vector",
        deserialize_with = "crate::vector::deserialize_vector"
    )]
    pub vector: Vec<f32>,
}

impl InputVector {
    /// A vector for passage `seq` of version `version` in `space`.
    #[must_use]
    pub fn new(version: u64, seq: u32, space: impl Into<String>, vector: Vec<f32>) -> Self {
        Self {
            version,
            seq,
            space: space.into(),
            vector,
        }
    }
}

/// A row of the `passages` table.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct InputPassage {
    /// The version.
    pub version: ItemRef,
    /// Sequence number.
    pub seq: u32,
    /// Start, in UTF-8 bytes.
    pub byte_start: u32,
    /// Length, in UTF-8 bytes.
    pub byte_len: u32,
    /// One vector per space, sent as base64 ([`encode_vector_base64`](crate::encode_vector_base64)).
    #[serde(
        default,
        skip_serializing_if = "BTreeMap::is_empty",
        serialize_with = "crate::vector::serialize_vectors",
        deserialize_with = "crate::vector::deserialize_vectors"
    )]
    pub vectors: BTreeMap<String, Vec<f32>>,
}

impl InputPassage {
    /// A passage.
    #[must_use]
    pub fn new(version: ItemRef, seq: u32, byte_start: u32, byte_len: u32) -> Self {
        Self {
            version,
            seq,
            byte_start,
            byte_len,
            vectors: BTreeMap::new(),
        }
    }

    /// Adds a vector.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn vector(mut self, space: impl Into<String>, v: Vec<f32>) -> Self {
        self.vectors.insert(space.into(), v);
        self
    }
}

/// A row of the `edges` table.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct InputEdge {
    /// Batch-local ref (assigned by `add_edge` when `None`).
    #[serde(rename = "ref", default, skip_serializing_if = "Option::is_none")]
    pub reference: Option<String>,
    /// Kind.
    pub kind: String,
    /// Source node URI.
    pub src: String,
    /// Destination node URI (or use `dst_mention`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dst: Option<String>,
    /// Destination mention.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dst_mention: Option<ItemRef>,
    /// Severity.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub severity: Option<u8>,
    /// Evidence span.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub evidence: Option<InputSpan>,
    /// Target span.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_span: Option<InputSpan>,
    /// Attributes.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub attrs: BTreeMap<String, String>,
    /// Provenance.
    pub source: Source,
    /// State (may carry `end_asserted_at`).
    pub state: InputState,
}

impl InputEdge {
    /// An edge `src -[kind]-> dst`.
    pub fn new(
        kind: impl Into<String>,
        src: impl Into<String>,
        dst: impl Into<String>,
        source: Source,
        state: InputState,
    ) -> Self {
        Self {
            kind: kind.into(),
            src: src.into(),
            dst: Some(dst.into()),
            source,
            state,
            ..Default::default()
        }
    }

    /// Sets the ref.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn with_ref(mut self, r: impl Into<String>) -> Self {
        self.reference = Some(r.into());
        self
    }

    /// Sets the severity.
    #[must_use]
    pub fn severity(mut self, s: u8) -> Self {
        self.severity = Some(s);
        self
    }

    /// Sets the evidence span.
    #[must_use]
    pub fn evidence(mut self, span: InputSpan) -> Self {
        self.evidence = Some(span);
        self
    }

    /// Sets the target span.
    #[must_use]
    pub fn target_span(mut self, span: InputSpan) -> Self {
        self.target_span = Some(span);
        self
    }
}

/// `resolution` of a new mention.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct InputMentionResolution {
    /// The node URI.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node: Option<String>,
    /// Confidence.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub confidence: Option<u32>,
    /// Lifecycle.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lifecycle: Option<Lifecycle>,
}

/// A row of the `mentions` table.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct InputMention {
    /// Batch-local ref (assigned by `add_mention` when `None`).
    #[serde(rename = "ref", default, skip_serializing_if = "Option::is_none")]
    pub reference: Option<String>,
    /// The version.
    pub version: ItemRef,
    /// Start, in UTF-8 bytes.
    pub byte_start: u32,
    /// Length, in UTF-8 bytes.
    pub byte_len: u32,
    /// The surface text.
    pub surface: String,
    /// Expected node kind.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_kind: Option<String>,
    /// Provenance.
    pub source: Source,
    /// Resolution.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolution: Option<InputMentionResolution>,
}

impl InputMention {
    /// A mention of `surface` at a span of `version`.
    pub fn new(
        version: ItemRef,
        byte_start: u32,
        byte_len: u32,
        surface: impl Into<String>,
        source: Source,
    ) -> Self {
        Self {
            reference: None,
            version,
            byte_start,
            byte_len,
            surface: surface.into(),
            expected_kind: None,
            source,
            resolution: None,
        }
    }
}

/// A row of the `state_changes` table.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct InputStateChange {
    /// The item.
    pub target: TargetId,
    /// What to change.
    pub set: StatePatchSet,
    /// The `tx` of the state row the client last saw.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect_tx: Option<Tx>,
    /// A non-empty note explaining a change to a time coordinate (K13).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correction: Option<String>,
}

impl InputStateChange {
    /// A state change.
    #[must_use]
    pub fn new(target: TargetId, set: StatePatchSet) -> Self {
        Self {
            target,
            set,
            expect_tx: None,
            correction: None,
        }
    }
}

/// A row of the `reviews` table (and of `POST /reviews`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct InputReview {
    /// The item.
    pub target: TargetRef,
    /// The verdict.
    pub verdict: Verdict,
    /// The tier reviewed at.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tier: Option<String>,
    /// A note.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

impl InputReview {
    /// An approval of `target`.
    #[must_use]
    pub fn approve(target: TargetId) -> Self {
        Self {
            target: target.into(),
            verdict: Verdict::Approve,
            tier: None,
            note: None,
        }
    }

    /// A rejection of `target`.
    #[must_use]
    pub fn reject(target: TargetId) -> Self {
        Self {
            verdict: Verdict::Reject,
            ..Self::approve(target)
        }
    }
}

/// A row of the `resolutions` table.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct InputResolution {
    /// Mention ID.
    pub mention: MentionId,
    /// Node URI, or `Null` to unresolve.
    #[serde(default, skip_serializing_if = "PatchField::is_unset")]
    pub node: PatchField<String>,
    /// Confidence.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub confidence: Option<u32>,
    /// Lifecycle.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lifecycle: Option<Lifecycle>,
}

/// A row of the `redirects` table.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct InputRedirect {
    /// The node URI.
    pub node: String,
    /// The survivor URI, or `None` to undo.
    #[serde(default)]
    pub to: Option<String>,
}

/// A row of the `erasures` table.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct InputErasure {
    /// The item.
    pub target: TargetId,
    /// Why.
    pub reason: String,
    /// Run the erasure pipeline now.
    #[serde(default, skip_serializing_if = "is_false")]
    pub immediate: bool,
}

/// `POST /batches`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct OpenBatchRequest {
    /// The producer.
    pub producer: String,
    /// The producer's version.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub producer_version: Option<String>,
    /// A note.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

impl OpenBatchRequest {
    /// A request for `producer`.
    pub fn new(producer: impl Into<String>) -> Self {
        Self {
            producer: producer.into(),
            ..Default::default()
        }
    }

    /// Sets the producer version.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn producer_version(mut self, v: impl Into<String>) -> Self {
        self.producer_version = Some(v.into());
        self
    }

    /// Sets the note.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn note(mut self, n: impl Into<String>) -> Self {
        self.note = Some(n.into());
        self
    }
}

/// IDs assigned to batch-local names.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct AssignedIds {
    /// New node URI → node ID.
    #[serde(default)]
    pub nodes: BTreeMap<String, NodeId>,
    /// Version ref → version ID.
    #[serde(default)]
    pub versions: BTreeMap<String, VersionId>,
    /// Edge ref → edge ID.
    #[serde(default)]
    pub edges: BTreeMap<String, EdgeId>,
    /// Mention ref → mention ID.
    #[serde(default)]
    pub mentions: BTreeMap<String, MentionId>,
}

/// `GET /batches/{id}`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BatchStatus {
    /// The batch.
    pub batch_id: String,
    /// Its state.
    pub state: BatchState,
    /// The commit that made it visible.
    #[serde(default)]
    pub tx: Option<Tx>,
    /// That manifest's hash.
    #[serde(default)]
    pub manifest_sha256: Option<String>,
    /// IDs assigned to batch-local names.
    #[serde(default, deserialize_with = "null_default")]
    pub assigned: AssignedIds,
    /// State rows produced by triggers.
    #[serde(default, deserialize_with = "null_default")]
    pub triggered: u64,
    /// Every violation, when rejected.
    #[serde(default)]
    pub error: Option<ErrorBody>,
    /// Whether a build is staged for overlay queries.
    #[serde(default)]
    pub overlay_ready: bool,
    /// The commit the staged build is based on.
    #[serde(default)]
    pub base_tx: Option<Tx>,
}

fn null_default<'de, D: Deserializer<'de>, T: Deserialize<'de> + Default>(
    d: D,
) -> Result<T, D::Error> {
    Ok(Option::<T>::deserialize(d)?.unwrap_or_default())
}

/// The result of a committed batch.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CommitOutcome {
    /// The batch.
    pub batch_id: String,
    /// The commit.
    pub tx: Tx,
    /// Its manifest hash.
    #[serde(default)]
    pub manifest_sha256: Option<String>,
    /// IDs assigned to batch-local names.
    pub assigned: AssignedIds,
    /// State rows produced by triggers.
    pub triggered: u64,
}

impl CommitOutcome {
    /// The ID assigned to version ref `r`.
    #[must_use]
    pub fn version(&self, r: &str) -> Option<VersionId> {
        self.assigned.versions.get(r).copied()
    }
    /// The ID assigned to edge ref `r`.
    #[must_use]
    pub fn edge(&self, r: &str) -> Option<EdgeId> {
        self.assigned.edges.get(r).copied()
    }
    /// The ID assigned to mention ref `r`.
    #[must_use]
    pub fn mention(&self, r: &str) -> Option<MentionId> {
        self.assigned.mentions.get(r).copied()
    }
}

/// `POST /reviews` (spec 08 §6.3).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ReviewsRequest {
    /// The reviews.
    pub reviews: Vec<InputReview>,
    /// Move targets to `verified` when the review rules are satisfied.
    #[serde(default, skip_serializing_if = "is_false")]
    pub apply: bool,
}

/// What happened to one reviewed target.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ReviewTargetOutcome {
    /// The type.
    pub target_type: TargetType,
    /// The ID.
    pub target_id: u64,
    /// Whether verified after the commit.
    pub verified: bool,
    /// Approvals still required.
    pub remaining_approvals: u32,
    /// Whether a reject blocks verification.
    pub blocked_by_reject: bool,
}

/// The result of `POST /reviews`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ReviewsOutcome {
    /// The commit.
    pub tx: Tx,
    /// Its manifest hash.
    pub manifest_sha256: String,
    /// The batch recorded.
    pub batch_id: String,
    /// IDs of the recorded reviews.
    #[serde(default)]
    pub review_ids: Vec<u64>,
    /// One per distinct target.
    pub targets: Vec<ReviewTargetOutcome>,
    /// Trigger rows.
    #[serde(default)]
    pub triggered: u64,
    /// The commit kind (requests with a key or a precondition).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    /// Whether the idempotency key was already committed.
    #[serde(default)]
    pub idempotent_replay: bool,
    /// New state hashes (requests with a key or a precondition).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_hashes: Option<StateHashes>,
    /// The targets now `rejected` (requests with a key or a precondition).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rejected: Vec<TargetId>,
}

/// `POST /rollback`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct RollbackRequest {
    /// Batches to withdraw.
    pub batch_ids: Vec<String>,
    /// Purge their files.
    #[serde(default, skip_serializing_if = "is_false")]
    pub purge: bool,
    /// Why.
    pub reason: String,
}

/// `POST /erase`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct EraseRequest {
    /// Items to erase.
    pub targets: Vec<TargetId>,
    /// Why.
    pub reason: String,
    /// Run the erasure pipeline now.
    #[serde(default, skip_serializing_if = "is_false")]
    pub immediate: bool,
}

/// The result of a commit made by an admin endpoint (rollback, erase).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CommitResult {
    /// The commit.
    pub tx: Tx,
    /// Its manifest hash.
    #[serde(default)]
    pub manifest_sha256: Option<String>,
    /// The batch recorded.
    #[serde(default)]
    pub batch_id: Option<String>,
    /// Other members.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

/// `POST /pins`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CreatePinRequest {
    /// The pin ID.
    pub pin_id: String,
    /// The commit to pin.
    pub tx: Tx,
    /// Why.
    pub reason: String,
    /// Expiry (µs), or `None`.
    #[serde(default)]
    pub expires_at: Option<TimestampUs>,
}

/// A pin.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Pin {
    /// The pin ID.
    pub pin_id: String,
    /// The pinned commit.
    pub tx: Tx,
    /// Who created it.
    #[serde(default)]
    pub created_by: Option<String>,
    /// Why.
    pub reason: String,
    /// When (µs).
    #[serde(default)]
    pub created_at: Option<TimestampUs>,
    /// Expiry (µs).
    #[serde(default)]
    pub expires_at: Option<TimestampUs>,
}

/// The result of `PUT /pack`, and the database's pack.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PackInfo {
    /// The commit (absent when read from `head`).
    #[serde(default)]
    pub tx: Option<Tx>,
    /// Its manifest hash.
    #[serde(default)]
    pub manifest_sha256: Option<String>,
    /// The layout epoch.
    #[serde(default)]
    pub layout_epoch: Option<u64>,
    /// The pack in force.
    pub pack: PackEcho,
}

/// The result of `PATCH /settings`, and the database's settings.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SettingsInfo {
    /// The commit (absent when read from `head`).
    #[serde(default)]
    pub tx: Option<Tx>,
    /// Its manifest hash.
    #[serde(default)]
    pub manifest_sha256: Option<String>,
    /// The settings in force.
    pub settings: Value,
}

/// `POST /compact`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct CompactRequest {
    /// Compact every live segment into one.
    #[serde(default, skip_serializing_if = "is_false")]
    pub all: bool,
    /// Compact these segments (16 hex digits each).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub segment_ids: Vec<String>,
}

impl CompactRequest {
    /// Compact everything.
    #[must_use]
    pub fn all() -> Self {
        Self {
            all: true,
            segment_ids: Vec::new(),
        }
    }
}

/// The result of `POST /compact`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CompactReport {
    /// Whether anything was compacted.
    pub compacted: bool,
    /// The commit (the head when nothing was compacted).
    pub tx: Tx,
    /// Its manifest hash.
    #[serde(default)]
    pub manifest_sha256: Option<String>,
    /// The commit compacted.
    #[serde(default)]
    pub base_tx: Option<Tx>,
    /// Why.
    #[serde(default)]
    pub reason: Option<Value>,
    /// Segments removed.
    #[serde(default)]
    pub removed_segments: Vec<Value>,
    /// Segments added.
    #[serde(default)]
    pub added_segments: Vec<Value>,
    /// Rows written.
    #[serde(default)]
    pub rows: Option<Value>,
}

/// One issue found by a check.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct VerifyIssue {
    /// The rule.
    pub rule: String,
    /// What it is about.
    #[serde(default)]
    pub target: Option<String>,
    /// What is wrong.
    pub message: String,
}

/// The result of one check.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CheckResult {
    /// The check.
    pub check: VerifyCheck,
    /// Whether it passed.
    pub passed: bool,
    /// Objects examined.
    pub checked: u64,
    /// Issues.
    #[serde(default)]
    pub issues: Vec<VerifyIssue>,
}

/// The result of `POST /verify`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct VerifyReport {
    /// Whether every check passed.
    pub passed: bool,
    /// The head verified.
    pub tx: Tx,
    /// One result per check.
    pub checks: Vec<CheckResult>,
}

/// The result of `POST /v1/databases`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DatabaseCreated {
    /// The name.
    pub name: String,
    /// The database ID.
    pub db_id: String,
    /// The first commit.
    pub tx: Tx,
    /// Its manifest hash.
    #[serde(default)]
    pub manifest_sha256: Option<String>,
    /// The pack.
    pub pack: PackEcho,
    /// Whether it is configured (not discovered under `db_root`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub configured: Option<bool>,
    /// Whether its committer runs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub committer_active: Option<bool>,
}

/// Liveness / readiness result.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct HealthStatus {
    /// Whether the probe returned 2xx.
    pub ok: bool,
    /// HTTP status.
    pub status: u16,
    /// The body (parsed JSON, or the raw text as a string).
    pub body: Value,
}
