//! Request and response types of the read API (spec 06 §2, §8, §10;
//! spec 08 §5, §7).
//!
//! Request structs reject unknown fields (`invalid_request`). Response
//! structs serialize to the exact member names of the specification; the
//! `EvidencePack` is hashed as RFC 8785 canonical JSON. Segment ordinals
//! never appear in any type of this module.

use std::collections::BTreeMap;

use normadb_pack::model::Direction;
use normadb_types::{
    Assertion, BatchId, Day, DbId, EdgeId, Lifecycle, LocalSpan, MentionId, NodeId, Sha256, Source,
    Span, TimestampUs, Tx, VersionId,
};
use serde::{Deserialize, Deserializer, Serialize};

/// The read-context fields shared by every read request (spec 06 §1).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReadParams {
    /// The commit to read; default the head when the request arrives.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tx: Option<Tx>,
    /// The valid-time day, `YYYY-MM-DD`; default the server's UTC date.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub as_of: Option<String>,
    /// The assertion cutoff, `YYYY-MM-DD`; absent or `null` is unbounded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assertion_cutoff: Option<Day>,
    /// A transaction-time timestamp to resolve to a commit instead of `tx`
    /// (spec 01 §5.3): the last commit with `committed_at` at or before it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub as_of_tx_time: Option<TimestampUs>,
    /// The lifecycle filter; default `[verified]`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lifecycle: Option<Vec<Lifecycle>>,
    /// The minimum tier; default none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_tier: Option<String>,
    /// A subset of the caller's labels, to narrow what the request may see.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub labels: Option<Vec<String>>,
    /// A built, uncommitted batch to evaluate on top of `tx`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub overlay: Option<BatchId>,
}

/// `query` of a query request.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueryInput {
    /// Enables the lexical channel.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    /// Selects per-language analyzers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lang: Option<String>,
    /// One query vector per vector space; each enables a vector channel.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub vectors: BTreeMap<String, Vec<f32>>,
}

/// `filter` of a query request. Each list is a union; different filters
/// intersect; empty means no restriction.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueryFilter {
    /// Scope paths; a scope matches itself and every scope under it.
    #[serde(default)]
    pub scope: Vec<String>,
    /// Node kinds.
    #[serde(default)]
    pub kinds: Vec<String>,
    /// Version variants.
    #[serde(default)]
    pub variants: Vec<String>,
    /// Facet values per facet.
    #[serde(default)]
    pub facets: BTreeMap<String, Vec<String>>,
    /// Node URIs.
    #[serde(default)]
    pub nodes: Vec<String>,
    /// Flags whose versions are excluded.
    #[serde(default)]
    pub exclude_flags: Vec<String>,
}

/// `retrieval.vector_mode`.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VectorMode {
    /// IVF where available.
    #[default]
    Auto,
    /// Score every eligible passage.
    Exact,
}

/// `retrieval` of a query request.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct RetrievalConfig {
    /// Seeds returned, 1 to 100.
    pub top_k: u32,
    /// Per-channel candidates, `top_k` to 2,000.
    pub candidates: u32,
    /// `auto` or `exact`.
    pub vector_mode: VectorMode,
    /// IVF lists probed; default `clamp(k div 16, 8, 256)`.
    pub nprobe: Option<u32>,
    /// Passages kept per version.
    pub passages_per_version: u32,
    /// Keep only the best version of each node.
    pub collapse_variants: bool,
}

impl Default for RetrievalConfig {
    fn default() -> Self {
        Self {
            top_k: 10,
            candidates: 200,
            vector_mode: VectorMode::Auto,
            nprobe: None,
            passages_per_version: 3,
            collapse_variants: true,
        }
    }
}

/// `closure`: a profile name.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ClosureRef {
    /// The closure profile.
    pub profile: String,
}

impl<'de> Deserialize<'de> for ClosureRef {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Obj {
            profile: String,
        }
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Raw {
            Name(String),
            Obj(Obj),
        }
        Ok(match Raw::deserialize(d)? {
            Raw::Name(profile) => Self { profile },
            Raw::Obj(o) => Self { profile: o.profile },
        })
    }
}

/// Distinguishes an absent field (`None`) from an explicit `null`
/// (`Some(None)`).
fn double_option<'de, D, T>(d: D) -> std::result::Result<Option<Option<T>>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::<T>::deserialize(d).map(Some)
}

/// `budget` of a query request.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BudgetConfig {
    /// Limit on the UTF-8 bytes of returned text.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bytes: Option<u32>,
    /// Limit in tokens, converted with `bytes_per_token_milli`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_tokens: Option<u32>,
    /// Bytes per token × 1000; default 4000.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bytes_per_token_milli: Option<u32>,
}

/// The default text budget when the request sets none, in bytes.
pub const DEFAULT_MAX_BYTES: u32 = 24_000;
/// The default `bytes_per_token_milli`.
pub const DEFAULT_BYTES_PER_TOKEN_MILLI: u32 = 4_000;

impl BudgetConfig {
    /// The effective byte limit: `max_bytes`, else
    /// `max_tokens × bytes_per_token_milli div 1000`, else
    /// [`DEFAULT_MAX_BYTES`].
    #[must_use]
    pub fn resolved_max_bytes(&self) -> u32 {
        if let Some(b) = self.max_bytes {
            return b;
        }
        match self.max_tokens {
            Some(t) => {
                let bpt = self
                    .bytes_per_token_milli
                    .unwrap_or(DEFAULT_BYTES_PER_TOKEN_MILLI);
                let v = u64::from(t) * u64::from(bpt) / 1000;
                u32::try_from(v).unwrap_or(u32::MAX)
            }
            None => DEFAULT_MAX_BYTES,
        }
    }
}

/// A query request (spec 06 §2).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueryRequest {
    /// The commit to read.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tx: Option<Tx>,
    /// The valid-time day.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub as_of: Option<String>,
    /// The assertion cutoff; absent and `null` both mean unbounded and hash
    /// identically in `request_sha256`.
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
    /// The query text and vectors.
    #[serde(default)]
    pub query: QueryInput,
    /// Filters.
    #[serde(default)]
    pub filter: QueryFilter,
    /// Retrieval parameters.
    #[serde(default)]
    pub retrieval: RetrievalConfig,
    /// The closure profile: absent means the pack's `default` profile if it
    /// has one; `null` means no closure.
    #[serde(
        default,
        deserialize_with = "double_option",
        skip_serializing_if = "Option::is_none"
    )]
    pub closure: Option<Option<ClosureRef>>,
    /// The text budget.
    #[serde(default)]
    pub budget: BudgetConfig,
    /// Return per-stage counts (outside `result_sha256`).
    #[serde(default)]
    pub explain: bool,
}

impl QueryRequest {
    /// The read-context fields of the request.
    #[must_use]
    pub fn read_params(&self) -> ReadParams {
        ReadParams {
            tx: self.tx,
            as_of: self.as_of.clone(),
            assertion_cutoff: self.assertion_cutoff,
            as_of_tx_time: self.as_of_tx_time,
            lifecycle: self.lifecycle.clone(),
            min_tier: self.min_tier.clone(),
            labels: self.labels.clone(),
            overlay: self.overlay.clone(),
        }
    }
}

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
}

/// The largest scan page.
pub const MAX_SCAN_PAGE: u32 = 1_000;
/// The default scan page.
pub const DEFAULT_SCAN_PAGE: u32 = 100;
/// The default byte budget of a scan page.
pub const DEFAULT_SCAN_MAX_BYTES: u32 = 4_194_304;
/// The default `text.max_bytes_per_row` of a scan.
pub const DEFAULT_SCAN_TEXT_BYTES: u32 = 4_096;
/// The largest `text.max_bytes_per_row` of a scan.
pub const MAX_SCAN_TEXT_BYTES: u32 = 65_536;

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
    /// The most UTF-8 bytes per row, 1 to 65,536; default 4,096.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bytes_per_row: Option<u32>,
}

/// `budget` of a scan request.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScanBudget {
    /// The most bytes of canonical row JSON per page; default 4 MiB.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bytes: Option<u32>,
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

macro_rules! impl_read_params {
    ($t:ty) => {
        impl $t {
            /// The read-context fields of the request.
            pub fn read_params(&self) -> ReadParams {
                ReadParams {
                    tx: self.tx,
                    as_of: self.as_of.clone(),
                    assertion_cutoff: self.assertion_cutoff,
                    as_of_tx_time: self.as_of_tx_time,
                    lifecycle: self.lifecycle.clone(),
                    min_tier: self.min_tier.clone(),
                    labels: self.labels.clone(),
                    overlay: self.overlay.clone(),
                }
            }
        }
    };
}

impl_read_params!(LookupRequest);
impl_read_params!(TextRequest);
impl_read_params!(TraverseRequest);
impl_read_params!(ScanRequest);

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
    /// UTF-8 bytes of returned text.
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
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExplainReport {
    /// Live segments.
    pub segments_total: u64,
    /// Segments skipped by zone map or scope.
    pub segments_pruned: u64,
    /// Versions in `G`, summed over segments.
    pub eligible_versions: u64,
    /// Eligible passages.
    pub eligible_passages: u64,
    /// Candidates per channel.
    pub candidates_per_channel: BTreeMap<String, u64>,
    /// IVF lists probed.
    pub lists_probed: u64,
    /// Graph entries read in stages 3 and 4.
    pub graph_entries_read: u64,
    /// Nodes whose negative treatment was ruled out by hints.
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
}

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
    /// Attributes.
    pub attrs: BTreeMap<String, String>,
    /// Provenance.
    pub source: Source,
    /// The commit that created the edge.
    pub created_tx: Tx,
    /// The edge's state at the commit.
    pub state: EdgeStateOut,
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

/// A replay response (spec 08 §5.4).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplayResponse {
    /// The re-run pack.
    pub pack: EvidencePack,
    /// Whether `result_sha256` equals `expect_result_sha256`, when given.
    #[serde(rename = "match")]
    pub matches: Option<bool>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn query_request_defaults_and_unknown_fields() {
        let r: QueryRequest = serde_json::from_str(r#"{"query": {"text": "x"}}"#).unwrap();
        assert_eq!(r.retrieval, RetrievalConfig::default());
        assert!(r.closure.is_none());
        assert_eq!(r.budget.resolved_max_bytes(), DEFAULT_MAX_BYTES);
        let r: QueryRequest =
            serde_json::from_str(r#"{"query": {"text": "x"}, "closure": null}"#).unwrap();
        assert_eq!(r.closure, Some(None));
        let r: QueryRequest =
            serde_json::from_str(r#"{"query": {"text": "x"}, "closure": {"profile": "p"}}"#)
                .unwrap();
        assert_eq!(
            r.closure,
            Some(Some(ClosureRef {
                profile: "p".into()
            }))
        );
        assert!(serde_json::from_str::<QueryRequest>(r#"{"query": {}, "bogus": 1}"#).is_err());
        assert!(
            serde_json::from_str::<QueryRequest>(r#"{"query": {}, "retrieval": {"x": 1}}"#)
                .is_err()
        );
        let b = BudgetConfig {
            max_bytes: None,
            max_tokens: Some(6000),
            bytes_per_token_milli: None,
        };
        assert_eq!(b.resolved_max_bytes(), 24_000);
    }
}
