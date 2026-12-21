use std::collections::BTreeMap;

use normadb_types::{BatchId, Day, Lifecycle, TimestampUs, Tx};
use serde::{Deserialize, Deserializer, Serialize};

use super::projection::VersionProjection;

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
    /// Enables the lexical channel in phrase mode, over the lexical fields
    /// with `positions = true`; not with `text`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phrase: Option<String>,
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
    /// Edge scans only: exact source node URI.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub src_uri: Option<String>,
    /// Edge scans only: source node URIs, any of which matches.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub src_uris: Vec<String>,
    /// Edge scans only: a prefix of the source node's URI or of one of its
    /// aliases.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub src_uri_prefix: Option<String>,
    /// Edge scans only: exact destination node URI.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dst_uri: Option<String>,
    /// Edge scans only: destination node URIs, any of which matches.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub dst_uris: Vec<String>,
    /// Edge scans only: a prefix of the destination node's URI or of one
    /// of its aliases.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dst_uri_prefix: Option<String>,
    /// Flags whose versions are excluded.
    #[serde(default)]
    pub exclude_flags: Vec<String>,
}

impl QueryFilter {
    /// The name of the first edge endpoint filter set, in declaration
    /// order.
    #[must_use]
    pub fn first_endpoint(&self) -> Option<&'static str> {
        [
            (self.src_uri.is_some(), "filter.src_uri"),
            (!self.src_uris.is_empty(), "filter.src_uris"),
            (self.src_uri_prefix.is_some(), "filter.src_uri_prefix"),
            (self.dst_uri.is_some(), "filter.dst_uri"),
            (!self.dst_uris.is_empty(), "filter.dst_uris"),
            (self.dst_uri_prefix.is_some(), "filter.dst_uri_prefix"),
        ]
        .into_iter()
        .find_map(|(set, name)| set.then_some(name))
    }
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
    /// Limit on the UTF-8 bytes of returned text, plus the JCS bytes of
    /// returned `attrs` with `include_attrs`.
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
    /// Opt-in version metadata projection.
    #[serde(flatten)]
    pub projection: VersionProjection,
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

macro_rules! impl_read_params {
    ($t:ty) => {
        impl $t {
            /// The read-context fields of the request.
            pub fn read_params(&self) -> $crate::types::ReadParams {
                $crate::types::ReadParams {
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

pub(super) use impl_read_params;
