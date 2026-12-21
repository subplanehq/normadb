//! Query, audit and replay request and response types.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::common::{Lifecycle, PatchField, ReadParams, Tx};
use crate::pack::{EvidencePack, ExplainReport};
use crate::projection::VersionProjection;

/// `query` of a query request. At least one of `text`, `phrase` and
/// `vectors`; `text` and `phrase` are exclusive.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct QueryInput {
    /// Enables the lexical channel.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    /// Enables the lexical channel in phrase mode: a passage matches when
    /// the analyzed phrase occurs as consecutive tokens of one lexical field
    /// with `positions = true`, and scores by BM25 over the phrase terms in
    /// that field. Not with `text`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phrase: Option<String>,
    /// Selects per-variant analyzers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lang: Option<String>,
    /// One query vector per vector space.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub vectors: BTreeMap<String, Vec<f32>>,
}

/// `filter` of a query request.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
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
    /// Edge scans only: exact source node URI.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub src_uri: Option<String>,
    /// Edge scans only: source node URIs, any of which matches (at most
    /// 100; not with `src_uri`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub src_uris: Vec<String>,
    /// Edge scans only: a prefix of the source node's URI or of one of its
    /// aliases (not with `src_uri` or `src_uris`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub src_uri_prefix: Option<String>,
    /// Edge scans only: exact destination node URI.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dst_uri: Option<String>,
    /// Edge scans only: destination node URIs, any of which matches (at
    /// most 100; not with `dst_uri`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub dst_uris: Vec<String>,
    /// Edge scans only: a prefix of the destination node's URI or of one
    /// of its aliases (not with `dst_uri` or `dst_uris`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dst_uri_prefix: Option<String>,
    /// Flags to exclude.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub exclude_flags: Vec<String>,
}

/// `retrieval` of a query request.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct BudgetConfig {
    /// Limit on the UTF-8 bytes of returned text, plus the JCS bytes of
    /// returned `attrs` with `include_attrs`.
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
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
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
    /// Opt-in version metadata projection.
    #[serde(flatten)]
    pub projection: VersionProjection,
}

read_builders!(QueryRequest);
projection_builders!(QueryRequest);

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

    /// A phrase query.
    pub fn phrase(phrase: impl Into<String>) -> Self {
        Self {
            query: QueryInput {
                phrase: Some(phrase.into()),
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

/// A query result with its explain report, when one was requested.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct QueryResult {
    /// The pack.
    #[serde(flatten)]
    pub pack: EvidencePack,
    /// The explain report.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub explain: Option<ExplainReport>,
}

/// What a client stores to prove later what the database returned
/// (spec 06 §9). Replay it with `POST /replay` (`replay` in the SDKs).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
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

/// A replay request (spec 08 §5.4).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct ReplayResponse {
    /// The re-run pack.
    #[serde(flatten)]
    pub pack: EvidencePack,
    /// Set when `expect_result_sha256` was given.
    #[serde(rename = "match", default, skip_serializing_if = "Option::is_none")]
    pub matches: Option<bool>,
}
