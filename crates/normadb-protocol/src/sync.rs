//! Declarative sync request, option and outcome types.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::batch::AssignedIds;
use crate::common::{is_false, Day, Source, TargetType, Tx, VersionId};
use crate::error::ErrorDetail;
use crate::input::{InputEdgeState, InputSpan, InputState};

/// What a sync does with the items it leaves out.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum SyncMode {
    /// Adds and updates the items of the request.
    #[default]
    Upsert,
    /// Also applies `missing_policy` to every active version and edge in
    /// `scope_filter` that the request leaves out.
    ScopedReconcile,
}

/// How an item is matched against the current version of its key.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum MatchBy {
    /// Text hash and `void`.
    TextSha256,
    /// Text hash, title, `void`, attributes and evidence.
    #[default]
    TextAndAttrs,
    /// The source hash and `void`.
    SourceSha256,
}

/// What replaces a current version whose content changed.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum UpdateStrategy {
    /// A new version superseding the current one.
    #[default]
    Supersede,
    /// Closes the current version, then adds the new one.
    CloseAndReplace,
    /// Retracts the current version, then adds the new one.
    RetractAndReplace,
}

/// What happens when an existing node has other attributes than its item.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum NodeAttrsMismatch {
    /// The sync fails (K3).
    #[default]
    Error,
    /// The stored attributes are kept.
    Ignore,
}

/// What a `scoped_reconcile` sync does with an active item in scope that
/// the request leaves out.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum MissingPolicy {
    /// Leaves it untouched.
    #[default]
    Ignore,
    /// Retracts it (a proposed item is rejected).
    Retract,
    /// Adds one void version per version key and closes edges.
    Void {
        /// Start of the void version.
        valid_from: Day,
        /// Assertion day of the void version.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        asserted_at: Option<Day>,
    },
    /// Closes it at `valid_to`.
    CloseValidTo {
        /// The new end of validity.
        valid_to: Day,
        /// For edges: the day the end became known.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        end_asserted_at: Option<Day>,
        /// Correction note for dated items (K13).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        correction: Option<String>,
    },
}

/// The part of the database a `scoped_reconcile` sync owns.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct SyncScopeFilter {
    /// Canonical URI prefix of the nodes in scope.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uri_prefix: Option<String>,
    /// Only versions of this variant.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub variant: Option<String>,
    /// Only nodes of these kinds.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub node_kinds: Vec<String>,
    /// Only nodes with exactly this scope.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
    /// Only versions and edges of this producer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_producer: Option<String>,
    /// Allows a scope without `uri_prefix`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub allow_full_scan: bool,
}

impl SyncScopeFilter {
    /// The nodes whose URI starts with `prefix`.
    #[must_use]
    pub fn uri_prefix(prefix: impl Into<String>) -> Self {
        Self {
            uri_prefix: Some(prefix.into()),
            ..Self::default()
        }
    }
}

/// A passage of a synced version.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct SyncPassage {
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
    #[cfg_attr(
        feature = "schemars",
        schemars(schema_with = "crate::vector::vectors_schema")
    )]
    pub vectors: BTreeMap<String, Vec<f32>>,
}

/// One node of a sync, with the version of one of its keys when `state`
/// is present.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct SyncItem {
    /// Canonical URI (or an alias of an existing node).
    pub uri: String,
    /// Node kind.
    pub kind: String,
    /// Scope path.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub scope: String,
    /// Node attributes.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub node_attrs: BTreeMap<String, String>,
    /// Alias URIs.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub aliases: Vec<String>,
    /// Variant of the version.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub variant: String,
    /// Title.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// Full text.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    /// Version attributes.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub attrs: BTreeMap<String, String>,
    /// Evidence spans.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub evidence: Vec<InputSpan>,
    /// Provenance; required with `state`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<Source>,
    /// A void version (K15).
    #[serde(default, skip_serializing_if = "is_false")]
    pub void: bool,
    /// The desired state of the version.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<InputState>,
    /// Passages, written with a new version.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub passages: Vec<SyncPassage>,
    /// Correction note for moved time coordinates (K13).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correction: Option<String>,
    /// Audit note on state changes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_note: Option<String>,
}

impl SyncItem {
    /// A node only.
    #[must_use]
    pub fn node(uri: impl Into<String>, kind: impl Into<String>, scope: impl Into<String>) -> Self {
        Self {
            uri: uri.into(),
            kind: kind.into(),
            scope: scope.into(),
            ..Self::default()
        }
    }

    /// Sets the version: `text`, `source` and `state`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn version(mut self, text: impl Into<String>, source: Source, state: InputState) -> Self {
        self.text = Some(text.into());
        self.source = Some(source);
        self.state = Some(state);
        self
    }

    /// Sets the variant.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn variant(mut self, v: impl Into<String>) -> Self {
        self.variant = v.into();
        self
    }

    /// Sets the title.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn title(mut self, t: impl Into<String>) -> Self {
        self.title = Some(t.into());
        self
    }
}

/// One edge of a sync, matched by `(kind, src_uri, dst_uri, sync_key)`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct SyncEdge {
    /// Edge kind.
    pub kind: String,
    /// Source node URI.
    pub src_uri: String,
    /// Target node URI.
    pub dst_uri: String,
    /// 0 to 255.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub severity: Option<u8>,
    /// Supporting excerpt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub evidence: Option<InputSpan>,
    /// The part of the target referred to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_span: Option<InputSpan>,
    /// Attributes.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub attrs: BTreeMap<String, String>,
    /// Provenance.
    pub source: Source,
    /// The desired state.
    pub state: InputEdgeState,
    /// Distinguishes parallel edges of one kind between two nodes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sync_key: Option<String>,
    /// Correction note for moved time coordinates (K13).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correction: Option<String>,
    /// Audit note on state changes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_note: Option<String>,
}

impl SyncEdge {
    /// An edge `src_uri -[kind]-> dst_uri`.
    #[must_use]
    pub fn new(
        kind: impl Into<String>,
        src_uri: impl Into<String>,
        dst_uri: impl Into<String>,
        source: Source,
        state: impl Into<InputEdgeState>,
    ) -> Self {
        Self {
            kind: kind.into(),
            src_uri: src_uri.into(),
            dst_uri: dst_uri.into(),
            source,
            state: state.into(),
            ..Self::default()
        }
    }

    /// Sets `sync_key`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn sync_key(mut self, key: impl Into<String>) -> Self {
        self.sync_key = Some(key.into());
        self
    }
}

/// A declarative sync request (`POST /v1/db/{db}/sync` and `/sync/bulk`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct SyncRequest {
    /// Makes the sync idempotent (also sent as `Idempotency-Key`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
    /// `upsert` (default) or `scoped_reconcile`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<SyncMode>,
    /// Plans, validates and runs triggers without committing.
    #[serde(default, skip_serializing_if = "is_false")]
    pub dry_run: bool,
    /// Commit only while the head is this commit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_head_tx: Option<Tx>,
    /// The scope of `scoped_reconcile`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope_filter: Option<SyncScopeFilter>,
    /// How items match current versions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub match_by: Option<MatchBy>,
    /// What replaces a changed version.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub update_strategy: Option<UpdateStrategy>,
    /// What happens when node attributes differ.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_attrs_mismatch: Option<NodeAttrsMismatch>,
    /// What happens to what `scoped_reconcile` leaves out.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub missing_policy: Option<MissingPolicy>,
    /// Default correction note (K13).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correction: Option<String>,
    /// Default audit note on state changes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_note: Option<String>,
    /// Batch producer (default: the caller's principal).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub producer: Option<String>,
    /// The producer's version.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub producer_version: Option<String>,
    /// The nodes and versions.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub items: Vec<SyncItem>,
    /// The edges.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub edges: Vec<SyncEdge>,
}

impl SyncRequest {
    /// An `upsert` of `items`.
    #[must_use]
    pub fn upsert(items: Vec<SyncItem>) -> Self {
        Self {
            items,
            ..Self::default()
        }
    }

    /// A `scoped_reconcile` of `items` within `scope`, applying `missing`
    /// to what they leave out.
    #[must_use]
    pub fn scoped_reconcile(
        items: Vec<SyncItem>,
        scope: SyncScopeFilter,
        missing: MissingPolicy,
    ) -> Self {
        Self {
            mode: Some(SyncMode::ScopedReconcile),
            scope_filter: Some(scope),
            missing_policy: Some(missing),
            items,
            ..Self::default()
        }
    }

    /// Sets `dry_run`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn dry_run(mut self, on: bool) -> Self {
        self.dry_run = on;
        self
    }

    /// Sets `idempotency_key`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.idempotency_key = Some(key.into());
        self
    }

    /// Sets `producer`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn producer(mut self, producer: impl Into<String>) -> Self {
        self.producer = Some(producer.into());
        self
    }

    /// Adds an edge.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn edge(mut self, edge: SyncEdge) -> Self {
        self.edges.push(edge);
        self
    }
}

/// What a sync changes.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(default)]
pub struct SyncCounts {
    /// New nodes.
    pub nodes_added: u64,
    /// New non-void versions.
    pub versions_added: u64,
    /// Versions closed by `close_and_replace` or shadowed by the new
    /// version under `supersede`.
    pub versions_superseded: u64,
    /// Versions whose state alone changed.
    pub versions_state_updated: u64,
    /// Versions retracted or rejected.
    pub versions_retracted: u64,
    /// New void versions.
    pub versions_voided: u64,
    /// Items already matching.
    pub versions_unchanged: u64,
    /// New edges.
    pub edges_added: u64,
    /// Edges whose state alone changed.
    pub edges_state_updated: u64,
    /// Edges retracted or rejected.
    pub edges_retracted: u64,
    /// Edges closed by the missing policy.
    pub edges_closed: u64,
    /// Edges already matching.
    pub edges_unchanged: u64,
}

/// The state hash of one version or edge.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct StateHashEntry {
    /// `version` or `edge`.
    pub target_type: TargetType,
    /// The item.
    pub target_id: u64,
    /// The state hash.
    pub state_hash: String,
}

/// The result of a sync.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct SyncOutcome {
    /// The commit holding the sync; the head when nothing changed; `None`
    /// for a dry run.
    #[serde(default)]
    pub tx: Option<Tx>,
    /// Its manifest hash.
    #[serde(default)]
    pub manifest_sha256: Option<String>,
    /// The batch, when one was planned.
    #[serde(default)]
    pub batch_id: Option<String>,
    /// Whether nothing was committed on purpose.
    #[serde(default)]
    pub dry_run: bool,
    /// Whether the idempotency key was already committed.
    #[serde(default)]
    pub idempotent_replay: bool,
    /// What the sync changes.
    #[serde(default)]
    pub counts: SyncCounts,
    /// IDs assigned to the refs of the batch (`<uri>#<variant>` for
    /// versions).
    #[serde(default)]
    pub assigned: AssignedIds,
    /// State hashes of the versions and edges the sync set.
    #[serde(default)]
    pub state_hashes: Vec<StateHashEntry>,
    /// State rows produced by triggers.
    #[serde(default)]
    pub triggered: u64,
    /// For a dry run: every violation found.
    #[serde(default)]
    pub violations: Vec<ErrorDetail>,
}

impl SyncOutcome {
    /// The version ID assigned to item `uri` and `variant`.
    #[must_use]
    pub fn version(&self, uri: &str, variant: &str) -> Option<VersionId> {
        let mut key = String::with_capacity(uri.len() + 1 + variant.len());
        key.push_str(uri);
        key.push('#');
        key.push_str(variant);
        self.assigned.versions.get(&key).copied()
    }
}
