//! Interactive mutation, state-patch, retraction, rollback and erase request types.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::common::{is_false, Source, Tx};
use crate::input::{ErasureTarget, InputSpan, InputState, StatePatchSet};
use crate::rows::{
    InputEdge, InputErasure, InputMention, InputNode, InputPassage, InputRedirect, InputResolution,
    InputReview, InputStateChange, InputVector, InputVersion,
};

/// A passage given inline on a version: the whole text unless
/// `byte_start` / `byte_len` say otherwise.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct InlinePassage {
    /// Sequence number (default: its position).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seq: Option<u32>,
    /// Start, in UTF-8 bytes (default 0).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub byte_start: Option<u32>,
    /// Length, in UTF-8 bytes (default: to the end of the text).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub byte_len: Option<u32>,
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

impl InlinePassage {
    /// A passage over the whole text.
    #[must_use]
    pub fn whole() -> Self {
        Self::default()
    }

    /// A passage over `byte_len` bytes from `byte_start`.
    #[must_use]
    pub fn span(byte_start: u32, byte_len: u32) -> Self {
        Self {
            byte_start: Some(byte_start),
            byte_len: Some(byte_len),
            ..Self::default()
        }
    }

    /// Adds a vector.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn vector(mut self, space: impl Into<String>, v: Vec<f32>) -> Self {
        self.vectors.insert(space.into(), v);
        self
    }
}

/// A version of a mutation: a `versions` row plus inline passages.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct MutateVersion {
    /// The version row.
    #[serde(flatten)]
    pub version: InputVersion,
    /// Inline passages.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub passages: Vec<InlinePassage>,
}

impl From<InputVersion> for MutateVersion {
    fn from(version: InputVersion) -> Self {
        Self {
            version,
            passages: Vec::new(),
        }
    }
}

impl MutateVersion {
    /// Adds an inline passage.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn passage(mut self, p: InlinePassage) -> Self {
        self.passages.push(p);
        self
    }
}

/// A state change of a mutation: a `state_changes` row plus
/// `state_note` and `expect_state_hash`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct MutateStateChange {
    /// The state change row.
    #[serde(flatten)]
    pub change: InputStateChange,
    /// Audit note of the state row.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_note: Option<String>,
    /// The state hash the item must still have.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect_state_hash: Option<String>,
}

impl From<InputStateChange> for MutateStateChange {
    fn from(change: InputStateChange) -> Self {
        Self {
            change,
            state_note: None,
            expect_state_hash: None,
        }
    }
}

impl MutateStateChange {
    /// Sets `state_note`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn state_note(mut self, note: impl Into<String>) -> Self {
        self.state_note = Some(note.into());
        self
    }

    /// Sets `expect_state_hash`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn expect_state_hash(mut self, hash: impl Into<String>) -> Self {
        self.expect_state_hash = Some(hash.into());
        self
    }
}

/// `POST /v1/db/{db}/mutate`, and the payload of a draft.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct MutateRequest {
    /// Makes the request idempotent (also sent as `Idempotency-Key`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
    /// Commit only while the head is this commit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_head_tx: Option<Tx>,
    /// Batch producer (default: the caller's principal).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub producer: Option<String>,
    /// The producer's version.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub producer_version: Option<String>,
    /// Nodes.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub nodes: Vec<InputNode>,
    /// Versions, with inline passages.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub versions: Vec<MutateVersion>,
    /// Passages.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub passages: Vec<InputPassage>,
    /// Vectors for passages of existing versions.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub vectors: Vec<InputVector>,
    /// Edges.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub edges: Vec<InputEdge>,
    /// Mentions.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mentions: Vec<InputMention>,
    /// State changes.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub state_changes: Vec<MutateStateChange>,
    /// Reviews.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reviews: Vec<InputReview>,
    /// Mention resolutions.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub resolutions: Vec<InputResolution>,
    /// Redirects.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub redirects: Vec<InputRedirect>,
    /// Erasures.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub erasures: Vec<InputErasure>,
}

impl MutateRequest {
    /// An empty mutation.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Every row the request adds, inline passages included.
    #[must_use]
    pub fn row_count(&self) -> usize {
        let inline: usize = self.versions.iter().map(|v| v.passages.len()).sum();
        self.nodes.len()
            + self.versions.len()
            + inline
            + self.passages.len()
            + self.vectors.len()
            + self.edges.len()
            + self.mentions.len()
            + self.state_changes.len()
            + self.reviews.len()
            + self.resolutions.len()
            + self.redirects.len()
            + self.erasures.len()
    }

    /// Sets `idempotency_key`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.idempotency_key = Some(key.into());
        self
    }

    /// Sets `expected_head_tx`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn expected_head_tx(mut self, tx: Tx) -> Self {
        self.expected_head_tx = Some(tx);
        self
    }

    /// Sets `producer`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn producer(mut self, producer: impl Into<String>) -> Self {
        self.producer = Some(producer.into());
        self
    }

    /// Adds a node.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn node(mut self, node: InputNode) -> Self {
        self.nodes.push(node);
        self
    }

    /// Adds a version.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn version(mut self, version: impl Into<MutateVersion>) -> Self {
        self.versions.push(version.into());
        self
    }

    /// Adds a passage.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn passage(mut self, passage: InputPassage) -> Self {
        self.passages.push(passage);
        self
    }

    /// Adds a vector for a passage of an existing version.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn vector(mut self, vector: InputVector) -> Self {
        self.vectors.push(vector);
        self
    }

    /// Adds an edge.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn edge(mut self, edge: InputEdge) -> Self {
        self.edges.push(edge);
        self
    }

    /// Adds a mention.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn mention(mut self, mention: InputMention) -> Self {
        self.mentions.push(mention);
        self
    }

    /// Adds a state change.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn state_change(mut self, change: impl Into<MutateStateChange>) -> Self {
        self.state_changes.push(change.into());
        self
    }

    /// Adds a review.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn review(mut self, review: InputReview) -> Self {
        self.reviews.push(review);
        self
    }

    /// Adds an erasure.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn erasure(mut self, erasure: InputErasure) -> Self {
        self.erasures.push(erasure);
        self
    }
}

/// `POST /v1/db/{db}/versions`: one version of a new node (`node`) or an
/// existing one (`node_uri`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct CreateVersionRequest {
    /// Makes the request idempotent (also sent as `Idempotency-Key`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
    /// Commit only while the head is this commit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_head_tx: Option<Tx>,
    /// Batch producer (default: the caller's principal).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub producer: Option<String>,
    /// The producer's version.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub producer_version: Option<String>,
    /// A node row, created if absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node: Option<InputNode>,
    /// The URI of an existing node.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_uri: Option<String>,
    /// Variant.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub variant: Option<String>,
    /// Title.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// Text.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    /// `true` for a void version (K15).
    #[serde(default, skip_serializing_if = "is_false")]
    pub void: bool,
    /// Attributes.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub attrs: BTreeMap<String, String>,
    /// Evidence spans.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub evidence: Vec<InputSpan>,
    /// Provenance.
    pub source: Source,
    /// State.
    pub state: InputState,
    /// Inline passages.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub passages: Vec<InlinePassage>,
}

impl CreateVersionRequest {
    /// A version of the existing node `node_uri`.
    #[must_use]
    pub fn for_node_uri(
        node_uri: impl Into<String>,
        text: impl Into<String>,
        source: Source,
        state: InputState,
    ) -> Self {
        Self {
            node_uri: Some(node_uri.into()),
            text: Some(text.into()),
            source,
            state,
            ..Self::default()
        }
    }

    /// A version of `node`, created if absent.
    #[must_use]
    pub fn for_node(
        node: InputNode,
        text: impl Into<String>,
        source: Source,
        state: InputState,
    ) -> Self {
        Self {
            node: Some(node),
            text: Some(text.into()),
            source,
            state,
            ..Self::default()
        }
    }

    /// Sets `idempotency_key`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.idempotency_key = Some(key.into());
        self
    }

    /// Sets `expected_head_tx`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn expected_head_tx(mut self, tx: Tx) -> Self {
        self.expected_head_tx = Some(tx);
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

    /// Adds an inline passage.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn passage(mut self, p: InlinePassage) -> Self {
        self.passages.push(p);
        self
    }
}

/// `PATCH /v1/db/{db}/versions/{id}/state` and `…/edges/{id}/state`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct StatePatchRequest {
    /// What to change.
    pub set: StatePatchSet,
    /// A K13 correction note.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correction: Option<String>,
    /// Audit note of the state row.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_note: Option<String>,
    /// The state `tx` the item must still have.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect_tx: Option<Tx>,
    /// The state hash the item must still have.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect_state_hash: Option<String>,
    /// Commit only while the head is this commit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_head_tx: Option<Tx>,
    /// Makes the request idempotent (also sent as `Idempotency-Key`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
}

impl StatePatchRequest {
    /// A patch applying `set`.
    #[must_use]
    pub fn new(set: StatePatchSet) -> Self {
        Self {
            set,
            ..Self::default()
        }
    }

    /// Sets `correction`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn correction(mut self, note: impl Into<String>) -> Self {
        self.correction = Some(note.into());
        self
    }

    /// Sets `state_note`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn state_note(mut self, note: impl Into<String>) -> Self {
        self.state_note = Some(note.into());
        self
    }

    /// Sets `expect_tx`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn expect_tx(mut self, tx: Tx) -> Self {
        self.expect_tx = Some(tx);
        self
    }

    /// Sets `expect_state_hash`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn expect_state_hash(mut self, hash: impl Into<String>) -> Self {
        self.expect_state_hash = Some(hash.into());
        self
    }

    /// Sets `expected_head_tx`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn expected_head_tx(mut self, tx: Tx) -> Self {
        self.expected_head_tx = Some(tx);
        self
    }

    /// Sets `idempotency_key`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.idempotency_key = Some(key.into());
        self
    }
}

/// `POST /v1/db/{db}/versions/{id}/retract` and `…/edges/{id}/retract`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct RetractRequest {
    /// Audit note of the state row.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    /// The state `tx` the item must still have.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect_tx: Option<Tx>,
    /// The state hash the item must still have.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect_state_hash: Option<String>,
    /// Commit only while the head is this commit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_head_tx: Option<Tx>,
    /// Makes the request idempotent (also sent as `Idempotency-Key`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
}

impl RetractRequest {
    /// Sets `note`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn note(mut self, note: impl Into<String>) -> Self {
        self.note = Some(note.into());
        self
    }

    /// Sets `expect_tx`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn expect_tx(mut self, tx: Tx) -> Self {
        self.expect_tx = Some(tx);
        self
    }

    /// Sets `expect_state_hash`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn expect_state_hash(mut self, hash: impl Into<String>) -> Self {
        self.expect_state_hash = Some(hash.into());
        self
    }

    /// Sets `idempotency_key`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.idempotency_key = Some(key.into());
        self
    }
}

/// `POST /rollback`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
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
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct EraseRequest {
    /// Items to erase.
    pub targets: Vec<ErasureTarget>,
    /// Why.
    pub reason: String,
    /// Run the erasure pipeline now.
    #[serde(default, skip_serializing_if = "is_false")]
    pub immediate: bool,
}

/// The result of a commit made by an admin endpoint (rollback, erase).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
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
