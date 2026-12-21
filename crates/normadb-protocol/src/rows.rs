//! Batch input rows.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::common::{is_false, Lifecycle, MentionId, Source, Tx, Verdict};
use crate::input::{
    ErasureTarget, InputEdgeState, InputSpan, InputState, ItemRef, StatePatchSet, TargetId,
    TargetRef,
};

/// A row of the `nodes` table.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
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
    #[cfg_attr(
        feature = "schemars",
        schemars(schema_with = "crate::vector::vector_schema")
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
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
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
    #[cfg_attr(
        feature = "schemars",
        schemars(schema_with = "crate::vector::vectors_schema")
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
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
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
    /// State.
    pub state: InputEdgeState,
}

impl InputEdge {
    /// An edge `src -[kind]-> dst`.
    pub fn new(
        kind: impl Into<String>,
        src: impl Into<String>,
        dst: impl Into<String>,
        source: Source,
        state: impl Into<InputEdgeState>,
    ) -> Self {
        Self {
            kind: kind.into(),
            src: src.into(),
            dst: Some(dst.into()),
            source,
            state: state.into(),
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
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct InputResolution {
    /// Mention ID.
    pub mention: MentionId,
    /// Node URI, or `None` to unresolve; always sent, `null` when `None`.
    #[serde(default)]
    pub node: Option<String>,
    /// Confidence.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub confidence: Option<u32>,
    /// Lifecycle.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lifecycle: Option<Lifecycle>,
}

/// A row of the `redirects` table.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct InputRedirect {
    /// The node URI.
    pub node: String,
    /// The survivor URI, or `None` to undo.
    #[serde(default)]
    pub to: Option<String>,
}

/// A row of the `erasures` table.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct InputErasure {
    /// The item.
    pub target: ErasureTarget,
    /// Why.
    pub reason: String,
    /// Run the erasure pipeline now.
    #[serde(default, skip_serializing_if = "is_false")]
    pub immediate: bool,
}
