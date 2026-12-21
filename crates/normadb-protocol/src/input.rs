//! Input table names, item references, targets, spans and state descriptors.

use serde::{Deserialize, Serialize};

use crate::common::{Day, EdgeId, Lifecycle, MentionId, NodeId, PatchField, TargetType, VersionId};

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
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct InputAcl {
    /// Labels any of which grants access.
    pub allow: Vec<String>,
    /// Labels any of which denies access.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub deny: Vec<String>,
}

/// `state` of a new version or edge.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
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
