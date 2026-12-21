//! Input table names, item references, targets, spans and state descriptors.

use serde::{Deserialize, Serialize};

use crate::common::{
    Day, EdgeId, ErasureTargetType, Lifecycle, MentionId, NodeId, PatchField, TargetType, VersionId,
};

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
}

/// An erasure target: a version, edge, mention, node or node's attributes
/// by ID.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct ErasureTarget {
    /// The item type.
    #[serde(rename = "type")]
    pub target_type: ErasureTargetType,
    /// Its ID.
    pub id: u64,
}

impl ErasureTarget {
    /// A node erasure target.
    #[must_use]
    pub fn node(id: NodeId) -> Self {
        Self {
            target_type: ErasureTargetType::Node,
            id: u64::from(id),
        }
    }
    /// An erasure target for the attributes of a node.
    #[must_use]
    pub fn node_attrs(id: NodeId) -> Self {
        Self {
            target_type: ErasureTargetType::NodeAttrs,
            id: u64::from(id),
        }
    }
}

impl From<TargetId> for ErasureTarget {
    #[inline]
    fn from(t: TargetId) -> Self {
        Self {
            target_type: t.target_type.into(),
            id: t.id,
        }
    }
}

/// A version, edge or mention by ID or by batch-local ref (reviews).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(untagged, deny_unknown_fields)]
pub enum TargetRef {
    /// `{"type": …, "id": 220145}`: an existing item.
    Id {
        /// The item type.
        #[serde(rename = "type")]
        target_type: TargetType,
        /// Its ID.
        id: u64,
    },
    /// `{"type": …, "ref": "v1"}`: an item of the same batch.
    Ref {
        /// The item type.
        #[serde(rename = "type")]
        target_type: TargetType,
        /// Its batch-local ref.
        #[serde(rename = "ref")]
        reference: String,
    },
}

impl TargetRef {
    /// An item of the same batch.
    pub fn local(target_type: TargetType, r: impl Into<String>) -> Self {
        Self::Ref {
            target_type,
            reference: r.into(),
        }
    }

    /// The item type.
    #[must_use]
    pub fn target_type(&self) -> TargetType {
        match self {
            Self::Id { target_type, .. } | Self::Ref { target_type, .. } => *target_type,
        }
    }
}

impl From<TargetId> for TargetRef {
    #[inline]
    fn from(t: TargetId) -> Self {
        Self::Id {
            target_type: t.target_type,
            id: t.id,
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

/// `state` of a new version.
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

/// `state` of a new edge: a version's state plus `end_asserted_at`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct InputEdgeState {
    /// Start of validity; `None`: `DAY_MIN`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub valid_from: Option<Day>,
    /// End of validity; `None`: `DAY_MAX` (open).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub valid_to: Option<Day>,
    /// When the outside authority published the item; `None`: unknown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub asserted_at: Option<Day>,
    /// The day the edge's end became known (K14).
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

macro_rules! state_builders {
    ($t:ty) => {
        impl $t {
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
            /// Sets `lifecycle`.
            #[must_use]
            pub fn lifecycle(mut self, l: Lifecycle) -> Self {
                self.lifecycle = Some(l);
                self
            }
        }
    };
}

state_builders!(InputState);
state_builders!(InputEdgeState);

impl InputEdgeState {
    /// Sets `end_asserted_at`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn end_asserted_at(mut self, d: impl Into<String>) -> Self {
        self.end_asserted_at = Some(d.into());
        self
    }
}

impl From<InputState> for InputEdgeState {
    fn from(s: InputState) -> Self {
        Self {
            valid_from: s.valid_from,
            valid_to: s.valid_to,
            asserted_at: s.asserted_at,
            end_asserted_at: None,
            lifecycle: s.lifecycle,
            tier: s.tier,
            flags: s.flags,
            acl: s.acl,
        }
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

#[cfg(test)]
mod tests {
    use serde_json::{json, to_value};

    use super::*;

    #[test]
    fn target_ref_takes_exactly_one_of_id_and_ref() {
        let id = TargetRef::from(TargetId::edge(3));
        assert_eq!(to_value(&id).unwrap(), json!({"type": "edge", "id": 3}));
        let local = TargetRef::local(TargetType::Version, "v1");
        assert_eq!(
            serde_json::to_string(&local).unwrap(),
            r#"{"type":"version","ref":"v1"}"#
        );
        for wire in [json!({"type": "edge", "id": 3}), to_value(&local).unwrap()] {
            let back: TargetRef = serde_json::from_value(wire.clone()).unwrap();
            assert_eq!(to_value(&back).unwrap(), wire);
        }
        for bad in [
            json!({"type": "edge", "id": 3, "ref": "e1"}),
            json!({"type": "edge"}),
            json!({"type": "node", "id": 3}),
        ] {
            assert!(serde_json::from_value::<TargetRef>(bad).is_err());
        }
    }

    #[test]
    fn only_erasure_targets_name_nodes() {
        assert!(serde_json::from_value::<TargetId>(json!({"type": "node", "id": 1})).is_err());
        assert_eq!(
            to_value(ErasureTarget::node_attrs(7)).unwrap(),
            json!({"type": "node_attrs", "id": 7})
        );
        assert_eq!(
            ErasureTarget::from(TargetId::mention(2)),
            ErasureTarget {
                target_type: ErasureTargetType::Mention,
                id: 2
            }
        );
    }

    #[test]
    fn edge_state_keeps_the_wire_order_of_the_shared_fields() {
        let edge = InputEdgeState::tier("machine")
            .valid_from("2020-01-01")
            .valid_to("2021-01-01")
            .asserted_at("2019-12-01")
            .end_asserted_at("2021-02-01")
            .lifecycle(Lifecycle::Verified);
        assert_eq!(
            serde_json::to_string(&edge).unwrap(),
            r#"{"valid_from":"2020-01-01","valid_to":"2021-01-01","asserted_at":"2019-12-01","end_asserted_at":"2021-02-01","lifecycle":"verified","tier":"machine"}"#
        );
        let version = InputState::tier("machine").valid_to("2021-01-01");
        assert_eq!(
            serde_json::to_string(&InputEdgeState::from(version.clone())).unwrap(),
            serde_json::to_string(&version).unwrap()
        );
    }
}
