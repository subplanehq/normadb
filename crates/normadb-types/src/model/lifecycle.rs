use std::fmt;

use serde::{Deserialize, Serialize};

use crate::error::{NormaError, Result};
use crate::id::NodeId;

/// The class of a node kind, declared by the pack (spec 01 §3).
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeClass {
    /// A source that carries weight by itself.
    Authority,
    /// An assertion extracted from sources; versions need evidence (K12).
    Claim,
    /// Something referred to.
    Entity,
    /// A grouping with no text of its own.
    Container,
}

/// Lifecycle state of a version, edge or mention (spec 01 §7.1).
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[repr(u8)]
pub enum Lifecycle {
    /// Submitted, not yet accepted.
    Proposed = 0,
    /// Accepted under the pack's review rules.
    Verified = 1,
    /// Reviewed and refused; terminal.
    Rejected = 2,
    /// Was verified, then withdrawn; terminal.
    Retracted = 3,
}

impl Lifecycle {
    /// Every state, by code.
    pub const ALL: [Self; 4] = [
        Self::Proposed,
        Self::Verified,
        Self::Rejected,
        Self::Retracted,
    ];

    /// The stored code.
    #[must_use]
    #[inline]
    pub const fn as_u8(self) -> u8 {
        self as u8
    }

    /// The state with the given code.
    ///
    /// # Errors
    ///
    /// `corrupt` when `code` is not a lifecycle code (0..=3).
    pub fn from_u8(code: u8) -> Result<Self> {
        match code {
            0 => Ok(Self::Proposed),
            1 => Ok(Self::Verified),
            2 => Ok(Self::Rejected),
            3 => Ok(Self::Retracted),
            _ => Err(NormaError::corrupt(format!(
                "invalid lifecycle code {code}"
            ))),
        }
    }

    /// True for `rejected` and `retracted`.
    #[must_use]
    #[inline]
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Rejected | Self::Retracted)
    }

    /// Whether the kernel allows moving from `self` to `next` (K7):
    /// `proposed → verified | rejected`, `verified → retracted`, and
    /// `verified → verified` (a tier change). The pack's review rules are
    /// checked separately.
    #[must_use]
    #[inline]
    pub const fn can_transition_to(self, next: Self) -> bool {
        matches!(
            (self, next),
            (Self::Proposed, Self::Verified)
                | (Self::Proposed, Self::Rejected)
                | (Self::Verified, Self::Retracted)
                | (Self::Verified, Self::Verified)
        )
    }

    /// The wire name, for example `"verified"`.
    #[must_use]
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Proposed => "proposed",
            Self::Verified => "verified",
            Self::Rejected => "rejected",
            Self::Retracted => "retracted",
        }
    }
}

impl fmt::Display for Lifecycle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The `flags` bit set of a state row (spec 01 §7.3).
///
/// Bit 0 is `reverify_needed`, bits 1–7 are reserved and must be zero,
/// bits 8–31 are declared by the pack. Flags never change eligibility.
#[derive(
    Copy, Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(transparent)]
pub struct Flags(pub u32);

/// Bit 0: set by commit triggers; makes `verification_required` true.
pub const FLAG_REVERIFY_NEEDED: u32 = 1 << 0;
/// Bits 1–7: reserved, must be zero.
pub const RESERVED_MASK: u32 = 0xFE;
/// Bits 8–31: declared by the pack.
pub const PACK_FLAGS_MASK: u32 = 0xFFFF_FF00;
/// The lowest bit position available to packs.
pub const FIRST_PACK_FLAG_BIT: u8 = 8;
/// The highest bit position available to packs.
pub const LAST_PACK_FLAG_BIT: u8 = 31;

impl Flags {
    /// No flags.
    pub const EMPTY: Self = Self(0);

    /// The raw bits.
    #[must_use]
    #[inline]
    pub const fn bits(self) -> u32 {
        self.0
    }

    /// True when every bit of `mask` is set.
    #[must_use]
    #[inline]
    pub const fn contains(self, mask: u32) -> bool {
        self.0 & mask == mask
    }

    /// Sets the bits of `mask`.
    #[must_use]
    #[inline]
    pub const fn with(self, mask: u32) -> Self {
        Self(self.0 | mask)
    }

    /// Clears the bits of `mask`.
    #[must_use]
    #[inline]
    pub const fn without(self, mask: u32) -> Self {
        Self(self.0 & !mask)
    }

    /// True when `reverify_needed` is set.
    #[must_use]
    #[inline]
    pub const fn reverify_needed(self) -> bool {
        self.contains(FLAG_REVERIFY_NEEDED)
    }

    /// The pack-declared bits only.
    #[must_use]
    #[inline]
    pub const fn pack_bits(self) -> u32 {
        self.0 & PACK_FLAGS_MASK
    }

    /// Fails when a reserved bit is set.
    ///
    /// # Errors
    ///
    /// `invariant_violation` (K8) when any of bits 1–7 is set.
    pub fn validate(self) -> Result<()> {
        if self.0 & RESERVED_MASK != 0 {
            return Err(NormaError::invariant(
                "K8",
                format!("flags {:#010x} set reserved bits 1-7", self.0),
            ));
        }
        Ok(())
    }

    /// The mask of the pack flag at bit position `bit` (8..=31).
    ///
    /// # Errors
    ///
    /// `invalid_request` when `bit` is outside 8..=31.
    pub fn pack_flag_mask(bit: u8) -> Result<u32> {
        if (FIRST_PACK_FLAG_BIT..=LAST_PACK_FLAG_BIT).contains(&bit) {
            Ok(1u32 << bit)
        } else {
            Err(NormaError::invalid_request(format!(
                "pack flag bit {bit} is outside {FIRST_PACK_FLAG_BIT}..={LAST_PACK_FLAG_BIT}"
            )))
        }
    }
}

/// What a review judges (spec 01 §7.4) or an erasure removes (spec 01 §11).
///
/// Reviews and state changes target versions, edges and mentions only;
/// [`TargetType::Node`] and [`TargetType::NodeAttrs`] are erasure targets
/// (schema version 2).
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TargetType {
    /// A version.
    Version,
    /// An edge.
    Edge,
    /// A mention.
    Mention,
    /// A node: its URIs, attributes and every version, mention and incident
    /// edge.
    Node,
    /// The attributes of a node.
    NodeAttrs,
}

impl TargetType {
    /// Every target type, in code order.
    pub const ALL: [Self; 5] = [
        Self::Version,
        Self::Edge,
        Self::Mention,
        Self::Node,
        Self::NodeAttrs,
    ];

    /// The target types of schema version 1.
    pub const V1: [Self; 3] = [Self::Version, Self::Edge, Self::Mention];

    /// The wire name, for example `"node_attrs"`.
    #[must_use]
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Version => "version",
            Self::Edge => "edge",
            Self::Mention => "mention",
            Self::Node => "node",
            Self::NodeAttrs => "node_attrs",
        }
    }

    /// Whether this is an item that carries state, reviews and provenance
    /// (a version, edge or mention).
    #[must_use]
    #[inline]
    pub const fn is_item(self) -> bool {
        matches!(self, Self::Version | Self::Edge | Self::Mention)
    }

    /// Whether this target names a node (`node` or `node_attrs`).
    #[must_use]
    #[inline]
    pub const fn is_node(self) -> bool {
        matches!(self, Self::Node | Self::NodeAttrs)
    }
}

impl fmt::Display for TargetType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for TargetType {
    type Err = NormaError;

    fn from_str(s: &str) -> Result<Self> {
        Self::ALL
            .into_iter()
            .find(|t| t.as_str() == s)
            .ok_or_else(|| NormaError::invalid_request(format!("unknown target type {s:?}")))
    }
}

/// The prefix of the URI an erased node keeps.
pub const ERASED_URI_PREFIX: &str = "urn:normadb:erased:";

/// The URI an erased node keeps (spec 01 §11): `urn:normadb:erased:<id>`.
/// Node IDs are never reused (D21), so the URI is unique.
#[must_use]
pub fn erased_node_uri(node_id: NodeId) -> String {
    format!("{ERASED_URI_PREFIX}{}", node_id.get())
}

/// The outcome of a review (spec 01 §7.4).
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Verdict {
    /// The item is approved (with a tier).
    Approve,
    /// The item is refused.
    Reject,
}
