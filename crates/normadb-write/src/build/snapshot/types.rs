//! Core snapshot row and entry types.

use normadb_canonical::{
    EdgeRow, EdgeStateRow, MentionRow, MentionStateRow, NodeRow, NodeStateRow, VersionRow,
    VersionStateRow,
};
use normadb_types::{SegmentId, TargetType};

/// The canonical name of a target type in `reviews` and `erasures`.
#[must_use]
pub fn target_type_name(t: TargetType) -> &'static str {
    t.as_str()
}

/// Parses a target type name; `None` for an unknown name, which callers
/// must refuse rather than skip.
#[must_use]
pub fn parse_target_type(s: &str) -> Option<TargetType> {
    TargetType::ALL.into_iter().find(|t| t.as_str() == s)
}

/// A row and the segment that holds it.
#[derive(Clone, Debug, PartialEq)]
pub struct Located<T> {
    /// The row.
    pub row: T,
    /// The segment holding it.
    pub segment: SegmentId,
}

/// A content item with its state history (ascending `tx`).
#[derive(Clone, Debug, PartialEq)]
pub struct ItemEntry<C, S> {
    /// The content row, if its segment is live (`None` when only state rows
    /// are known).
    pub content: Option<Located<C>>,
    /// Every state row with `tx` at or below the snapshot's `as_of`.
    pub states: Vec<Located<S>>,
}

impl<C, S> Default for ItemEntry<C, S> {
    fn default() -> Self {
        Self {
            content: None,
            states: Vec::new(),
        }
    }
}

impl<C, S> ItemEntry<C, S> {
    /// The content row.
    pub fn row(&self) -> Option<&C> {
        self.content.as_ref().map(|c| &c.row)
    }

    /// The segment holding the content row.
    pub fn segment(&self) -> Option<SegmentId> {
        self.content.as_ref().map(|c| c.segment)
    }

    /// The latest state row.
    pub fn state(&self) -> Option<&S> {
        self.states.last().map(|s| &s.row)
    }

    /// The segment holding the latest state row.
    pub fn state_segment(&self) -> Option<SegmentId> {
        self.states.last().map(|s| s.segment)
    }
}

/// A version with its state history.
pub type VersionEntry = ItemEntry<VersionRow, VersionStateRow>;
/// An edge with its state history.
pub type EdgeEntry = ItemEntry<EdgeRow, EdgeStateRow>;
/// A mention with its state history.
pub type MentionEntry = ItemEntry<MentionRow, MentionStateRow>;

/// A node with its aliases and redirect history.
#[derive(Clone, Debug, PartialEq)]
pub struct NodeEntry {
    /// The node row.
    pub row: NodeRow,
    /// The segment holding it.
    pub segment: SegmentId,
    /// Alias URIs, sorted.
    pub aliases: Vec<String>,
    /// `node_state` rows, ascending `tx`.
    pub states: Vec<Located<NodeStateRow>>,
}
