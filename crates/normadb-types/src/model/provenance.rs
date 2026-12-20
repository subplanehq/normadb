use serde::{Deserialize, Serialize};

use crate::id::{NodeId, Sha256};
use crate::time::TimestampUs;

/// Provenance of a version, edge or mention (spec 01 §10). Immutable.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Source {
    /// Where the content came from.
    pub uri: String,
    /// Page, paragraph or selector within the source.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub locator: Option<String>,
    /// When the source was retrieved.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retrieved_at: Option<TimestampUs>,
    /// Hash of the source artefact.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sha256: Option<Sha256>,
    /// The extractor or person that produced the record.
    pub producer: String,
    /// Version of the producer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub producer_version: Option<String>,
}

/// The version key `(node_id, variant)` (spec 01 §4). Ordered by node, then
/// variant bytes.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct VersionKey {
    /// The node.
    pub node_id: NodeId,
    /// The variant; empty if unused.
    pub variant: String,
}

impl VersionKey {
    /// A version key.
    #[must_use]
    pub fn new(node_id: NodeId, variant: impl Into<String>) -> Self {
        Self {
            node_id,
            variant: variant.into(),
        }
    }
}

/// The kind of a commit (spec 03 §8).
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CommitKind {
    /// Database creation.
    Create,
    /// New records from batches.
    Ingest,
    /// State changes only.
    State,
    /// Erasure.
    Erase,
    /// Rollback of earlier commits.
    Rollback,
    /// Domain Pack change.
    Pack,
    /// Settings change.
    Settings,
    /// Segment compaction.
    Compaction,
    /// ID reservation.
    Reserve,
    /// Committer epoch change.
    Epoch,
}

impl CommitKind {
    /// Whether a commit of this kind leaves every row and every rule that
    /// reads them as they were: a compaction (WAL flushes included), an ID
    /// reservation or a committer epoch change. A write planned against
    /// the commit before it plans the same against it.
    #[must_use]
    #[inline]
    pub const fn is_data_neutral(self) -> bool {
        match self {
            Self::Compaction | Self::Reserve | Self::Epoch => true,
            Self::Create
            | Self::Ingest
            | Self::State
            | Self::Erase
            | Self::Rollback
            | Self::Pack
            | Self::Settings => false,
        }
    }
}
