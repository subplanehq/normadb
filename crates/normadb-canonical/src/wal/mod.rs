//! Write-ahead log entries `wal/<wal_id>.parquet` ([`TableKind::Wal`](crate::table::TableKind::Wal),
//! `normadb.schema_version = "3"`, version `"2"` still read, spec 02 §5.18).
//!
//! One file holds every row a group commit adds, across all segment tables,
//! in the frozen schema of [`wal_schema`](crate::schema::wal_schema):
//!
//! | Column | Content |
//! |---|---|
//! | `wal_seq` | `0..N`, the row's position in the file |
//! | `tx` | the committing transaction, the same on every row |
//! | `batch_id` | the row's `batch_id` for state rows and withdrawals, `""` otherwise |
//! | `record_type` | one of [`WalRecordType`] |
//! | `entity_id` | the row's primary permanent ID (`0` for a withdrawal) |
//! | `payload_jcs` | the row's other fields as RFC 8785 canonical JSON |
//! | `text` | `text_blocks.text`, verbatim (text block rows only) |
//! | `vector_space` | the vector space (vector rows only) |
//! | `vector` | the exact IEEE-754 `float32` vector (vector rows only) |
//!
//! Rows appear in canonical table order (spec 02 §4.1): nodes, URI aliases,
//! node state, versions, text blocks, version state, passages, vectors by
//! space name, edges, edge state, mentions, mention state, reviews, ACL sets,
//! erasures and withdrawals; within a table, in the order given. Decoding
//! therefore returns exactly the [`WalTables`] that were encoded.
//!
//! # Payloads
//!
//! Every payload is an object holding every field of its row (`null` for an
//! absent optional value), except `text_blocks.text` and `vectors.vector`,
//! which have their own columns. IDs, counts, flags and days are integers
//! (`Day` as its `i32` day number), lifecycles their wire names, hashes
//! lowercase hex, spans `{version_id, byte_start, byte_len}`, sources the
//! provenance object of spec 01 §10, and attribute maps JSON objects. The
//! decoder rejects unknown or missing members and any payload that is not the
//! exact canonical encoding of the row it decodes to. Version, edge and
//! mention payloads of schema version 2 files have no `created_by` member.

mod decode;
mod encode;
mod fields;
mod record;

#[cfg(test)]
mod tests;

pub use decode::{decode_wal_parquet, decode_wal_parquet_with_tx};
pub use encode::encode_wal_parquet;

use std::collections::BTreeMap;

use crate::error::{CanonicalError, Result};
use crate::rows::{
    AclSetRow, EdgeRow, EdgeStateRow, ErasureRow, MentionRow, MentionStateRow, NodeRow,
    NodeStateRow, PassageRow, ReviewRow, TextBlockRow, UriAliasRow, VectorRow, VersionRow,
    VersionStateRow, WithdrawalRow,
};

/// The most distinct vector spaces one WAL file can hold (the `int8`
/// dictionary key range).
pub const MAX_WAL_VECTOR_SPACES: usize = 128;

/// The kind of a WAL row, in canonical table order.
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum WalRecordType {
    /// A `nodes` row.
    Node,
    /// A `uri_aliases` row.
    UriAlias,
    /// A `node_state` row.
    NodeState,
    /// A `versions` row.
    Version,
    /// A `text_blocks` row.
    TextBlock,
    /// A `version_state` row.
    VersionState,
    /// A `passages` row.
    Passage,
    /// A `vectors.<space>` row.
    Vector,
    /// An `edges` row.
    Edge,
    /// An `edge_state` row.
    EdgeState,
    /// A `mentions` row.
    Mention,
    /// A `mention_state` row.
    MentionState,
    /// A `reviews` row.
    Review,
    /// An `acl_sets` row.
    AclSet,
    /// An `erasures` row.
    Erasure,
    /// A `withdrawals` row.
    Withdrawal,
}

impl WalRecordType {
    /// Every record type, in canonical table order.
    pub const ALL: [Self; 16] = [
        Self::Node,
        Self::UriAlias,
        Self::NodeState,
        Self::Version,
        Self::TextBlock,
        Self::VersionState,
        Self::Passage,
        Self::Vector,
        Self::Edge,
        Self::EdgeState,
        Self::Mention,
        Self::MentionState,
        Self::Review,
        Self::AclSet,
        Self::Erasure,
        Self::Withdrawal,
    ];

    /// The `record_type` value, for example `"version_state"`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Node => "node",
            Self::UriAlias => "uri_alias",
            Self::NodeState => "node_state",
            Self::Version => "version",
            Self::TextBlock => "text_block",
            Self::VersionState => "version_state",
            Self::Passage => "passage",
            Self::Vector => "vector",
            Self::Edge => "edge",
            Self::EdgeState => "edge_state",
            Self::Mention => "mention",
            Self::MentionState => "mention_state",
            Self::Review => "review",
            Self::AclSet => "acl_set",
            Self::Erasure => "erasure",
            Self::Withdrawal => "withdrawal",
        }
    }

    /// The record type named `name`.
    ///
    /// # Errors
    ///
    /// [`CanonicalError::Corrupt`] if `name` is not a record type.
    pub fn parse(name: &str) -> Result<Self> {
        Self::ALL
            .into_iter()
            .find(|t| t.as_str() == name)
            .ok_or_else(|| CanonicalError::corrupt(format!("wal: unknown record_type {name:?}")))
    }
}

/// The rows of one WAL entry, by canonical table.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct WalTables {
    /// `nodes` rows.
    pub nodes: Vec<NodeRow>,
    /// `uri_aliases` rows.
    pub uri_aliases: Vec<UriAliasRow>,
    /// `node_state` rows.
    pub node_state: Vec<NodeStateRow>,
    /// `versions` rows.
    pub versions: Vec<VersionRow>,
    /// `text_blocks` rows.
    pub text_blocks: Vec<TextBlockRow>,
    /// `version_state` rows.
    pub version_state: Vec<VersionStateRow>,
    /// `passages` rows.
    pub passages: Vec<PassageRow>,
    /// `vectors.<space>` rows, by space name.
    pub vectors: BTreeMap<String, Vec<VectorRow>>,
    /// `edges` rows.
    pub edges: Vec<EdgeRow>,
    /// `edge_state` rows.
    pub edge_state: Vec<EdgeStateRow>,
    /// `mentions` rows.
    pub mentions: Vec<MentionRow>,
    /// `mention_state` rows.
    pub mention_state: Vec<MentionStateRow>,
    /// `reviews` rows.
    pub reviews: Vec<ReviewRow>,
    /// `acl_sets` rows.
    pub acl_sets: Vec<AclSetRow>,
    /// `erasures` rows.
    pub erasures: Vec<ErasureRow>,
    /// `withdrawals` rows.
    pub withdrawals: Vec<WithdrawalRow>,
}

impl WalTables {
    /// The total number of rows, vectors included.
    #[must_use]
    pub fn row_count(&self) -> usize {
        self.nodes.len()
            + self.uri_aliases.len()
            + self.node_state.len()
            + self.versions.len()
            + self.text_blocks.len()
            + self.version_state.len()
            + self.passages.len()
            + self.vectors.values().map(Vec::len).sum::<usize>()
            + self.edges.len()
            + self.edge_state.len()
            + self.mentions.len()
            + self.mention_state.len()
            + self.reviews.len()
            + self.acl_sets.len()
            + self.erasures.len()
            + self.withdrawals.len()
    }

    /// True when the entry holds no row.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.row_count() == 0
    }
}
