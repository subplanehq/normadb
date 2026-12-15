//! The canonical tables (spec 02 §5) and the change log (spec 03 §9).

use std::borrow::Cow;
use std::fmt;

use crate::error::{CanonicalError, Result};

/// One canonical table.
///
/// The first sixteen variants are the segment tables of spec 02 §5, stored
/// under `segments/<segment_id>/canonical/<table>.parquet`. [`TableKind::Changes`]
/// is the per-commit change log `changes/<tx>.parquet` (spec 03 §9), and
/// [`TableKind::Wal`] a write-ahead log entry `wal/<wal_id>.parquet`
/// (schema version 2).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TableKind {
    /// `nodes` (§5.1).
    Nodes,
    /// `uri_aliases` (§5.2).
    UriAliases,
    /// `node_state` (§5.3).
    NodeState,
    /// `versions` (§5.4).
    Versions,
    /// `text_blocks` (§5.5).
    TextBlocks,
    /// `version_state` (§5.6).
    VersionState,
    /// `passages` (§5.7).
    Passages,
    /// `vectors.<space>` (§5.8), one table per vector space of the pack.
    Vectors(String),
    /// `edges` (§5.9).
    Edges,
    /// `edge_state` (§5.10).
    EdgeState,
    /// `mentions` (§5.11).
    Mentions,
    /// `mention_state` (§5.12).
    MentionState,
    /// `reviews` (§5.13).
    Reviews,
    /// `acl_sets` (§5.14).
    AclSets,
    /// `erasures` (§5.15).
    Erasures,
    /// `withdrawals` (§5.16).
    Withdrawals,
    /// The change log `changes/<tx>.parquet` (spec 03 §9).
    Changes,
    /// A write-ahead log entry `wal/<wal_id>.parquet` (spec 02 §5.18,
    /// schema version 2): the rows of every segment table in one file.
    Wal,
}

/// Prefix of vector tables: `vectors.<space>`.
pub const VECTORS_PREFIX: &str = "vectors.";
/// The name of [`TableKind::Wal`].
pub const WAL_TABLE: &str = "wal";

impl TableKind {
    /// Every fixed-name table, in spec order (vector tables are per space and
    /// therefore not listed).
    pub const FIXED: [Self; 16] = [
        Self::Nodes,
        Self::UriAliases,
        Self::NodeState,
        Self::Versions,
        Self::TextBlocks,
        Self::VersionState,
        Self::Passages,
        Self::Edges,
        Self::EdgeState,
        Self::Mentions,
        Self::MentionState,
        Self::Reviews,
        Self::AclSets,
        Self::Erasures,
        Self::Withdrawals,
        Self::Changes,
    ];

    /// A vector table for `space`, validating the space name.
    ///
    /// # Errors
    ///
    /// [`CanonicalError::InvalidInput`] if `space` is not a valid space name
    /// (see [`validate_space`]).
    pub fn vectors(space: impl Into<String>) -> Result<Self> {
        let space = space.into();
        validate_space(&space)?;
        Ok(Self::Vectors(space))
    }

    /// The canonical table name, e.g. `"nodes"` or `"vectors.default"`.
    ///
    /// Borrowed for every fixed table; only vector tables allocate.
    #[must_use]
    pub fn name(&self) -> Cow<'static, str> {
        Cow::Borrowed(match self {
            Self::Nodes => "nodes",
            Self::UriAliases => "uri_aliases",
            Self::NodeState => "node_state",
            Self::Versions => "versions",
            Self::TextBlocks => "text_blocks",
            Self::VersionState => "version_state",
            Self::Passages => "passages",
            Self::Vectors(space) => return Cow::Owned(format!("{VECTORS_PREFIX}{space}")),
            Self::Edges => "edges",
            Self::EdgeState => "edge_state",
            Self::Mentions => "mentions",
            Self::MentionState => "mention_state",
            Self::Reviews => "reviews",
            Self::AclSets => "acl_sets",
            Self::Erasures => "erasures",
            Self::Withdrawals => "withdrawals",
            Self::Changes => "changes",
            Self::Wal => WAL_TABLE,
        })
    }

    /// The file name inside `canonical/`, e.g. `"nodes.parquet"`.
    ///
    /// For [`TableKind::Changes`] the file is `changes/<tx>.parquet`; this
    /// returns `"changes.parquet"` and the caller substitutes the path.
    #[must_use]
    pub fn file_name(&self) -> String {
        format!("{}.parquet", self.name())
    }

    /// Parses a canonical table name.
    ///
    /// # Errors
    ///
    /// [`CanonicalError::InvalidInput`] if `name` is neither a fixed table nor
    /// `vectors.<space>` with a valid space name, nor `wal`.
    pub fn parse(name: &str) -> Result<Self> {
        if let Some(space) = name.strip_prefix(VECTORS_PREFIX) {
            return Self::vectors(space);
        }
        if name == WAL_TABLE {
            return Ok(Self::Wal);
        }
        Self::FIXED
            .iter()
            .find(|t| t.name() == name)
            .cloned()
            .ok_or_else(|| CanonicalError::invalid(format!("unknown canonical table {name:?}")))
    }

    /// Whether this table lives in a segment (everything but the change log
    /// and the write-ahead log).
    #[must_use]
    pub fn is_segment_table(&self) -> bool {
        !matches!(self, Self::Changes | Self::Wal)
    }

    /// The `normadb.schema_version` a file of this table is written with:
    /// [`SCHEMA_VERSION`](crate::schema::SCHEMA_VERSION) (version 3) for
    /// every table.
    #[must_use]
    pub fn schema_version(&self) -> &'static str {
        crate::schema::SCHEMA_VERSION
    }

    /// Whether this is a state table (sorted by `(id, tx)`, spec 02 §4.1).
    #[must_use]
    pub fn is_state_table(&self) -> bool {
        matches!(
            self,
            Self::NodeState | Self::VersionState | Self::EdgeState | Self::MentionState
        )
    }

    /// Top-level columns marked "dictionary-encoded" in spec 02 §5.
    ///
    /// These columns are plain Arrow `Utf8` in the logical schema; the Parquet
    /// backend enables Parquet dictionary encoding for them (spec 02 §8).
    #[must_use]
    pub fn dictionary_columns(&self) -> &'static [&'static str] {
        match self {
            Self::Nodes => &["kind", "scope"],
            Self::Versions => &["variant"],
            Self::Edges => &["kind"],
            Self::VersionState | Self::EdgeState => &["tier"],
            Self::Wal => &["record_type", "vector_space"],
            _ => &[],
        }
    }
}

impl fmt::Display for TableKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.name())
    }
}

/// Validates a vector space name: 1 to 64 bytes of `[A-Za-z0-9_-]`.
///
/// # Errors
///
/// [`CanonicalError::InvalidInput`] if the name is empty, longer than 64
/// bytes or contains another byte.
pub fn validate_space(space: &str) -> Result<()> {
    let ok = !space.is_empty()
        && space.len() <= 64
        && space
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-');
    if ok {
        Ok(())
    } else {
        Err(CanonicalError::invalid(format!(
            "invalid vector space name {space:?}"
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_round_trip() {
        for t in TableKind::FIXED {
            assert_eq!(TableKind::parse(&t.name()).unwrap(), t);
            assert_eq!(t.file_name(), format!("{}.parquet", t.name()));
        }
        let v = TableKind::vectors("default").unwrap();
        assert_eq!(v.name(), "vectors.default");
        assert_eq!(v.file_name(), "vectors.default.parquet");
        assert_eq!(TableKind::parse("vectors.default").unwrap(), v);
        assert!(TableKind::parse("vectors.").is_err());
        assert!(TableKind::parse("vectors.a/b").is_err());
        assert!(TableKind::parse("bogus").is_err());
        assert!(!TableKind::Changes.is_segment_table());
        assert!(TableKind::EdgeState.is_state_table());
    }

    #[test]
    fn wal_table() {
        assert_eq!(TableKind::Wal.name(), "wal");
        assert_eq!(TableKind::Wal.file_name(), "wal.parquet");
        assert_eq!(TableKind::parse("wal").unwrap(), TableKind::Wal);
        assert!(!TableKind::FIXED.contains(&TableKind::Wal));
        assert!(!TableKind::Wal.is_segment_table());
        assert!(!TableKind::Wal.is_state_table());
        assert_eq!(TableKind::Wal.schema_version(), "3");
        for t in TableKind::FIXED {
            assert_eq!(t.schema_version(), "3");
        }
        assert_eq!(
            TableKind::Wal.dictionary_columns(),
            ["record_type", "vector_space"]
        );
    }
}
