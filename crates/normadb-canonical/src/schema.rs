//! Arrow schemas of the canonical tables (spec 02 §5, spec 03 §9).
//!
//! Field names, types and nullability are normative. The `tables!` list of
//! [`crate::convert`] names the columns of each fixed table; the type of the
//! row field gives a column's Arrow type and nullability. Shared shapes:
//!
//! * `span` is `struct<version_id: uint64, byte_start: uint32, byte_len: uint32>`;
//! * `source` is the provenance struct of spec 01 §10;
//! * `Day` is `date32`, with `DAY_MIN`/`DAY_MAX` stored as `i32::MIN`/`i32::MAX`;
//! * `attrs` is `map<string, string>` using the Parquet-standard entry names
//!   `key_value { key, value }`; rows always carry keys in sorted order;
//! * timestamps are `timestamp[us, UTC]`.
//!
//! # Dictionary-encoded columns
//!
//! Columns marked "dictionary-encoded" (`kind`, `scope`, `variant`, `tier`)
//! are plain `Utf8` in the logical Arrow schema. The Parquet backend enables
//! Parquet dictionary encoding (`RLE_DICTIONARY`) for exactly those columns
//! through `WriterPropertiesBuilder::set_column_dictionary_enabled`. This meets
//! spec 02 §8 on the physical side while keeping the logical type a plain
//! string, which `DuckDB`, Polars and Spark read without any Arrow
//! `Dictionary(Int32, Utf8)` handling, and which keeps the logical rows
//! independent of how a particular writer chose to encode them.

use std::sync::{Arc, LazyLock};

use arrow::datatypes::{DataType, Field, FieldRef, Fields, Schema, SchemaRef};

use normadb_types::TargetType;

use crate::convert::CanonicalRow;
use crate::error::{CanonicalError, Result};
use crate::rows::{
    AclSetRow, ChangeRow, EdgeRow, EdgeStateRow, ErasureRow, MentionRow, MentionStateRow, NodeRow,
    NodeStateRow, PassageRow, ReviewRow, TextBlockRow, UriAliasRow, VersionRow, VersionStateRow,
    WithdrawalRow,
};
use crate::table::TableKind;

/// `normadb.schema_version` of the v0.1 files: no `state_note` column, and
/// `erasures.target_type` is `version`, `edge` or `mention`.
pub const SCHEMA_VERSION_V1: &str = "1";

/// `normadb.schema_version` of the system-of-record v2 files: `state_note`
/// on `version_state` and `edge_state`, the `wal` table, and the `node` and
/// `node_attrs` erasure targets.
pub const SCHEMA_VERSION_V2: &str = "2";

/// `normadb.schema_version` of the format 3 files: `created_by` on
/// `versions`, `edges` and `mentions`, and vector rows for passages of
/// earlier segments.
pub const SCHEMA_VERSION_V3: &str = "3";

/// `normadb.schema_version` written into every canonical segment,
/// write-ahead log and change-log file.
pub const SCHEMA_VERSION: &str = SCHEMA_VERSION_V3;

/// Every `normadb.schema_version` a reader accepts, oldest first.
pub const ACCEPTED_SCHEMA_VERSIONS: [&str; 3] =
    [SCHEMA_VERSION_V1, SCHEMA_VERSION_V2, SCHEMA_VERSION_V3];

/// Checks an `erasures.target_type` read from a file of schema `version`:
/// version 1 accepts `version`, `edge` and `mention`, version 2 adds `node`
/// and `node_attrs`. An unknown target is never ignored.
///
/// # Errors
///
/// [`CanonicalError::Corrupt`] when `target_type` is not a target of
/// `version`, or `version` is not accepted.
pub fn check_erasure_target(version: &str, target_type: &str) -> Result<TargetType> {
    check_schema_version(version)?;
    let allowed: &[TargetType] = if version == SCHEMA_VERSION_V1 {
        &TargetType::V1
    } else {
        &TargetType::ALL
    };
    allowed
        .iter()
        .copied()
        .find(|t| t.as_str() == target_type)
        .ok_or_else(|| {
            CanonicalError::corrupt(format!(
                "erasures: target_type {target_type:?} is not valid in schema version {version}"
            ))
        })
}

/// Name of the audit-note column of `version_state` and `edge_state`
/// (schema version 2).
pub const STATE_NOTE_COLUMN: &str = "state_note";

/// Name of the committing-principal column of `versions`, `edges` and
/// `mentions` (schema version 3).
pub const CREATED_BY_COLUMN: &str = "created_by";

/// The key-value metadata key holding the schema version.
pub const SCHEMA_VERSION_KEY: &str = "normadb.schema_version";

/// Checks a `normadb.schema_version` value read from a file.
///
/// # Errors
///
/// [`CanonicalError::Corrupt`] if `version` is not one of
/// [`ACCEPTED_SCHEMA_VERSIONS`].
pub fn check_schema_version(version: &str) -> Result<()> {
    if ACCEPTED_SCHEMA_VERSIONS.contains(&version) {
        Ok(())
    } else {
        Err(CanonicalError::corrupt(format!(
            "unsupported {SCHEMA_VERSION_KEY} {version:?}; this reader accepts {ACCEPTED_SCHEMA_VERSIONS:?}"
        )))
    }
}

/// Name of the vector column in `vectors.<space>`.
pub const VECTOR_COLUMN: &str = "vector";

/// Name of the text column in `text_blocks`.
pub const TEXT_COLUMN: &str = "text";

/// The timezone of every timestamp.
pub const UTC: &str = "UTC";

/// Item field of the `vector` column.
#[must_use]
pub fn vector_item_field() -> FieldRef {
    Arc::new(Field::new("item", DataType::Float32, false))
}

/// `fixed_size_list<float32>[dim]`.
#[must_use]
pub fn vector_type(dim: i32) -> DataType {
    DataType::FixedSizeList(vector_item_field(), dim)
}

fn f(name: &str, dt: DataType, nullable: bool) -> Field {
    Field::new(name, dt, nullable)
}

fn schema(fields: Vec<Field>) -> SchemaRef {
    Arc::new(Schema::new(fields))
}

/// The schema of `table` in files of schema `version`, when it differs from
/// [`table_schema`]: versions 1 and 2 lack `created_by`, and version 1 also
/// lacks `state_note`.
#[must_use]
pub fn legacy_schema(table: &TableKind, version: &str) -> Option<SchemaRef> {
    let later: &[&str] = match version {
        SCHEMA_VERSION_V1 => &[STATE_NOTE_COLUMN, CREATED_BY_COLUMN],
        SCHEMA_VERSION_V2 => &[CREATED_BY_COLUMN],
        _ => return None,
    };
    let current = table_schema(table, None).ok()?;
    let fields: Fields = current
        .fields()
        .iter()
        .filter(|f| !later.contains(&f.name().as_str()))
        .cloned()
        .collect();
    (fields.len() < current.fields().len()).then(|| Arc::new(Schema::new(fields)))
}

/// Checks that `schema` is the schema of `table` in a file of schema
/// `version`: the current schema for version 3, [`legacy_schema`] (or the
/// current schema where it did not change) for versions 1 and 2.
///
/// # Errors
///
/// [`CanonicalError::Corrupt`] if `version` is not accepted, and
/// [`CanonicalError::Schema`] on the first difference.
pub fn check_versioned_schema(table: &TableKind, version: &str, schema: &Schema) -> Result<()> {
    check_schema_version(version)?;
    if let Some(legacy) = legacy_schema(table, version) {
        return check_fields(table, &legacy, schema, true);
    }
    check_schema(table, schema)
}

/// `vectors.<space>` (§5.8) for vectors of `dim` dimensions.
///
/// Unlike the fixed tables this schema depends on `dim`, so it is built per
/// call rather than cached; a cache keyed by dimension would need a global
/// lock for a few small allocations.
///
/// # Errors
///
/// [`CanonicalError::InvalidInput`] if `dim` is 0 or exceeds `i32::MAX`.
pub fn vectors_schema(dim: usize) -> Result<SchemaRef> {
    let dim = i32::try_from(dim)
        .ok()
        .filter(|d| *d > 0)
        .ok_or_else(|| CanonicalError::invalid(format!("invalid vector dimension {dim}")))?;
    Ok(schema(vec![
        f("version_id", DataType::UInt64, false),
        f("seq", DataType::UInt32, false),
        f(VECTOR_COLUMN, vector_type(dim), false),
    ]))
}

/// Name of the dictionary-encoded text column of `wal`.
pub const WAL_RECORD_TYPE_COLUMN: &str = "record_type";

/// `dictionary<int8, utf8>`, the type of the `wal` dictionary columns.
#[must_use]
pub fn wal_dictionary_type() -> DataType {
    DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8))
}

/// A write-ahead log entry `wal/<wal_id>.parquet` (spec 02 §5.18, schema
/// version 2).
#[must_use]
pub fn wal_schema() -> SchemaRef {
    static SCHEMA: LazyLock<SchemaRef> = LazyLock::new(|| {
        schema(vec![
            f("wal_seq", DataType::UInt32, false),
            f("tx", DataType::UInt64, false),
            f("batch_id", DataType::Utf8, false),
            f(WAL_RECORD_TYPE_COLUMN, wal_dictionary_type(), false),
            f("entity_id", DataType::UInt64, false),
            f("payload_jcs", DataType::Utf8, false),
            f(TEXT_COLUMN, DataType::Utf8, true),
            f("vector_space", wal_dictionary_type(), true),
            f(VECTOR_COLUMN, DataType::List(vector_item_field()), true),
        ])
    });
    SCHEMA.clone()
}

/// The canonical schema of `table`. `vector_dim` is required for
/// [`TableKind::Vectors`] and ignored otherwise.
///
/// Fixed tables return a shared, lazily built [`SchemaRef`] (a reference
/// count increment, no allocation).
///
/// # Errors
///
/// [`CanonicalError::InvalidInput`] if `table` is a vector table and
/// `vector_dim` is missing or invalid.
pub fn table_schema(table: &TableKind, vector_dim: Option<usize>) -> Result<SchemaRef> {
    Ok(match table {
        TableKind::Nodes => NodeRow::schema(),
        TableKind::UriAliases => UriAliasRow::schema(),
        TableKind::NodeState => NodeStateRow::schema(),
        TableKind::Versions => VersionRow::schema(),
        TableKind::TextBlocks => TextBlockRow::schema(),
        TableKind::VersionState => VersionStateRow::schema(),
        TableKind::Passages => PassageRow::schema(),
        TableKind::Vectors(_) => {
            vectors_schema(vector_dim.ok_or_else(|| {
                CanonicalError::invalid("a vector table schema needs a dimension")
            })?)?
        }
        TableKind::Edges => EdgeRow::schema(),
        TableKind::EdgeState => EdgeStateRow::schema(),
        TableKind::Mentions => MentionRow::schema(),
        TableKind::MentionState => MentionStateRow::schema(),
        TableKind::Reviews => ReviewRow::schema(),
        TableKind::AclSets => AclSetRow::schema(),
        TableKind::Erasures => ErasureRow::schema(),
        TableKind::Withdrawals => WithdrawalRow::schema(),
        TableKind::Changes => ChangeRow::schema(),
        TableKind::Wal => wal_schema(),
    })
}

/// The dimension of the `vector` column of a `vectors.<space>` schema.
#[must_use]
pub fn vector_dim_of(schema: &Schema) -> Option<usize> {
    match schema.field_with_name(VECTOR_COLUMN).ok()?.data_type() {
        DataType::FixedSizeList(_, d) => usize::try_from(*d).ok(),
        _ => None,
    }
}

/// Checks that `schema` is exactly the canonical schema of `table`: same
/// field names, order, types and nullability.
///
/// # Errors
///
/// [`CanonicalError::Schema`] on the first difference, and
/// [`CanonicalError::InvalidInput`] if a vector schema has an invalid
/// dimension.
pub fn check_schema(table: &TableKind, schema: &Schema) -> Result<()> {
    let dim = match table {
        TableKind::Vectors(_) => Some(vector_dim_of(schema).ok_or_else(|| {
            CanonicalError::schema(format!("{table}: missing fixed-size-list `vector` column"))
        })?),
        _ => None,
    };
    let expected = table_schema(table, dim)?;
    check_fields(table, &expected, schema, true)
}

/// Compares field names and types (and optionally top-level nullability).
pub(crate) fn check_fields(
    table: &TableKind,
    expected: &Schema,
    actual: &Schema,
    nullability: bool,
) -> Result<()> {
    if expected.fields().len() != actual.fields().len() {
        return Err(CanonicalError::schema(format!(
            "{table}: expected {} columns, found {}",
            expected.fields().len(),
            actual.fields().len()
        )));
    }
    for (e, a) in expected.fields().iter().zip(actual.fields().iter()) {
        if e.name() != a.name()
            || e.data_type() != a.data_type()
            || (nullability && e.is_nullable() != a.is_nullable())
        {
            return Err(CanonicalError::schema(format!(
                "{table}: expected column {} {} (nullable: {}), found {} {} (nullable: {})",
                e.name(),
                e.data_type(),
                e.is_nullable(),
                a.name(),
                a.data_type(),
                a.is_nullable()
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_table_has_a_schema() {
        for t in TableKind::FIXED {
            let s = table_schema(&t, None).unwrap();
            check_schema(&t, &s).unwrap();
        }
        let v = TableKind::vectors("default").unwrap();
        assert!(table_schema(&v, None).is_err());
        let s = table_schema(&v, Some(768)).unwrap();
        assert_eq!(vector_dim_of(&s), Some(768));
        check_schema(&v, &s).unwrap();
        assert!(vectors_schema(0).is_err());
        assert!(check_schema(&TableKind::Nodes, &EdgeRow::schema()).is_err());
    }

    #[test]
    fn wal_schema_is_frozen() {
        let s = table_schema(&TableKind::Wal, None).unwrap();
        check_schema(&TableKind::Wal, &s).unwrap();
        let cols: Vec<(&str, &DataType, bool)> = s
            .fields()
            .iter()
            .map(|f| (f.name().as_str(), f.data_type(), f.is_nullable()))
            .collect();
        let dict = wal_dictionary_type();
        let list = DataType::List(vector_item_field());
        assert_eq!(
            cols,
            [
                ("wal_seq", &DataType::UInt32, false),
                ("tx", &DataType::UInt64, false),
                ("batch_id", &DataType::Utf8, false),
                ("record_type", &dict, false),
                ("entity_id", &DataType::UInt64, false),
                ("payload_jcs", &DataType::Utf8, false),
                ("text", &DataType::Utf8, true),
                ("vector_space", &dict, true),
                ("vector", &list, true),
            ]
        );
        assert!(!vector_item_field().is_nullable());
        assert!(check_schema(&TableKind::Wal, &ChangeRow::schema()).is_err());
    }

    #[test]
    fn state_note_is_last_and_v1_lacks_it() {
        for (t, v2, v1) in [
            (
                TableKind::VersionState,
                VersionStateRow::schema(),
                legacy_schema(&TableKind::VersionState, "1").unwrap(),
            ),
            (
                TableKind::EdgeState,
                EdgeStateRow::schema(),
                legacy_schema(&TableKind::EdgeState, "1").unwrap(),
            ),
        ] {
            assert_eq!(v2.fields().len(), v1.fields().len() + 1);
            let last = v2.fields().last().unwrap();
            assert_eq!(last.name(), STATE_NOTE_COLUMN);
            assert!(last.is_nullable());
            for (a, b) in v1.fields().iter().zip(v2.fields().iter()) {
                assert_eq!(a, b);
            }
            check_versioned_schema(&t, "3", &v2).unwrap();
            check_versioned_schema(&t, "2", &v2).unwrap();
            check_versioned_schema(&t, "1", &v1).unwrap();
            assert!(check_versioned_schema(&t, "1", &v2).is_err());
            assert!(check_versioned_schema(&t, "2", &v1).is_err());
            assert!(matches!(
                check_versioned_schema(&t, "4", &v2),
                Err(CanonicalError::Corrupt(_))
            ));
        }
        check_versioned_schema(&TableKind::Nodes, "1", &NodeRow::schema()).unwrap();
        assert_eq!(SCHEMA_VERSION, "3");
    }

    #[test]
    fn erasure_targets_by_version() {
        for t in ["version", "edge", "mention"] {
            for v in ACCEPTED_SCHEMA_VERSIONS {
                check_erasure_target(v, t).unwrap();
            }
        }
        for t in ["node", "node_attrs"] {
            assert!(matches!(
                check_erasure_target("1", t),
                Err(CanonicalError::Corrupt(_))
            ));
            assert_eq!(check_erasure_target("2", t).unwrap().as_str(), t);
            assert_eq!(check_erasure_target("3", t).unwrap().as_str(), t);
        }
        for bad in ["bogus", "", "Node", "review"] {
            assert!(matches!(
                check_erasure_target("3", bad),
                Err(CanonicalError::Corrupt(_))
            ));
        }
        assert!(check_erasure_target("4", "version").is_err());
    }

    #[test]
    fn schema_versions() {
        for v in ["1", "2", "3"] {
            check_schema_version(v).unwrap();
        }
        for bad in ["", "0", "4", "1.0", " 1", "v2"] {
            assert!(matches!(
                check_schema_version(bad),
                Err(CanonicalError::Corrupt(_))
            ));
        }
    }

    #[test]
    fn created_by_is_last_and_v3_only() {
        for (t, v3, v2) in [
            (
                TableKind::Versions,
                VersionRow::schema(),
                legacy_schema(&TableKind::Versions, "2").unwrap(),
            ),
            (
                TableKind::Edges,
                EdgeRow::schema(),
                legacy_schema(&TableKind::Edges, "2").unwrap(),
            ),
            (
                TableKind::Mentions,
                MentionRow::schema(),
                legacy_schema(&TableKind::Mentions, "2").unwrap(),
            ),
        ] {
            assert_eq!(v3.fields().len(), v2.fields().len() + 1);
            let last = v3.fields().last().unwrap();
            assert_eq!(last.name(), CREATED_BY_COLUMN);
            assert_eq!(last.data_type(), &DataType::Utf8);
            assert!(last.is_nullable());
            for (a, b) in v2.fields().iter().zip(v3.fields().iter()) {
                assert_eq!(a, b);
            }
            check_versioned_schema(&t, "3", &v3).unwrap();
            check_versioned_schema(&t, "2", &v2).unwrap();
            check_versioned_schema(&t, "1", &v2).unwrap();
            assert!(check_versioned_schema(&t, "2", &v3).is_err());
            assert!(check_versioned_schema(&t, "3", &v2).is_err());
            assert_eq!(legacy_schema(&t, "1"), Some(v2));
        }
        assert_eq!(legacy_schema(&TableKind::Nodes, "1"), None);
        assert_eq!(legacy_schema(&TableKind::VersionState, "2"), None);
    }

    #[test]
    fn edge_state_mirrors_version_state() {
        let v = VersionStateRow::schema();
        let e = EdgeStateRow::schema();
        assert_eq!(e.field(0).name(), "edge_id");
        assert_eq!(e.fields().len(), v.fields().len() + 1);
        let end = e.index_of("end_asserted_at").unwrap();
        assert_eq!(end, v.index_of("asserted_at").unwrap() + 1);
        assert_eq!(e.field(end).data_type(), &DataType::Date32);
        assert!(e.field(end).is_nullable());
        for i in 1..v.fields().len() {
            let j = if i < end { i } else { i + 1 };
            assert_eq!(v.field(i), e.field(j));
        }
    }

    #[test]
    fn tritemporal_columns() {
        let v = VersionRow::schema();
        let void = v.field_with_name("void").unwrap();
        assert_eq!(void.data_type(), &DataType::Boolean);
        assert!(!void.is_nullable());
        for s in [VersionStateRow::schema(), EdgeStateRow::schema()] {
            let a = s.field_with_name("asserted_at").unwrap();
            assert_eq!(a.data_type(), &DataType::Date32);
            assert!(a.is_nullable());
            let c = s.field_with_name("correction").unwrap();
            assert_eq!(c.data_type(), &DataType::Utf8);
            assert!(c.is_nullable());
        }
    }
}
