//! Arrow schemas of the canonical tables (spec 02 §5, spec 03 §9).
//!
//! Field names, types and nullability are normative. Shared shapes:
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

use arrow::datatypes::{DataType, Field, FieldRef, Fields, Schema, SchemaRef, TimeUnit};

use normadb_types::TargetType;

use crate::error::{CanonicalError, Result};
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

/// `timestamp[us, UTC]`.
#[must_use]
pub fn timestamp_type() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, Some(UTC.into()))
}

/// The fields of the `span` struct.
#[must_use]
pub fn span_fields() -> Fields {
    Fields::from(vec![
        Field::new("version_id", DataType::UInt64, false),
        Field::new("byte_start", DataType::UInt32, false),
        Field::new("byte_len", DataType::UInt32, false),
    ])
}

/// The `span` struct type.
#[must_use]
pub fn span_type() -> DataType {
    DataType::Struct(span_fields())
}

/// The fields of the `source` struct (spec 01 §10).
#[must_use]
pub fn source_fields() -> Fields {
    Fields::from(vec![
        Field::new("uri", DataType::Utf8, false),
        Field::new("locator", DataType::Utf8, true),
        Field::new("retrieved_at", timestamp_type(), true),
        Field::new("sha256", DataType::FixedSizeBinary(32), true),
        Field::new("producer", DataType::Utf8, false),
        Field::new("producer_version", DataType::Utf8, true),
    ])
}

/// The `source` struct type.
#[must_use]
pub fn source_type() -> DataType {
    DataType::Struct(source_fields())
}

/// The entry fields of an `attrs` map: `key` and `value`, both non-null.
#[must_use]
pub fn map_entry_fields() -> Fields {
    Fields::from(vec![
        Field::new("key", DataType::Utf8, false),
        Field::new("value", DataType::Utf8, false),
    ])
}

/// The entries field of an `attrs` map.
#[must_use]
pub fn map_entries_field() -> FieldRef {
    Arc::new(Field::new(
        "key_value",
        DataType::Struct(map_entry_fields()),
        false,
    ))
}

/// `map<string, string>`.
#[must_use]
pub fn attrs_type() -> DataType {
    DataType::Map(map_entries_field(), false)
}

/// Item field of `list<string>` columns.
#[must_use]
pub fn utf8_item_field() -> FieldRef {
    Arc::new(Field::new("item", DataType::Utf8, false))
}

/// Item field of `list<span>` columns.
#[must_use]
pub fn span_item_field() -> FieldRef {
    Arc::new(Field::new("item", span_type(), false))
}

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

macro_rules! cached_schema {
    ($(#[$m:meta])* $name:ident, $body:expr) => {
        $(#[$m])*
        #[must_use]
        pub fn $name() -> SchemaRef {
            static S: LazyLock<SchemaRef> = LazyLock::new(|| $body);
            S.clone()
        }
    };
}

cached_schema!(
    /// `nodes` (§5.1).
    nodes_schema,
    schema(vec![
        f("node_id", DataType::UInt32, false),
        f("uri", DataType::Utf8, false),
        f("kind", DataType::Utf8, false),
        f("scope", DataType::Utf8, false),
        f("attrs", attrs_type(), true),
        f("created_tx", DataType::UInt64, false),
    ])
);

cached_schema!(
    /// `uri_aliases` (§5.2).
    uri_aliases_schema,
    schema(vec![
        f("uri", DataType::Utf8, false),
        f("node_id", DataType::UInt32, false),
        f("created_tx", DataType::UInt64, false),
    ])
);

cached_schema!(
    /// `node_state` (§5.3).
    node_state_schema,
    schema(vec![
        f("node_id", DataType::UInt32, false),
        f("tx", DataType::UInt64, false),
        f("redirect_to", DataType::UInt32, true),
        f("batch_id", DataType::Utf8, false),
    ])
);

cached_schema!(
    /// `versions` (§5.4).
    versions_schema,
    schema(vec![
        f("version_id", DataType::UInt64, false),
        f("node_id", DataType::UInt32, false),
        f("variant", DataType::Utf8, false),
        f("title", DataType::Utf8, true),
        f("text_len", DataType::UInt32, false),
        f("text_sha256", DataType::FixedSizeBinary(32), false),
        f("attrs", attrs_type(), true),
        f("evidence", DataType::List(span_item_field()), true),
        f("source", source_type(), false),
        f("void", DataType::Boolean, false),
        f("created_tx", DataType::UInt64, false),
        f(CREATED_BY_COLUMN, DataType::Utf8, true),
    ])
);

cached_schema!(
    /// `text_blocks` (§5.5).
    text_blocks_schema,
    schema(vec![
        f("version_id", DataType::UInt64, false),
        f("block_no", DataType::UInt32, false),
        f("byte_offset", DataType::UInt32, false),
        f(TEXT_COLUMN, DataType::Utf8, false),
    ])
);

/// Columns of `version_state` (§5.6) and `edge_state` (§5.10). `asserted_at`
/// is `null` when unknown; `end_asserted_at` (edges only) is `null` when
/// there is none; `state_note` (schema version 2) is the last column.
fn item_state_schema(id: &str, end_asserted_at: bool) -> SchemaRef {
    let mut fields = item_state_fields(id, end_asserted_at);
    fields.push(f(STATE_NOTE_COLUMN, DataType::Utf8, true));
    schema(fields)
}

/// The schema version 1 columns of `version_state` and `edge_state`.
fn item_state_fields(id: &str, end_asserted_at: bool) -> Vec<Field> {
    let mut fields = vec![
        f(id, DataType::UInt64, false),
        f("tx", DataType::UInt64, false),
        f("valid_from", DataType::Date32, false),
        f("valid_to", DataType::Date32, false),
        f("asserted_at", DataType::Date32, true),
    ];
    if end_asserted_at {
        fields.push(f("end_asserted_at", DataType::Date32, true));
    }
    fields.extend([
        f("lifecycle", DataType::UInt8, false),
        f("tier", DataType::Utf8, false),
        f("flags", DataType::UInt32, false),
        f("acl_set_id", DataType::UInt32, false),
        f("correction", DataType::Utf8, true),
        f("batch_id", DataType::Utf8, false),
    ]);
    fields
}

cached_schema!(
    /// `version_state` as written by schema version 1 (no `state_note`).
    version_state_schema_v1,
    schema(item_state_fields("version_id", false))
);

cached_schema!(
    /// `edge_state` as written by schema version 1 (no `state_note`).
    edge_state_schema_v1,
    schema(item_state_fields("edge_id", true))
);

/// `schema` without its trailing `created_by` column.
fn without_created_by(schema: &SchemaRef) -> SchemaRef {
    let fields: Vec<Field> = schema
        .fields()
        .iter()
        .filter(|f| f.name() != CREATED_BY_COLUMN)
        .map(|f| f.as_ref().clone())
        .collect();
    Arc::new(Schema::new(fields))
}

cached_schema!(
    /// `versions` as written by schema versions 1 and 2 (no `created_by`).
    versions_schema_v2,
    without_created_by(&versions_schema())
);

cached_schema!(
    /// `edges` as written by schema versions 1 and 2 (no `created_by`).
    edges_schema_v2,
    without_created_by(&edges_schema())
);

cached_schema!(
    /// `mentions` as written by schema versions 1 and 2 (no `created_by`).
    mentions_schema_v2,
    without_created_by(&mentions_schema())
);

/// The schema of `table` in files of schema `version`, when it differs from
/// [`table_schema`]: versions 1 and 2 lack `created_by`, and version 1 also
/// lacks `state_note`.
#[must_use]
pub fn legacy_schema(table: &TableKind, version: &str) -> Option<SchemaRef> {
    if version == SCHEMA_VERSION_V3 {
        return None;
    }
    match table {
        TableKind::Versions => Some(versions_schema_v2()),
        TableKind::Edges => Some(edges_schema_v2()),
        TableKind::Mentions => Some(mentions_schema_v2()),
        TableKind::VersionState if version == SCHEMA_VERSION_V1 => Some(version_state_schema_v1()),
        TableKind::EdgeState if version == SCHEMA_VERSION_V1 => Some(edge_state_schema_v1()),
        _ => None,
    }
}

/// Every older schema of `table` that a reader accepts, besides the
/// current one.
#[must_use]
pub fn legacy_schemas(table: &TableKind) -> Vec<SchemaRef> {
    let mut out: Vec<SchemaRef> = Vec::new();
    for v in [SCHEMA_VERSION_V1, SCHEMA_VERSION_V2] {
        if let Some(s) = legacy_schema(table, v) {
            if !out.iter().any(|o| o == &s) {
                out.push(s);
            }
        }
    }
    out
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

cached_schema!(
    /// `version_state` (§5.6).
    version_state_schema,
    item_state_schema("version_id", false)
);

cached_schema!(
    /// `passages` (§5.7).
    passages_schema,
    schema(vec![
        f("version_id", DataType::UInt64, false),
        f("seq", DataType::UInt32, false),
        f("byte_start", DataType::UInt32, false),
        f("byte_len", DataType::UInt32, false),
    ])
);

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

cached_schema!(
    /// `edges` (§5.9).
    edges_schema,
    schema(vec![
        f("edge_id", DataType::UInt64, false),
        f("kind", DataType::Utf8, false),
        f("src_node", DataType::UInt32, false),
        f("dst_node", DataType::UInt32, true),
        f("dst_mention", DataType::UInt64, true),
        f("severity", DataType::UInt8, false),
        f("evidence", span_type(), true),
        f("target_span", span_type(), true),
        f("attrs", attrs_type(), true),
        f("source", source_type(), false),
        f("created_tx", DataType::UInt64, false),
        f(CREATED_BY_COLUMN, DataType::Utf8, true),
    ])
);

cached_schema!(
    /// `edge_state` (§5.10).
    edge_state_schema,
    item_state_schema("edge_id", true)
);

cached_schema!(
    /// `mentions` (§5.11).
    mentions_schema,
    schema(vec![
        f("mention_id", DataType::UInt64, false),
        f("span", span_type(), false),
        f("surface", DataType::Utf8, false),
        f("expected_kind", DataType::Utf8, true),
        f("source", source_type(), false),
        f("created_tx", DataType::UInt64, false),
        f(CREATED_BY_COLUMN, DataType::Utf8, true),
    ])
);

cached_schema!(
    /// `mention_state` (§5.12).
    mention_state_schema,
    schema(vec![
        f("mention_id", DataType::UInt64, false),
        f("tx", DataType::UInt64, false),
        f("node_id", DataType::UInt32, true),
        f("lifecycle", DataType::UInt8, false),
        f("confidence", DataType::UInt16, false),
        f("batch_id", DataType::Utf8, false),
    ])
);

cached_schema!(
    /// `reviews` (§5.13).
    reviews_schema,
    schema(vec![
        f("review_id", DataType::UInt64, false),
        f("target_type", DataType::Utf8, false),
        f("target_id", DataType::UInt64, false),
        f("principal", DataType::Utf8, false),
        f("principal_class", DataType::Utf8, false),
        f("verdict", DataType::Utf8, false),
        f("tier", DataType::Utf8, true),
        f("note", DataType::Utf8, true),
        f("tx", DataType::UInt64, false),
    ])
);

cached_schema!(
    /// `acl_sets` (§5.14).
    acl_sets_schema,
    schema(vec![
        f("acl_set_id", DataType::UInt32, false),
        f("allow", DataType::List(utf8_item_field()), false),
        f("deny", DataType::List(utf8_item_field()), false),
        f("created_tx", DataType::UInt64, false),
    ])
);

cached_schema!(
    /// `erasures` (§5.15).
    erasures_schema,
    schema(vec![
        f("target_type", DataType::Utf8, false),
        f("target_id", DataType::UInt64, false),
        f("tx", DataType::UInt64, false),
        f("reason", DataType::Utf8, false),
        f("principal", DataType::Utf8, false),
    ])
);

cached_schema!(
    /// `withdrawals` (§5.16).
    withdrawals_schema,
    schema(vec![
        f("batch_id", DataType::Utf8, false),
        f("tx", DataType::UInt64, false),
        f("principal", DataType::Utf8, false),
        f("reason", DataType::Utf8, false),
        f("purge", DataType::Boolean, false),
    ])
);

cached_schema!(
    /// The change log `changes/<tx>.parquet` (spec 03 §9).
    changes_schema,
    schema(vec![
        f("tx", DataType::UInt64, false),
        f("seq", DataType::UInt32, false),
        f("op", DataType::Utf8, false),
        f("entity", DataType::Utf8, false),
        f("id", DataType::UInt64, false),
        f("uri", DataType::Utf8, true),
        f("batch_id", DataType::Utf8, false),
        f("cause", DataType::Utf8, false),
    ])
);

/// Name of the dictionary-encoded text column of `wal`.
pub const WAL_RECORD_TYPE_COLUMN: &str = "record_type";

/// `dictionary<int8, utf8>`, the type of the `wal` dictionary columns.
#[must_use]
pub fn wal_dictionary_type() -> DataType {
    DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8))
}

cached_schema!(
    /// A write-ahead log entry `wal/<wal_id>.parquet` (spec 02 §5.18,
    /// schema version 2).
    wal_schema,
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
);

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
        TableKind::Nodes => nodes_schema(),
        TableKind::UriAliases => uri_aliases_schema(),
        TableKind::NodeState => node_state_schema(),
        TableKind::Versions => versions_schema(),
        TableKind::TextBlocks => text_blocks_schema(),
        TableKind::VersionState => version_state_schema(),
        TableKind::Passages => passages_schema(),
        TableKind::Vectors(_) => {
            vectors_schema(vector_dim.ok_or_else(|| {
                CanonicalError::invalid("a vector table schema needs a dimension")
            })?)?
        }
        TableKind::Edges => edges_schema(),
        TableKind::EdgeState => edge_state_schema(),
        TableKind::Mentions => mentions_schema(),
        TableKind::MentionState => mention_state_schema(),
        TableKind::Reviews => reviews_schema(),
        TableKind::AclSets => acl_sets_schema(),
        TableKind::Erasures => erasures_schema(),
        TableKind::Withdrawals => withdrawals_schema(),
        TableKind::Changes => changes_schema(),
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
        assert!(check_schema(&TableKind::Nodes, &edges_schema()).is_err());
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
        assert!(check_schema(&TableKind::Wal, &changes_schema()).is_err());
    }

    #[test]
    fn state_note_is_last_and_v1_lacks_it() {
        for (t, v2, v1) in [
            (
                TableKind::VersionState,
                version_state_schema(),
                version_state_schema_v1(),
            ),
            (
                TableKind::EdgeState,
                edge_state_schema(),
                edge_state_schema_v1(),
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
        check_versioned_schema(&TableKind::Nodes, "1", &nodes_schema()).unwrap();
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
            (TableKind::Versions, versions_schema(), versions_schema_v2()),
            (TableKind::Edges, edges_schema(), edges_schema_v2()),
            (TableKind::Mentions, mentions_schema(), mentions_schema_v2()),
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
            assert_eq!(legacy_schemas(&t), vec![v2]);
        }
        assert!(legacy_schemas(&TableKind::Nodes).is_empty());
        assert_eq!(
            legacy_schemas(&TableKind::VersionState),
            vec![version_state_schema_v1()]
        );
    }

    #[test]
    fn edge_state_mirrors_version_state() {
        let v = version_state_schema();
        let e = edge_state_schema();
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
        let v = versions_schema();
        let void = v.field_with_name("void").unwrap();
        assert_eq!(void.data_type(), &DataType::Boolean);
        assert!(!void.is_nullable());
        for s in [version_state_schema(), edge_state_schema()] {
            let a = s.field_with_name("asserted_at").unwrap();
            assert_eq!(a.data_type(), &DataType::Date32);
            assert!(a.is_nullable());
            let c = s.field_with_name("correction").unwrap();
            assert_eq!(c.data_type(), &DataType::Utf8);
            assert!(c.is_nullable());
        }
    }
}
