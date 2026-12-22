//! Conversions between logical rows ([`crate::rows`]) and Arrow record
//! batches with the canonical schemas ([`crate::schema`]).
//!
//! * [`rows_to_batch`] / [`batch_to_rows`] handle every fixed-schema table
//!   through the [`CanonicalRow`] trait, from one list of columns per table;
//! * [`vector_rows_to_batch`] / [`batch_to_vector_rows`] handle
//!   `vectors.<space>`, whose schema depends on the dimension.
//!
//! Writing rejects rows that break a structural rule of spec 02 §5
//! ([`CanonicalError::InvalidInput`]); reading reports the same breaks, zero
//! IDs, unexpected nulls and unknown lifecycle codes as
//! [`CanonicalError::Corrupt`].

use std::sync::{Arc, LazyLock};

use arrow::array::{new_null_array, Array, ArrayRef, FixedSizeListArray, Float32Array};
use arrow::datatypes::{Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use normadb_types::VersionId;

use crate::columns::{check_nulls, columns, downcast, Cell, Columns};
use crate::error::{CanonicalError, Result};
use crate::rows::{
    AclSetRow, ChangeRow, EdgeRow, EdgeStateRow, ErasureRow, MentionRow, MentionStateRow, NodeRow,
    NodeStateRow, PassageRow, ReviewRow, TextBlockRow, UriAliasRow, VectorRow, VersionRow,
    VersionStateRow, WithdrawalRow,
};
use crate::schema::{
    check_fields, legacy_schema, vector_dim_of, vector_item_field, vectors_schema,
    ACCEPTED_SCHEMA_VERSIONS,
};
use crate::table::TableKind;

/// A logical row type of a fixed-schema canonical table.
pub trait CanonicalRow: Columns {
    /// The table this row belongs to.
    fn table() -> TableKind;

    /// The canonical Arrow schema of the table.
    fn schema() -> SchemaRef;

    /// Checks the structural rules of spec 02 §5 that column types do not
    /// express.
    ///
    /// # Errors
    ///
    /// A message naming the broken rule.
    fn check(&self) -> std::result::Result<(), String> {
        Ok(())
    }
}

macro_rules! tables {
    ($($table:ident: $row:ident $columns:tt $(check $check:path)?;)+) => {$(
        columns!($row $columns);

        impl CanonicalRow for $row {
            fn table() -> TableKind {
                TableKind::$table
            }

            fn schema() -> SchemaRef {
                static SCHEMA: LazyLock<SchemaRef> =
                    LazyLock::new(|| Arc::new(Schema::new($row::fields())));
                SCHEMA.clone()
            }

            $(fn check(&self) -> std::result::Result<(), String> {
                $check(self)
            })?
        }
    )+};
}

tables! {
    Nodes: NodeRow { node_id, uri, kind, scope, attrs, created_tx };
    UriAliases: UriAliasRow { uri, node_id, created_tx };
    NodeState: NodeStateRow { node_id, tx, redirect_to, batch_id };
    Versions: VersionRow {
        version_id, node_id, variant, title, text_len, text_sha256, attrs, evidence, source, void,
        created_tx, created_by,
    };
    TextBlocks: TextBlockRow { version_id, block_no, byte_offset, text } check TextBlockRow::check;
    VersionState: VersionStateRow {
        version_id, tx, valid_from, valid_to, asserted_at, lifecycle, tier, flags, acl_set_id,
        correction, batch_id, state_note,
    };
    Passages: PassageRow { version_id, seq, byte_start, byte_len };
    Edges: EdgeRow {
        edge_id, kind, src_node, dst_node, dst_mention, severity, evidence, target_span, attrs,
        source, created_tx, created_by,
    } check EdgeRow::check;
    EdgeState: EdgeStateRow {
        edge_id, tx, valid_from, valid_to, asserted_at, end_asserted_at, lifecycle, tier, flags,
        acl_set_id, correction, batch_id, state_note,
    };
    Mentions: MentionRow {
        mention_id, span, surface, expected_kind, source, created_tx, created_by,
    };
    MentionState: MentionStateRow { mention_id, tx, node_id, lifecycle, confidence, batch_id };
    Reviews: ReviewRow {
        review_id, target_type, target_id, principal, principal_class, verdict, tier, note, tx,
    } check ReviewRow::check;
    AclSets: AclSetRow { acl_set_id, allow, deny, created_tx } check AclSetRow::check;
    Erasures: ErasureRow { target_type, target_id, tx, reason, principal } check ErasureRow::check;
    Withdrawals: WithdrawalRow { batch_id, tx, principal, reason, purge };
    Changes: ChangeRow { tx, seq, op, entity, id, uri, batch_id, cause };
}

/// Converts rows to one record batch with the canonical schema.
///
/// # Errors
///
/// [`CanonicalError::InvalidInput`] if a row breaks a structural rule of
/// spec 02 §5 (for example an oversized text block, an edge with both or
/// neither target, or unsorted ACL labels), and [`CanonicalError::Arrow`] if
/// Arrow rejects the assembled columns.
pub fn rows_to_batch<R: CanonicalRow>(rows: &[R]) -> Result<RecordBatch> {
    let table = R::table();
    for row in rows {
        row.check()
            .map_err(|e| CanonicalError::invalid(format!("{table}: {e}")))?;
    }
    let columns = R::arrays(rows.iter().map(Some))?;
    Ok(RecordBatch::try_new(R::schema(), columns)?)
}

/// Converts a record batch with the canonical schema back to rows. A column
/// that an older schema version lacks is read as null.
///
/// # Errors
///
/// [`CanonicalError::Schema`] if the batch's fields differ from the canonical
/// schema of `R`'s table, and [`CanonicalError::Corrupt`] if a value breaks
/// the spec (zero IDs, unexpected nulls, unknown lifecycle codes, …).
pub fn batch_to_rows<R: CanonicalRow>(batch: &RecordBatch) -> Result<Vec<R>> {
    let table = R::table();
    let schema = R::schema();
    if let Err(e) = check_fields(&table, &schema, batch.schema_ref(), false) {
        let legacy = ACCEPTED_SCHEMA_VERSIONS
            .iter()
            .filter_map(|version| legacy_schema(&table, version))
            .any(|l| check_fields(&table, &l, batch.schema_ref(), false).is_ok());
        if !legacy {
            return Err(e);
        }
    }
    let columns: Vec<ArrayRef> = schema
        .fields()
        .iter()
        .map(|field| match batch.column_by_name(field.name()) {
            Some(column) => column.clone(),
            None => new_null_array(field.data_type(), batch.num_rows()),
        })
        .collect();
    check_nulls(schema.fields(), &columns, 0)?;
    let read = R::row_reader(&columns)?;
    let mut rows = Vec::with_capacity(batch.num_rows());
    for i in 0..batch.num_rows() {
        let row = read(i)?;
        row.check()
            .map_err(|e| CanonicalError::corrupt(format!("{table}: {e}")))?;
        rows.push(row);
    }
    Ok(rows)
}

/// Converts rows of `batches` (e.g. a scan result) to rows.
///
/// # Errors
///
/// As [`batch_to_rows`], for the first batch that fails.
pub fn batches_to_rows<R: CanonicalRow>(batches: &[RecordBatch]) -> Result<Vec<R>> {
    let total = batches
        .iter()
        .fold(0usize, |acc, b| acc.saturating_add(b.num_rows()));
    let mut out = Vec::with_capacity(total);
    for b in batches {
        out.extend(batch_to_rows::<R>(b)?);
    }
    Ok(out)
}

/// Converts vector rows to a `vectors.<space>` batch of dimension `dim`.
///
/// # Errors
///
/// [`CanonicalError::InvalidInput`] if `dim` is not a valid dimension or a
/// row's vector does not have `dim` elements, and [`CanonicalError::Arrow`]
/// if Arrow rejects the assembled columns.
pub fn vector_rows_to_batch(rows: &[VectorRow], dim: usize) -> Result<RecordBatch> {
    let schema = vectors_schema(dim)?;
    if let Some(bad) = rows.iter().find(|r| r.vector.len() != dim) {
        return Err(CanonicalError::invalid(format!(
            "vector of version {} seq {} has {} dimensions, expected {dim}",
            bad.version_id,
            bad.seq,
            bad.vector.len()
        )));
    }
    let total = rows
        .len()
        .checked_mul(dim)
        .ok_or_else(|| CanonicalError::invalid("vector table exceeds usize elements"))?;
    let mut exact_size_values_adopted_without_copy = Vec::with_capacity(total);
    for r in rows {
        exact_size_values_adopted_without_copy.extend_from_slice(&r.vector);
    }
    let values = Float32Array::from(exact_size_values_adopted_without_copy);
    let dim_i32 = i32::try_from(dim).map_err(|_| CanonicalError::invalid("dimension"))?;
    let vectors =
        FixedSizeListArray::try_new(vector_item_field(), dim_i32, Arc::new(values), None)?;
    let columns: Vec<ArrayRef> = vec![
        Cell::array(rows.iter().map(|r| Some(&r.version_id)))?,
        Cell::array(rows.iter().map(|r| Some(&r.seq)))?,
        Arc::new(vectors),
    ];
    Ok(RecordBatch::try_new(schema, columns)?)
}

/// Converts a `vectors.<space>` batch back to rows.
///
/// # Errors
///
/// [`CanonicalError::Schema`] if the batch is not a `vectors.<space>` batch,
/// and [`CanonicalError::Corrupt`] if it holds nulls, zero IDs or vector
/// offsets outside the values buffer.
pub fn batch_to_vector_rows(batch: &RecordBatch) -> Result<Vec<VectorRow>> {
    let table = TableKind::Vectors("*".into());
    let dim = vector_dim_of(batch.schema_ref())
        .ok_or_else(|| CanonicalError::schema("missing fixed-size-list `vector` column"))?;
    let schema = vectors_schema(dim)?;
    check_fields(&table, &schema, batch.schema_ref(), false)?;
    check_nulls(schema.fields(), batch.columns(), 0)?;
    let [version_id, seq, vector] = batch.columns() else {
        return Err(CanonicalError::schema("a vector table has three columns"));
    };
    let version_id = VersionId::reader("version_id", version_id)?;
    let seq = u32::reader("seq", seq)?;
    let vectors: &FixedSizeListArray = downcast("vector", vector)?;
    let values: &Float32Array = downcast("vector.item", vectors.values())?;
    if values.null_count() > 0 {
        return Err(CanonicalError::corrupt("vector contains null elements"));
    }
    let raw = values.values();
    let mut rows = Vec::with_capacity(batch.num_rows());
    for i in 0..batch.num_rows() {
        let start = usize::try_from(vectors.value_offset(i))
            .map_err(|_| CanonicalError::corrupt("negative vector offset"))?;
        rows.push(VectorRow {
            version_id: version_id(i)?,
            seq: seq(i)?,
            vector: raw
                .get(start..start.saturating_add(dim))
                .ok_or_else(|| CanonicalError::corrupt("vector out of bounds"))?
                .to_vec(),
        });
    }
    Ok(rows)
}
