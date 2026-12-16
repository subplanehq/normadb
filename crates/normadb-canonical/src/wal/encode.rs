use std::sync::Arc;

use arrow::array::{
    ArrayRef, Float32Builder, ListBuilder, RecordBatch, StringBuilder, StringDictionaryBuilder,
    UInt32Array, UInt64Array,
};
use arrow::datatypes::Int8Type;
use normadb_types::{DbId, SegmentId, Tx};
use serde_json::Value;

use crate::error::Result;
use crate::format::{CanonicalFormat, FileWriteMeta};
use crate::parquet_backend::ParquetFormat;
use crate::rows::VectorRow;
use crate::schema::{vector_item_field, wal_schema};
use crate::table::{validate_space, TableKind};

use super::fields::{invalid, jcs, vector_payload};
use super::record::WalRecord;
use super::{WalRecordType, WalTables, MAX_WAL_VECTOR_SPACES};

struct Encoder {
    tx: u64,
    seq: u32,
    wal_seq: Vec<u32>,
    txs: Vec<u64>,
    batch_id: StringBuilder,
    record_type: StringDictionaryBuilder<Int8Type>,
    entity_id: Vec<u64>,
    payload: StringBuilder,
    text: StringBuilder,
    vector_space: StringDictionaryBuilder<Int8Type>,
    vector: ListBuilder<Float32Builder>,
}

impl Encoder {
    fn new(tx: Tx, rows: usize) -> Self {
        Self {
            tx: tx.get(),
            seq: 0,
            wal_seq: Vec::with_capacity(rows),
            txs: Vec::with_capacity(rows),
            batch_id: StringBuilder::with_capacity(rows, 0),
            record_type: StringDictionaryBuilder::new(),
            entity_id: Vec::with_capacity(rows),
            payload: StringBuilder::with_capacity(rows, rows.saturating_mul(64)),
            text: StringBuilder::with_capacity(rows, 0),
            vector_space: StringDictionaryBuilder::new(),
            vector: ListBuilder::new(Float32Builder::new()).with_field(vector_item_field()),
        }
    }

    fn head(
        &mut self,
        t: WalRecordType,
        entity_id: u64,
        batch_id: &str,
        payload: &Value,
    ) -> Result<()> {
        self.wal_seq.push(self.seq);
        self.seq = self
            .seq
            .checked_add(1)
            .ok_or_else(|| invalid("more than u32::MAX rows"))?;
        self.txs.push(self.tx);
        self.batch_id.append_value(batch_id);
        self.record_type.append(t.as_str())?;
        self.entity_id.push(entity_id);
        self.payload.append_value(jcs(payload)?);
        Ok(())
    }

    fn push<R: WalRecord>(&mut self, rows: &[R]) -> Result<()> {
        for r in rows {
            self.head(R::TYPE, r.entity_id(), r.batch_id(), &r.payload()?)?;
            self.text.append_option(r.text());
            self.vector_space.append_null();
            self.vector.append_null();
        }
        Ok(())
    }

    fn push_vectors(&mut self, space: &str, rows: &[VectorRow]) -> Result<()> {
        validate_space(space)?;
        let dim = rows.first().map_or(0, |r| r.vector.len());
        for r in rows {
            if r.vector.is_empty() || r.vector.len() != dim {
                return Err(invalid(format!(
                    "vectors.{space}: every vector must have the same non-zero dimension"
                )));
            }
            if let Some(i) = r.vector.iter().position(|x| !x.is_finite()) {
                return Err(invalid(format!(
                    "vectors.{space}: version {} seq {} component {i} is not finite",
                    r.version_id, r.seq
                )));
            }
            self.head(
                WalRecordType::Vector,
                r.version_id.get(),
                "",
                &vector_payload(r),
            )?;
            self.text.append_null();
            self.vector_space.append(space)?;
            self.vector.values().append_slice(&r.vector);
            self.vector.append(true);
        }
        Ok(())
    }

    fn finish(mut self) -> Result<RecordBatch> {
        let columns: Vec<ArrayRef> = vec![
            Arc::new(UInt32Array::from(self.wal_seq)),
            Arc::new(UInt64Array::from(self.txs)),
            Arc::new(self.batch_id.finish()),
            Arc::new(self.record_type.finish()),
            Arc::new(UInt64Array::from(self.entity_id)),
            Arc::new(self.payload.finish()),
            Arc::new(self.text.finish()),
            Arc::new(self.vector_space.finish()),
            Arc::new(self.vector.finish()),
        ];
        Ok(RecordBatch::try_new(wal_schema(), columns)?)
    }
}

/// Encodes one WAL entry as a canonical Parquet file (`normadb.table =
/// "wal"`, `normadb.schema_version = "3"`, the `normadb.segment_id` of
/// `wal_id` and the `normadb.db_id` of `db_id`), in the profile of spec 02
/// §8. Every row's `tx` column holds `tx`. The same input always gives the
/// same bytes.
///
/// # Errors
///
/// [`CanonicalError::InvalidInput`](crate::error::CanonicalError::InvalidInput) if a vector space name is invalid, the
/// vectors of a space are empty or of different dimensions, a vector
/// component is not finite, an assertion day is `DAY_MAX`, an ACL set's
/// labels are not sorted and distinct, there are more than
/// [`MAX_WAL_VECTOR_SPACES`] vector spaces or more than `u32::MAX` rows; a
/// backend error if the file cannot be written.
pub fn encode_wal_parquet(
    db_id: DbId,
    wal_id: SegmentId,
    tx: Tx,
    tables: &WalTables,
) -> Result<Vec<u8>> {
    if tables.vectors.len() > MAX_WAL_VECTOR_SPACES {
        return Err(invalid(format!(
            "{} vector spaces; the limit is {MAX_WAL_VECTOR_SPACES}",
            tables.vectors.len()
        )));
    }
    let rows = tables.row_count();
    let mut e = Encoder::new(tx, rows);
    e.push(&tables.nodes)?;
    e.push(&tables.uri_aliases)?;
    e.push(&tables.node_state)?;
    e.push(&tables.versions)?;
    e.push(&tables.text_blocks)?;
    e.push(&tables.version_state)?;
    e.push(&tables.passages)?;
    for (space, vectors) in &tables.vectors {
        e.push_vectors(space, vectors)?;
    }
    e.push(&tables.edges)?;
    e.push(&tables.edge_state)?;
    e.push(&tables.mentions)?;
    e.push(&tables.mention_state)?;
    e.push(&tables.reviews)?;
    e.push(&tables.acl_sets)?;
    e.push(&tables.erasures)?;
    e.push(&tables.withdrawals)?;
    let batch = e.finish()?;
    let meta = FileWriteMeta::segment(TableKind::Wal, wal_id, db_id);
    let batches: &[RecordBatch] = if rows == 0 {
        &[]
    } else {
        std::slice::from_ref(&batch)
    };
    let bytes = ParquetFormat::new().write_table(&meta, wal_schema(), batches)?;
    Ok(bytes.to_vec())
}
