use std::collections::BTreeMap;

use arrow::array::{
    Array, DictionaryArray, Float32Array, ListArray, RecordBatch, StringArray, UInt32Array,
    UInt64Array,
};
use arrow::datatypes::Int8Type;
use bytes::Bytes;
use normadb_types::{DbId, SegmentId, Tx};
use serde_json::Value;

use crate::error::Result;
use crate::format::CanonicalFormat;
use crate::parquet_backend::ParquetFormat;
use crate::rows::VectorRow;
use crate::schema::{
    check_schema, CREATED_BY_COLUMN, SCHEMA_VERSION, SCHEMA_VERSION_KEY, SCHEMA_VERSION_V2,
};
use crate::table::{validate_space, TableKind, WAL_TABLE};

use super::fields::{corrupt, jcs, vector_payload, Fields};
use super::record::WalRecord;
use super::{WalRecordType, WalTables};

fn column<'a, T: Array + 'static>(batch: &'a RecordBatch, name: &str) -> Result<&'a T> {
    batch
        .column_by_name(name)
        .and_then(|c| c.as_any().downcast_ref::<T>())
        .ok_or_else(|| corrupt(format!("column `{name}` is missing or mistyped")))
}

fn dict_value<'a>(
    keys: &DictionaryArray<Int8Type>,
    values: &'a StringArray,
    i: usize,
    what: &str,
) -> Result<Option<&'a str>> {
    if keys.is_null(i) {
        return Ok(None);
    }
    let k = keys.keys().value(i);
    usize::try_from(k)
        .ok()
        .filter(|k| *k < values.len() && values.is_valid(*k))
        .map(|k| Some(values.value(k)))
        .ok_or_else(|| corrupt(format!("{what}: dictionary key {k} out of range")))
}

fn dict_values<'a>(keys: &'a DictionaryArray<Int8Type>, what: &str) -> Result<&'a StringArray> {
    keys.values()
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| corrupt(format!("{what}: dictionary values are not strings")))
}

/// Checks the key-value metadata of a WAL file; returns whether it is a
/// schema version 2 file, whose payloads lack `created_by`.
fn check_key_values(kv: &BTreeMap<String, String>) -> Result<bool> {
    let get = |k: &str| {
        kv.get(k)
            .map(String::as_str)
            .ok_or_else(|| corrupt(format!("missing key-value `{k}`")))
    };
    let table = get("normadb.table")?;
    if table != WAL_TABLE {
        return Err(corrupt(format!("normadb.table is {table:?}, not \"wal\"")));
    }
    let version = get(SCHEMA_VERSION_KEY)?;
    if version != SCHEMA_VERSION && version != SCHEMA_VERSION_V2 {
        return Err(corrupt(format!(
            "{SCHEMA_VERSION_KEY} is {version:?}, not {SCHEMA_VERSION:?} or {SCHEMA_VERSION_V2:?}"
        )));
    }
    SegmentId::from_hex(get("normadb.segment_id")?)
        .map_err(|e| corrupt(format!("normadb.segment_id: {e}")))?;
    DbId::parse(get("normadb.db_id")?).map_err(|e| corrupt(format!("normadb.db_id: {e}")))?;
    Ok(version == SCHEMA_VERSION_V2)
}

fn decode_record<R: WalRecord>(
    payload: &str,
    text: Option<String>,
    entity_id: u64,
    batch_id: &str,
    v2: bool,
) -> Result<R> {
    let what = R::TYPE.as_str();
    let has_text = text.is_some();
    if has_text != (R::TYPE == WalRecordType::TextBlock) {
        return Err(corrupt(format!(
            "{what}: text column is {}",
            if has_text { "set" } else { "null" }
        )));
    }
    let mut f = Fields::parse(payload, what)?;
    let legacy = v2 && R::HAS_CREATED_BY;
    if legacy
        && f.map
            .insert(CREATED_BY_COLUMN.to_owned(), Value::Null)
            .is_some()
    {
        return Err(corrupt(format!(
            "{what}: unknown field `{CREATED_BY_COLUMN}`"
        )));
    }
    let row = R::from_payload(&mut f, text)?;
    f.finish()?;
    if row.entity_id() != entity_id {
        return Err(corrupt(format!(
            "{what}: entity_id {entity_id} does not match the payload ({})",
            row.entity_id()
        )));
    }
    if row.batch_id() != batch_id {
        return Err(corrupt(format!(
            "{what}: batch_id column does not match the payload"
        )));
    }
    let mut canonical = row.payload().map_err(|e| corrupt(e.to_string()))?;
    if legacy {
        if let Value::Object(m) = &mut canonical {
            m.remove(CREATED_BY_COLUMN);
        }
    }
    if jcs(&canonical)? != payload {
        return Err(corrupt(format!(
            "{what}: payload is not the canonical encoding of its row"
        )));
    }
    Ok(row)
}

fn decode_vector(
    payload: &str,
    entity_id: u64,
    batch_id: &str,
    list: &ListArray,
    i: usize,
) -> Result<VectorRow> {
    if !batch_id.is_empty() {
        return Err(corrupt("vector: batch_id is not empty"));
    }
    if list.is_null(i) {
        return Err(corrupt("vector: null vector"));
    }
    let values = list.value(i);
    let floats = values
        .as_any()
        .downcast_ref::<Float32Array>()
        .ok_or_else(|| corrupt("vector: components are not float32"))?;
    if floats.null_count() != 0 {
        return Err(corrupt("vector: null component"));
    }
    let vector: Vec<f32> = floats.values().to_vec();
    if let Some(at) = vector.iter().position(|x| !x.is_finite()) {
        return Err(corrupt(format!("vector: component {at} is not finite")));
    }
    let mut f = Fields::parse(payload, "vector")?;
    let row = VectorRow {
        version_id: f.version_id("version_id")?,
        seq: f.u32("seq")?,
        vector,
    };
    f.finish()?;
    if row.version_id.get() != entity_id {
        return Err(corrupt("vector: entity_id does not match the payload"));
    }
    if jcs(&vector_payload(&row))? != payload {
        return Err(corrupt(
            "vector: payload is not the canonical encoding of its row",
        ));
    }
    Ok(row)
}

struct Cursor {
    next_seq: u32,
    tx: Option<u64>,
    last: Option<(WalRecordType, Option<String>)>,
}

impl Cursor {
    fn advance(&mut self, seq: u32, tx: u64, t: WalRecordType, space: Option<&str>) -> Result<()> {
        if seq != self.next_seq {
            return Err(corrupt(format!(
                "wal_seq {seq} where {} was expected",
                self.next_seq
            )));
        }
        self.next_seq = seq
            .checked_add(1)
            .ok_or_else(|| corrupt("wal_seq overflows u32"))?;
        if tx == 0 {
            return Err(corrupt("tx is 0"));
        }
        match self.tx {
            Some(t0) if t0 != tx => {
                return Err(corrupt(format!("tx {tx} differs from the file's tx {t0}")));
            }
            Some(_) => {}
            None => self.tx = Some(tx),
        }
        if let Some((pt, ps)) = &self.last {
            let prev = (*pt, ps.as_deref());
            if prev > (t, space) {
                return Err(corrupt(format!(
                    "row {seq} ({}) is out of canonical table order",
                    t.as_str()
                )));
            }
            if prev == (t, space) {
                return Ok(());
            }
        }
        self.last = Some((t, space.map(str::to_owned)));
        Ok(())
    }
}

fn decode_batch(
    batch: &RecordBatch,
    cur: &mut Cursor,
    out: &mut WalTables,
    v2: bool,
) -> Result<()> {
    let seq = column::<UInt32Array>(batch, "wal_seq")?;
    let txs = column::<UInt64Array>(batch, "tx")?;
    let batch_ids = column::<StringArray>(batch, "batch_id")?;
    let record_types = column::<DictionaryArray<Int8Type>>(batch, "record_type")?;
    let rt_values = dict_values(record_types, "record_type")?;
    let entity_ids = column::<UInt64Array>(batch, "entity_id")?;
    let payloads = column::<StringArray>(batch, "payload_jcs")?;
    let texts = column::<StringArray>(batch, "text")?;
    let spaces = column::<DictionaryArray<Int8Type>>(batch, "vector_space")?;
    let space_values = dict_values(spaces, "vector_space")?;
    let vectors = column::<ListArray>(batch, "vector")?;
    for i in 0..batch.num_rows() {
        if seq.is_null(i)
            || txs.is_null(i)
            || batch_ids.is_null(i)
            || entity_ids.is_null(i)
            || payloads.is_null(i)
        {
            return Err(corrupt(format!("row {i}: null in a non-null column")));
        }
        let name = dict_value(record_types, rt_values, i, "record_type")?
            .ok_or_else(|| corrupt(format!("row {i}: null record_type")))?;
        let t = WalRecordType::parse(name)?;
        let space = dict_value(spaces, space_values, i, "vector_space")?;
        if space.is_some() != (t == WalRecordType::Vector) {
            return Err(corrupt(format!(
                "row {i} ({name}): vector_space is {}",
                if space.is_some() { "set" } else { "null" }
            )));
        }
        if t != WalRecordType::Vector && vectors.is_valid(i) {
            return Err(corrupt(format!("row {i} ({name}): vector is set")));
        }
        cur.advance(seq.value(i), txs.value(i), t, space)?;
        let p = payloads.value(i);
        let e = entity_ids.value(i);
        let b = batch_ids.value(i);
        let text = texts.is_valid(i).then(|| texts.value(i).to_owned());
        match t {
            WalRecordType::Node => out.nodes.push(decode_record(p, text, e, b, v2)?),
            WalRecordType::UriAlias => out.uri_aliases.push(decode_record(p, text, e, b, v2)?),
            WalRecordType::NodeState => out.node_state.push(decode_record(p, text, e, b, v2)?),
            WalRecordType::Version => out.versions.push(decode_record(p, text, e, b, v2)?),
            WalRecordType::TextBlock => out.text_blocks.push(decode_record(p, text, e, b, v2)?),
            WalRecordType::VersionState => {
                out.version_state.push(decode_record(p, text, e, b, v2)?);
            }
            WalRecordType::Passage => out.passages.push(decode_record(p, text, e, b, v2)?),
            WalRecordType::Vector => {
                if text.is_some() {
                    return Err(corrupt(format!("row {i} (vector): text is set")));
                }
                let space = space.unwrap_or_default();
                validate_space(space).map_err(|e| corrupt(e.to_string()))?;
                let row = decode_vector(p, e, b, vectors, i)?;
                let rows = out.vectors.entry(space.to_owned()).or_default();
                if rows
                    .first()
                    .is_some_and(|r| r.vector.len() != row.vector.len())
                {
                    return Err(corrupt(format!(
                        "vectors.{space}: vectors of different dimensions"
                    )));
                }
                rows.push(row);
            }
            WalRecordType::Edge => out.edges.push(decode_record(p, text, e, b, v2)?),
            WalRecordType::EdgeState => out.edge_state.push(decode_record(p, text, e, b, v2)?),
            WalRecordType::Mention => out.mentions.push(decode_record(p, text, e, b, v2)?),
            WalRecordType::MentionState => {
                out.mention_state.push(decode_record(p, text, e, b, v2)?);
            }
            WalRecordType::Review => out.reviews.push(decode_record(p, text, e, b, v2)?),
            WalRecordType::AclSet => out.acl_sets.push(decode_record(p, text, e, b, v2)?),
            WalRecordType::Erasure => out.erasures.push(decode_record(p, text, e, b, v2)?),
            WalRecordType::Withdrawal => out.withdrawals.push(decode_record(p, text, e, b, v2)?),
        }
    }
    Ok(())
}

/// Decodes and validates a WAL entry written by [`encode_wal_parquet`](crate::wal::encode_wal_parquet),
/// returning the `tx` its rows carry (when it has rows).
///
/// # Errors
///
/// [`CanonicalError::Corrupt`](crate::error::CanonicalError::Corrupt) if the file is not a `wal` table of schema
/// version 2 or 3, its schema is not [`wal_schema`](crate::schema::wal_schema), `wal_seq` is not `0..N`, the
/// rows carry different or zero `tx` values or are out of canonical table
/// order, a `record_type` is unknown, a column is set or null against its
/// record type, a vector component is not finite, or a payload is not JSON,
/// has missing, unknown or mistyped fields, or is not the canonical encoding
/// of its row; a backend error if the Parquet bytes cannot be decoded.
pub fn decode_wal_parquet_with_tx(bytes: impl Into<Bytes>) -> Result<(Option<Tx>, WalTables)> {
    let bytes: Bytes = bytes.into();
    let format = ParquetFormat::new();
    let v2 = check_key_values(&format.read_key_values(&bytes)?)?;
    let schema = format.read_schema(&bytes)?;
    check_schema(&TableKind::Wal, &schema).map_err(|e| corrupt(e.to_string()))?;
    let mut out = WalTables::default();
    let mut cur = Cursor {
        next_seq: 0,
        tx: None,
        last: None,
    };
    for batch in format.scan(&bytes, None, None)? {
        decode_batch(&batch, &mut cur, &mut out, v2)?;
    }
    Ok((cur.tx.and_then(Tx::new), out))
}

/// Decodes and validates a WAL entry written by [`encode_wal_parquet`](crate::wal::encode_wal_parquet).
///
/// # Errors
///
/// As [`decode_wal_parquet_with_tx`].
pub fn decode_wal_parquet(bytes: impl Into<Bytes>) -> Result<WalTables> {
    decode_wal_parquet_with_tx(bytes).map(|(_, tables)| tables)
}
