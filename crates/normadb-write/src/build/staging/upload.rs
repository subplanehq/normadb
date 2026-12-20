//! Upload parsers (spec 08 §6.1): NDJSON, Arrow IPC streams and Parquet,
//! converted row by row to the input records' JSON objects.

use std::io::Cursor;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, RecordBatch};
use arrow::datatypes::{
    DataType, Float32Type, Float64Type, Int16Type, Int32Type, Int64Type, Int8Type, TimeUnit,
    UInt16Type, UInt32Type, UInt64Type, UInt8Type,
};
use bytes::Bytes;
use normadb_types::{Day, NormaError, Result};
use serde::de::DeserializeOwned;
use serde::Serialize;
use serde_json::{Map, Value};

/// `application/x-ndjson`.
pub const CONTENT_TYPE_NDJSON: &str = "application/x-ndjson";
/// `application/vnd.apache.arrow.stream`.
pub const CONTENT_TYPE_ARROW_STREAM: &str = "application/vnd.apache.arrow.stream";
/// `application/vnd.apache.parquet`.
pub const CONTENT_TYPE_PARQUET: &str = "application/vnd.apache.parquet";

/// The supported upload encodings.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub enum UploadFormat {
    /// Newline-delimited JSON.
    Ndjson,
    /// Arrow IPC stream.
    ArrowStream,
    /// Parquet.
    Parquet,
}

impl UploadFormat {
    /// The format named by a `Content-Type` header (parameters ignored,
    /// case-insensitive).
    ///
    /// # Errors
    ///
    /// `invalid_request` for any other content type.
    pub fn from_content_type(content_type: &str) -> Result<Self> {
        let essence = content_type.split(';').next().unwrap_or("").trim();
        let is = |name: &str| essence.eq_ignore_ascii_case(name);
        if is(CONTENT_TYPE_NDJSON) {
            Ok(Self::Ndjson)
        } else if is(CONTENT_TYPE_ARROW_STREAM) {
            Ok(Self::ArrowStream)
        } else if is(CONTENT_TYPE_PARQUET) {
            Ok(Self::Parquet)
        } else {
            Err(NormaError::invalid_request(format!(
                "unsupported upload content type {content_type:?}; use {CONTENT_TYPE_NDJSON}, \
                 {CONTENT_TYPE_ARROW_STREAM} or {CONTENT_TYPE_PARQUET}"
            )))
        }
    }
}

/// Parses an upload body of any supported content type into rows of `T`.
///
/// # Errors
///
/// `invalid_request` for an unsupported content type or a body that does
/// not parse into `T`.
pub fn parse_upload<T: DeserializeOwned>(content_type: &str, bytes: &[u8]) -> Result<Vec<T>> {
    match UploadFormat::from_content_type(content_type)? {
        UploadFormat::Ndjson => parse_ndjson(bytes),
        UploadFormat::ArrowStream => parse_arrow_stream(bytes),
        UploadFormat::Parquet => parse_parquet(bytes),
    }
}

/// Parses newline-delimited JSON. Blank lines are skipped.
///
/// # Errors
///
/// `invalid_request` if the body is not UTF-8 or a line does not parse
/// (the message names the 1-based line, `param` the 0-based row `[i]`).
pub fn parse_ndjson<T: DeserializeOwned>(bytes: &[u8]) -> Result<Vec<T>> {
    let text = std::str::from_utf8(bytes)
        .map_err(|e| NormaError::invalid_request(format!("NDJSON body is not UTF-8: {e}")))?;
    text.lines()
        .enumerate()
        .filter(|(_, l)| !l.trim().is_empty())
        .map(|(i, l)| {
            serde_json::from_str(l).map_err(|e| {
                NormaError::invalid_request(format!("NDJSON line {}: {e}", i + 1))
                    .with_param(format!("[{i}]"))
            })
        })
        .collect()
}

const TYPICAL_MIN_NDJSON_ROW_BYTES: usize = 64;

/// Encodes rows as newline-delimited JSON.
///
/// # Errors
///
/// `invalid_request` if a row cannot be serialized.
pub fn encode_ndjson<T: Serialize>(rows: &[T]) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(rows.len().saturating_mul(TYPICAL_MIN_NDJSON_ROW_BYTES));
    for r in rows {
        serde_json::to_writer(&mut out, r)
            .map_err(|e| NormaError::invalid_request(format!("cannot encode row: {e}")))?;
        out.push(b'\n');
    }
    Ok(out)
}

/// Parses an Arrow IPC stream.
///
/// # Errors
///
/// `invalid_request` if the stream is malformed, holds an unsupported
/// column type, or a row does not parse into `T`.
pub fn parse_arrow_stream<T: DeserializeOwned>(bytes: &[u8]) -> Result<Vec<T>> {
    let reader = arrow::ipc::reader::StreamReader::try_new(Cursor::new(bytes), None)
        .map_err(|e| NormaError::invalid_request(format!("Arrow IPC stream: {e}")))?;
    let mut out = Vec::new();
    for batch in reader {
        let batch =
            batch.map_err(|e| NormaError::invalid_request(format!("Arrow IPC stream: {e}")))?;
        rows_from_batch(&batch, &mut out)?;
    }
    Ok(out)
}

/// Parses a Parquet file.
///
/// # Errors
///
/// `invalid_request` if the file is malformed, holds an unsupported
/// column type, or a row does not parse into `T`.
pub fn parse_parquet<T: DeserializeOwned>(bytes: &[u8]) -> Result<Vec<T>> {
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::copy_from_slice(bytes))
        .and_then(ParquetRecordBatchReaderBuilder::build)
        .map_err(|e| NormaError::invalid_request(format!("Parquet upload: {e}")))?;
    let mut out = Vec::new();
    for batch in reader {
        let batch =
            batch.map_err(|e| NormaError::invalid_request(format!("Parquet upload: {e}")))?;
        rows_from_batch(&batch, &mut out)?;
    }
    Ok(out)
}

fn rows_from_batch<T: DeserializeOwned>(batch: &RecordBatch, out: &mut Vec<T>) -> Result<()> {
    let base = out.len();
    out.reserve(batch.num_rows());
    for (i, obj) in record_batch_to_json(batch)?.into_iter().enumerate() {
        let row = serde_json::from_value(Value::Object(obj))
            .map_err(|e| NormaError::invalid_request(format!("columnar row {}: {e}", base + i)))?;
        out.push(row);
    }
    Ok(())
}

fn upload_err(msg: impl Into<String>) -> NormaError {
    NormaError::invalid_request(msg.into())
}

/// Converts a record batch to one JSON object per row (null cells omitted).
///
/// # Errors
///
/// `invalid_request` for an unsupported column type, a non-finite float,
/// a timestamp overflowing microseconds or a map with non-string keys.
pub fn record_batch_to_json(batch: &RecordBatch) -> Result<Vec<Map<String, Value>>> {
    let schema = batch.schema();
    let columns: Vec<ArrayRef> = batch
        .columns()
        .iter()
        .map(decode_dictionary)
        .collect::<Result<_>>()?;
    let mut rows = Vec::with_capacity(batch.num_rows());
    for i in 0..batch.num_rows() {
        let mut obj = Map::new();
        for (field, col) in schema.fields().iter().zip(&columns) {
            if let Some(v) = cell(col.as_ref(), i)? {
                obj.insert(field.name().clone(), v);
            }
        }
        rows.push(obj);
    }
    Ok(rows)
}

fn decode_dictionary(col: &ArrayRef) -> Result<ArrayRef> {
    match col.data_type() {
        DataType::Dictionary(_, value) => arrow::compute::cast(col, value)
            .map_err(|e| upload_err(format!("cannot decode dictionary column: {e}"))),
        _ => Ok(Arc::clone(col)),
    }
}

fn num<T: Into<serde_json::Number>>(v: T) -> Value {
    Value::Number(v.into())
}

fn float(v: f64) -> Result<Value> {
    serde_json::Number::from_f64(v)
        .map(Value::Number)
        .ok_or_else(|| upload_err("non-finite floating-point cell"))
}

/// One cell as JSON; `None` for null.
fn cell(arr: &dyn Array, i: usize) -> Result<Option<Value>> {
    if arr.is_null(i) {
        return Ok(None);
    }
    let v = match arr.data_type() {
        DataType::Null => return Ok(None),
        DataType::Boolean => Value::Bool(arr.as_boolean().value(i)),
        DataType::Int8 => num(arr.as_primitive::<Int8Type>().value(i)),
        DataType::Int16 => num(arr.as_primitive::<Int16Type>().value(i)),
        DataType::Int32 => num(arr.as_primitive::<Int32Type>().value(i)),
        DataType::Int64 => num(arr.as_primitive::<Int64Type>().value(i)),
        DataType::UInt8 => num(arr.as_primitive::<UInt8Type>().value(i)),
        DataType::UInt16 => num(arr.as_primitive::<UInt16Type>().value(i)),
        DataType::UInt32 => num(arr.as_primitive::<UInt32Type>().value(i)),
        DataType::UInt64 => num(arr.as_primitive::<UInt64Type>().value(i)),
        DataType::Float32 => float(f64::from(arr.as_primitive::<Float32Type>().value(i)))?,
        DataType::Float64 => float(arr.as_primitive::<Float64Type>().value(i))?,
        DataType::Utf8 => Value::String(arr.as_string::<i32>().value(i).to_owned()),
        DataType::LargeUtf8 => Value::String(arr.as_string::<i64>().value(i).to_owned()),
        DataType::Utf8View => Value::String(arr.as_string_view().value(i).to_owned()),
        DataType::Binary => Value::String(hex_lower(arr.as_binary::<i32>().value(i))),
        DataType::LargeBinary => Value::String(hex_lower(arr.as_binary::<i64>().value(i))),
        DataType::FixedSizeBinary(_) => {
            Value::String(hex_lower(arr.as_fixed_size_binary().value(i)))
        }
        DataType::Date32 => {
            let d = arr.as_primitive::<arrow::datatypes::Date32Type>().value(i);
            match Day(d).to_iso_string() {
                Some(s) => Value::String(s),
                None => return Ok(None),
            }
        }
        DataType::Timestamp(unit, _) => {
            use arrow::datatypes::{
                TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
                TimestampSecondType,
            };
            let us = match unit {
                TimeUnit::Second => arr
                    .as_primitive::<TimestampSecondType>()
                    .value(i)
                    .checked_mul(1_000_000),
                TimeUnit::Millisecond => arr
                    .as_primitive::<TimestampMillisecondType>()
                    .value(i)
                    .checked_mul(1_000),
                TimeUnit::Microsecond => {
                    Some(arr.as_primitive::<TimestampMicrosecondType>().value(i))
                }
                TimeUnit::Nanosecond => {
                    Some(arr.as_primitive::<TimestampNanosecondType>().value(i) / 1_000)
                }
            };
            num(us.ok_or_else(|| upload_err("timestamp overflows microseconds"))?)
        }
        DataType::List(_) => list_value(arr.as_list::<i32>().value(i).as_ref())?,
        DataType::LargeList(_) => list_value(arr.as_list::<i64>().value(i).as_ref())?,
        DataType::FixedSizeList(_, _) => list_value(arr.as_fixed_size_list().value(i).as_ref())?,
        DataType::Struct(fields) => {
            let s = arr.as_struct();
            let mut obj = Map::new();
            for (f, col) in fields.iter().zip(s.columns()) {
                if let Some(v) = cell(col.as_ref(), i)? {
                    obj.insert(f.name().clone(), v);
                }
            }
            Value::Object(obj)
        }
        DataType::Map(_, _) => {
            let entries = arr.as_map().value(i);
            let keys = decode_dictionary(entries.column(0))?;
            let values = decode_dictionary(entries.column(1))?;
            let mut obj = Map::new();
            for j in 0..entries.len() {
                let Some(Value::String(key)) = cell(keys.as_ref(), j)? else {
                    return Err(upload_err("map keys must be non-null strings"));
                };
                obj.insert(key, cell(values.as_ref(), j)?.unwrap_or(Value::Null));
            }
            Value::Object(obj)
        }
        DataType::Dictionary(_, _) => {
            let decoded = decode_dictionary(&arr.slice(i, 1))?;
            return cell(decoded.as_ref(), 0);
        }
        other => {
            return Err(upload_err(format!(
                "unsupported column type {other} in a columnar upload"
            )))
        }
    };
    Ok(Some(v))
}

fn list_value(values: &dyn Array) -> Result<Value> {
    let owned;
    let values = match values.data_type() {
        DataType::Dictionary(_, value) => {
            owned = arrow::compute::cast(&arrow::array::make_array(values.to_data()), value)
                .map_err(|e| upload_err(format!("cannot decode dictionary list: {e}")))?;
            owned.as_ref()
        }
        _ => values,
    };
    let mut out = Vec::with_capacity(values.len());
    for j in 0..values.len() {
        out.push(cell(values, j)?.unwrap_or(Value::Null));
    }
    Ok(Value::Array(out))
}

fn hex_lower(b: &[u8]) -> String {
    let nibble = |n: u8| char::from_digit(u32::from(n), 16).unwrap_or('0');
    let mut s = String::with_capacity(b.len().saturating_mul(2));
    for &x in b {
        s.push(nibble(x >> 4));
        s.push(nibble(x & 15));
    }
    s
}
