//! Conversions between logical rows ([`crate::rows`]) and Arrow record
//! batches with the canonical schemas ([`crate::schema`]).
//!
//! * [`rows_to_batch`] / [`batch_to_rows`] handle every fixed-schema table
//!   through the [`CanonicalRow`] trait;
//! * [`vector_rows_to_batch`] / [`batch_to_vector_rows`] handle
//!   `vectors.<space>`, whose schema depends on the dimension.
//!
//! Writing rejects rows that break a structural rule of spec 02 §5
//! ([`CanonicalError::InvalidInput`]); reading reports the same breaks, zero
//! IDs, unexpected nulls and unknown lifecycle codes as
//! [`CanonicalError::Corrupt`]. Reading looks columns up by name and accepts
//! sliced batches.

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, BooleanArray, Date32Array, FixedSizeBinaryArray, FixedSizeListArray,
    Float32Array, ListArray, MapArray, PrimitiveArray, StringArray, StructArray,
    TimestampMicrosecondArray, UInt16Array, UInt32Array, UInt64Array, UInt8Array,
};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::datatypes::{ArrowPrimitiveType, SchemaRef};
use arrow::record_batch::RecordBatch;
use normadb_types::{
    AclSetId, Assertion, Day, EdgeId, Flags, Lifecycle, MentionId, NodeId, ReviewId, Sha256,
    Source, Span, TargetType, TimestampUs, Tx, VersionId,
};

use crate::error::{CanonicalError, Result};
use crate::rows::{
    AclSetRow, Attrs, ChangeRow, EdgeRow, EdgeStateRow, ErasureRow, MentionRow, MentionStateRow,
    NodeRow, NodeStateRow, PassageRow, ReviewRow, TextBlockRow, UriAliasRow, VectorRow, VersionRow,
    VersionStateRow, WithdrawalRow,
};
use crate::schema::{
    self, check_fields, map_entries_field, map_entry_fields, source_fields, span_fields,
    span_item_field, utf8_item_field, vector_dim_of, vector_item_field, vectors_schema,
    VECTOR_COLUMN,
};
use crate::table::TableKind;
use crate::text_blocks::MAX_TEXT_BLOCK_BYTES;

/// A logical row type of a fixed-schema canonical table.
pub trait CanonicalRow: Sized {
    /// The table this row belongs to.
    fn table() -> TableKind;

    /// The canonical Arrow schema of the table.
    fn schema() -> SchemaRef;

    /// Builds the columns of a batch, in schema order.
    ///
    /// # Errors
    ///
    /// [`CanonicalError::InvalidInput`] if a row breaks a structural rule of
    /// spec 02 §5, and [`CanonicalError::Arrow`] if Arrow rejects a column.
    fn to_columns(rows: &[Self]) -> Result<Vec<ArrayRef>>;

    /// Reads rows from a batch whose fields have already been checked.
    ///
    /// # Errors
    ///
    /// [`CanonicalError::Schema`] if a column is missing or mistyped, and
    /// [`CanonicalError::Corrupt`] if a value breaks the spec.
    fn from_batch(batch: &RecordBatch) -> Result<Vec<Self>>;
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
    Ok(RecordBatch::try_new(R::schema(), R::to_columns(rows)?)?)
}

/// Converts a record batch with the canonical schema back to rows.
///
/// # Errors
///
/// [`CanonicalError::Schema`] if the batch's fields differ from the canonical
/// schema of `R`'s table, and [`CanonicalError::Corrupt`] if a value breaks
/// the spec (zero IDs, unexpected nulls, unknown lifecycle codes, …).
pub fn batch_to_rows<R: CanonicalRow>(batch: &RecordBatch) -> Result<Vec<R>> {
    let table = R::table();
    if let Err(e) = check_fields(&table, &R::schema(), batch.schema_ref(), false) {
        let legacy = schema::legacy_schemas(&table)
            .iter()
            .any(|l| check_fields(&table, l, batch.schema_ref(), false).is_ok());
        if !legacy {
            return Err(e);
        }
    }
    R::from_batch(batch)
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
        u64s(rows.iter().map(|r| r.version_id.get())),
        u32s(rows.iter().map(|r| r.seq)),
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
    check_fields(&table, &*vectors_schema(dim)?, batch.schema_ref(), false)?;
    let vid = req::<UInt64Array>(batch, "version_id")?;
    let seq = req::<UInt32Array>(batch, "seq")?;
    let fsl = req::<FixedSizeListArray>(batch, VECTOR_COLUMN)?;
    let values = downcast::<Float32Array>(fsl.values().as_ref(), "vector.item")?;
    if values.null_count() > 0 {
        return Err(CanonicalError::corrupt("vector contains null elements"));
    }
    let raw = values.values();
    collect_rows(batch.num_rows(), |i| {
        let off = usize::try_from(fsl.value_offset(i))
            .map_err(|_| CanonicalError::corrupt("negative vector offset"))?;
        let end = off
            .checked_add(dim)
            .ok_or_else(|| CanonicalError::corrupt("vector offset overflows"))?;
        Ok(VectorRow {
            version_id: nz(VersionId::new(vid.value(i)), "version_id")?,
            seq: seq.value(i),
            vector: raw
                .get(off..end)
                .ok_or_else(|| CanonicalError::corrupt("vector out of bounds"))?
                .to_vec(),
        })
    })
}

/// Builds `n` rows with `f`, allocating the output exactly once.
///
/// `(0..n).map(f).collect::<Result<Vec<_>>>()` cannot pre-size its output
/// (the short-circuiting adapter reports a lower size bound of 0), so decoded
/// batches would otherwise grow by repeated reallocation.
#[inline]
fn collect_rows<T>(n: usize, mut f: impl FnMut(usize) -> Result<T>) -> Result<Vec<T>> {
    let mut out = Vec::with_capacity(n);
    for i in 0..n {
        out.push(f(i)?);
    }
    Ok(out)
}

fn u64s(it: impl Iterator<Item = u64>) -> ArrayRef {
    Arc::new(UInt64Array::from_iter_values(it))
}

fn opt_u64s(it: impl Iterator<Item = Option<u64>>) -> ArrayRef {
    Arc::new(UInt64Array::from_iter(it))
}

fn u32s(it: impl Iterator<Item = u32>) -> ArrayRef {
    Arc::new(UInt32Array::from_iter_values(it))
}

fn opt_u32s(it: impl Iterator<Item = Option<u32>>) -> ArrayRef {
    Arc::new(UInt32Array::from_iter(it))
}

fn u16s(it: impl Iterator<Item = u16>) -> ArrayRef {
    Arc::new(UInt16Array::from_iter_values(it))
}

fn u8s(it: impl Iterator<Item = u8>) -> ArrayRef {
    Arc::new(UInt8Array::from_iter_values(it))
}

fn days(it: impl Iterator<Item = Day>) -> ArrayRef {
    Arc::new(Date32Array::from_iter_values(it.map(|d| d.0)))
}

/// `Assertion::UNKNOWN` is `null`; a known day is its `date32` value.
fn assertions(it: impl Iterator<Item = Assertion>, what: &str) -> Result<ArrayRef> {
    let mut out = Vec::with_capacity(it.size_hint().0);
    for a in it {
        if !a.is_valid() {
            return Err(CanonicalError::invalid(format!(
                "{what}: DAY_MAX is not a valid assertion day"
            )));
        }
        out.push(a.as_day().map(|d| d.0));
    }
    Ok(Arc::new(Date32Array::from(out)))
}

fn strs<'a>(it: impl Iterator<Item = &'a str>) -> ArrayRef {
    Arc::new(StringArray::from_iter_values(it))
}

fn opt_strs<'a>(it: impl Iterator<Item = Option<&'a str>>) -> ArrayRef {
    Arc::new(StringArray::from_iter(it))
}

fn bools(it: impl Iterator<Item = bool>) -> ArrayRef {
    Arc::new(it.map(Some).collect::<BooleanArray>())
}

fn sha256s<'a>(it: impl Iterator<Item = Option<&'a Sha256>>) -> Result<FixedSizeBinaryArray> {
    Ok(FixedSizeBinaryArray::try_from_sparse_iter_with_size(
        it.map(|h| h.map(|h| h.as_bytes().as_slice())),
        32,
    )?)
}

/// The validity buffer of a span column: `None` when every span is present,
/// so the all-valid case allocates nothing.
fn span_nulls(spans: impl Iterator<Item = Option<Span>> + Clone) -> Option<NullBuffer> {
    if spans.clone().all(|s| s.is_some()) {
        None
    } else {
        Some(NullBuffer::new(spans.map(|s| s.is_some()).collect()))
    }
}

/// A `span` struct column. The iterator is walked once per child column
/// instead of being materialized into an intermediate `Vec`.
fn span_array(spans: impl Iterator<Item = Option<Span>> + Clone) -> Result<StructArray> {
    let columns: Vec<ArrayRef> = vec![
        u64s(spans.clone().map(|s| s.map_or(0, |s| s.version_id.get()))),
        u32s(spans.clone().map(|s| s.map_or(0, |s| s.byte_start))),
        u32s(spans.clone().map(|s| s.map_or(0, |s| s.byte_len))),
    ];
    Ok(StructArray::try_new(
        span_fields(),
        columns,
        span_nulls(spans),
    )?)
}

fn source_array<'a>(sources: impl Iterator<Item = &'a Source> + Clone) -> Result<ArrayRef> {
    let columns: Vec<ArrayRef> = vec![
        strs(sources.clone().map(|s| s.uri.as_str())),
        opt_strs(sources.clone().map(|s| s.locator.as_deref())),
        Arc::new(
            TimestampMicrosecondArray::from_iter(
                sources.clone().map(|s| s.retrieved_at.map(|t| t.0)),
            )
            .with_timezone(schema::UTC),
        ),
        Arc::new(sha256s(sources.clone().map(|s| s.sha256.as_ref()))?),
        strs(sources.clone().map(|s| s.producer.as_str())),
        opt_strs(sources.map(|s| s.producer_version.as_deref())),
    ];
    Ok(Arc::new(StructArray::try_new(
        source_fields(),
        columns,
        None,
    )?))
}

/// Sums the lengths of `lists` and records each, sizing both outputs once.
fn list_lengths<I, L>(lists: I, len: impl Fn(&L) -> usize) -> (Vec<usize>, usize)
where
    I: Iterator<Item = L>,
{
    let mut lengths = Vec::with_capacity(lists.size_hint().0);
    let mut total = 0usize;
    for l in lists {
        let n = len(&l);
        total = total.saturating_add(n);
        lengths.push(n);
    }
    (lengths, total)
}

fn attrs_array<'a>(maps: impl Iterator<Item = &'a Attrs> + Clone) -> Result<ArrayRef> {
    let (lengths, total) = list_lengths(maps.clone(), |m| m.len());
    let mut keys = Vec::with_capacity(total);
    let mut values = Vec::with_capacity(total);
    for m in maps {
        for (k, v) in m {
            keys.push(k.as_str());
            values.push(v.as_str());
        }
    }
    let entries = StructArray::try_new(
        map_entry_fields(),
        vec![strs(keys.into_iter()), strs(values.into_iter())],
        None,
    )?;
    Ok(Arc::new(MapArray::try_new(
        map_entries_field(),
        OffsetBuffer::from_lengths(lengths),
        entries,
        None,
        false,
    )?))
}

fn span_list_array<'a>(lists: impl Iterator<Item = &'a [Span]> + Clone) -> Result<ArrayRef> {
    let (lengths, total) = list_lengths(lists.clone(), |l| l.len());
    let mut flattened_once_exact_size = Vec::with_capacity(total);
    for l in lists {
        flattened_once_exact_size.extend(l.iter().copied().map(Some));
    }
    Ok(Arc::new(ListArray::try_new(
        span_item_field(),
        OffsetBuffer::from_lengths(lengths),
        Arc::new(span_array(flattened_once_exact_size.iter().copied())?),
        None,
    )?))
}

fn utf8_list_array<'a>(lists: impl Iterator<Item = &'a [String]> + Clone) -> Result<ArrayRef> {
    let (lengths, total) = list_lengths(lists.clone(), |l| l.len());
    let mut flat = Vec::with_capacity(total);
    for l in lists {
        flat.extend(l.iter().map(String::as_str));
    }
    Ok(Arc::new(ListArray::try_new(
        utf8_item_field(),
        OffsetBuffer::from_lengths(lengths),
        strs(flat.into_iter()),
        None,
    )?))
}

#[inline]
fn column<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a ArrayRef> {
    batch
        .column_by_name(name)
        .ok_or_else(|| CanonicalError::schema(format!("missing column {name}")))
}

#[inline]
fn downcast<'a, T: Array + 'static>(arr: &'a dyn Array, name: &str) -> Result<&'a T> {
    arr.as_any().downcast_ref::<T>().ok_or_else(|| {
        CanonicalError::schema(format!("column {name} has type {}", arr.data_type()))
    })
}

/// A non-null column.
fn req<'a, T: Array + 'static>(batch: &'a RecordBatch, name: &str) -> Result<&'a T> {
    let a = column(batch, name)?;
    if a.null_count() > 0 {
        return Err(CanonicalError::corrupt(format!(
            "non-null column {name} contains nulls"
        )));
    }
    downcast(a.as_ref(), name)
}

/// A nullable column.
fn opt<'a, T: Array + 'static>(batch: &'a RecordBatch, name: &str) -> Result<&'a T> {
    downcast(column(batch, name)?.as_ref(), name)
}

/// The target type named `name` among `allowed`.
fn target_of(allowed: &[TargetType], name: &str) -> Option<TargetType> {
    allowed.iter().copied().find(|t| t.as_str() == name)
}

/// A nullable column that older schema versions do not have: `None` when
/// the batch lacks it.
fn absent_or<'a, T: Array + 'static>(batch: &'a RecordBatch, name: &str) -> Result<Option<&'a T>> {
    match batch.column_by_name(name) {
        Some(a) => downcast(a.as_ref(), name).map(Some),
        None => Ok(None),
    }
}

#[inline]
fn opt_prim<T: ArrowPrimitiveType>(a: &PrimitiveArray<T>, i: usize) -> Option<T::Native> {
    a.is_valid(i).then(|| a.value(i))
}

#[inline]
fn opt_str(a: &StringArray, i: usize) -> Option<String> {
    a.is_valid(i).then(|| a.value(i).to_owned())
}

/// Reads a nullable assertion column: `null` is unknown. A stored
/// `DAY_MIN`/`DAY_MAX` is corrupt, since neither is a known day.
fn assertion_at(a: &Date32Array, i: usize, what: &str) -> Result<Assertion> {
    match opt_prim(a, i) {
        None => Ok(Assertion::UNKNOWN),
        Some(v) => Assertion::try_known(Day(v)).ok_or_else(|| {
            CanonicalError::corrupt(format!("{what}: sentinel {v} is not an assertion day"))
        }),
    }
}

#[inline]
fn nz<T>(v: Option<T>, what: &str) -> Result<T> {
    v.ok_or_else(|| CanonicalError::corrupt(format!("{what}: zero ID")))
}

#[inline]
fn tx(v: u64) -> Result<Tx> {
    nz(Tx::new(v), "tx")
}

fn lifecycle(v: u8) -> Result<Lifecycle> {
    Lifecycle::from_u8(v).map_err(|e| CanonicalError::corrupt(format!("lifecycle: {e}")))
}

fn sha_at(a: &FixedSizeBinaryArray, i: usize) -> Result<Sha256> {
    <[u8; 32]>::try_from(a.value(i))
        .map(Sha256)
        .map_err(|_| CanonicalError::corrupt("sha256 is not 32 bytes"))
}

struct SpanCols<'a> {
    s: &'a StructArray,
    vid: &'a UInt64Array,
    start: &'a UInt32Array,
    len: &'a UInt32Array,
}

impl<'a> SpanCols<'a> {
    fn new(arr: &'a dyn Array, name: &str) -> Result<Self> {
        let s = downcast::<StructArray>(arr, name)?;
        let child = |c: &str| -> Result<&'a ArrayRef> {
            s.column_by_name(c)
                .ok_or_else(|| CanonicalError::schema(format!("{name} lacks {c}")))
        };
        Ok(SpanCols {
            s,
            vid: downcast(child("version_id")?.as_ref(), name)?,
            start: downcast(child("byte_start")?.as_ref(), name)?,
            len: downcast(child("byte_len")?.as_ref(), name)?,
        })
    }

    fn get(&self, i: usize) -> Result<Option<Span>> {
        if self.s.is_null(i) {
            return Ok(None);
        }
        Ok(Some(Span::new(
            nz(VersionId::new(self.vid.value(i)), "span.version_id")?,
            self.start.value(i),
            self.len.value(i),
        )))
    }

    fn req(&self, i: usize) -> Result<Span> {
        self.get(i)?
            .ok_or_else(|| CanonicalError::corrupt("non-null span is null"))
    }
}

struct SourceCols<'a> {
    uri: &'a StringArray,
    locator: &'a StringArray,
    retrieved_at: &'a TimestampMicrosecondArray,
    sha256: &'a FixedSizeBinaryArray,
    producer: &'a StringArray,
    producer_version: &'a StringArray,
}

impl<'a> SourceCols<'a> {
    fn new(batch: &'a RecordBatch) -> Result<Self> {
        let s = req::<StructArray>(batch, "source")?;
        let child = |c: &str| -> Result<&'a dyn Array> {
            s.column_by_name(c)
                .map(|a| a.as_ref())
                .ok_or_else(|| CanonicalError::schema(format!("source lacks {c}")))
        };
        let uri: &StringArray = downcast(child("uri")?, "source.uri")?;
        let producer: &StringArray = downcast(child("producer")?, "source.producer")?;
        if uri.null_count() > 0 || producer.null_count() > 0 {
            return Err(CanonicalError::corrupt(
                "source.uri or source.producer is null",
            ));
        }
        Ok(SourceCols {
            uri,
            locator: downcast(child("locator")?, "source.locator")?,
            retrieved_at: downcast(child("retrieved_at")?, "source.retrieved_at")?,
            sha256: downcast(child("sha256")?, "source.sha256")?,
            producer,
            producer_version: downcast(child("producer_version")?, "source.producer_version")?,
        })
    }

    fn get(&self, i: usize) -> Result<Source> {
        Ok(Source {
            uri: self.uri.value(i).to_owned(),
            locator: opt_str(self.locator, i),
            retrieved_at: opt_prim(self.retrieved_at, i).map(TimestampUs),
            sha256: if self.sha256.is_valid(i) {
                Some(sha_at(self.sha256, i)?)
            } else {
                None
            },
            producer: self.producer.value(i).to_owned(),
            producer_version: opt_str(self.producer_version, i),
        })
    }
}

struct AttrCols<'a> {
    map: &'a MapArray,
    keys: &'a StringArray,
    values: &'a StringArray,
}

impl<'a> AttrCols<'a> {
    fn new(batch: &'a RecordBatch) -> Result<Self> {
        let map = opt::<MapArray>(batch, "attrs")?;
        let keys: &StringArray = downcast(map.keys().as_ref(), "attrs.key")?;
        let values: &StringArray = downcast(map.values().as_ref(), "attrs.value")?;
        if keys.null_count() > 0 || values.null_count() > 0 {
            return Err(CanonicalError::corrupt(
                "attrs contains null keys or values",
            ));
        }
        Ok(AttrCols { map, keys, values })
    }

    fn get(&self, i: usize) -> Result<Attrs> {
        let mut out = Attrs::new();
        if self.map.is_null(i) {
            return Ok(out);
        }
        let offsets = self.map.value_offsets();
        let (lo, hi) = (offset(offsets[i])?, offset(offsets[i + 1])?);
        for j in lo..hi {
            if out
                .insert(
                    self.keys.value(j).to_owned(),
                    self.values.value(j).to_owned(),
                )
                .is_some()
            {
                return Err(CanonicalError::corrupt(format!(
                    "attrs has duplicate key {:?}",
                    self.keys.value(j)
                )));
            }
        }
        Ok(out)
    }
}

#[inline]
fn offset(o: i32) -> Result<usize> {
    usize::try_from(o).map_err(|_| CanonicalError::corrupt("negative list offset"))
}

/// The element range of row `i` of a list array, or `None` if it is null.
fn list_range(list: &ListArray, i: usize) -> Result<Option<std::ops::Range<usize>>> {
    if list.is_null(i) {
        return Ok(None);
    }
    let o = list.value_offsets();
    Ok(Some(offset(o[i])?..offset(o[i + 1])?))
}

fn check_sorted_distinct(labels: &[String], what: &str) -> std::result::Result<(), String> {
    if labels.windows(2).all(|w| w[0] < w[1]) {
        Ok(())
    } else {
        Err(format!("{what} labels are not sorted and distinct"))
    }
}

impl CanonicalRow for NodeRow {
    fn table() -> TableKind {
        TableKind::Nodes
    }
    fn schema() -> SchemaRef {
        schema::nodes_schema()
    }
    fn to_columns(rows: &[Self]) -> Result<Vec<ArrayRef>> {
        Ok(vec![
            u32s(rows.iter().map(|r| r.node_id.get())),
            strs(rows.iter().map(|r| r.uri.as_str())),
            strs(rows.iter().map(|r| r.kind.as_str())),
            strs(rows.iter().map(|r| r.scope.as_str())),
            attrs_array(rows.iter().map(|r| &r.attrs))?,
            u64s(rows.iter().map(|r| r.created_tx.get())),
        ])
    }
    fn from_batch(b: &RecordBatch) -> Result<Vec<Self>> {
        let node_id = req::<UInt32Array>(b, "node_id")?;
        let uri = req::<StringArray>(b, "uri")?;
        let kind = req::<StringArray>(b, "kind")?;
        let scope = req::<StringArray>(b, "scope")?;
        let attrs = AttrCols::new(b)?;
        let created_tx = req::<UInt64Array>(b, "created_tx")?;
        collect_rows(b.num_rows(), |i| {
            Ok(Self {
                node_id: nz(NodeId::new(node_id.value(i)), "node_id")?,
                uri: uri.value(i).to_owned(),
                kind: kind.value(i).to_owned(),
                scope: scope.value(i).to_owned(),
                attrs: attrs.get(i)?,
                created_tx: tx(created_tx.value(i))?,
            })
        })
    }
}

impl CanonicalRow for UriAliasRow {
    fn table() -> TableKind {
        TableKind::UriAliases
    }
    fn schema() -> SchemaRef {
        schema::uri_aliases_schema()
    }
    fn to_columns(rows: &[Self]) -> Result<Vec<ArrayRef>> {
        Ok(vec![
            strs(rows.iter().map(|r| r.uri.as_str())),
            u32s(rows.iter().map(|r| r.node_id.get())),
            u64s(rows.iter().map(|r| r.created_tx.get())),
        ])
    }
    fn from_batch(b: &RecordBatch) -> Result<Vec<Self>> {
        let uri = req::<StringArray>(b, "uri")?;
        let node_id = req::<UInt32Array>(b, "node_id")?;
        let created_tx = req::<UInt64Array>(b, "created_tx")?;
        collect_rows(b.num_rows(), |i| {
            Ok(Self {
                uri: uri.value(i).to_owned(),
                node_id: nz(NodeId::new(node_id.value(i)), "node_id")?,
                created_tx: tx(created_tx.value(i))?,
            })
        })
    }
}

impl CanonicalRow for NodeStateRow {
    fn table() -> TableKind {
        TableKind::NodeState
    }
    fn schema() -> SchemaRef {
        schema::node_state_schema()
    }
    fn to_columns(rows: &[Self]) -> Result<Vec<ArrayRef>> {
        Ok(vec![
            u32s(rows.iter().map(|r| r.node_id.get())),
            u64s(rows.iter().map(|r| r.tx.get())),
            opt_u32s(rows.iter().map(|r| r.redirect_to.map(NodeId::get))),
            strs(rows.iter().map(|r| r.batch_id.as_str())),
        ])
    }
    fn from_batch(b: &RecordBatch) -> Result<Vec<Self>> {
        let node_id = req::<UInt32Array>(b, "node_id")?;
        let txs = req::<UInt64Array>(b, "tx")?;
        let redirect_to = opt::<UInt32Array>(b, "redirect_to")?;
        let batch_id = req::<StringArray>(b, "batch_id")?;
        collect_rows(b.num_rows(), |i| {
            Ok(Self {
                node_id: nz(NodeId::new(node_id.value(i)), "node_id")?,
                tx: tx(txs.value(i))?,
                redirect_to: opt_prim(redirect_to, i)
                    .map(|v| nz(NodeId::new(v), "redirect_to"))
                    .transpose()?,
                batch_id: batch_id.value(i).to_owned(),
            })
        })
    }
}

impl CanonicalRow for VersionRow {
    fn table() -> TableKind {
        TableKind::Versions
    }
    fn schema() -> SchemaRef {
        schema::versions_schema()
    }
    fn to_columns(rows: &[Self]) -> Result<Vec<ArrayRef>> {
        Ok(vec![
            u64s(rows.iter().map(|r| r.version_id.get())),
            u32s(rows.iter().map(|r| r.node_id.get())),
            strs(rows.iter().map(|r| r.variant.as_str())),
            opt_strs(rows.iter().map(|r| r.title.as_deref())),
            u32s(rows.iter().map(|r| r.text_len)),
            Arc::new(sha256s(rows.iter().map(|r| Some(&r.text_sha256)))?),
            attrs_array(rows.iter().map(|r| &r.attrs))?,
            span_list_array(rows.iter().map(|r| r.evidence.as_slice()))?,
            source_array(rows.iter().map(|r| &r.source))?,
            bools(rows.iter().map(|r| r.void)),
            u64s(rows.iter().map(|r| r.created_tx.get())),
            opt_strs(rows.iter().map(|r| r.created_by.as_deref())),
        ])
    }
    fn from_batch(b: &RecordBatch) -> Result<Vec<Self>> {
        let version_id = req::<UInt64Array>(b, "version_id")?;
        let node_id = req::<UInt32Array>(b, "node_id")?;
        let variant = req::<StringArray>(b, "variant")?;
        let title = opt::<StringArray>(b, "title")?;
        let text_len = req::<UInt32Array>(b, "text_len")?;
        let text_sha256 = req::<FixedSizeBinaryArray>(b, "text_sha256")?;
        let attrs = AttrCols::new(b)?;
        let evidence = opt::<ListArray>(b, "evidence")?;
        let evidence_spans = SpanCols::new(evidence.values().as_ref(), "evidence")?;
        let source = SourceCols::new(b)?;
        let void = req::<BooleanArray>(b, "void")?;
        let created_tx = req::<UInt64Array>(b, "created_tx")?;
        let created_by = absent_or::<StringArray>(b, schema::CREATED_BY_COLUMN)?;
        collect_rows(b.num_rows(), |i| {
            let evidence = match list_range(evidence, i)? {
                None => Vec::new(),
                Some(r) => {
                    let mut spans = Vec::with_capacity(r.len());
                    for j in r {
                        spans.push(evidence_spans.req(j)?);
                    }
                    spans
                }
            };
            Ok(Self {
                version_id: nz(VersionId::new(version_id.value(i)), "version_id")?,
                node_id: nz(NodeId::new(node_id.value(i)), "node_id")?,
                variant: variant.value(i).to_owned(),
                title: opt_str(title, i),
                text_len: text_len.value(i),
                text_sha256: sha_at(text_sha256, i)?,
                attrs: attrs.get(i)?,
                evidence,
                source: source.get(i)?,
                void: void.value(i),
                created_tx: tx(created_tx.value(i))?,
                created_by: created_by.and_then(|a| opt_str(a, i)),
            })
        })
    }
}

impl CanonicalRow for TextBlockRow {
    fn table() -> TableKind {
        TableKind::TextBlocks
    }
    fn schema() -> SchemaRef {
        schema::text_blocks_schema()
    }
    fn to_columns(rows: &[Self]) -> Result<Vec<ArrayRef>> {
        if let Some(r) = rows.iter().find(|r| r.text.len() > MAX_TEXT_BLOCK_BYTES) {
            return Err(CanonicalError::invalid(format!(
                "text block {} of version {} has {} bytes (max {MAX_TEXT_BLOCK_BYTES})",
                r.block_no,
                r.version_id,
                r.text.len()
            )));
        }
        Ok(vec![
            u64s(rows.iter().map(|r| r.version_id.get())),
            u32s(rows.iter().map(|r| r.block_no)),
            u32s(rows.iter().map(|r| r.byte_offset)),
            strs(rows.iter().map(|r| r.text.as_str())),
        ])
    }
    fn from_batch(b: &RecordBatch) -> Result<Vec<Self>> {
        let version_id = req::<UInt64Array>(b, "version_id")?;
        let block_no = req::<UInt32Array>(b, "block_no")?;
        let byte_offset = req::<UInt32Array>(b, "byte_offset")?;
        let text = req::<StringArray>(b, "text")?;
        collect_rows(b.num_rows(), |i| {
            let t = text.value(i);
            if t.len() > MAX_TEXT_BLOCK_BYTES {
                return Err(CanonicalError::corrupt(format!(
                    "text block of {} bytes exceeds {MAX_TEXT_BLOCK_BYTES}",
                    t.len()
                )));
            }
            Ok(Self {
                version_id: nz(VersionId::new(version_id.value(i)), "version_id")?,
                block_no: block_no.value(i),
                byte_offset: byte_offset.value(i),
                text: t.to_owned(),
            })
        })
    }
}

/// `version_state` and `edge_state` share every column but the first;
/// `edge_state` adds `end_asserted_at` after `asserted_at`.
macro_rules! item_state_row {
    ($row:ident, $id:ident, $idty:ident, $table:expr, $schema:path $(, $end:ident)?) => {
        impl CanonicalRow for $row {
            fn table() -> TableKind {
                $table
            }
            fn schema() -> SchemaRef {
                $schema()
            }
            fn to_columns(rows: &[Self]) -> Result<Vec<ArrayRef>> {
                Ok(vec![
                    u64s(rows.iter().map(|r| r.$id.get())),
                    u64s(rows.iter().map(|r| r.tx.get())),
                    days(rows.iter().map(|r| r.valid_from)),
                    days(rows.iter().map(|r| r.valid_to)),
                    assertions(rows.iter().map(|r| r.asserted_at), "asserted_at")?,
                    $(assertions(rows.iter().map(|r| r.$end), stringify!($end))?,)?
                    u8s(rows.iter().map(|r| r.lifecycle.as_u8())),
                    strs(rows.iter().map(|r| r.tier.as_str())),
                    u32s(rows.iter().map(|r| r.flags.bits())),
                    u32s(rows.iter().map(|r| r.acl_set_id.get())),
                    opt_strs(rows.iter().map(|r| r.correction.as_deref())),
                    strs(rows.iter().map(|r| r.batch_id.as_str())),
                    opt_strs(rows.iter().map(|r| r.state_note.as_deref())),
                ])
            }
            fn from_batch(b: &RecordBatch) -> Result<Vec<Self>> {
                let id = req::<UInt64Array>(b, stringify!($id))?;
                let txs = req::<UInt64Array>(b, "tx")?;
                let valid_from = req::<Date32Array>(b, "valid_from")?;
                let valid_to = req::<Date32Array>(b, "valid_to")?;
                let asserted_at = opt::<Date32Array>(b, "asserted_at")?;
                $(let $end = opt::<Date32Array>(b, stringify!($end))?;)?
                let lc = req::<UInt8Array>(b, "lifecycle")?;
                let tier = req::<StringArray>(b, "tier")?;
                let flags = req::<UInt32Array>(b, "flags")?;
                let acl = req::<UInt32Array>(b, "acl_set_id")?;
                let correction = opt::<StringArray>(b, "correction")?;
                let batch_id = req::<StringArray>(b, "batch_id")?;
                let state_note = absent_or::<StringArray>(b, schema::STATE_NOTE_COLUMN)?;
                collect_rows(b.num_rows(), |i| {
                        Ok($row {
                            $id: nz($idty::new(id.value(i)), stringify!($id))?,
                            tx: tx(txs.value(i))?,
                            valid_from: Day(valid_from.value(i)),
                            valid_to: Day(valid_to.value(i)),
                            asserted_at: assertion_at(asserted_at, i, "asserted_at")?,
                            $($end: assertion_at($end, i, stringify!($end))?,)?
                            lifecycle: lifecycle(lc.value(i))?,
                            tier: tier.value(i).to_owned(),
                            flags: Flags(flags.value(i)),
                            acl_set_id: nz(AclSetId::new(acl.value(i)), "acl_set_id")?,
                            correction: opt_str(correction, i),
                            batch_id: batch_id.value(i).to_owned(),
                            state_note: state_note.and_then(|a| opt_str(a, i)),
                        })
                    })
            }
        }
    };
}

item_state_row!(
    VersionStateRow,
    version_id,
    VersionId,
    TableKind::VersionState,
    schema::version_state_schema
);
item_state_row!(
    EdgeStateRow,
    edge_id,
    EdgeId,
    TableKind::EdgeState,
    schema::edge_state_schema,
    end_asserted_at
);

impl CanonicalRow for PassageRow {
    fn table() -> TableKind {
        TableKind::Passages
    }
    fn schema() -> SchemaRef {
        schema::passages_schema()
    }
    fn to_columns(rows: &[Self]) -> Result<Vec<ArrayRef>> {
        Ok(vec![
            u64s(rows.iter().map(|r| r.version_id.get())),
            u32s(rows.iter().map(|r| r.seq)),
            u32s(rows.iter().map(|r| r.byte_start)),
            u32s(rows.iter().map(|r| r.byte_len)),
        ])
    }
    fn from_batch(b: &RecordBatch) -> Result<Vec<Self>> {
        let version_id = req::<UInt64Array>(b, "version_id")?;
        let seq = req::<UInt32Array>(b, "seq")?;
        let start = req::<UInt32Array>(b, "byte_start")?;
        let len = req::<UInt32Array>(b, "byte_len")?;
        collect_rows(b.num_rows(), |i| {
            Ok(Self {
                version_id: nz(VersionId::new(version_id.value(i)), "version_id")?,
                seq: seq.value(i),
                byte_start: start.value(i),
                byte_len: len.value(i),
            })
        })
    }
}

impl CanonicalRow for EdgeRow {
    fn table() -> TableKind {
        TableKind::Edges
    }
    fn schema() -> SchemaRef {
        schema::edges_schema()
    }
    fn to_columns(rows: &[Self]) -> Result<Vec<ArrayRef>> {
        if let Some(r) = rows
            .iter()
            .find(|r| r.dst_node.is_some() == r.dst_mention.is_some())
        {
            return Err(CanonicalError::invalid(format!(
                "edge {}: exactly one of dst_node, dst_mention must be set",
                r.edge_id
            )));
        }
        Ok(vec![
            u64s(rows.iter().map(|r| r.edge_id.get())),
            strs(rows.iter().map(|r| r.kind.as_str())),
            u32s(rows.iter().map(|r| r.src_node.get())),
            opt_u32s(rows.iter().map(|r| r.dst_node.map(NodeId::get))),
            opt_u64s(rows.iter().map(|r| r.dst_mention.map(MentionId::get))),
            u8s(rows.iter().map(|r| r.severity)),
            Arc::new(span_array(rows.iter().map(|r| r.evidence))?),
            Arc::new(span_array(rows.iter().map(|r| r.target_span))?),
            attrs_array(rows.iter().map(|r| &r.attrs))?,
            source_array(rows.iter().map(|r| &r.source))?,
            u64s(rows.iter().map(|r| r.created_tx.get())),
            opt_strs(rows.iter().map(|r| r.created_by.as_deref())),
        ])
    }
    fn from_batch(b: &RecordBatch) -> Result<Vec<Self>> {
        let edge_id = req::<UInt64Array>(b, "edge_id")?;
        let kind = req::<StringArray>(b, "kind")?;
        let src = req::<UInt32Array>(b, "src_node")?;
        let dst_node = opt::<UInt32Array>(b, "dst_node")?;
        let dst_mention = opt::<UInt64Array>(b, "dst_mention")?;
        let severity = req::<UInt8Array>(b, "severity")?;
        let evidence = SpanCols::new(column(b, "evidence")?.as_ref(), "evidence")?;
        let target = SpanCols::new(column(b, "target_span")?.as_ref(), "target_span")?;
        let attrs = AttrCols::new(b)?;
        let source = SourceCols::new(b)?;
        let created_tx = req::<UInt64Array>(b, "created_tx")?;
        let created_by = absent_or::<StringArray>(b, schema::CREATED_BY_COLUMN)?;
        collect_rows(b.num_rows(), |i| {
            let row = Self {
                edge_id: nz(EdgeId::new(edge_id.value(i)), "edge_id")?,
                kind: kind.value(i).to_owned(),
                src_node: nz(NodeId::new(src.value(i)), "src_node")?,
                dst_node: opt_prim(dst_node, i)
                    .map(|v| nz(NodeId::new(v), "dst_node"))
                    .transpose()?,
                dst_mention: opt_prim(dst_mention, i)
                    .map(|v| nz(MentionId::new(v), "dst_mention"))
                    .transpose()?,
                severity: severity.value(i),
                evidence: evidence.get(i)?,
                target_span: target.get(i)?,
                attrs: attrs.get(i)?,
                source: source.get(i)?,
                created_tx: tx(created_tx.value(i))?,
                created_by: created_by.and_then(|a| opt_str(a, i)),
            };
            if row.dst_node.is_some() == row.dst_mention.is_some() {
                return Err(CanonicalError::corrupt(format!(
                    "edge {}: exactly one of dst_node, dst_mention must be set",
                    row.edge_id
                )));
            }
            Ok(row)
        })
    }
}

impl CanonicalRow for MentionRow {
    fn table() -> TableKind {
        TableKind::Mentions
    }
    fn schema() -> SchemaRef {
        schema::mentions_schema()
    }
    fn to_columns(rows: &[Self]) -> Result<Vec<ArrayRef>> {
        Ok(vec![
            u64s(rows.iter().map(|r| r.mention_id.get())),
            Arc::new(span_array(rows.iter().map(|r| Some(r.span)))?),
            strs(rows.iter().map(|r| r.surface.as_str())),
            opt_strs(rows.iter().map(|r| r.expected_kind.as_deref())),
            source_array(rows.iter().map(|r| &r.source))?,
            u64s(rows.iter().map(|r| r.created_tx.get())),
            opt_strs(rows.iter().map(|r| r.created_by.as_deref())),
        ])
    }
    fn from_batch(b: &RecordBatch) -> Result<Vec<Self>> {
        let mention_id = req::<UInt64Array>(b, "mention_id")?;
        let span = SpanCols::new(req::<StructArray>(b, "span")?, "span")?;
        let surface = req::<StringArray>(b, "surface")?;
        let expected_kind = opt::<StringArray>(b, "expected_kind")?;
        let source = SourceCols::new(b)?;
        let created_tx = req::<UInt64Array>(b, "created_tx")?;
        let created_by = absent_or::<StringArray>(b, schema::CREATED_BY_COLUMN)?;
        collect_rows(b.num_rows(), |i| {
            Ok(Self {
                mention_id: nz(MentionId::new(mention_id.value(i)), "mention_id")?,
                span: span.req(i)?,
                surface: surface.value(i).to_owned(),
                expected_kind: opt_str(expected_kind, i),
                source: source.get(i)?,
                created_tx: tx(created_tx.value(i))?,
                created_by: created_by.and_then(|a| opt_str(a, i)),
            })
        })
    }
}

impl CanonicalRow for MentionStateRow {
    fn table() -> TableKind {
        TableKind::MentionState
    }
    fn schema() -> SchemaRef {
        schema::mention_state_schema()
    }
    fn to_columns(rows: &[Self]) -> Result<Vec<ArrayRef>> {
        Ok(vec![
            u64s(rows.iter().map(|r| r.mention_id.get())),
            u64s(rows.iter().map(|r| r.tx.get())),
            opt_u32s(rows.iter().map(|r| r.node_id.map(NodeId::get))),
            u8s(rows.iter().map(|r| r.lifecycle.as_u8())),
            u16s(rows.iter().map(|r| r.confidence)),
            strs(rows.iter().map(|r| r.batch_id.as_str())),
        ])
    }
    fn from_batch(b: &RecordBatch) -> Result<Vec<Self>> {
        let mention_id = req::<UInt64Array>(b, "mention_id")?;
        let txs = req::<UInt64Array>(b, "tx")?;
        let node_id = opt::<UInt32Array>(b, "node_id")?;
        let lc = req::<UInt8Array>(b, "lifecycle")?;
        let confidence = req::<UInt16Array>(b, "confidence")?;
        let batch_id = req::<StringArray>(b, "batch_id")?;
        collect_rows(b.num_rows(), |i| {
            Ok(Self {
                mention_id: nz(MentionId::new(mention_id.value(i)), "mention_id")?,
                tx: tx(txs.value(i))?,
                node_id: opt_prim(node_id, i)
                    .map(|v| nz(NodeId::new(v), "node_id"))
                    .transpose()?,
                lifecycle: lifecycle(lc.value(i))?,
                confidence: confidence.value(i),
                batch_id: batch_id.value(i).to_owned(),
            })
        })
    }
}

impl CanonicalRow for ReviewRow {
    fn table() -> TableKind {
        TableKind::Reviews
    }
    fn schema() -> SchemaRef {
        schema::reviews_schema()
    }
    fn to_columns(rows: &[Self]) -> Result<Vec<ArrayRef>> {
        if let Some(r) = rows
            .iter()
            .find(|r| target_of(&TargetType::V1, &r.target_type).is_none())
        {
            return Err(CanonicalError::invalid(format!(
                "review {}: unknown target_type {:?}",
                r.review_id, r.target_type
            )));
        }
        Ok(vec![
            u64s(rows.iter().map(|r| r.review_id.get())),
            strs(rows.iter().map(|r| r.target_type.as_str())),
            u64s(rows.iter().map(|r| r.target_id)),
            strs(rows.iter().map(|r| r.principal.as_str())),
            strs(rows.iter().map(|r| r.principal_class.as_str())),
            strs(rows.iter().map(|r| r.verdict.as_str())),
            opt_strs(rows.iter().map(|r| r.tier.as_deref())),
            opt_strs(rows.iter().map(|r| r.note.as_deref())),
            u64s(rows.iter().map(|r| r.tx.get())),
        ])
    }
    fn from_batch(b: &RecordBatch) -> Result<Vec<Self>> {
        let review_id = req::<UInt64Array>(b, "review_id")?;
        let target_type = req::<StringArray>(b, "target_type")?;
        let target_id = req::<UInt64Array>(b, "target_id")?;
        let principal = req::<StringArray>(b, "principal")?;
        let principal_class = req::<StringArray>(b, "principal_class")?;
        let verdict = req::<StringArray>(b, "verdict")?;
        let tier = opt::<StringArray>(b, "tier")?;
        let note = opt::<StringArray>(b, "note")?;
        let txs = req::<UInt64Array>(b, "tx")?;
        collect_rows(b.num_rows(), |i| {
            let t = target_type.value(i);
            if target_of(&TargetType::V1, t).is_none() {
                return Err(CanonicalError::corrupt(format!(
                    "review {}: unknown target_type {t:?}",
                    review_id.value(i)
                )));
            }
            Ok(Self {
                review_id: nz(ReviewId::new(review_id.value(i)), "review_id")?,
                target_type: t.to_owned(),
                target_id: target_id.value(i),
                principal: principal.value(i).to_owned(),
                principal_class: principal_class.value(i).to_owned(),
                verdict: verdict.value(i).to_owned(),
                tier: opt_str(tier, i),
                note: opt_str(note, i),
                tx: tx(txs.value(i))?,
            })
        })
    }
}

impl CanonicalRow for AclSetRow {
    fn table() -> TableKind {
        TableKind::AclSets
    }
    fn schema() -> SchemaRef {
        schema::acl_sets_schema()
    }
    fn to_columns(rows: &[Self]) -> Result<Vec<ArrayRef>> {
        for r in rows {
            check_sorted_distinct(&r.allow, "allow")
                .and_then(|()| check_sorted_distinct(&r.deny, "deny"))
                .map_err(|e| CanonicalError::invalid(format!("acl set {}: {e}", r.acl_set_id)))?;
        }
        Ok(vec![
            u32s(rows.iter().map(|r| r.acl_set_id.get())),
            utf8_list_array(rows.iter().map(|r| r.allow.as_slice()))?,
            utf8_list_array(rows.iter().map(|r| r.deny.as_slice()))?,
            u64s(rows.iter().map(|r| r.created_tx.get())),
        ])
    }
    fn from_batch(b: &RecordBatch) -> Result<Vec<Self>> {
        let acl_set_id = req::<UInt32Array>(b, "acl_set_id")?;
        let allow = req::<ListArray>(b, "allow")?;
        let deny = req::<ListArray>(b, "deny")?;
        let allow_items: &StringArray = downcast(allow.values().as_ref(), "allow.item")?;
        let deny_items: &StringArray = downcast(deny.values().as_ref(), "deny.item")?;
        if allow_items.null_count() > 0 || deny_items.null_count() > 0 {
            return Err(CanonicalError::corrupt("acl label is null"));
        }
        let created_tx = req::<UInt64Array>(b, "created_tx")?;
        let labels = |list: &ListArray, items: &StringArray, i: usize| -> Result<Vec<String>> {
            Ok(list_range(list, i)?
                .unwrap_or(0..0)
                .map(|j| items.value(j).to_owned())
                .collect())
        };
        collect_rows(b.num_rows(), |i| {
            let row = Self {
                acl_set_id: nz(AclSetId::new(acl_set_id.value(i)), "acl_set_id")?,
                allow: labels(allow, allow_items, i)?,
                deny: labels(deny, deny_items, i)?,
                created_tx: tx(created_tx.value(i))?,
            };
            check_sorted_distinct(&row.allow, "allow")
                .and_then(|()| check_sorted_distinct(&row.deny, "deny"))
                .map_err(|e| CanonicalError::corrupt(format!("acl set {}: {e}", row.acl_set_id)))?;
            Ok(row)
        })
    }
}

impl CanonicalRow for ErasureRow {
    fn table() -> TableKind {
        TableKind::Erasures
    }
    fn schema() -> SchemaRef {
        schema::erasures_schema()
    }
    fn to_columns(rows: &[Self]) -> Result<Vec<ArrayRef>> {
        if let Some(r) = rows
            .iter()
            .find(|r| target_of(&TargetType::ALL, &r.target_type).is_none())
        {
            return Err(CanonicalError::invalid(format!(
                "erasure of {}: unknown target_type {:?}",
                r.target_id, r.target_type
            )));
        }
        Ok(vec![
            strs(rows.iter().map(|r| r.target_type.as_str())),
            u64s(rows.iter().map(|r| r.target_id)),
            u64s(rows.iter().map(|r| r.tx.get())),
            strs(rows.iter().map(|r| r.reason.as_str())),
            strs(rows.iter().map(|r| r.principal.as_str())),
        ])
    }
    fn from_batch(b: &RecordBatch) -> Result<Vec<Self>> {
        let target_type = req::<StringArray>(b, "target_type")?;
        let target_id = req::<UInt64Array>(b, "target_id")?;
        let txs = req::<UInt64Array>(b, "tx")?;
        let reason = req::<StringArray>(b, "reason")?;
        let principal = req::<StringArray>(b, "principal")?;
        collect_rows(b.num_rows(), |i| {
            let t = target_type.value(i);
            if target_of(&TargetType::ALL, t).is_none() {
                return Err(CanonicalError::corrupt(format!(
                    "erasure of {}: unknown target_type {t:?}",
                    target_id.value(i)
                )));
            }
            Ok(Self {
                target_type: t.to_owned(),
                target_id: target_id.value(i),
                tx: tx(txs.value(i))?,
                reason: reason.value(i).to_owned(),
                principal: principal.value(i).to_owned(),
            })
        })
    }
}

impl CanonicalRow for WithdrawalRow {
    fn table() -> TableKind {
        TableKind::Withdrawals
    }
    fn schema() -> SchemaRef {
        schema::withdrawals_schema()
    }
    fn to_columns(rows: &[Self]) -> Result<Vec<ArrayRef>> {
        Ok(vec![
            strs(rows.iter().map(|r| r.batch_id.as_str())),
            u64s(rows.iter().map(|r| r.tx.get())),
            strs(rows.iter().map(|r| r.principal.as_str())),
            strs(rows.iter().map(|r| r.reason.as_str())),
            bools(rows.iter().map(|r| r.purge)),
        ])
    }
    fn from_batch(b: &RecordBatch) -> Result<Vec<Self>> {
        let batch_id = req::<StringArray>(b, "batch_id")?;
        let txs = req::<UInt64Array>(b, "tx")?;
        let principal = req::<StringArray>(b, "principal")?;
        let reason = req::<StringArray>(b, "reason")?;
        let purge = req::<BooleanArray>(b, "purge")?;
        collect_rows(b.num_rows(), |i| {
            Ok(Self {
                batch_id: batch_id.value(i).to_owned(),
                tx: tx(txs.value(i))?,
                principal: principal.value(i).to_owned(),
                reason: reason.value(i).to_owned(),
                purge: purge.value(i),
            })
        })
    }
}

impl CanonicalRow for ChangeRow {
    fn table() -> TableKind {
        TableKind::Changes
    }
    fn schema() -> SchemaRef {
        schema::changes_schema()
    }
    fn to_columns(rows: &[Self]) -> Result<Vec<ArrayRef>> {
        Ok(vec![
            u64s(rows.iter().map(|r| r.tx.get())),
            u32s(rows.iter().map(|r| r.seq)),
            strs(rows.iter().map(|r| r.op.as_str())),
            strs(rows.iter().map(|r| r.entity.as_str())),
            u64s(rows.iter().map(|r| r.id)),
            opt_strs(rows.iter().map(|r| r.uri.as_deref())),
            strs(rows.iter().map(|r| r.batch_id.as_str())),
            strs(rows.iter().map(|r| r.cause.as_str())),
        ])
    }
    fn from_batch(b: &RecordBatch) -> Result<Vec<Self>> {
        let txs = req::<UInt64Array>(b, "tx")?;
        let seq = req::<UInt32Array>(b, "seq")?;
        let op = req::<StringArray>(b, "op")?;
        let entity = req::<StringArray>(b, "entity")?;
        let id = req::<UInt64Array>(b, "id")?;
        let uri = opt::<StringArray>(b, "uri")?;
        let batch_id = req::<StringArray>(b, "batch_id")?;
        let cause = req::<StringArray>(b, "cause")?;
        collect_rows(b.num_rows(), |i| {
            Ok(Self {
                tx: tx(txs.value(i))?,
                seq: seq.value(i),
                op: op.value(i).to_owned(),
                entity: entity.value(i).to_owned(),
                id: id.value(i),
                uri: opt_str(uri, i),
                batch_id: batch_id.value(i).to_owned(),
                cause: cause.value(i).to_owned(),
            })
        })
    }
}
