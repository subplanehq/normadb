//! The Parquet reference backend (`format: "parquet"`, spec 02 §8).
//!
//! # Write profile
//!
//! | Property | Setting |
//! |---|---|
//! | Format version | `WriterVersion::PARQUET_2_0` (format 2.6 features, data page V2) |
//! | Row groups | at most 1,048,576 rows and at most 256 MiB of uncompressed Arrow data |
//! | Compression | Zstandard level 3, except `vector` (uncompressed) |
//! | `vector` | `PLAIN`, no dictionary, uncompressed |
//! | Data pages | 64 KiB target for `text_blocks.text` (`PLAIN`, so each full block is one page), 1 MiB otherwise |
//! | Page index | column index and offset index for every column (`EnabledStatistics::Page`) |
//! | Statistics | min/max for every column, so for every §7.1 column |
//! | Dictionary | only for the columns marked dictionary-encoded (`kind`, `scope`, `variant`, `tier`) |
//! | Arrow schema | embedded as `ARROW:schema` by `ArrowWriter` |
//! | Key-value | `normadb.table`, `normadb.schema_version`, `normadb.segment_id`, `normadb.db_id` |
//! | Bloom filters | disabled |
//!
//! `text_blocks.text` is written `PLAIN` rather than the V2 default
//! `DELTA_BYTE_ARRAY`: blocks are unique, so delta encoding saves nothing, and
//! its page-size estimate is low enough that two 64 KiB blocks would share a
//! page. With `PLAIN` every full block (at least 65,533 bytes plus its 4-byte
//! length) reaches the 64 KiB limit alone, so a point read of one block
//! fetches one page of about 64 KiB, as spec 02 §8 intends.
//!
//! # Read path
//!
//! Reads never hand the whole file to the decoder. The footer (and, when
//! needed, the page index) is read first; the reader then computes the exact
//! byte ranges it needs — whole column chunks for a scan, individual data
//! pages located through the offset index for a point read — fetches only
//! those through the [`ByteRangeReader`], and decodes from that sparse
//! buffer. Point reads use a [`RowSelection`] with
//! [`RowSelectionPolicy::Selectors`] so unselected pages are skipped without
//! being fetched or decoded.

use std::collections::BTreeMap;
use std::io::Write;
use std::ops::Range;
use std::sync::Arc;

use arrow::array::{Array, RecordBatch, StringArray, UInt64Array};
use arrow::compute::{concat_batches, take_record_batch};
use arrow::datatypes::{DataType, Schema, SchemaRef};
use arrow::error::ArrowError;
use bytes::{Buf, Bytes};
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder, RowSelection,
    RowSelectionPolicy, RowSelector,
};
use parquet::arrow::{ArrowSchemaConverter, ArrowWriter, ProjectionMask};
use parquet::basic::{Compression, Encoding, ZstdLevel};
use parquet::errors::ParquetError;
use parquet::file::metadata::{KeyValue, PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader};
use parquet::file::page_index::column_index::ColumnIndexMetaData;
use parquet::file::properties::{EnabledStatistics, WriterProperties, WriterVersion};
use parquet::file::reader::{ChunkReader, Length};
use parquet::file::statistics::Statistics;

use crate::error::{CanonicalError, Result};
use crate::format::{
    ByteRangeReader, CanonicalFormat, ColumnRange, FileWriteMeta, ScanPredicate, TableWriter,
    WrittenFile, FORMAT_PARQUET,
};
use crate::schema::{
    check_erasure_target, check_fields, check_schema, check_schema_version, check_versioned_schema,
    legacy_schema, SCHEMA_VERSION_KEY, SCHEMA_VERSION_V1, TEXT_COLUMN, VECTOR_COLUMN,
};

/// The key-value metadata key naming a file's canonical table.
const TABLE_KEY: &str = "normadb.table";
use crate::table::TableKind;

/// Maximum rows per row group.
pub const MAX_ROW_GROUP_ROWS: usize = 1_048_576;
/// Maximum uncompressed bytes per row group.
pub const MAX_ROW_GROUP_BYTES: usize = 256 * 1024 * 1024;
/// Target data page size of `text_blocks.text`.
pub const TEXT_PAGE_BYTES: usize = 64 * 1024;
/// Target data page size of every other column.
pub const DEFAULT_PAGE_BYTES: usize = 1024 * 1024;
/// Zstandard level.
pub const ZSTD_LEVEL: i32 = 3;
/// Truncation of string min/max statistics in the footer and column index,
/// so that 64 KiB text values do not bloat the metadata.
pub const STATISTICS_TRUNCATE_BYTES: usize = 64;

/// Rejects a file whose `normadb.schema_version` is present but not
/// accepted by this reader.
fn check_file_schema_version(md: &ParquetMetaData) -> Result<()> {
    match key_value(md, SCHEMA_VERSION_KEY) {
        Some(v) => check_schema_version(v),
        None => Ok(()),
    }
}

/// The value of the key-value metadata entry `key`, if present.
fn key_value<'a>(md: &'a ParquetMetaData, key: &str) -> Option<&'a str> {
    md.file_metadata()
        .key_value_metadata()
        .into_iter()
        .flatten()
        .find(|kv| kv.key == key)
        .map(|kv| kv.value.as_deref().unwrap_or_default())
}

/// The canonical table a file declares in `normadb.table`, if any.
fn file_table(md: &ParquetMetaData) -> Option<TableKind> {
    key_value(md, TABLE_KEY).and_then(|t| TableKind::parse(t).ok())
}

/// Rejects a file whose declared table and schema version disagree with
/// its columns: a version 1 `version_state` or `edge_state` file has no
/// `state_note`, a version 1 or 2 `versions`, `edges` or `mentions` file has
/// no `created_by`, and later files have them.
fn check_file_shape(md: &ParquetMetaData, schema: &Schema) -> Result<()> {
    let (Some(table), Some(version)) = (file_table(md), key_value(md, SCHEMA_VERSION_KEY)) else {
        return Ok(());
    };
    if legacy_schema(&table, SCHEMA_VERSION_V1).is_none() {
        return Ok(());
    }
    check_versioned_schema(&table, version, schema)
        .map_err(|e| CanonicalError::corrupt(e.to_string()))
}

/// Rejects decoded `erasures` rows whose `target_type` the file's schema
/// version does not define (W9 reader refusal): never ignored.
fn check_erasure_batches(md: &ParquetMetaData, batches: &[RecordBatch]) -> Result<()> {
    if file_table(md) != Some(TableKind::Erasures) {
        return Ok(());
    }
    let version = key_value(md, SCHEMA_VERSION_KEY).unwrap_or(SCHEMA_VERSION_V1);
    for b in batches {
        let Some(col) = b.column_by_name("target_type") else {
            continue;
        };
        let Some(strings) = col.as_any().downcast_ref::<StringArray>() else {
            return Err(CanonicalError::corrupt(
                "erasures: target_type is not a string",
            ));
        };
        for v in strings.iter().flatten() {
            check_erasure_target(version, v)?;
        }
    }
    Ok(())
}

/// The parsed footer of one Parquet file, page index included, loaded once
/// by [`ParquetFormat::load_metadata`] and reused by every
/// [`ParquetFormat::scan_with_metadata`] of that file.
#[derive(Clone)]
pub struct ParquetFileMetadata {
    meta: ArrowReaderMetadata,
}

impl ParquetFileMetadata {
    /// The number of row groups.
    #[must_use]
    pub fn num_row_groups(&self) -> usize {
        self.meta.metadata().num_row_groups()
    }
}

impl std::fmt::Debug for ParquetFileMetadata {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ParquetFileMetadata")
            .field("row_groups", &self.num_row_groups())
            .finish_non_exhaustive()
    }
}

/// The Parquet backend.
#[derive(Clone, Debug)]
pub struct ParquetFormat {
    max_row_group_rows: usize,
    max_row_group_bytes: usize,
    batch_size: usize,
}

impl Default for ParquetFormat {
    fn default() -> Self {
        Self::new()
    }
}

impl ParquetFormat {
    /// The backend with the limits of spec 02 §8.
    #[must_use]
    pub fn new() -> Self {
        Self {
            max_row_group_rows: MAX_ROW_GROUP_ROWS,
            max_row_group_bytes: MAX_ROW_GROUP_BYTES,
            batch_size: 8192,
        }
    }

    /// Lowers the row-group row limit (`1..=1_048_576`), e.g. to exercise
    /// pruning in tests.
    ///
    /// # Errors
    ///
    /// [`CanonicalError::InvalidInput`] if `rows` is outside the range.
    pub fn with_max_row_group_rows(mut self, rows: usize) -> Result<Self> {
        if rows == 0 || rows > MAX_ROW_GROUP_ROWS {
            return Err(CanonicalError::invalid(format!(
                "row group rows must be in 1..={MAX_ROW_GROUP_ROWS}"
            )));
        }
        self.max_row_group_rows = rows;
        Ok(self)
    }

    /// Lowers the row-group uncompressed byte limit (`1..=256 MiB`).
    ///
    /// # Errors
    ///
    /// [`CanonicalError::InvalidInput`] if `bytes` is outside the range.
    pub fn with_max_row_group_bytes(mut self, bytes: usize) -> Result<Self> {
        if bytes == 0 || bytes > MAX_ROW_GROUP_BYTES {
            return Err(CanonicalError::invalid(format!(
                "row group bytes must be in 1..={MAX_ROW_GROUP_BYTES}"
            )));
        }
        self.max_row_group_bytes = bytes;
        Ok(self)
    }

    /// The writer properties of the spec 02 §8 profile for one file.
    ///
    /// # Errors
    ///
    /// [`CanonicalError::Parquet`] if `schema` cannot be converted to a
    /// Parquet schema.
    pub fn writer_properties(
        &self,
        meta: &FileWriteMeta,
        schema: &Schema,
    ) -> Result<WriterProperties> {
        let kv = meta
            .key_values()
            .into_iter()
            .map(|(k, v)| KeyValue::new(k, v))
            .collect();
        let mut b = WriterProperties::builder()
            .set_writer_version(WriterVersion::PARQUET_2_0)
            .set_max_row_group_row_count(Some(self.max_row_group_rows))
            .set_max_row_group_bytes(Some(self.max_row_group_bytes))
            .set_compression(Compression::ZSTD(ZstdLevel::try_new(ZSTD_LEVEL)?))
            .set_dictionary_enabled(false)
            .set_data_page_size_limit(DEFAULT_PAGE_BYTES)
            .set_statistics_enabled(EnabledStatistics::Page)
            .set_offset_index_disabled(false)
            .set_statistics_truncate_length(Some(STATISTICS_TRUNCATE_BYTES))
            .set_column_index_truncate_length(Some(STATISTICS_TRUNCATE_BYTES))
            .set_bloom_filter_enabled(false)
            .set_key_value_metadata(Some(kv));

        let descr = ArrowSchemaConverter::new().convert(schema)?;
        let dict = meta.table.dictionary_columns();
        let vectors = matches!(meta.table, TableKind::Vectors(_));
        let text_blocks = meta.table == TableKind::TextBlocks;
        for leaf in descr.columns() {
            let path = leaf.path();
            let parts = path.parts();
            let root = parts.first().map(String::as_str).unwrap_or_default();
            let top_level = parts.len() == 1;
            if vectors && root == VECTOR_COLUMN {
                b = b
                    .set_column_compression(path.clone(), Compression::UNCOMPRESSED)
                    .set_column_dictionary_enabled(path.clone(), false)
                    .set_column_encoding(path.clone(), Encoding::PLAIN);
            } else if text_blocks && top_level && root == TEXT_COLUMN {
                b = b
                    .set_column_encoding(path.clone(), Encoding::PLAIN)
                    .set_column_data_page_size_limit(path.clone(), TEXT_PAGE_BYTES);
            } else if top_level && dict.contains(&root) {
                b = b.set_column_dictionary_enabled(path.clone(), true);
            }
        }
        Ok(b.build())
    }

    fn load(reader: &dyn ByteRangeReader, page_index: bool) -> Result<ArrowReaderMetadata> {
        let policy = if page_index {
            PageIndexPolicy::Optional
        } else {
            PageIndexPolicy::Skip
        };
        let options = ArrowReaderOptions::new().with_page_index_policy(policy);
        let meta = ArrowReaderMetadata::load(&FooterReader(reader), options)?;
        check_file_schema_version(meta.metadata())?;
        check_file_shape(meta.metadata(), meta.schema())?;
        Ok(meta)
    }

    fn footer(reader: &dyn ByteRangeReader) -> Result<ParquetMetaData> {
        Ok(ParquetMetaDataReader::new().parse_and_finish(&FooterReader(reader))?)
    }

    /// Reads and parses the footer and page index of a file, for repeated
    /// [`ParquetFormat::scan_with_metadata`] calls that skip that work.
    ///
    /// # Errors
    ///
    /// A read error from `reader`, or a backend error if the footer is
    /// malformed.
    pub fn load_metadata(reader: &dyn ByteRangeReader) -> Result<ParquetFileMetadata> {
        Ok(ParquetFileMetadata {
            meta: Self::load(reader, true)?,
        })
    }

    /// The row groups a scan with `predicate` reads, in file order.
    ///
    /// # Errors
    ///
    /// [`CanonicalError::Corrupt`] if the footer holds a negative row count.
    pub fn matching_row_groups(
        metadata: &ParquetFileMetadata,
        predicate: Option<&ScanPredicate>,
    ) -> Result<Vec<usize>> {
        Ok(scan_plan(&metadata.meta, predicate)?
            .into_iter()
            .map(|p| p.row_group)
            .collect())
    }

    /// [`CanonicalFormat::scan`] over a file whose footer `metadata` was
    /// loaded from the same bytes `reader` serves: only the data pages the
    /// plan needs are read.
    ///
    /// # Errors
    ///
    /// As [`CanonicalFormat::scan`].
    pub fn scan_with_metadata(
        &self,
        reader: &dyn ByteRangeReader,
        metadata: &ParquetFileMetadata,
        projection: Option<&[usize]>,
        predicate: Option<&ScanPredicate>,
    ) -> Result<Vec<RecordBatch>> {
        self.scan_loaded(reader, &metadata.meta, projection, predicate)
    }

    /// Reads one row group of a file whose footer `metadata` was loaded from
    /// the same bytes `reader` serves.
    ///
    /// # Errors
    ///
    /// As [`CanonicalFormat::scan`], or [`CanonicalError::Corrupt`] when
    /// `row_group` is out of range.
    pub fn scan_row_group(
        &self,
        reader: &dyn ByteRangeReader,
        metadata: &ParquetFileMetadata,
        row_group: usize,
        projection: Option<&[usize]>,
    ) -> Result<Vec<RecordBatch>> {
        let count = metadata.meta.metadata().num_row_groups();
        if row_group >= count {
            return Err(CanonicalError::Corrupt(format!(
                "row group {row_group} out of range (file has {count})"
            )));
        }
        let (roots, order) = resolve_projection(metadata.meta.schema(), projection)?;
        let plan = [RowGroupPlan {
            row_group,
            rows: None,
        }];
        self.read_plan(reader, &metadata.meta, &plan, &roots)?
            .iter()
            .map(|b| reorder(b, &order))
            .collect()
    }

    fn scan_loaded(
        &self,
        reader: &dyn ByteRangeReader,
        meta: &ArrowReaderMetadata,
        projection: Option<&[usize]>,
        predicate: Option<&ScanPredicate>,
    ) -> Result<Vec<RecordBatch>> {
        let (roots, order) = resolve_projection(meta.schema(), projection)?;
        let plan = scan_plan(meta, predicate)?;
        self.read_plan(reader, meta, &plan, &roots)?
            .iter()
            .map(|b| reorder(b, &order))
            .collect()
    }

    /// Fetches the byte ranges of `plan` and decodes the projected columns.
    fn read_plan(
        &self,
        reader: &dyn ByteRangeReader,
        meta: &ArrowReaderMetadata,
        plan: &[RowGroupPlan],
        roots: &[usize],
    ) -> Result<Vec<RecordBatch>> {
        if plan.is_empty() {
            return Ok(Vec::new());
        }
        let md = meta.metadata();
        let descr = md.file_metadata().schema_descr();
        let leaves: Vec<usize> = (0..descr.num_columns())
            .filter(|i| roots.contains(&descr.get_column_root_idx(*i)))
            .collect();
        let mut ranges = Vec::with_capacity(plan.len().saturating_mul(leaves.len()));
        let mut selectors = Vec::with_capacity(plan.len());
        let mut partial = false;
        for p in plan {
            let rg = md.row_group(p.row_group);
            let rg_rows = to_usize(rg.num_rows())?;
            let offset_index = md
                .offset_index()
                .and_then(|oi| oi.get(p.row_group))
                .filter(|v| !v.is_empty());
            for &leaf in &leaves {
                let col = rg.column(leaf);
                let (start, len) = col.byte_range();
                let pages = offset_index
                    .and_then(|oi| oi.get(leaf))
                    .map(|o| o.page_locations());
                match (&p.rows, pages) {
                    (Some(sel), Some(pages)) if !pages.is_empty() => {
                        let first = to_u64(pages[0].offset)?;
                        if first > start {
                            ranges.push(start..first);
                        }
                        for (j, page) in pages.iter().enumerate() {
                            let lo = to_usize(page.first_row_index)?;
                            let hi = match pages.get(j + 1) {
                                Some(n) => to_usize(n.first_row_index)?,
                                None => rg_rows,
                            };
                            if intersects(sel, lo..hi) {
                                let off = to_u64(page.offset)?;
                                let size = to_u64(page.compressed_page_size.into())?;
                                ranges.push(off..end_of(off, size)?);
                            }
                        }
                    }
                    _ => ranges.push(start..end_of(start, len)?),
                }
            }
            match &p.rows {
                None => selectors.push(RowSelector::select(rg_rows)),
                Some(sel) => {
                    partial = true;
                    selectors.reserve(sel.len().saturating_mul(2).saturating_add(1));
                    let mut pos = 0;
                    for r in sel {
                        if r.start > pos {
                            selectors.push(RowSelector::skip(r.start - pos));
                        }
                        selectors.push(RowSelector::select(r.len()));
                        pos = r.end;
                    }
                    if rg_rows > pos {
                        selectors.push(RowSelector::skip(rg_rows - pos));
                    }
                }
            }
        }
        let sparse = SparseReader::fetch(reader, ranges)?;
        let mask = ProjectionMask::roots(descr, roots.iter().copied());
        let mut builder = ParquetRecordBatchReaderBuilder::new_with_metadata(sparse, meta.clone())
            .with_row_groups(plan.iter().map(|p| p.row_group).collect())
            .with_projection(mask)
            .with_batch_size(self.batch_size);
        if partial {
            builder = builder
                .with_row_selection(RowSelection::from(selectors))
                .with_row_selection_policy(RowSelectionPolicy::Selectors);
        }
        let batches = builder
            .build()?
            .collect::<std::result::Result<Vec<_>, ArrowError>>()?;
        check_erasure_batches(md, &batches)?;
        Ok(batches)
    }
}

/// Rows to read from one row group: `None` for all, else sorted, disjoint,
/// non-empty row-group-local ranges.
struct RowGroupPlan {
    row_group: usize,
    rows: Option<Vec<Range<usize>>>,
}

fn scan_plan(
    meta: &ArrowReaderMetadata,
    predicate: Option<&ScanPredicate>,
) -> Result<Vec<RowGroupPlan>> {
    let md = meta.metadata();
    let bound = match predicate {
        Some(p) if !p.ranges().is_empty() => bind(md, meta.schema(), p),
        _ => Vec::new(),
    };
    let mut plan = Vec::with_capacity(md.num_row_groups());
    for rg in 0..md.num_row_groups() {
        let rgm = md.row_group(rg);
        if rgm.num_rows() == 0
            || !bound
                .iter()
                .all(|b| chunk_may_match(rgm.column(b.leaf).statistics(), b))
        {
            continue;
        }
        let rows = if bound.is_empty() {
            None
        } else {
            page_prune(md, rg, &bound)?
        };
        if rows.as_ref().is_some_and(Vec::is_empty) {
            continue;
        }
        plan.push(RowGroupPlan {
            row_group: rg,
            rows,
        });
    }
    Ok(plan)
}

fn intersects(sel: &[Range<usize>], r: Range<usize>) -> bool {
    let i = sel.partition_point(|s| s.end <= r.start);
    sel.get(i).is_some_and(|s| s.start < r.end)
}

#[inline]
fn to_usize(v: i64) -> Result<usize> {
    usize::try_from(v).map_err(|_| CanonicalError::corrupt(format!("negative or huge value {v}")))
}

#[inline]
fn to_u64(v: i64) -> Result<u64> {
    u64::try_from(v).map_err(|_| CanonicalError::corrupt(format!("negative offset {v}")))
}

/// `start + len` for a byte range taken from the footer, which is untrusted:
/// an overflow is corruption, never a wrap or a panic.
#[inline]
fn end_of(start: u64, len: u64) -> Result<u64> {
    start
        .checked_add(len)
        .ok_or_else(|| CanonicalError::corrupt(format!("byte range {start}+{len} overflows u64")))
}

/// The file's row count from the footer.
fn row_count(md: &ParquetMetaData) -> Result<u64> {
    u64::try_from(md.file_metadata().num_rows())
        .map_err(|_| CanonicalError::corrupt("negative row count"))
}

/// Resolves a projection to sorted root indices plus, for each requested
/// column, its position in the sorted list.
fn resolve_projection(
    schema: &Schema,
    projection: Option<&[usize]>,
) -> Result<(Vec<usize>, Vec<usize>)> {
    let n = schema.fields().len();
    let requested: Vec<usize> = match projection {
        None => (0..n).collect(),
        Some(p) => p.to_vec(),
    };
    let mut sorted = requested.clone();
    sorted.sort_unstable();
    sorted.dedup();
    if sorted.len() != requested.len() {
        return Err(CanonicalError::invalid("projection repeats a column"));
    }
    if let Some(bad) = sorted.iter().find(|i| **i >= n) {
        return Err(CanonicalError::invalid(format!(
            "projection index {bad} out of range for {n} columns"
        )));
    }
    let order = requested
        .iter()
        .map(|r| sorted.binary_search(r).unwrap_or_default())
        .collect();
    Ok((sorted, order))
}

fn reorder(batch: &RecordBatch, order: &[usize]) -> Result<RecordBatch> {
    if order.iter().enumerate().all(|(i, o)| i == *o) {
        return Ok(batch.clone());
    }
    Ok(batch.project(order)?)
}

/// How to read a §7.1 column's raw statistics as an integer.
#[derive(Clone, Copy)]
enum IntKind {
    U32,
    U64,
    I32,
    I64,
}

impl IntKind {
    fn of(dt: &DataType) -> Option<Self> {
        match dt {
            DataType::UInt32 => Some(Self::U32),
            DataType::UInt64 => Some(Self::U64),
            DataType::Date32 | DataType::Int32 => Some(Self::I32),
            DataType::Int64 => Some(Self::I64),
            _ => None,
        }
    }

    fn widen_i32(self, v: i32) -> i128 {
        match self {
            Self::U32 | Self::U64 => i128::from(u32::from_ne_bytes(v.to_ne_bytes())),
            Self::I32 | Self::I64 => i128::from(v),
        }
    }

    fn widen_i64(self, v: i64) -> i128 {
        match self {
            Self::U32 | Self::U64 => i128::from(u64::from_ne_bytes(v.to_ne_bytes())),
            Self::I32 | Self::I64 => i128::from(v),
        }
    }
}

/// A predicate range bound to a leaf column of the file.
struct BoundRange<'a> {
    range: &'a ColumnRange,
    leaf: usize,
    kind: IntKind,
}

fn bind<'a>(md: &ParquetMetaData, schema: &Schema, pred: &'a ScanPredicate) -> Vec<BoundRange<'a>> {
    let descr = md.file_metadata().schema_descr();
    pred.ranges()
        .iter()
        .filter_map(|range| {
            let kind = IntKind::of(schema.field_with_name(&range.column).ok()?.data_type())?;
            let leaf = (0..descr.num_columns()).find(
                |i| matches!(descr.column(*i).path().parts(), [only] if *only == range.column),
            )?;
            Some(BoundRange { range, leaf, kind })
        })
        .collect()
}

fn chunk_may_match(stats: Option<&Statistics>, b: &BoundRange<'_>) -> bool {
    let (lo, hi) = match stats {
        Some(Statistics::Int32(s)) => match (s.min_opt(), s.max_opt()) {
            (Some(lo), Some(hi)) => (b.kind.widen_i32(*lo), b.kind.widen_i32(*hi)),
            _ => return true,
        },
        Some(Statistics::Int64(s)) => match (s.min_opt(), s.max_opt()) {
            (Some(lo), Some(hi)) => (b.kind.widen_i64(*lo), b.kind.widen_i64(*hi)),
            _ => return true,
        },
        _ => return true,
    };
    b.range.overlaps(lo, hi)
}

/// Whether page `j` of a column index may hold rows inside the range.
fn page_may_match(ci: &ColumnIndexMetaData, j: usize, b: &BoundRange<'_>) -> bool {
    let (lo, hi) = match ci {
        ColumnIndexMetaData::INT32(c) => {
            if c.is_null_page(j) {
                return false;
            }
            match (c.min_value(j), c.max_value(j)) {
                (Some(lo), Some(hi)) => (b.kind.widen_i32(*lo), b.kind.widen_i32(*hi)),
                _ => return true,
            }
        }
        ColumnIndexMetaData::INT64(c) => {
            if c.is_null_page(j) {
                return false;
            }
            match (c.min_value(j), c.max_value(j)) {
                (Some(lo), Some(hi)) => (b.kind.widen_i64(*lo), b.kind.widen_i64(*hi)),
                _ => return true,
            }
        }
        _ => return true,
    };
    b.range.overlaps(lo, hi)
}

/// Row ranges of a row group that survive page-level pruning, or `None` if
/// nothing can be excluded at page level.
fn page_prune(
    md: &ParquetMetaData,
    rg: usize,
    bound: &[BoundRange<'_>],
) -> Result<Option<Vec<Range<usize>>>> {
    let (Some(ci), Some(oi)) = (md.column_index(), md.offset_index()) else {
        return Ok(None);
    };
    let (Some(ci), Some(oi)) = (ci.get(rg), oi.get(rg)) else {
        return Ok(None);
    };
    let rg_rows = to_usize(md.row_group(rg).num_rows())?;
    #[expect(
        clippy::single_range_in_vec_init,
        reason = "a list holding one row range, not a range of elements"
    )]
    let mut keep: Vec<Range<usize>> = vec![0..rg_rows];
    let mut pruned = false;
    for b in bound {
        let (Some(ci), Some(oi)) = (ci.get(b.leaf), oi.get(b.leaf)) else {
            continue;
        };
        let pages = oi.page_locations();
        let mut ok: Vec<Range<usize>> = Vec::with_capacity(pages.len());
        for (j, page) in pages.iter().enumerate() {
            let lo = to_usize(page.first_row_index)?;
            let hi = match pages.get(j + 1) {
                Some(n) => to_usize(n.first_row_index)?,
                None => rg_rows,
            };
            if page_may_match(ci, j, b) {
                match ok.last_mut() {
                    Some(last) if last.end == lo => last.end = hi,
                    _ => ok.push(lo..hi),
                }
            } else {
                pruned = true;
            }
        }
        keep = intersect_ranges(&keep, &ok);
    }
    Ok(pruned.then_some(keep))
}

fn intersect_ranges(a: &[Range<usize>], b: &[Range<usize>]) -> Vec<Range<usize>> {
    let (mut i, mut j) = (0, 0);
    let mut out = Vec::with_capacity(a.len().max(b.len()));
    while i < a.len() && j < b.len() {
        let lo = a[i].start.max(b[j].start);
        let hi = a[i].end.min(b[j].end);
        if lo < hi {
            out.push(lo..hi);
        }
        if a[i].end < b[j].end {
            i += 1;
        } else {
            j += 1;
        }
    }
    out
}

fn to_parquet_err(e: CanonicalError) -> ParquetError {
    ParquetError::External(Box::new(e))
}

/// Serves footer and page-index reads straight from a [`ByteRangeReader`].
struct FooterReader<'a>(&'a dyn ByteRangeReader);

impl Length for FooterReader<'_> {
    fn len(&self) -> u64 {
        self.0.len()
    }
}

impl ChunkReader for FooterReader<'_> {
    type T = bytes::buf::Reader<Bytes>;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        Ok(self
            .0
            .read_range(start..self.0.len())
            .map_err(to_parquet_err)?
            .reader())
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        let len = u64::try_from(length).map_err(|e| ParquetError::External(Box::new(e)))?;
        let end = end_of(start, len).map_err(to_parquet_err)?;
        self.0.read_range(start..end).map_err(to_parquet_err)
    }
}

/// The byte ranges a read plan fetched, served to the decoder. Any request
/// outside them is an error, which guarantees reads stay within the plan.
struct SparseReader {
    len: u64,
    chunks: Vec<(u64, Bytes)>,
}

impl SparseReader {
    fn fetch(reader: &dyn ByteRangeReader, mut ranges: Vec<Range<u64>>) -> Result<Self> {
        ranges.retain(|r| r.start < r.end);
        ranges.sort_unstable_by_key(|r| (r.start, r.end));
        let mut merged: Vec<Range<u64>> = Vec::with_capacity(ranges.len());
        for r in ranges {
            match merged.last_mut() {
                Some(last) if r.start <= last.end => last.end = last.end.max(r.end),
                _ => merged.push(r),
            }
        }
        let chunks = merged
            .into_iter()
            .map(|r| Ok((r.start, reader.read_range(r)?)))
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            len: reader.len(),
            chunks,
        })
    }

    fn chunk_at(&self, start: u64) -> parquet::errors::Result<&(u64, Bytes)> {
        let i = self.chunks.partition_point(|(s, _)| *s <= start);
        i.checked_sub(1)
            .and_then(|i| self.chunks.get(i))
            .filter(|(s, b)| {
                u64::try_from(b.len())
                    .ok()
                    .and_then(|n| s.checked_add(n))
                    .is_some_and(|end| start < end)
            })
            .ok_or_else(|| {
                ParquetError::General(format!("read at offset {start} outside the read plan"))
            })
    }
}

impl Length for SparseReader {
    fn len(&self) -> u64 {
        self.len
    }
}

impl ChunkReader for SparseReader {
    type T = bytes::buf::Reader<Bytes>;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        let (s, b) = self.chunk_at(start)?;
        let off = usize::try_from(start - s).map_err(|e| ParquetError::External(Box::new(e)))?;
        Ok(b.slice(off..).reader())
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        if length == 0 {
            return Ok(Bytes::new());
        }
        let (s, b) = self.chunk_at(start)?;
        let off = usize::try_from(start - s).map_err(|e| ParquetError::External(Box::new(e)))?;
        off.checked_add(length)
            .filter(|end| *end <= b.len())
            .map(|end| b.slice(off..end))
            .ok_or_else(|| {
                ParquetError::General(format!(
                    "read of {length} bytes at {start} outside the read plan"
                ))
            })
    }
}

struct ParquetTableWriter<'w> {
    inner: ArrowWriter<Box<dyn Write + Send + 'w>>,
    table: TableKind,
    schema: SchemaRef,
    max_rows: usize,
    max_bytes: usize,
    group_rows: usize,
    group_bytes: usize,
}

impl ParquetTableWriter<'_> {
    fn flush_group(&mut self) -> Result<()> {
        if self.group_rows > 0 {
            self.inner.flush()?;
        }
        self.group_rows = 0;
        self.group_bytes = 0;
        Ok(())
    }
}

impl TableWriter for ParquetTableWriter<'_> {
    fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        check_fields(&self.table, &self.schema, batch.schema_ref(), true)?;
        let rows = batch.num_rows();
        if rows == 0 {
            return Ok(());
        }
        let est_uncompressed_row_bytes = batch.get_array_memory_size().div_ceil(rows).max(1);
        let mut offset = 0;
        while offset < rows {
            let by_rows = self.max_rows - self.group_rows;
            let by_bytes = (self.max_bytes.saturating_sub(self.group_bytes)
                / est_uncompressed_row_bytes)
                .max(usize::from(self.group_rows == 0));
            let n = (rows - offset).min(by_rows).min(by_bytes);
            if n == 0 {
                self.flush_group()?;
                continue;
            }
            self.inner.write(&batch.slice(offset, n))?;
            offset += n;
            self.group_rows += n;
            self.group_bytes = self
                .group_bytes
                .saturating_add(n.saturating_mul(est_uncompressed_row_bytes));
            if self.group_rows >= self.max_rows
                || self.group_bytes.saturating_add(est_uncompressed_row_bytes) > self.max_bytes
            {
                self.flush_group()?;
            }
        }
        Ok(())
    }

    fn finish(self: Box<Self>) -> Result<WrittenFile> {
        let md = self.inner.close()?;
        Ok(WrittenFile {
            rows: row_count(&md)?,
            row_groups: md.num_row_groups(),
        })
    }
}

impl CanonicalFormat for ParquetFormat {
    fn name(&self) -> &'static str {
        FORMAT_PARQUET
    }

    fn writer<'w>(
        &self,
        meta: &FileWriteMeta,
        schema: SchemaRef,
        out: Box<dyn Write + Send + 'w>,
    ) -> Result<Box<dyn TableWriter + 'w>> {
        check_schema(&meta.table, &schema)?;
        let props = self.writer_properties(meta, &schema)?;
        let inner = ArrowWriter::try_new(out, schema.clone(), Some(props))?;
        Ok(Box::new(ParquetTableWriter {
            inner,
            table: meta.table.clone(),
            schema,
            max_rows: self.max_row_group_rows,
            max_bytes: self.max_row_group_bytes,
            group_rows: 0,
            group_bytes: 0,
        }))
    }

    fn read_schema(&self, reader: &dyn ByteRangeReader) -> Result<SchemaRef> {
        Ok(Self::load(reader, false)?.schema().clone())
    }

    fn read_key_values(&self, reader: &dyn ByteRangeReader) -> Result<BTreeMap<String, String>> {
        let md = Self::footer(reader)?;
        Ok(md
            .file_metadata()
            .key_value_metadata()
            .into_iter()
            .flatten()
            .map(|kv| (kv.key.clone(), kv.value.clone().unwrap_or_default()))
            .collect())
    }

    fn read_row_count(&self, reader: &dyn ByteRangeReader) -> Result<u64> {
        row_count(&Self::footer(reader)?)
    }

    fn scan(
        &self,
        reader: &dyn ByteRangeReader,
        projection: Option<&[usize]>,
        predicate: Option<&ScanPredicate>,
    ) -> Result<Vec<RecordBatch>> {
        let pruning = predicate.is_some_and(|p| !p.ranges().is_empty());
        let meta = Self::load(reader, pruning)?;
        self.scan_loaded(reader, &meta, projection, predicate)
    }

    fn take(
        &self,
        reader: &dyn ByteRangeReader,
        row_indices: &[u64],
        projection: Option<&[usize]>,
    ) -> Result<Vec<RecordBatch>> {
        let meta = Self::load(reader, true)?;
        let (roots, order) = resolve_projection(meta.schema(), projection)?;
        let md = meta.metadata();
        let projected = Arc::new(meta.schema().project(&roots)?);

        let mut sorted = row_indices.to_vec();
        sorted.sort_unstable();
        sorted.dedup();
        let total = row_count(md)?;
        if let Some(bad) = sorted.last().filter(|r| **r >= total) {
            return Err(CanonicalError::invalid(format!(
                "row {bad} out of range for {total} rows"
            )));
        }
        if sorted.is_empty() {
            return Ok(vec![reorder(&RecordBatch::new_empty(projected), &order)?]);
        }

        let mut plan: Vec<RowGroupPlan> = Vec::new();
        let mut rg_start = 0u64;
        let mut rg = 0usize;
        for &row in &sorted {
            loop {
                if rg >= md.num_row_groups() {
                    return Err(CanonicalError::corrupt(format!(
                        "row {row} lies beyond the last row group"
                    )));
                }
                let n = u64::try_from(md.row_group(rg).num_rows())
                    .map_err(|_| CanonicalError::corrupt("negative row count"))?;
                let rg_end = end_of(rg_start, n)?;
                if row < rg_end {
                    break;
                }
                rg_start = rg_end;
                rg += 1;
            }
            let local = usize::try_from(row - rg_start)
                .map_err(|_| CanonicalError::invalid("row index exceeds usize"))?;
            match plan.last_mut() {
                Some(p) if p.row_group == rg => {
                    let rows = p.rows.get_or_insert_with(Vec::new);
                    match rows.last_mut() {
                        Some(last) if last.end == local => last.end += 1,
                        _ => rows.push(local..local + 1),
                    }
                }
                #[expect(
                    clippy::single_range_in_vec_init,
                    reason = "a list holding one row range, not a range of elements"
                )]
                _ => plan.push(RowGroupPlan {
                    row_group: rg,
                    rows: Some(vec![local..local + 1]),
                }),
            }
        }

        let batches = self.read_plan(reader, &meta, &plan, &roots)?;
        let schema = batches.first().map_or(projected, RecordBatch::schema);
        let all = concat_batches(&schema, &batches)?;
        if all.num_rows() != sorted.len() {
            return Err(CanonicalError::corrupt(format!(
                "point read returned {} rows, expected {}",
                all.num_rows(),
                sorted.len()
            )));
        }
        let positions = UInt64Array::from_iter_values(row_indices.iter().map(|r| {
            u64::try_from(sorted.binary_search(r).unwrap_or_default()).unwrap_or_default()
        }));
        let out = take_record_batch(&all, &positions)?;
        Ok(vec![reorder(&out, &order)?])
    }
}

#[cfg(test)]
#[expect(
    clippy::single_range_in_vec_init,
    reason = "tests build lists of row ranges"
)]
mod tests {
    use super::*;

    #[test]
    fn range_helpers() {
        assert!(intersects(&[2..4, 8..9], 3..5));
        assert!(!intersects(&[2..4, 8..9], 4..8));
        assert!(intersects(&[2..4, 8..9], 0..100));
        assert_eq!(
            intersect_ranges(&[0..10, 20..30], &[5..25]),
            vec![5..10, 20..25]
        );
    }

    #[test]
    fn limits_are_validated() {
        assert!(ParquetFormat::new().with_max_row_group_rows(0).is_err());
        assert!(ParquetFormat::new()
            .with_max_row_group_rows(MAX_ROW_GROUP_ROWS + 1)
            .is_err());
        assert!(ParquetFormat::new().with_max_row_group_bytes(1).is_ok());
    }
}
