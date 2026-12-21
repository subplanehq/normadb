//! The format-neutral canonical file interface (spec 02 §7).
//!
//! The rest of NormaDB touches canonical files only through
//! [`CanonicalFormat`]. A backend must:
//!
//! 1. write Arrow record batches with the schemas of spec 02 §5 to one
//!    immutable file, preserving row order ([`CanonicalFormat::writer`],
//!    [`CanonicalFormat::write_table`]);
//! 2. read any subset of columns for any set of row positions without reading
//!    the whole file ([`CanonicalFormat::take`]);
//! 3. scan with column projection and min/max pruning on the columns of
//!    §7.1 ([`CanonicalFormat::scan`], [`ScanPredicate`]);
//! 4. expose the row count without reading data pages
//!    ([`CanonicalFormat::read_row_count`]);
//! 5. work over byte-range reads ([`ByteRangeReader`]);
//! 6. be readable by a general-purpose engine without NormaDB.
//!
//! v0.1 registers one backend, [`crate::parquet_backend::ParquetFormat`],
//! under the manifest format name [`FORMAT_PARQUET`].

use std::collections::BTreeMap;
use std::fmt;
use std::fs::File;
use std::io::Write;
use std::ops::Range;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use bytes::Bytes;
use normadb_types::{DbId, SegmentId};

use crate::error::{CanonicalError, Result};
use crate::table::TableKind;

/// The manifest `format` value of the Parquet backend.
pub const FORMAT_PARQUET: &str = "parquet";

/// Columns that carry min/max statistics and support pruning (spec 02 §7.1).
///
/// `asserted_at` is nullable (`null` = unknown); statistics cover its known
/// values only, so a range predicate on it never matches an unknown day, and
/// pages holding only unknown days are pruned by any range on it.
pub const STATS_COLUMNS: [&str; 10] = [
    "node_id",
    "version_id",
    "edge_id",
    "mention_id",
    "target_id",
    "tx",
    "valid_from",
    "valid_to",
    "asserted_at",
    "created_tx",
];

/// Random access to the bytes of one immutable file (spec 02 §2: object
/// stores provide byte-range reads).
pub trait ByteRangeReader: Send + Sync {
    /// The file length in bytes.
    fn len(&self) -> u64;

    /// Whether the file is empty.
    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Reads exactly the bytes in `range`.
    ///
    /// # Errors
    ///
    /// [`CanonicalError::InvalidInput`] if `range` is reversed or extends past
    /// the end of the file, and [`CanonicalError::Io`] (or a backend-specific
    /// error) if the read itself fails.
    fn read_range(&self, range: Range<u64>) -> Result<Bytes>;

    /// Reads every range of `ranges`, in order. A reader over a remote store
    /// overrides this to fetch them concurrently.
    ///
    /// # Errors
    ///
    /// As [`ByteRangeReader::read_range`], for any of the ranges.
    fn read_ranges(&self, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        ranges.iter().map(|r| self.read_range(r.clone())).collect()
    }
}

fn check_range(range: &Range<u64>, len: u64) -> Result<()> {
    if range.start > range.end || range.end > len {
        return Err(CanonicalError::invalid(format!(
            "byte range {range:?} outside a file of {len} bytes"
        )));
    }
    Ok(())
}

#[inline]
fn usize_of(v: u64) -> Result<usize> {
    usize::try_from(v).map_err(|_| CanonicalError::invalid("range exceeds usize"))
}

impl ByteRangeReader for Bytes {
    fn len(&self) -> u64 {
        u64::try_from(Self::len(self)).unwrap_or(u64::MAX)
    }

    fn read_range(&self, range: Range<u64>) -> Result<Bytes> {
        check_range(&range, ByteRangeReader::len(self))?;
        Ok(self.slice(usize_of(range.start)?..usize_of(range.end)?))
    }
}

impl ByteRangeReader for File {
    fn len(&self) -> u64 {
        self.metadata().map(|m| m.len()).unwrap_or(0)
    }

    fn read_range(&self, range: Range<u64>) -> Result<Bytes> {
        let stat_len_or_io_error = self.metadata()?.len();
        check_range(&range, stat_len_or_io_error)?;
        let mut buf = vec![0u8; usize_of(range.end - range.start)?];
        read_exact_at(self, &mut buf, range.start)?;
        Ok(Bytes::from(buf))
    }
}

#[cfg(unix)]
fn read_exact_at(file: &File, buf: &mut [u8], offset: u64) -> std::io::Result<()> {
    std::os::unix::fs::FileExt::read_exact_at(file, buf, offset)
}

#[cfg(windows)]
fn read_exact_at(file: &File, mut buf: &mut [u8], mut offset: u64) -> std::io::Result<()> {
    use std::os::windows::fs::FileExt;
    while !buf.is_empty() {
        match file.seek_read(buf, offset)? {
            0 => return Err(std::io::ErrorKind::UnexpectedEof.into()),
            n => {
                buf = &mut buf[n..];
                offset = u64::try_from(n)
                    .ok()
                    .and_then(|n| offset.checked_add(n))
                    .ok_or_else(|| std::io::Error::other("file offset overflows u64"))?;
            }
        }
    }
    Ok(())
}

impl<R: ByteRangeReader + ?Sized> ByteRangeReader for Arc<R> {
    fn len(&self) -> u64 {
        (**self).len()
    }

    fn read_range(&self, range: Range<u64>) -> Result<Bytes> {
        (**self).read_range(range)
    }
}

impl<R: ByteRangeReader + ?Sized> ByteRangeReader for &R {
    fn len(&self) -> u64 {
        (**self).len()
    }

    fn read_range(&self, range: Range<u64>) -> Result<Bytes> {
        (**self).read_range(range)
    }
}

/// A [`ByteRangeReader`] wrapper that counts reads and bytes read, and keeps
/// a log of the ranges requested. Used to assert that point reads stay
/// bounded.
pub struct CountingReader<R> {
    inner: R,
    reads: AtomicU64,
    bytes: AtomicU64,
    log: std::sync::Mutex<Vec<Range<u64>>>,
}

impl<R: ByteRangeReader> CountingReader<R> {
    /// Wraps `inner`.
    #[must_use]
    pub fn new(inner: R) -> Self {
        Self {
            inner,
            reads: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
            log: std::sync::Mutex::new(Vec::new()),
        }
    }

    /// Number of `read_range` calls so far.
    #[must_use]
    pub fn reads(&self) -> u64 {
        self.reads.load(Ordering::Relaxed)
    }

    /// Total bytes returned so far.
    #[must_use]
    pub fn bytes_read(&self) -> u64 {
        self.bytes.load(Ordering::Relaxed)
    }

    /// Every range requested so far, in order.
    #[must_use]
    pub fn ranges(&self) -> Vec<Range<u64>> {
        self.log().clone()
    }

    /// The range log. A panic while the lock was held cannot leave a
    /// `Vec` of ranges half-updated, so a poisoned lock is recovered instead
    /// of silently dropping the log.
    fn log(&self) -> std::sync::MutexGuard<'_, Vec<Range<u64>>> {
        self.log
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Resets the counters and the log.
    pub fn reset(&self) {
        self.reads.store(0, Ordering::Relaxed);
        self.bytes.store(0, Ordering::Relaxed);
        self.log().clear();
    }

    /// The wrapped reader.
    #[must_use]
    pub fn inner(&self) -> &R {
        &self.inner
    }
}

impl<R: ByteRangeReader> ByteRangeReader for CountingReader<R> {
    fn len(&self) -> u64 {
        self.inner.len()
    }

    fn read_range(&self, range: Range<u64>) -> Result<Bytes> {
        let out = self.inner.read_range(range.clone())?;
        self.reads.fetch_add(1, Ordering::Relaxed);
        self.bytes.fetch_add(
            u64::try_from(out.len()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        self.log().push(range);
        Ok(out)
    }
}

impl<R> fmt::Debug for CountingReader<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CountingReader")
            .field("reads", &self.reads.load(Ordering::Relaxed))
            .field("bytes", &self.bytes.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

/// Identity of a canonical file, recorded in its key-value metadata.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileWriteMeta {
    /// The table the file holds (`normadb.table`).
    pub table: TableKind,
    /// The segment (`normadb.segment_id`, 16 hex digits). `None` for the
    /// change log, which belongs to no segment; it is then written as `""`.
    pub segment_id: Option<SegmentId>,
    /// The database (`normadb.db_id`).
    pub db_id: DbId,
}

impl FileWriteMeta {
    /// Metadata for a segment table.
    #[must_use]
    pub fn segment(table: TableKind, segment_id: SegmentId, db_id: DbId) -> Self {
        Self {
            table,
            segment_id: Some(segment_id),
            db_id,
        }
    }

    /// Metadata for a change-log file.
    #[must_use]
    pub fn changes(db_id: DbId) -> Self {
        Self {
            table: TableKind::Changes,
            segment_id: None,
            db_id,
        }
    }

    /// The `normadb.*` key-value pairs every file carries (spec 02 §8).
    #[must_use]
    pub fn key_values(&self) -> BTreeMap<String, String> {
        BTreeMap::from([
            ("normadb.table".to_owned(), self.table.name().into_owned()),
            (
                crate::schema::SCHEMA_VERSION_KEY.to_owned(),
                self.table.schema_version().to_owned(),
            ),
            (
                "normadb.segment_id".to_owned(),
                self.segment_id.map(SegmentId::to_hex).unwrap_or_default(),
            ),
            ("normadb.db_id".to_owned(), self.db_id.to_string()),
        ])
    }
}

/// Summary of a written file.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WrittenFile {
    /// Rows written.
    pub rows: u64,
    /// Row groups (or the backend's equivalent unit).
    pub row_groups: usize,
}

/// A streaming writer of one canonical file.
pub trait TableWriter: Send {
    /// Appends a batch; row order is preserved.
    ///
    /// # Errors
    ///
    /// [`CanonicalError::Schema`] if the batch does not have the file's
    /// canonical schema, or a backend error if encoding or writing fails.
    fn write(&mut self, batch: &RecordBatch) -> Result<()>;

    /// Writes the footer and flushes the sink.
    ///
    /// # Errors
    ///
    /// A backend error if the footer cannot be encoded or the sink fails.
    fn finish(self: Box<Self>) -> Result<WrittenFile>;
}

/// An inclusive range on one §7.1 column. Values are compared as integers:
/// `uint32`/`uint64` IDs and transaction numbers as unsigned, `date32` days
/// as signed (so `DAY_MIN` is `i32::MIN`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ColumnRange {
    /// A column of [`STATS_COLUMNS`].
    pub column: String,
    /// Inclusive lower bound.
    pub min: Option<i128>,
    /// Inclusive upper bound.
    pub max: Option<i128>,
}

impl ColumnRange {
    /// Whether `[lo, hi]` intersects this range.
    #[must_use]
    pub fn overlaps(&self, lo: i128, hi: i128) -> bool {
        self.min.is_none_or(|m| hi >= m) && self.max.is_none_or(|m| lo <= m)
    }
}

/// A conjunction of column ranges used to prune row groups and pages.
///
/// Pruning is conservative: a scan returns every row that satisfies the
/// predicate, and may return others from row groups or pages that could
/// not be excluded by their statistics. Callers apply exact filters.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ScanPredicate {
    ranges: Vec<ColumnRange>,
}

impl ScanPredicate {
    /// A predicate that keeps everything.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds `min <= column <= max`; `column` must be in [`STATS_COLUMNS`].
    ///
    /// # Errors
    ///
    /// [`CanonicalError::InvalidInput`] if `column` has no pruning statistics.
    pub fn range(
        mut self,
        column: &str,
        min: Option<impl Into<i128>>,
        max: Option<impl Into<i128>>,
    ) -> Result<Self> {
        if !STATS_COLUMNS.contains(&column) {
            return Err(CanonicalError::invalid(format!(
                "column {column} has no pruning statistics (spec 02 §7.1)"
            )));
        }
        self.ranges.push(ColumnRange {
            column: column.to_owned(),
            min: min.map(Into::into),
            max: max.map(Into::into),
        });
        Ok(self)
    }

    /// Adds `column == value`.
    ///
    /// # Errors
    ///
    /// As [`ScanPredicate::range`].
    pub fn equals(self, column: &str, value: impl Into<i128>) -> Result<Self> {
        let v = value.into();
        self.range(column, Some(v), Some(v))
    }

    /// The ranges of this predicate.
    #[must_use]
    pub fn ranges(&self) -> &[ColumnRange] {
        &self.ranges
    }
}

/// A canonical file format backend (spec 02 §7).
pub trait CanonicalFormat: Send + Sync + fmt::Debug {
    /// The manifest `format` value, e.g. `"parquet"`.
    fn name(&self) -> &'static str;

    /// Opens a streaming writer over `out`. `schema` must be the canonical
    /// schema of `meta.table`.
    ///
    /// # Errors
    ///
    /// [`CanonicalError::Schema`] if `schema` is not the canonical schema of
    /// `meta.table`, or a backend error if the writer cannot be created.
    fn writer<'w>(
        &self,
        meta: &FileWriteMeta,
        schema: SchemaRef,
        out: Box<dyn Write + Send + 'w>,
    ) -> Result<Box<dyn TableWriter + 'w>>;

    /// Writes `batches` to one in-memory file.
    ///
    /// # Errors
    ///
    /// As [`CanonicalFormat::writer`], [`TableWriter::write`] and
    /// [`TableWriter::finish`].
    fn write_table(
        &self,
        meta: &FileWriteMeta,
        schema: SchemaRef,
        batches: &[RecordBatch],
    ) -> Result<Bytes> {
        let mut buf = Vec::new();
        {
            let mut w = self.writer(meta, schema, Box::new(&mut buf))?;
            for b in batches {
                w.write(b)?;
            }
            w.finish()?;
        }
        Ok(Bytes::from(buf))
    }

    /// Writes `batches` to a new file at `path` (which must not exist; files
    /// are immutable), syncs it and returns its length.
    ///
    /// # Errors
    ///
    /// [`CanonicalError::Io`] if `path` already exists or the file cannot be
    /// written or synced, and the errors of [`CanonicalFormat::write_table`].
    fn write_table_to_path(
        &self,
        meta: &FileWriteMeta,
        schema: SchemaRef,
        batches: &[RecordBatch],
        path: &Path,
    ) -> Result<u64> {
        let file = File::create_new(path)?;
        {
            let mut w = self.writer(meta, schema, Box::new(&file))?;
            for b in batches {
                w.write(b)?;
            }
            w.finish()?;
        }
        file.sync_all()?;
        Ok(file.metadata()?.len())
    }

    /// The file's Arrow schema, from the footer only.
    ///
    /// # Errors
    ///
    /// A read error from `reader`, or a backend error if the footer is
    /// malformed.
    fn read_schema(&self, reader: &dyn ByteRangeReader) -> Result<SchemaRef>;

    /// The file's `normadb.*` and other key-value metadata, from the footer.
    ///
    /// # Errors
    ///
    /// As [`CanonicalFormat::read_schema`].
    fn read_key_values(&self, reader: &dyn ByteRangeReader) -> Result<BTreeMap<String, String>>;

    /// The row count, read from the footer without touching data pages.
    ///
    /// # Errors
    ///
    /// As [`CanonicalFormat::read_schema`], and [`CanonicalError::Corrupt`]
    /// if the count is negative.
    fn read_row_count(&self, reader: &dyn ByteRangeReader) -> Result<u64>;

    /// Reads the columns `projection` (top-level field indices, in the order
    /// given; `None` for all) of the rows that may satisfy `predicate`, in
    /// file order.
    ///
    /// # Errors
    ///
    /// [`CanonicalError::InvalidInput`] if `projection` repeats or exceeds a
    /// column, a read error from `reader`, or a backend error if the file is
    /// corrupt.
    fn scan(
        &self,
        reader: &dyn ByteRangeReader,
        projection: Option<&[usize]>,
        predicate: Option<&ScanPredicate>,
    ) -> Result<Vec<RecordBatch>>;

    /// Reads the columns `projection` of the rows at `row_indices`, in the
    /// order requested (duplicates allowed), reading only the data pages
    /// that hold them. Returns a single batch.
    ///
    /// # Errors
    ///
    /// [`CanonicalError::InvalidInput`] if a row index is out of range or the
    /// projection is invalid, a read error from `reader`, or
    /// [`CanonicalError::Corrupt`] (or a backend error) if the file is
    /// corrupt.
    fn take(
        &self,
        reader: &dyn ByteRangeReader,
        row_indices: &[u64],
        projection: Option<&[usize]>,
    ) -> Result<Vec<RecordBatch>>;
}

/// The backends known to this process, by manifest format name.
#[derive(Clone, Debug)]
pub struct FormatRegistry {
    formats: BTreeMap<&'static str, Arc<dyn CanonicalFormat>>,
}

impl Default for FormatRegistry {
    /// A registry holding the Parquet reference backend.
    fn default() -> Self {
        let mut r = Self::empty();
        r.register(Arc::new(crate::parquet_backend::ParquetFormat::new()));
        r
    }
}

impl FormatRegistry {
    /// A registry with no backends.
    #[must_use]
    pub fn empty() -> Self {
        Self {
            formats: BTreeMap::new(),
        }
    }

    /// Registers (or replaces) a backend under its [`CanonicalFormat::name`].
    pub fn register(&mut self, format: Arc<dyn CanonicalFormat>) {
        self.formats.insert(format.name(), format);
    }

    /// The backend for a manifest `format` value.
    ///
    /// # Errors
    ///
    /// [`CanonicalError::UnknownFormat`] if no backend is registered as `name`.
    pub fn get(&self, name: &str) -> Result<Arc<dyn CanonicalFormat>> {
        self.formats
            .get(name)
            .cloned()
            .ok_or_else(|| CanonicalError::UnknownFormat(name.to_owned()))
    }

    /// Registered format names, sorted.
    #[must_use]
    pub fn names(&self) -> Vec<&'static str> {
        self.formats.keys().copied().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bytes_reader_and_counting() {
        let data = Bytes::from_static(b"0123456789");
        let c = CountingReader::new(data);
        assert_eq!(c.len(), 10);
        assert_eq!(&c.read_range(2..5).unwrap()[..], b"234");
        assert!(c.read_range(5..11).is_err());
        assert_eq!(c.reads(), 1);
        assert_eq!(c.bytes_read(), 3);
        assert_eq!(c.ranges(), vec![2..5]);
        c.reset();
        assert_eq!(c.reads(), 0);
    }

    #[test]
    fn file_reader() {
        let mut f = tempfile::tempfile().unwrap();
        f.write_all(b"hello world").unwrap();
        assert_eq!(ByteRangeReader::len(&f), 11);
        assert_eq!(&f.read_range(6..11).unwrap()[..], b"world");
        assert!(f.read_range(6..12).is_err());
    }

    #[test]
    fn predicate_validation() {
        assert!(ScanPredicate::new().equals("node_id", 3u32).is_ok());
        assert!(ScanPredicate::new().equals("uri", 3u32).is_err());
        let r = ColumnRange {
            column: "tx".into(),
            min: Some(10),
            max: Some(20),
        };
        assert!(r.overlaps(0, 10));
        assert!(r.overlaps(20, 30));
        assert!(!r.overlaps(21, 30));
        assert!(!r.overlaps(0, 9));
    }

    #[test]
    fn registry() {
        let r = FormatRegistry::default();
        assert_eq!(r.names(), vec![FORMAT_PARQUET]);
        assert!(r.get("parquet").is_ok());
        assert!(matches!(
            r.get("orc"),
            Err(CanonicalError::UnknownFormat(_))
        ));
    }
}
