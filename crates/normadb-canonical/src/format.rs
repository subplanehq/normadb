//! What the canonical file reader and writer share (spec 02 §7): byte-range
//! access to a file ([`ByteRangeReader`]), the identity written into it
//! ([`FileWriteMeta`]) and the ranges a scan prunes by ([`ScanPredicate`]).
//!
//! [`crate::parquet_backend::ParquetFormat`] reads and writes the files.

use std::collections::BTreeMap;
use std::fmt;
use std::fs::File;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use bytes::Bytes;
use normadb_types::{DbId, SegmentId};

use crate::error::{CanonicalError, Result};
use crate::table::TableKind;

/// The manifest `format` value of a Parquet file.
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
    /// Row groups.
    pub row_groups: usize,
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

#[cfg(test)]
mod tests {
    use std::io::Write;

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
}
