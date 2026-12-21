use std::ops::Range;

use bytes::{Buf, Bytes};
use parquet::errors::ParquetError;
use parquet::file::reader::{ChunkReader, Length};

use super::end_of;
use crate::error::{CanonicalError, Result};
use crate::format::ByteRangeReader;

fn to_parquet_err(e: CanonicalError) -> ParquetError {
    ParquetError::External(Box::new(e))
}

/// Serves footer and page-index reads straight from a [`ByteRangeReader`].
pub(super) struct FooterReader<'a>(pub(super) &'a dyn ByteRangeReader);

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
pub(super) struct SparseReader {
    len: u64,
    chunks: Vec<(u64, Bytes)>,
}

impl SparseReader {
    pub(super) fn fetch(reader: &dyn ByteRangeReader, mut ranges: Vec<Range<u64>>) -> Result<Self> {
        ranges.retain(|r| r.start < r.end);
        ranges.sort_unstable_by_key(|r| (r.start, r.end));
        let mut merged: Vec<Range<u64>> = Vec::with_capacity(ranges.len());
        for r in ranges {
            match merged.last_mut() {
                Some(last) if r.start <= last.end => last.end = last.end.max(r.end),
                _ => merged.push(r),
            }
        }
        let bytes = reader.read_ranges(&merged)?;
        if bytes.len() != merged.len() {
            return Err(CanonicalError::corrupt(format!(
                "asked for {} byte ranges, read {}",
                merged.len(),
                bytes.len()
            )));
        }
        let chunks = merged.iter().map(|r| r.start).zip(bytes).collect();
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
