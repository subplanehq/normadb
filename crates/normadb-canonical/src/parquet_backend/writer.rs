//! Writing one canonical Parquet file.

use std::fs::File;
use std::io::Write;
use std::path::Path;

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use bytes::Bytes;
use parquet::arrow::ArrowWriter;

use super::{row_count, ParquetFormat};
#[cfg(doc)]
use crate::error::CanonicalError;
use crate::error::Result;
use crate::format::{FileWriteMeta, WrittenFile};
use crate::schema::{check_fields, check_schema};
use crate::table::TableKind;

/// A streaming writer of one canonical file, opened by
/// [`ParquetFormat::writer`].
pub struct ParquetTableWriter<W: Write + Send> {
    inner: ArrowWriter<W>,
    table: TableKind,
    schema: SchemaRef,
    max_rows: usize,
    max_bytes: usize,
    group_rows: usize,
    group_bytes: usize,
}

impl<W: Write + Send> ParquetTableWriter<W> {
    fn flush_group(&mut self) -> Result<()> {
        if self.group_rows > 0 {
            self.inner.flush()?;
        }
        self.group_rows = 0;
        self.group_bytes = 0;
        Ok(())
    }

    /// Appends a batch; row order is preserved.
    ///
    /// # Errors
    ///
    /// [`CanonicalError::Schema`] if the batch does not have the file's
    /// canonical schema, or a backend error if encoding or writing fails.
    pub fn write(&mut self, batch: &RecordBatch) -> Result<()> {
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

    /// Writes the footer and flushes the sink.
    ///
    /// # Errors
    ///
    /// A backend error if the footer cannot be encoded or the sink fails.
    pub fn finish(self) -> Result<WrittenFile> {
        let md = self.inner.close()?;
        Ok(WrittenFile {
            rows: row_count(&md)?,
            row_groups: md.num_row_groups(),
        })
    }
}

impl<W: Write + Send> std::fmt::Debug for ParquetTableWriter<W> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ParquetTableWriter")
            .field("table", &self.table)
            .finish_non_exhaustive()
    }
}

impl ParquetFormat {
    /// Opens a streaming writer over `out`. `schema` must be the canonical
    /// schema of `meta.table`.
    ///
    /// # Errors
    ///
    /// [`CanonicalError::Schema`] if `schema` is not the canonical schema of
    /// `meta.table`, or a backend error if the writer cannot be created.
    pub fn writer<W: Write + Send>(
        &self,
        meta: &FileWriteMeta,
        schema: SchemaRef,
        out: W,
    ) -> Result<ParquetTableWriter<W>> {
        check_schema(&meta.table, &schema)?;
        let props = self.writer_properties(meta, &schema)?;
        Ok(ParquetTableWriter {
            inner: ArrowWriter::try_new(out, schema.clone(), Some(props))?,
            table: meta.table.clone(),
            schema,
            max_rows: self.max_row_group_rows,
            max_bytes: self.max_row_group_bytes,
            group_rows: 0,
            group_bytes: 0,
        })
    }

    /// Writes `batches` to one in-memory file.
    ///
    /// # Errors
    ///
    /// As [`ParquetFormat::writer`], [`ParquetTableWriter::write`] and
    /// [`ParquetTableWriter::finish`].
    pub fn write_table(
        &self,
        meta: &FileWriteMeta,
        schema: SchemaRef,
        batches: &[RecordBatch],
    ) -> Result<Bytes> {
        let mut buf = Vec::new();
        let mut w = self.writer(meta, schema, &mut buf)?;
        for b in batches {
            w.write(b)?;
        }
        w.finish()?;
        Ok(Bytes::from(buf))
    }

    /// Writes `batches` to a new file at `path` (which must not exist; files
    /// are immutable), syncs it and returns its length.
    ///
    /// # Errors
    ///
    /// [`CanonicalError::Io`] if `path` already exists or the file cannot be
    /// written or synced, and the errors of [`ParquetFormat::write_table`].
    pub fn write_table_to_path(
        &self,
        meta: &FileWriteMeta,
        schema: SchemaRef,
        batches: &[RecordBatch],
        path: &Path,
    ) -> Result<u64> {
        let file = File::create_new(path)?;
        let mut w = self.writer(meta, schema, &file)?;
        for b in batches {
            w.write(b)?;
        }
        w.finish()?;
        file.sync_all()?;
        Ok(file.metadata()?.len())
    }
}
