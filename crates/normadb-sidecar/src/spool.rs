//! Temporary files for out-of-core builds: where they live
//! ([`TempLocation`]), a hashed output file ([`StreamedFileWriter`],
//! [`StreamedFile`]) and fixed-size record spill buckets.
//!
//! Every file is created with `tempfile`, so it is unlinked on creation (or
//! deleted on drop) and never outlives the build that made it.

use std::fmt;
use std::fs::File;
use std::io::{self, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use normadb_types::{ErrorCode, NormaError, Result, Sha256};
use sha2::Digest as _;

pub(crate) const IO_BUFFER_BYTES: usize = 1 << 20;
const SPILL_BUFFER_BYTES: usize = 64 * 1024;

#[cold]
#[inline(never)]
pub(crate) fn io_error(what: &str, e: &io::Error) -> NormaError {
    NormaError::new(ErrorCode::Unavailable, format!("sidecar: {what}: {e}"))
}

/// Where temporary files are created: a configured directory, or the
/// system temporary directory.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct TempLocation {
    dir: Option<PathBuf>,
}

impl TempLocation {
    /// The system temporary directory.
    #[must_use]
    pub fn system() -> Self {
        Self { dir: None }
    }

    /// A configured directory.
    #[must_use]
    pub fn in_dir(dir: impl Into<PathBuf>) -> Self {
        Self {
            dir: Some(dir.into()),
        }
    }

    /// The configured directory, or `None` for the system one.
    #[must_use]
    pub fn dir(&self) -> Option<&Path> {
        self.dir.as_deref()
    }

    /// Creates an anonymous temporary file, deleted when it is closed.
    ///
    /// # Errors
    ///
    /// `unavailable` when the file cannot be created.
    pub fn create(&self) -> Result<File> {
        match &self.dir {
            Some(d) => tempfile::tempfile_in(d),
            None => tempfile::tempfile(),
        }
        .map_err(|e| io_error("cannot create a temporary file", &e))
    }
}

pub(crate) fn rewind(file: &mut File) -> Result<()> {
    file.seek(SeekFrom::Start(0))
        .map(drop)
        .map_err(|e| io_error("cannot rewind a temporary file", &e))
}

pub(crate) fn into_rewound_file(out: BufWriter<File>) -> Result<File> {
    let mut file = out
        .into_inner()
        .map_err(|e| io_error("cannot flush a temporary file", e.error()))?;
    rewind(&mut file)?;
    Ok(file)
}

/// A temporary file being written, hashed with SHA-256 as it is written.
pub struct StreamedFileWriter {
    out: BufWriter<File>,
    hasher: sha2::Sha256,
    len: u64,
}

impl fmt::Debug for StreamedFileWriter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StreamedFileWriter")
            .field("len", &self.len)
            .finish_non_exhaustive()
    }
}

impl StreamedFileWriter {
    /// A new, empty temporary file under `location`.
    ///
    /// # Errors
    ///
    /// `unavailable` when the file cannot be created.
    pub fn create(location: &TempLocation) -> Result<Self> {
        Ok(Self {
            out: BufWriter::with_capacity(IO_BUFFER_BYTES, location.create()?),
            hasher: sha2::Sha256::new(),
            len: 0,
        })
    }

    /// Bytes written so far.
    #[must_use]
    #[inline]
    pub fn len(&self) -> u64 {
        self.len
    }

    /// Whether nothing was written yet.
    #[must_use]
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Appends `bytes`.
    ///
    /// # Errors
    ///
    /// `unavailable` when the write fails.
    pub fn write_bytes(&mut self, bytes: &[u8]) -> Result<()> {
        self.write_all(bytes)
            .map_err(|e| io_error("cannot write a temporary file", &e))
    }

    /// Flushes the file and returns it, rewound, with its size and SHA-256.
    ///
    /// # Errors
    ///
    /// `unavailable` when the file cannot be flushed or rewound.
    pub fn finish(self) -> Result<StreamedFile> {
        let file = into_rewound_file(self.out)?;
        Ok(StreamedFile {
            file,
            size: self.len,
            sha256: Sha256(self.hasher.finalize().into()),
        })
    }
}

impl Write for StreamedFileWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let n = self.out.write(buf)?;
        let written = buf.get(..n).unwrap_or(buf);
        self.hasher.update(written);
        self.len = self
            .len
            .saturating_add(u64::try_from(n).unwrap_or(u64::MAX));
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.out.flush()
    }
}

/// A finished temporary file with its size and SHA-256, ready to be
/// uploaded in chunks without loading it into memory. The file is deleted
/// when the handle is dropped.
#[derive(Debug)]
pub struct StreamedFile {
    file: File,
    size: u64,
    sha256: Sha256,
}

impl StreamedFile {
    /// The size in bytes.
    #[must_use]
    #[inline]
    pub fn size(&self) -> u64 {
        self.size
    }

    /// The SHA-256 of the whole file.
    #[must_use]
    #[inline]
    pub fn sha256(&self) -> Sha256 {
        self.sha256
    }

    /// The open file.
    #[must_use]
    #[inline]
    pub fn file(&self) -> &File {
        &self.file
    }

    /// The open file, its size and its SHA-256.
    #[must_use]
    pub fn into_parts(self) -> (File, u64, Sha256) {
        (self.file, self.size, self.sha256)
    }

    /// Reads the whole file into memory (for small files and tests).
    ///
    /// # Errors
    ///
    /// `unavailable` when the file cannot be read; `corrupt` when it no
    /// longer has its recorded size.
    pub fn read_to_vec(&self) -> Result<Vec<u8>> {
        let mut f = &self.file;
        f.seek(SeekFrom::Start(0))
            .map_err(|e| io_error("cannot rewind a temporary file", &e))?;
        let mut out = Vec::with_capacity(usize::try_from(self.size).unwrap_or(0));
        f.read_to_end(&mut out)
            .map_err(|e| io_error("cannot read a temporary file", &e))?;
        if u64::try_from(out.len()).unwrap_or(u64::MAX) != self.size {
            return Err(NormaError::corrupt(format!(
                "sidecar: temporary file has {} bytes; {} were written",
                out.len(),
                self.size
            )));
        }
        Ok(out)
    }
}

pub(crate) struct SpillBuckets {
    buckets: Vec<BufWriter<File>>,
}

impl SpillBuckets {
    pub(crate) fn new(location: &TempLocation, count: usize) -> Result<Self> {
        let mut buckets = Vec::with_capacity(count);
        for _ in 0..count {
            buckets.push(BufWriter::with_capacity(
                SPILL_BUFFER_BYTES,
                location.create()?,
            ));
        }
        Ok(Self { buckets })
    }

    pub(crate) fn push(&mut self, bucket: usize, record: &[u8]) -> Result<()> {
        let out = self.buckets.get_mut(bucket).ok_or_else(|| {
            NormaError::invalid_request(format!("sidecar: spill bucket {bucket} out of range"))
        })?;
        out.write_all(record)
            .map_err(|e| io_error("cannot write a spill file", &e))
    }

    pub(crate) fn finish(self) -> Result<Vec<File>> {
        self.buckets.into_iter().map(into_rewound_file).collect()
    }
}

pub(crate) fn read_whole(file: &mut File) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    file.read_to_end(&mut out)
        .map_err(|e| io_error("cannot read a spill file", &e))?;
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn streamed_file_hashes_what_was_written() {
        let mut w = StreamedFileWriter::create(&TempLocation::system()).unwrap();
        assert!(w.is_empty());
        w.write_bytes(b"hello ").unwrap();
        w.write_bytes(&[7u8; 3 * IO_BUFFER_BYTES + 5]).unwrap();
        let f = w.finish().unwrap();
        let mut want = b"hello ".to_vec();
        want.extend_from_slice(&[7u8; 3 * IO_BUFFER_BYTES + 5]);
        assert_eq!(f.size(), want.len() as u64);
        assert_eq!(f.sha256(), Sha256::digest(&want));
        assert_eq!(f.read_to_vec().unwrap(), want);
        assert_eq!(f.read_to_vec().unwrap(), want);
        let (file, size, sha) = f.into_parts();
        assert_eq!(file.metadata().unwrap().len(), size);
        assert_eq!(sha, Sha256::digest(&want));
    }

    #[test]
    fn empty_streamed_file() {
        let dir = tempfile::tempdir().unwrap();
        let loc = TempLocation::in_dir(dir.path());
        assert_eq!(loc.dir(), Some(dir.path()));
        let f = StreamedFileWriter::create(&loc).unwrap().finish().unwrap();
        assert_eq!(f.size(), 0);
        assert_eq!(f.sha256(), Sha256::digest(b""));
        assert!(f.read_to_vec().unwrap().is_empty());
    }

    #[test]
    fn missing_temp_dir_is_unavailable() {
        let dir = tempfile::tempdir().unwrap();
        let loc = TempLocation::in_dir(dir.path().join("absent"));
        let err = StreamedFileWriter::create(&loc).unwrap_err();
        assert_eq!(err.code(), ErrorCode::Unavailable);
    }

    #[test]
    fn spill_buckets_keep_append_order() {
        let mut s = SpillBuckets::new(&TempLocation::system(), 3).unwrap();
        for i in 0u8..30 {
            s.push(usize::from(i % 3), &[i, i]).unwrap();
        }
        assert!(s.push(3, &[0]).is_err());
        let files = s.finish().unwrap();
        assert_eq!(files.len(), 3);
        for (b, mut f) in files.into_iter().enumerate() {
            let bytes = read_whole(&mut f).unwrap();
            let want: Vec<u8> = (0u8..30)
                .filter(|i| usize::from(i % 3) == b)
                .flat_map(|i| [i, i])
                .collect();
            assert_eq!(bytes, want);
        }
    }
}
