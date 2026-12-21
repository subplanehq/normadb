//! The per-segment block digests sidecar: a SHA-256 for every aligned
//! block of every canonical and index file of a segment.
//!
//! A cold range read of a file the sidecar covers fetches only the blocks
//! it needs and checks each against its recorded digest, instead of
//! streaming the whole file once to learn the digests. The sidecar is a
//! pure function of the bytes of the files it lists (G-REBUILD): files are
//! sorted by path, and each records its size, its whole-file SHA-256, its
//! block size and one digest per block.
//!
//! Layout, all integers little-endian:
//!
//! ```text
//! magic       8 bytes  "NRMXDGS1"
//! file count  u32
//! per file    path length u16, path (UTF-8), size u64, sha256 [32],
//!             block size u32, ceil(size / block size) digests [32]
//! ```
//!
//! Parsing is strict: unsorted or repeated paths, a zero block size, a
//! wrong digest count and trailing bytes are `corrupt`, so one value has
//! exactly one encoding.

use normadb_canonical::ByteRangeReader;
use normadb_types::{NormaError, Result, Sha256};

use crate::cache::BLOCK_SIZE;
use crate::manifest::FileRef;

const MAGIC: &[u8; 8] = b"NRMXDGS1";

/// The block digests of one file.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileDigests {
    /// Root-relative key.
    pub path: String,
    /// Size in bytes.
    pub size: u64,
    /// SHA-256 of the whole file.
    pub sha256: Sha256,
    /// Block size the digests cover.
    pub block_size: u32,
    /// One SHA-256 per block, in order; the last block may be short.
    pub blocks: Vec<Sha256>,
}

fn block_size_u32() -> u32 {
    u32::try_from(BLOCK_SIZE).unwrap_or(u32::MAX)
}

fn block_len() -> usize {
    usize::try_from(BLOCK_SIZE).unwrap_or(usize::MAX)
}

impl FileDigests {
    /// The digests of `bytes`, stored at `path`, over [`BLOCK_SIZE`] blocks.
    #[must_use]
    pub fn of_bytes(path: impl Into<String>, bytes: &[u8]) -> Self {
        Self {
            path: path.into(),
            size: u64::try_from(bytes.len()).unwrap_or(u64::MAX),
            sha256: Sha256::digest(bytes),
            block_size: block_size_u32(),
            blocks: bytes.chunks(block_len()).map(Sha256::digest).collect(),
        }
    }

    /// The digests of the file `reader` serves, stored at `path`, over
    /// [`BLOCK_SIZE`] blocks. Reads one block at a time, by position, so a
    /// file shared with a concurrent reader is safe to digest.
    ///
    /// # Errors
    ///
    /// The read errors of `reader`.
    pub fn of_reader(path: impl Into<String>, reader: &dyn ByteRangeReader) -> Result<Self> {
        use sha2::Digest as _;
        let size = reader.len();
        let mut whole = sha2::Sha256::new();
        let mut blocks =
            Vec::with_capacity(usize::try_from(size.div_ceil(BLOCK_SIZE)).unwrap_or(0));
        let mut at = 0u64;
        while at < size {
            let end = at.saturating_add(BLOCK_SIZE).min(size);
            let block = reader.read_range(at..end)?;
            whole.update(&block);
            blocks.push(Sha256::digest(&block));
            at = end;
        }
        Ok(Self {
            path: path.into(),
            size,
            sha256: Sha256(whole.finalize().into()),
            block_size: block_size_u32(),
            blocks,
        })
    }

    /// Whether these digests describe `file` (same key, size and SHA-256).
    #[must_use]
    pub fn describes(&self, file: &FileRef) -> bool {
        self.path == file.path && self.size == file.size && self.sha256 == file.sha256
    }

    fn expected_blocks(size: u64, block_size: u32) -> Option<u64> {
        (block_size > 0).then(|| size.div_ceil(u64::from(block_size)))
    }
}

/// The block digests sidecar of one segment.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SegmentDigests {
    files: Vec<FileDigests>,
}

#[cold]
#[inline(never)]
fn bad(msg: impl Into<String>) -> NormaError {
    NormaError::corrupt(format!("block digests sidecar: {}", msg.into()))
}

struct Cursor<'a> {
    rest: &'a [u8],
}

impl<'a> Cursor<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        if self.rest.len() < n {
            return Err(bad("truncated"));
        }
        let (head, tail) = self.rest.split_at(n);
        self.rest = tail;
        Ok(head)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N]> {
        self.take(N)?.try_into().map_err(|_| bad("truncated"))
    }

    fn sha(&mut self) -> Result<Sha256> {
        Ok(Sha256(self.array::<32>()?))
    }
}

impl SegmentDigests {
    /// The sidecar of `files`, sorted by path.
    ///
    /// # Errors
    ///
    /// `invalid_request` when two files share a path.
    pub fn new(mut files: Vec<FileDigests>) -> Result<Self> {
        files.sort_by(|a, b| a.path.cmp(&b.path));
        if let Some(w) = files.windows(2).find(|w| w[0].path == w[1].path) {
            return Err(NormaError::invalid_request(format!(
                "block digests list {} twice",
                w[0].path
            )));
        }
        Ok(Self { files })
    }

    /// The files covered, sorted by path.
    #[must_use]
    pub fn files(&self) -> &[FileDigests] {
        &self.files
    }

    /// The digests recorded for `file`, when the sidecar lists it with the
    /// same size and SHA-256.
    #[must_use]
    pub fn get(&self, file: &FileRef) -> Option<&FileDigests> {
        self.files
            .binary_search_by(|f| f.path.as_str().cmp(&file.path))
            .ok()
            .and_then(|i| self.files.get(i))
            .filter(|f| f.describes(file))
    }

    /// The canonical bytes of the sidecar.
    ///
    /// # Errors
    ///
    /// `invalid_request` when a path is longer than 65,535 bytes or there
    /// are more than `u32::MAX` files.
    pub fn to_bytes(&self) -> Result<Vec<u8>> {
        let digests: usize = self.files.iter().map(|f| f.blocks.len()).sum();
        let mut out = Vec::with_capacity(12 + self.files.len() * 80 + digests * 32);
        out.extend_from_slice(MAGIC);
        let count = u32::try_from(self.files.len())
            .map_err(|_| NormaError::invalid_request("too many files for block digests"))?;
        out.extend_from_slice(&count.to_le_bytes());
        for f in &self.files {
            let len = u16::try_from(f.path.len()).map_err(|_| {
                NormaError::invalid_request(format!("path too long for block digests: {}", f.path))
            })?;
            out.extend_from_slice(&len.to_le_bytes());
            out.extend_from_slice(f.path.as_bytes());
            out.extend_from_slice(&f.size.to_le_bytes());
            out.extend_from_slice(f.sha256.as_bytes());
            out.extend_from_slice(&f.block_size.to_le_bytes());
            for d in &f.blocks {
                out.extend_from_slice(d.as_bytes());
            }
        }
        Ok(out)
    }

    /// Parses the canonical bytes of a sidecar.
    ///
    /// # Errors
    ///
    /// `corrupt` when `bytes` are not exactly the encoding of a sidecar.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        let mut c = Cursor { rest: bytes };
        if c.take(MAGIC.len())? != MAGIC {
            return Err(bad("bad magic"));
        }
        let count = u32::from_le_bytes(c.array()?);
        let mut files: Vec<FileDigests> =
            Vec::with_capacity(usize::try_from(count).unwrap_or(0).min(4096));
        for _ in 0..count {
            let len = usize::from(u16::from_le_bytes(c.array()?));
            let path = std::str::from_utf8(c.take(len)?)
                .map_err(|_| bad("path is not UTF-8"))?
                .to_owned();
            let size = u64::from_le_bytes(c.array()?);
            let sha256 = c.sha()?;
            let block_size = u32::from_le_bytes(c.array()?);
            let n = FileDigests::expected_blocks(size, block_size)
                .ok_or_else(|| bad(format!("{path}: zero block size")))?;
            let need = usize::try_from(n)
                .ok()
                .and_then(|n| n.checked_mul(32))
                .filter(|need| *need <= c.rest.len())
                .ok_or_else(|| bad(format!("{path}: digests truncated")))?;
            let blocks = c
                .take(need)?
                .chunks_exact(32)
                .map(|d| d.try_into().map(Sha256).map_err(|_| bad("truncated")))
                .collect::<Result<Vec<_>>>()?;
            if files.last().is_some_and(|p| p.path >= path) {
                return Err(bad(format!("{path}: paths not strictly sorted")));
            }
            files.push(FileDigests {
                path,
                size,
                sha256,
                block_size,
                blocks,
            });
        }
        if !c.rest.is_empty() {
            return Err(bad("trailing bytes"));
        }
        Ok(Self { files })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> SegmentDigests {
        let big = vec![7u8; usize::try_from(BLOCK_SIZE * 2 + 5).unwrap()];
        SegmentDigests::new(vec![
            FileDigests::of_bytes("segments/a/z.parquet", &big),
            FileDigests::of_bytes("segments/a/a.parquet", b"tiny"),
            FileDigests::of_bytes("segments/a/empty.parquet", b""),
        ])
        .unwrap()
    }

    #[test]
    fn round_trips_and_sorts() {
        let s = sample();
        let names: Vec<&str> = s.files().iter().map(|f| f.path.as_str()).collect();
        assert_eq!(
            names,
            [
                "segments/a/a.parquet",
                "segments/a/empty.parquet",
                "segments/a/z.parquet"
            ]
        );
        assert_eq!(s.files()[2].blocks.len(), 3);
        assert!(s.files()[1].blocks.is_empty());
        let bytes = s.to_bytes().unwrap();
        assert_eq!(SegmentDigests::from_bytes(&bytes).unwrap(), s);
    }

    #[test]
    fn reader_matches_bytes() {
        let big = vec![3u8; usize::try_from(BLOCK_SIZE + 17).unwrap()];
        let a = FileDigests::of_bytes("p", &big);
        let b = FileDigests::of_reader("p", &bytes::Bytes::from(big)).unwrap();
        assert_eq!(a, b);
        let e = FileDigests::of_reader("p", &bytes::Bytes::new()).unwrap();
        assert_eq!(e, FileDigests::of_bytes("p", b""));
    }

    #[test]
    fn lookups_need_the_same_content() {
        let s = sample();
        let f = &s.files()[0];
        let same = FileRef::new(f.path.clone(), f.size, f.sha256);
        assert!(s.get(&same).is_some());
        let other = FileRef::new(f.path.clone(), f.size, Sha256::digest(b"other"));
        assert!(s.get(&other).is_none());
    }

    #[test]
    fn damaged_bytes_are_corrupt() {
        let bytes = sample().to_bytes().unwrap();
        assert!(SegmentDigests::from_bytes(&bytes[..bytes.len() - 1]).is_err());
        let mut longer = bytes.clone();
        longer.push(0);
        assert!(SegmentDigests::from_bytes(&longer).is_err());
        let mut magic = bytes;
        magic[0] = b'X';
        assert!(SegmentDigests::from_bytes(&magic).is_err());
        assert!(SegmentDigests::new(vec![
            FileDigests::of_bytes("p", b"a"),
            FileDigests::of_bytes("p", b"b"),
        ])
        .is_err());
    }
}
