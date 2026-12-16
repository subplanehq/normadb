//! Disk-backed ring I/O: content-addressed block files, atomic writes,
//! digest-checked reads, and blocking-pool dispatch.

#[expect(
    clippy::disallowed_types,
    reason = "O(1) cache membership indexes; iteration order never affects output"
)]
use std::collections::HashMap;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use normadb_types::Sha256;

use super::ring::ClockRing;
use super::{len_u64, BlockKey};

/// One ring block: its bytes, or where they are on local disk.
#[derive(Clone, Debug)]
pub(super) enum RingBlock {
    /// Held in memory.
    Mem(Bytes),
    /// Held in the content-addressed file named by `digest`.
    Disk { digest: Sha256, len: u64 },
}

impl RingBlock {
    pub(super) fn len(&self) -> u64 {
        match self {
            Self::Mem(b) => len_u64(b),
            Self::Disk { len, .. } => *len,
        }
    }
}

/// The ring and, for a disk-backed ring, the reference count of every block
/// file (identical blocks share one file).
#[expect(
    clippy::disallowed_types,
    reason = "O(1) cache membership indexes; iteration order never affects output"
)]
pub(super) struct RingState {
    pub(super) clock: ClockRing<BlockKey, RingBlock>,
    pub(super) file_refs: HashMap<Sha256, usize>,
}

impl RingState {
    #[expect(
        clippy::disallowed_types,
        reason = "O(1) cache membership indexes; iteration order never affects output"
    )]
    pub(super) fn new(ring_blocks: usize) -> Self {
        Self {
            clock: ClockRing::new(ring_blocks),
            file_refs: HashMap::new(),
        }
    }
}

/// Extension of ring block files.
const BLOCK_EXT: &str = "blk";

pub(super) fn block_path(dir: &Path, digest: &Sha256) -> PathBuf {
    dir.join(format!("{digest}.{BLOCK_EXT}"))
}

/// Whether `name` is a block file (or a temporary one) this cache wrote.
fn is_block_file_name(name: &str) -> bool {
    let stem = name
        .strip_suffix(".blk")
        .or_else(|| name.strip_suffix(".tmp"))
        .map(|s| s.split('.').next().unwrap_or(s));
    stem.is_some_and(|s| s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit()))
}

/// Creates `dir` and removes block files left by an earlier process (their
/// metadata was in that process's memory).
pub(super) fn prepare_ring_dir(dir: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(dir)?;
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        if name.to_str().is_some_and(is_block_file_name) && entry.file_type()?.is_file() {
            remove_block_file(&entry.path());
        }
    }
    Ok(())
}

/// Deletes a block file. Failure only leaves a stray file behind (removed at
/// the next start-up), so it is logged, never propagated; a file that is
/// already gone is not an error.
pub(super) fn remove_block_file(path: &Path) {
    match std::fs::remove_file(path) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => {
            tracing::debug!(error = %e, path = %path.display(), "cannot remove ring block file");
        }
    }
}

/// Writes `data` to `path` atomically (temporary file, then rename).
pub(super) fn write_block_file(path: &Path, data: &[u8]) -> std::io::Result<()> {
    static UNIQUE_ONLY_TMP_SEQ: AtomicU64 = AtomicU64::new(0);
    let tmp = path.with_extension(format!(
        "{}.{}.tmp",
        std::process::id(),
        UNIQUE_ONLY_TMP_SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    let res = (|| {
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(data)?;
        drop(f);
        std::fs::rename(&tmp, path)
    })();
    if res.is_err() {
        remove_block_file(&tmp);
    }
    res
}

/// What reading a disk block file back found.
pub(super) enum DiskRead {
    /// The file holds exactly the recorded bytes.
    Hit(Bytes),
    /// The file is gone (evicted meanwhile, or removed behind our back).
    Missing,
    /// The file could not be read.
    Unreadable(std::io::Error),
    /// The file holds other bytes than recorded.
    Mismatch { got: Sha256, got_len: usize },
}

/// Reads a block file and checks it against its recorded digest and length.
/// Pure blocking I/O and hashing: takes no lock.
pub(super) fn read_block_file(path: &Path, digest: &Sha256, len: u64) -> DiskRead {
    match std::fs::read(path) {
        Ok(data) => {
            let got = Sha256::digest(&data);
            if len_u64(&data) == len && got == *digest {
                DiskRead::Hit(Bytes::from(data))
            } else {
                DiskRead::Mismatch {
                    got,
                    got_len: data.len(),
                }
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => DiskRead::Missing,
        Err(e) => DiskRead::Unreadable(e),
    }
}

/// Runs blocking file-system work on Tokio's blocking pool, so async worker
/// threads never stall on disk I/O (`async-tokio-fs`). Outside any runtime
/// the work runs inline. A panicked or cancelled task is an I/O error.
pub(super) async fn run_blocking<T, F>(f: F) -> std::io::Result<T>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    match tokio::runtime::Handle::try_current() {
        Ok(handle) => handle
            .spawn_blocking(f)
            .await
            .map_err(|e| std::io::Error::other(format!("ring block I/O task failed: {e}"))),
        Err(_) => Ok(f()),
    }
}

/// Deletes block files off the async worker threads (see [`run_blocking`]).
pub(super) async fn remove_block_files_async(paths: Vec<PathBuf>) {
    if paths.is_empty() {
        return;
    }
    if let Err(e) = run_blocking(move || paths.iter().for_each(|p| remove_block_file(p))).await {
        tracing::debug!(error = %e, "cannot remove ring block files");
    }
}
