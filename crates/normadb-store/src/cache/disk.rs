//! Disk-backed ring state and I/O: content-addressed block files, atomic
//! writes, digest-checked positional reads, and blocking-pool dispatch.

#[expect(
    clippy::disallowed_types,
    reason = "O(1) cache membership indexes; iteration order never affects output"
)]
use std::collections::{BTreeSet, HashMap};
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use normadb_types::Sha256;
use parking_lot::Mutex;

use super::ring::ClockRing;
use super::verified::{verify_hash, VerifiedBytes};
use super::BlockKey;

/// A block held in the content-addressed file named by its digest.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(super) struct DiskBlock {
    pub(super) digest: Sha256,
    pub(super) len: u64,
}

/// The disk-backed ring: its directory and state.
pub(super) struct DiskRing {
    pub(super) dir: PathBuf,
    pub(super) state: Mutex<DiskState>,
}

/// The ring's blocks, the bytes they hold, the reference count of every
/// block file (identical blocks share one file) and the orphan block files:
/// files left by an earlier process, by digest, whose bytes are unchecked
/// until one is adopted (a crash may have cut them short).
/// The files on disk never outnumber the ring's capacity:
/// `file_refs.len() + orphans.len() <= capacity`.
#[expect(
    clippy::disallowed_types,
    reason = "O(1) cache membership indexes; iteration order never affects output"
)]
pub(super) struct DiskState {
    pub(super) clock: ClockRing<BlockKey, DiskBlock>,
    pub(super) bytes: u64,
    pub(super) file_refs: HashMap<Sha256, usize>,
    pub(super) orphans: BTreeSet<Sha256>,
}

impl DiskRing {
    #[expect(
        clippy::disallowed_types,
        reason = "O(1) cache membership indexes; iteration order never affects output"
    )]
    pub(super) fn new(dir: PathBuf, ring_blocks: usize, orphans: BTreeSet<Sha256>) -> Self {
        Self {
            dir,
            state: Mutex::new(DiskState {
                clock: ClockRing::new(ring_blocks),
                bytes: 0,
                file_refs: HashMap::new(),
                orphans,
            }),
        }
    }

    pub(super) fn path(&self, digest: &Sha256) -> PathBuf {
        block_path(&self.dir, digest)
    }

    /// Drops one reference to a block's file. Returns the file to delete
    /// when no ring entry uses it any more; the caller deletes it after
    /// releasing the lock.
    pub(super) fn release(&self, state: &mut DiskState, block: &DiskBlock) -> Option<PathBuf> {
        match state.file_refs.get_mut(&block.digest) {
            Some(n) if *n > 1 => {
                *n -= 1;
                None
            }
            _ => {
                state.file_refs.remove(&block.digest);
                Some(self.path(&block.digest))
            }
        }
    }

    /// Unlinks a block found damaged or gone, so a later read refetches it.
    /// Returns the file to delete after the lock is released.
    #[must_use]
    pub(super) fn unlink(&self, key: &BlockKey) -> Option<PathBuf> {
        let mut state = self.state.lock();
        let old = state.clock.remove(key)?;
        state.bytes = state.bytes.saturating_sub(old.len);
        let doomed = self.release(&mut state, &old);
        drop(state);
        doomed
    }
}

/// Extension of ring block files.
const BLOCK_EXT: &str = "blk";

pub(super) fn block_path(dir: &Path, digest: &Sha256) -> PathBuf {
    dir.join(format!("{digest}.{BLOCK_EXT}"))
}

/// The digest a block file name `<sha256>.blk` carries.
fn block_file_digest(name: &str) -> Option<Sha256> {
    let stem = name.strip_suffix(".blk")?;
    Sha256::from_hex(stem).ok()
}

/// Whether `name` is a temporary block file this cache wrote
/// (`<sha256>.<pid>.<seq>.tmp`).
fn is_temp_block_file_name(name: &str) -> bool {
    name.strip_suffix(".tmp")
        .map(|s| s.split('.').next().unwrap_or(s))
        .is_some_and(|s| s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit()))
}

/// Creates `dir`, removes temporary block files left by an earlier process
/// and returns its block files as orphans, at most `keep` of them (the
/// rest, in digest order, are removed).
pub(super) fn prepare_ring_dir(dir: &Path, keep: usize) -> std::io::Result<BTreeSet<Sha256>> {
    std::fs::create_dir_all(dir)?;
    let mut orphans = BTreeSet::new();
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        if !entry.file_type()?.is_file() {
            continue;
        }
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if let Some(digest) = block_file_digest(name) {
            orphans.insert(digest);
        } else if is_temp_block_file_name(name) {
            remove_block_file(&entry.path());
        }
    }
    while orphans.len() > keep {
        if let Some(digest) = orphans.pop_last() {
            remove_block_file(&block_path(dir, &digest));
        }
    }
    Ok(orphans)
}

/// Deletes a block file. Failure only leaves a stray file behind (an
/// orphan at the next start-up), so it is logged, never propagated; a file
/// that is already gone is not an error.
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
    Hit(VerifiedBytes),
    /// The file is gone (evicted meanwhile, or removed behind our back).
    Missing,
    /// The file could not be read.
    Unreadable(std::io::Error),
    /// The file holds other bytes than recorded (`corrupt`).
    Mismatch(normadb_types::NormaError),
}

/// Reads a block file with one positional read of its recorded length and
/// checks it against its recorded digest. Pure blocking I/O and hashing:
/// takes no lock.
pub(super) fn read_block_file(path: &Path, block: DiskBlock, label: &str) -> DiskRead {
    let read = (|| -> std::io::Result<std::result::Result<Vec<u8>, u64>> {
        let file = std::fs::File::open(path)?;
        let on_disk = file.metadata()?.len();
        if on_disk != block.len {
            return Ok(Err(on_disk));
        }
        let len = usize::try_from(block.len).map_err(std::io::Error::other)?;
        let mut buf = vec![0u8; len];
        read_exact_at(&file, &mut buf, 0)?;
        Ok(Ok(buf))
    })();
    match read {
        Ok(Ok(buf)) => match verify_hash(label, block.len, &block.digest, buf.into()) {
            Ok(v) => DiskRead::Hit(v),
            Err(e) => DiskRead::Mismatch(e),
        },
        Ok(Err(on_disk)) => DiskRead::Mismatch(normadb_types::NormaError::corrupt(format!(
            "{label}: size {on_disk} does not match the recorded size {}",
            block.len
        ))),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => DiskRead::Missing,
        Err(e) => DiskRead::Unreadable(e),
    }
}

#[cfg(unix)]
fn read_exact_at(file: &std::fs::File, buf: &mut [u8], offset: u64) -> std::io::Result<()> {
    std::os::unix::fs::FileExt::read_exact_at(file, buf, offset)
}

#[cfg(windows)]
fn read_exact_at(file: &std::fs::File, mut buf: &mut [u8], mut offset: u64) -> std::io::Result<()> {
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
