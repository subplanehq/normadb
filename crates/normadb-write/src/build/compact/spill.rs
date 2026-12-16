//! Spill of sealed [`CompactMap`] chunks to local files, and the
//! warm-restart watermark of a [`CompactSnapshot`].
//!
//! * A spilled chunk is one file `chunk-<id>.nrsc`: a fixed-width 64-byte
//!   header, the chunk's arrays and a CRC32C trailer, written to a
//!   temporary file and renamed. Reads are positioned reads of the header
//!   and the body; the checksum is verified on every read and decoded
//!   chunks are kept in a byte-budgeted LRU.
//! * The watermark `watermark.nrsw` records `(db_id, tx, manifest_sha256)`,
//!   the snapshot's metadata, and every map's symbols, patch and chunk
//!   table, under a CRC32C trailer. A warm load verifies the identity and
//!   every chunk file, and yields nothing on any mismatch.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use normadb_arith::hash::crc32c;
use normadb_types::{DbId, ErrorCode, NormaError, Result, Sha256, Tx};
use parking_lot::Mutex;

use super::codec::{get_raw, get_var, put_raw, put_var};
use super::heap::alloc_bytes;
use super::map::{Chunk, CompactMap};
use crate::build::family::{Stored, StoredKey};
use crate::build::resolution::SupersessionPolicy;
use crate::build::snapshot::CompactSnapshot;

/// The format version of chunk files and watermarks.
pub const SPILL_FORMAT: u32 = 2;

const CHUNK_MAGIC: &[u8; 8] = b"NRMSPCK1";
const WATERMARK_MAGIC: &[u8; 8] = b"NRMSWMK1";
const HEADER_LEN: usize = 64;
const BODY_OFFSET: u64 = 64;
const CRC_LEN: usize = 4;
const CHUNK_PREFIX: &str = "chunk-";
const CHUNK_SUFFIX: &str = ".nrsc";
const TMP_SUFFIX: &str = ".tmp";
const WATERMARK_FILE: &str = "watermark.nrsw";

/// Where sealed chunks spill and how much of them stays in RAM.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SpillConfig {
    /// The local directory holding chunk files and the watermark.
    pub dir: PathBuf,
    /// The byte budget of resident chunks before they spill, and of the
    /// LRU of spilled chunks read back.
    pub ram_budget_bytes: usize,
    /// Commits between two watermark saves (at least 1).
    pub watermark_every: u64,
}

impl SpillConfig {
    /// A configuration saving the watermark after every commit.
    #[must_use]
    pub fn new(dir: impl Into<PathBuf>, ram_budget_bytes: usize) -> Self {
        Self {
            dir: dir.into(),
            ram_budget_bytes,
            watermark_every: 1,
        }
    }

    /// The same configuration saving the watermark every `commits` commits.
    #[must_use]
    pub fn with_watermark_every(mut self, commits: u64) -> Self {
        self.watermark_every = commits.max(1);
        self
    }
}

/// What one spill wrote.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SpillStats {
    /// Chunk files written.
    pub chunks: usize,
    /// Bytes written.
    pub bytes: u64,
}

/// Counters of a [`ChunkSpillStore`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SpillCacheStats {
    /// Bytes of decoded chunks held by the LRU.
    pub cached_bytes: usize,
    /// Chunks held by the LRU.
    pub cached_chunks: usize,
    /// Reads served by the LRU.
    pub hits: u64,
    /// Reads served from disk.
    pub misses: u64,
    /// Chunk files written.
    pub chunks_written: u64,
    /// Chunk files some handle references.
    pub live_chunks: usize,
}

/// The commit a watermark belongs to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Watermark {
    /// The database.
    pub db_id: DbId,
    /// The commit.
    pub tx: Tx,
    /// The hash of the commit's manifest.
    pub manifest_sha256: Sha256,
}

pub(super) fn put_len(out: &mut Vec<u8>, n: usize) {
    put_var(out, u64::try_from(n).unwrap_or(u64::MAX));
}

pub(super) fn get_len(buf: &mut &[u8]) -> Option<usize> {
    usize::try_from(get_var(buf)?).ok()
}

pub(super) fn take_byte(buf: &mut &[u8]) -> Option<u8> {
    let (&b, rest) = buf.split_first()?;
    *buf = rest;
    Some(b)
}

fn take<'a>(buf: &mut &'a [u8], n: usize) -> Option<&'a [u8]> {
    let (head, rest) = buf.split_at_checked(n)?;
    *buf = rest;
    Some(head)
}

fn le_u32(b: &[u8], at: usize) -> Option<u32> {
    let bytes = b.get(at..at.checked_add(4)?)?;
    Some(u32::from_le_bytes(bytes.try_into().ok()?))
}

fn le_u64(b: &[u8], at: usize) -> Option<u64> {
    let bytes = b.get(at..at.checked_add(8)?)?;
    Some(u64::from_le_bytes(bytes.try_into().ok()?))
}

fn le_u16s(b: &[u8]) -> Vec<u16> {
    let mut out = Vec::with_capacity(b.len() / 2);
    out.extend(
        b.chunks_exact(2)
            .filter_map(|c| c.try_into().ok())
            .map(u16::from_le_bytes),
    );
    out
}

fn le_u32s(b: &[u8]) -> Vec<u32> {
    let mut out = Vec::with_capacity(b.len() / 4);
    out.extend(
        b.chunks_exact(4)
            .filter_map(|c| c.try_into().ok())
            .map(u32::from_le_bytes),
    );
    out
}

#[cold]
#[inline(never)]
fn corrupt_chunk(path: &Path, what: &str) -> NormaError {
    NormaError::corrupt(format!("spilled chunk {}: {what}", path.display()))
}

#[cold]
#[inline(never)]
fn io_failure(action: &str, path: &Path, e: &io::Error) -> NormaError {
    NormaError::new(
        ErrorCode::Unavailable,
        format!("{action} {}: {e}", path.display()),
    )
}

#[cold]
#[inline(never)]
fn read_failure(path: &Path, e: &io::Error) -> NormaError {
    match e.kind() {
        io::ErrorKind::NotFound | io::ErrorKind::UnexpectedEof => {
            corrupt_chunk(path, &format!("unreadable: {e}"))
        }
        _ => io_failure("reading", path, e),
    }
}

#[cfg(unix)]
fn read_at(file: &File, buf: &mut [u8], offset: u64) -> io::Result<()> {
    use std::os::unix::fs::FileExt;
    file.read_exact_at(buf, offset)
}

#[cfg(not(unix))]
fn read_at(file: &File, buf: &mut [u8], offset: u64) -> io::Result<()> {
    use std::io::{Read, Seek, SeekFrom};
    let mut cursor = file;
    cursor.seek(SeekFrom::Start(offset))?;
    cursor.read_exact(buf)
}

fn write_atomically(path: &Path, bytes: &[u8], sync: bool) -> Result<()> {
    let mut tmp = path.as_os_str().to_owned();
    tmp.push(TMP_SUFFIX);
    let tmp = PathBuf::from(tmp);
    let mut file = File::create(&tmp).map_err(|e| io_failure("creating", &tmp, &e))?;
    file.write_all(bytes)
        .map_err(|e| io_failure("writing", &tmp, &e))?;
    if sync {
        file.sync_all()
            .map_err(|e| io_failure("syncing", &tmp, &e))?;
    }
    drop(file);
    fs::rename(&tmp, path).map_err(|e| io_failure("renaming", &tmp, &e))
}

fn remove_quietly(path: &Path) -> bool {
    match fs::remove_file(path) {
        Ok(()) => true,
        Err(e) if e.kind() == io::ErrorKind::NotFound => false,
        Err(e) => {
            tracing::warn!(path = %path.display(), error = %e, "spill file not removed");
            false
        }
    }
}

fn list_dir(dir: &Path) -> Result<Vec<PathBuf>> {
    let mut out = Vec::new();
    for entry in fs::read_dir(dir).map_err(|e| io_failure("listing", dir, &e))? {
        out.push(entry.map_err(|e| io_failure("listing", dir, &e))?.path());
    }
    Ok(out)
}

fn is_temporary(path: &Path) -> bool {
    path.file_name()
        .and_then(std::ffi::OsStr::to_str)
        .is_some_and(|name| name.ends_with(TMP_SUFFIX))
}

fn chunk_id_of(path: &Path) -> Option<u64> {
    let name = path.file_name()?.to_str()?;
    let hex = name
        .strip_prefix(CHUNK_PREFIX)?
        .strip_suffix(CHUNK_SUFFIX)?;
    if hex.len() != 16 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    u64::from_str_radix(hex, 16).ok()
}

fn watermark_path(dir: &Path) -> PathBuf {
    dir.join(WATERMARK_FILE)
}

/// The identity and checksum of one chunk file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct ChunkRef {
    pub(super) id: u64,
    pub(super) rows: u64,
    pub(super) file_len: u64,
    pub(super) crc: u32,
}

impl ChunkRef {
    pub(super) fn write(&self, out: &mut Vec<u8>) {
        put_var(out, self.id);
        put_var(out, self.rows);
        put_var(out, self.file_len);
        put_var(out, u64::from(self.crc));
    }

    pub(super) fn read(buf: &mut &[u8]) -> Option<Self> {
        Some(Self {
            id: get_var(buf)?,
            rows: get_var(buf)?,
            file_len: get_var(buf)?,
            crc: u32::try_from(get_var(buf)?).ok()?,
        })
    }
}

struct SpillFile {
    at: ChunkRef,
    rows: usize,
    store: Arc<ChunkSpillStore>,
}

impl Drop for SpillFile {
    fn drop(&mut self) {
        self.store.release(self.at.id);
    }
}

impl fmt::Debug for SpillFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SpillFile")
            .field("at", &self.at)
            .finish_non_exhaustive()
    }
}

/// A chunk that lives in a file of a [`ChunkSpillStore`].
#[derive(Clone, Debug)]
pub(super) struct SpillHandle(Arc<SpillFile>);

impl SpillHandle {
    pub(super) fn id(&self) -> u64 {
        self.0.at.id
    }

    pub(super) fn rows(&self) -> usize {
        self.0.rows
    }

    pub(super) fn chunk_ref(&self) -> ChunkRef {
        self.0.at
    }

    pub(super) fn heap_bytes(&self) -> usize {
        alloc_bytes(std::mem::size_of_val(&*self.0) + 16)
    }

    pub(super) fn load(&self) -> Option<Arc<Chunk>> {
        self.0.store.load(&self.0.at)
    }

    pub(super) fn verify(&self) -> Result<()> {
        self.0.store.read_chunk(&self.0.at)?;
        Ok(())
    }
}

#[derive(Debug)]
struct Cached {
    chunk: Arc<Chunk>,
    tick: u64,
    bytes: usize,
}

#[derive(Debug, Default)]
struct Lru {
    entries: BTreeMap<u64, Cached>,
    order: BTreeMap<u64, u64>,
    tick: u64,
    bytes: usize,
}

impl Lru {
    fn get(&mut self, id: u64) -> Option<Arc<Chunk>> {
        let tick = self.tick.wrapping_add(1);
        let entry = self.entries.get_mut(&id)?;
        self.order.remove(&entry.tick);
        entry.tick = tick;
        self.order.insert(tick, id);
        self.tick = tick;
        Some(Arc::clone(&entry.chunk))
    }

    fn insert(&mut self, id: u64, chunk: Arc<Chunk>, budget: usize) {
        self.remove(id);
        let bytes = chunk.heap_bytes();
        self.tick = self.tick.wrapping_add(1);
        self.order.insert(self.tick, id);
        self.entries.insert(
            id,
            Cached {
                chunk,
                tick: self.tick,
                bytes,
            },
        );
        self.bytes = self.bytes.saturating_add(bytes);
        while self.bytes > budget {
            let Some((_, oldest)) = self.order.pop_first() else {
                break;
            };
            if let Some(gone) = self.entries.remove(&oldest) {
                self.bytes = self.bytes.saturating_sub(gone.bytes);
            }
        }
    }

    fn remove(&mut self, id: u64) {
        if let Some(gone) = self.entries.remove(&id) {
            self.order.remove(&gone.tick);
            self.bytes = self.bytes.saturating_sub(gone.bytes);
        }
    }
}

struct ChunkHeader {
    id: u64,
    rows: u64,
    slots: usize,
    key_offs: usize,
    val_offs: usize,
    keys: usize,
    vals: usize,
}

impl ChunkHeader {
    fn parse(b: &[u8]) -> Option<Self> {
        if b.get(..8)? != CHUNK_MAGIC.as_slice()
            || le_u32(b, 8)? != SPILL_FORMAT
            || le_u32(b, 12)? != 0
            || le_u32(b, 44)? != 0
        {
            return None;
        }
        let count = |at: usize| usize::try_from(le_u32(b, at)?).ok();
        Some(Self {
            id: le_u64(b, 16)?,
            rows: le_u64(b, 24)?,
            slots: count(32)?,
            key_offs: count(36)?,
            val_offs: count(40)?,
            keys: usize::try_from(le_u64(b, 48)?).ok()?,
            vals: usize::try_from(le_u64(b, 56)?).ok()?,
        })
    }

    fn file_len(&self) -> Option<usize> {
        let offs = self.key_offs.checked_add(self.val_offs)?.checked_mul(4)?;
        self.slots
            .checked_mul(2)?
            .checked_add(offs)?
            .checked_add(self.keys)?
            .checked_add(self.vals)?
            .checked_add(HEADER_LEN + CRC_LEN)
    }
}

fn encode_chunk(id: u64, c: &Chunk) -> Result<(Vec<u8>, u32)> {
    let count = |n: usize| {
        u32::try_from(n).map_err(|_| NormaError::invalid_request("chunk array exceeds u32"))
    };
    let wide = |n: usize| u64::try_from(n).unwrap_or(u64::MAX);
    let body = c.slots.len() * 2 + (c.key_offs.len() + c.val_offs.len()) * 4;
    let mut out = Vec::with_capacity(HEADER_LEN + body + c.keys.len() + c.vals.len() + CRC_LEN);
    out.extend_from_slice(CHUNK_MAGIC);
    out.extend_from_slice(&SPILL_FORMAT.to_le_bytes());
    out.extend_from_slice(&0u32.to_le_bytes());
    out.extend_from_slice(&id.to_le_bytes());
    out.extend_from_slice(&wide(c.len).to_le_bytes());
    out.extend_from_slice(&count(c.slots.len())?.to_le_bytes());
    out.extend_from_slice(&count(c.key_offs.len())?.to_le_bytes());
    out.extend_from_slice(&count(c.val_offs.len())?.to_le_bytes());
    out.extend_from_slice(&0u32.to_le_bytes());
    out.extend_from_slice(&wide(c.keys.len()).to_le_bytes());
    out.extend_from_slice(&wide(c.vals.len()).to_le_bytes());
    for s in &c.slots {
        out.extend_from_slice(&s.to_le_bytes());
    }
    for o in &c.key_offs {
        out.extend_from_slice(&o.to_le_bytes());
    }
    for o in &c.val_offs {
        out.extend_from_slice(&o.to_le_bytes());
    }
    out.extend_from_slice(&c.keys);
    out.extend_from_slice(&c.vals);
    let crc = crc32c(&out);
    out.extend_from_slice(&crc.to_le_bytes());
    Ok((out, crc))
}

fn offsets_ok(offs: &[u32], bytes: usize) -> bool {
    offs.first() == Some(&0)
        && offs.windows(2).all(|w| matches!(w, [a, b] if a <= b))
        && offs.last().and_then(|l| usize::try_from(*l).ok()) == Some(bytes)
}

fn shape_ok(c: &Chunk) -> bool {
    let Some(entries) = c.len.checked_add(1) else {
        return false;
    };
    let vals_ok = offsets_ok(&c.val_offs, c.vals.len());
    if !c.key_offs.is_empty() {
        return c.slots.is_empty()
            && c.key_offs.len() == entries
            && c.val_offs.len() == entries
            && offsets_ok(&c.key_offs, c.keys.len())
            && vals_ok;
    }
    if !c.keys.is_empty() || !vals_ok {
        return false;
    }
    if c.slots.is_empty() {
        c.len < c.val_offs.len()
    } else {
        c.slots.len() == c.len
            && c.val_offs.len() == entries
            && c.slots.windows(2).all(|w| matches!(w, [a, b] if a < b))
    }
}

fn decode_chunk(h: &ChunkHeader, mut body: &[u8]) -> Option<Chunk> {
    let slots = le_u16s(take(&mut body, h.slots.checked_mul(2)?)?);
    let key_offs = le_u32s(take(&mut body, h.key_offs.checked_mul(4)?)?);
    let val_offs = le_u32s(take(&mut body, h.val_offs.checked_mul(4)?)?);
    let keys = take(&mut body, h.keys)?.to_vec();
    let vals = take(&mut body, h.vals)?.to_vec();
    let chunk = Chunk {
        slots,
        keys,
        key_offs,
        vals,
        val_offs,
        len: usize::try_from(h.rows).ok()?,
    };
    (body.is_empty() && shape_ok(&chunk)).then_some(chunk)
}

/// A local directory of spilled chunk files with an LRU of decoded chunks.
///
/// Chunk files are immutable and named by a per-directory increasing ID.
/// A file is deleted by [`collect_garbage`](Self::collect_garbage) or
/// [`sweep`](Self::sweep) once no handle and no saved watermark references
/// it. A read that fails is recorded as a fault (see
/// [`take_fault`](Self::take_fault)) and reads as an absent chunk.
pub struct ChunkSpillStore {
    dir: PathBuf,
    budget: usize,
    next_id: AtomicU64,
    cache: Mutex<Lru>,
    live: Mutex<BTreeMap<u64, usize>>,
    dead: Mutex<BTreeSet<u64>>,
    kept: Mutex<BTreeSet<u64>>,
    fault: Mutex<Option<NormaError>>,
    hits: AtomicU64,
    misses: AtomicU64,
    written: AtomicU64,
}

impl fmt::Debug for ChunkSpillStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ChunkSpillStore")
            .field("dir", &self.dir)
            .field("ram_budget_bytes", &self.budget)
            .field("stats", &self.stats())
            .finish_non_exhaustive()
    }
}

impl ChunkSpillStore {
    /// Opens the spill directory of `cfg`, creating it, and removes
    /// leftover temporary files. New chunk IDs start above every chunk
    /// file found.
    ///
    /// # Errors
    ///
    /// `unavailable` when the directory cannot be created or listed.
    pub fn open(cfg: &SpillConfig) -> Result<Arc<Self>> {
        fs::create_dir_all(&cfg.dir).map_err(|e| io_failure("creating", &cfg.dir, &e))?;
        let mut next_id = 1u64;
        for path in list_dir(&cfg.dir)? {
            if is_temporary(&path) {
                remove_quietly(&path);
            } else if let Some(id) = chunk_id_of(&path) {
                next_id = next_id.max(id.saturating_add(1));
            }
        }
        Ok(Arc::new(Self {
            dir: cfg.dir.clone(),
            budget: cfg.ram_budget_bytes,
            next_id: AtomicU64::new(next_id),
            cache: Mutex::new(Lru::default()),
            live: Mutex::new(BTreeMap::new()),
            dead: Mutex::new(BTreeSet::new()),
            kept: Mutex::new(BTreeSet::new()),
            fault: Mutex::new(None),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            written: AtomicU64::new(0),
        }))
    }

    /// The spill directory.
    #[must_use]
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// The RAM budget in bytes.
    #[must_use]
    pub fn ram_budget_bytes(&self) -> usize {
        self.budget
    }

    /// The file of chunk `id`.
    #[must_use]
    pub fn chunk_path(&self, id: u64) -> PathBuf {
        self.dir
            .join(format!("{CHUNK_PREFIX}{id:016x}{CHUNK_SUFFIX}"))
    }

    /// The watermark file.
    #[must_use]
    pub fn watermark_path(&self) -> PathBuf {
        watermark_path(&self.dir)
    }

    /// The store's counters.
    #[must_use]
    pub fn stats(&self) -> SpillCacheStats {
        let cache = self.cache.lock();
        let (cached_bytes, cached_chunks) = (cache.bytes, cache.entries.len());
        drop(cache);
        let live_chunks = self.live.lock().len();
        SpillCacheStats {
            cached_bytes,
            cached_chunks,
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            chunks_written: self.written.load(Ordering::Relaxed),
            live_chunks,
        }
    }

    /// The first read failure recorded since the last call, cleared.
    pub fn take_fault(&self) -> Option<NormaError> {
        self.fault.lock().take()
    }

    /// Fails with the first recorded read failure, keeping it recorded.
    ///
    /// # Errors
    ///
    /// The recorded failure (`corrupt` for a damaged or missing chunk
    /// file).
    pub fn check(&self) -> Result<()> {
        let fault = self.fault.lock().clone();
        fault.map_or(Ok(()), Err)
    }

    /// Deletes the files of chunks no handle references any more, except
    /// those the last saved or loaded watermark needs. Returns how many
    /// files were deleted.
    pub fn collect_garbage(&self) -> usize {
        let kept = self.kept.lock().clone();
        let mut dead = self.dead.lock();
        let doomed: Vec<u64> = dead
            .iter()
            .copied()
            .filter(|id| !kept.contains(id))
            .collect();
        for id in &doomed {
            dead.remove(id);
        }
        drop(dead);
        doomed
            .into_iter()
            .filter(|id| remove_quietly(&self.chunk_path(*id)))
            .count()
    }

    /// Deletes every chunk file of the directory that neither a handle nor
    /// the last saved or loaded watermark references. Returns how many
    /// files were deleted.
    ///
    /// # Errors
    ///
    /// `unavailable` when the directory cannot be listed.
    pub fn sweep(&self) -> Result<usize> {
        let kept = self.kept.lock().clone();
        let live: BTreeSet<u64> = self.live.lock().keys().copied().collect();
        let mut removed = 0usize;
        for path in list_dir(&self.dir)? {
            let Some(id) = chunk_id_of(&path) else {
                continue;
            };
            if !kept.contains(&id) && !live.contains(&id) && remove_quietly(&path) {
                removed += 1;
            }
        }
        self.dead.lock().retain(|id| kept.contains(id));
        Ok(removed)
    }

    fn set_kept(&self, ids: BTreeSet<u64>) {
        *self.kept.lock() = ids;
    }

    fn handle(self: &Arc<Self>, at: ChunkRef) -> SpillHandle {
        *self.live.lock().entry(at.id).or_insert(0) += 1;
        self.dead.lock().remove(&at.id);
        SpillHandle(Arc::new(SpillFile {
            at,
            rows: usize::try_from(at.rows).unwrap_or(usize::MAX),
            store: Arc::clone(self),
        }))
    }

    fn release(&self, id: u64) {
        let mut live = self.live.lock();
        let last = match live.get_mut(&id) {
            Some(n) if *n > 1 => {
                *n -= 1;
                false
            }
            _ => {
                live.remove(&id);
                true
            }
        };
        drop(live);
        if last {
            self.cache.lock().remove(id);
            self.dead.lock().insert(id);
        }
    }

    fn record_fault(&self, e: NormaError) {
        tracing::error!(error = %e, "spilled chunk read failed");
        let mut fault = self.fault.lock();
        if fault.is_none() {
            *fault = Some(e);
        }
        drop(fault);
    }

    pub(super) fn write_chunk(self: &Arc<Self>, chunk: &Arc<Chunk>) -> Result<SpillHandle> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (bytes, crc) = encode_chunk(id, chunk)?;
        write_atomically(&self.chunk_path(id), &bytes, false)?;
        self.written.fetch_add(1, Ordering::Relaxed);
        self.cache.lock().insert(id, Arc::clone(chunk), self.budget);
        Ok(self.handle(ChunkRef {
            id,
            rows: u64::try_from(chunk.len).unwrap_or(u64::MAX),
            file_len: u64::try_from(bytes.len()).unwrap_or(u64::MAX),
            crc,
        }))
    }

    fn load(&self, at: &ChunkRef) -> Option<Arc<Chunk>> {
        match self.fetch(at) {
            Ok(chunk) => Some(chunk),
            Err(e) => {
                self.record_fault(e);
                None
            }
        }
    }

    fn fetch(&self, at: &ChunkRef) -> Result<Arc<Chunk>> {
        let cached = self.cache.lock().get(at.id);
        if let Some(chunk) = cached {
            self.hits.fetch_add(1, Ordering::Relaxed);
            return Ok(chunk);
        }
        self.misses.fetch_add(1, Ordering::Relaxed);
        let chunk = Arc::new(self.read_chunk(at)?);
        self.cache
            .lock()
            .insert(at.id, Arc::clone(&chunk), self.budget);
        Ok(chunk)
    }

    fn read_chunk(&self, at: &ChunkRef) -> Result<Chunk> {
        let path = self.chunk_path(at.id);
        let file = File::open(&path).map_err(|e| read_failure(&path, &e))?;
        let len = file.metadata().map_err(|e| read_failure(&path, &e))?.len();
        if len != at.file_len {
            return Err(corrupt_chunk(&path, "length differs from its spill record"));
        }
        let total = usize::try_from(len).map_err(|_| corrupt_chunk(&path, "too large"))?;
        let mut buf = vec![0u8; total];
        let (head, body) = buf
            .split_at_mut_checked(HEADER_LEN)
            .ok_or_else(|| corrupt_chunk(&path, "truncated header"))?;
        read_at(&file, head, 0).map_err(|e| read_failure(&path, &e))?;
        let header = ChunkHeader::parse(head).ok_or_else(|| corrupt_chunk(&path, "bad header"))?;
        if header.id != at.id || header.rows != at.rows {
            return Err(corrupt_chunk(&path, "header differs from its spill record"));
        }
        if header.file_len() != Some(total) {
            return Err(corrupt_chunk(&path, "truncated body"));
        }
        read_at(&file, body, BODY_OFFSET).map_err(|e| read_failure(&path, &e))?;
        drop(file);
        let crc_at = total
            .checked_sub(CRC_LEN)
            .ok_or_else(|| corrupt_chunk(&path, "truncated checksum"))?;
        let (payload, trailer) = buf
            .split_at_checked(crc_at)
            .ok_or_else(|| corrupt_chunk(&path, "truncated checksum"))?;
        let stored =
            le_u32(trailer, 0).ok_or_else(|| corrupt_chunk(&path, "truncated checksum"))?;
        if stored != at.crc || crc32c(payload) != stored {
            return Err(corrupt_chunk(&path, "checksum mismatch"));
        }
        let body = payload
            .get(HEADER_LEN..)
            .ok_or_else(|| corrupt_chunk(&path, "truncated body"))?;
        decode_chunk(&header, body).ok_or_else(|| corrupt_chunk(&path, "malformed body"))
    }

    pub(super) fn adopt(
        self: &Arc<Self>,
        at: ChunkRef,
        seen: &mut BTreeSet<u64>,
    ) -> Option<(SpillHandle, Arc<Chunk>)> {
        if at.id >= self.next_id.load(Ordering::Relaxed) || !seen.insert(at.id) {
            return None;
        }
        let chunk = match self.read_chunk(&at) {
            Ok(chunk) => Arc::new(chunk),
            Err(e) => {
                tracing::warn!(error = %e, "warm restart rejects a chunk file");
                return None;
            }
        };
        self.cache
            .lock()
            .insert(at.id, Arc::clone(&chunk), self.budget);
        Some((self.handle(at), chunk))
    }
}

pub(crate) trait MapVisitor {
    fn visit<K: StoredKey, V: Stored>(&mut self, map: &CompactMap<K, V>);
}

pub(crate) trait MapVisitorMut {
    fn visit<K: StoredKey, V: Stored>(&mut self, map: &mut CompactMap<K, V>) -> Result<()>;
}

struct Spiller<'a> {
    store: &'a Arc<ChunkSpillStore>,
    stats: SpillStats,
}

impl MapVisitorMut for Spiller<'_> {
    fn visit<K: StoredKey, V: Stored>(&mut self, map: &mut CompactMap<K, V>) -> Result<()> {
        map.spill_resident(self.store, &mut self.stats)
    }
}

#[derive(Default)]
struct ResidentBytes(usize);

impl MapVisitor for ResidentBytes {
    fn visit<K: StoredKey, V: Stored>(&mut self, map: &CompactMap<K, V>) {
        self.0 = self.0.saturating_add(map.resident_chunk_bytes());
    }
}

#[derive(Default)]
struct SpilledIds(BTreeSet<u64>);

impl MapVisitor for SpilledIds {
    fn visit<K: StoredKey, V: Stored>(&mut self, map: &CompactMap<K, V>) {
        map.collect_spilled_ids(&mut self.0);
    }
}

#[derive(Default)]
struct Verifier {
    checked: usize,
    failed: Option<NormaError>,
}

impl MapVisitor for Verifier {
    fn visit<K: StoredKey, V: Stored>(&mut self, map: &CompactMap<K, V>) {
        if self.failed.is_none() {
            match map.verify_spilled() {
                Ok(n) => self.checked += n,
                Err(e) => self.failed = Some(e),
            }
        }
    }
}

struct ImageWriter {
    out: Vec<u8>,
    failed: Option<NormaError>,
}

impl MapVisitor for ImageWriter {
    fn visit<K: StoredKey, V: Stored>(&mut self, map: &CompactMap<K, V>) {
        if self.failed.is_none() {
            if let Err(e) = map.write_image(&mut self.out) {
                self.failed = Some(e);
            }
        }
    }
}

struct ImageReader<'a> {
    buf: &'a [u8],
    store: &'a Arc<ChunkSpillStore>,
    seen: BTreeSet<u64>,
}

impl MapVisitorMut for ImageReader<'_> {
    fn visit<K: StoredKey, V: Stored>(&mut self, map: &mut CompactMap<K, V>) -> Result<()> {
        *map = CompactMap::read_image(&mut self.buf, self.store, &mut self.seen)
            .ok_or_else(|| NormaError::corrupt("watermark map image does not decode"))?;
        Ok(())
    }
}

impl CompactSnapshot {
    /// Spills every resident chunk once the resident chunk bytes exceed
    /// the store's RAM budget; below it nothing is written. Reads give the
    /// same results before and after.
    ///
    /// # Errors
    ///
    /// `unavailable` when a chunk file cannot be written; chunks spilled
    /// before the failure stay spilled and the snapshot stays valid.
    pub fn spill_sealed_chunks(&mut self, store: &Arc<ChunkSpillStore>) -> Result<SpillStats> {
        if self.resident_chunk_bytes() <= store.ram_budget_bytes() {
            return Ok(SpillStats::default());
        }
        self.spill_all_chunks(store)
    }

    /// Spills every resident chunk.
    ///
    /// # Errors
    ///
    /// As [`spill_sealed_chunks`](Self::spill_sealed_chunks).
    pub fn spill_all_chunks(&mut self, store: &Arc<ChunkSpillStore>) -> Result<SpillStats> {
        let mut spiller = Spiller {
            store,
            stats: SpillStats::default(),
        };
        self.visit_maps_mut(&mut spiller)?;
        Ok(spiller.stats)
    }

    /// The snapshot after [`spill_sealed_chunks`](Self::spill_sealed_chunks).
    ///
    /// # Errors
    ///
    /// As [`spill_sealed_chunks`](Self::spill_sealed_chunks).
    pub fn with_spill(mut self, store: &Arc<ChunkSpillStore>) -> Result<Self> {
        self.spill_sealed_chunks(store)?;
        Ok(self)
    }

    /// Estimated heap bytes of the chunks held in RAM, not spilled.
    #[must_use]
    pub fn resident_chunk_bytes(&self) -> usize {
        let mut bytes = ResidentBytes::default();
        self.visit_maps(&mut bytes);
        bytes.0
    }

    /// The IDs of every spilled chunk the snapshot references.
    #[must_use]
    pub fn spilled_chunk_ids(&self) -> BTreeSet<u64> {
        let mut ids = SpilledIds::default();
        self.visit_maps(&mut ids);
        ids.0
    }

    /// Reads every spilled chunk from disk, bypassing the LRU, and checks
    /// its checksum. Returns how many chunks were checked.
    ///
    /// # Errors
    ///
    /// `corrupt` for a missing, truncated or damaged chunk file.
    pub fn verify_spilled_chunks(&self) -> Result<usize> {
        let mut verifier = Verifier::default();
        self.visit_maps(&mut verifier);
        verifier.failed.map_or(Ok(verifier.checked), Err)
    }
}

fn encode_watermark(mark: &Watermark, snap: &CompactSnapshot) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    out.extend_from_slice(WATERMARK_MAGIC);
    out.extend_from_slice(&SPILL_FORMAT.to_le_bytes());
    put_raw(&mut out, mark.db_id.to_string().as_bytes());
    out.extend_from_slice(&mark.tx.get().to_le_bytes());
    out.extend_from_slice(mark.manifest_sha256.as_bytes());
    put_var(&mut out, snap.as_of().map_or(0, Tx::get));
    out.push(u8::from(snap.derives_resolution()));
    let mut kinds = Vec::new();
    let mut kind_count = 0usize;
    for kind in snap.supersession_policy().exempt_kinds() {
        put_raw(&mut kinds, kind.as_bytes());
        kind_count += 1;
    }
    put_len(&mut out, kind_count);
    out.extend_from_slice(&kinds);
    let mut writer = ImageWriter { out, failed: None };
    snap.visit_maps(&mut writer);
    let ImageWriter { mut out, failed } = writer;
    if let Some(e) = failed {
        return Err(e);
    }
    let crc = crc32c(&out);
    out.extend_from_slice(&crc.to_le_bytes());
    Ok(out)
}

fn parse_watermark_head(bytes: &[u8]) -> Option<(Watermark, &[u8])> {
    let (payload, trailer) = bytes.split_at_checked(bytes.len().checked_sub(CRC_LEN)?)?;
    if crc32c(payload) != le_u32(trailer, 0)? {
        return None;
    }
    let mut buf = payload;
    if take(&mut buf, 8)? != WATERMARK_MAGIC.as_slice()
        || le_u32(take(&mut buf, 4)?, 0)? != SPILL_FORMAT
    {
        return None;
    }
    let db_id = DbId::parse(std::str::from_utf8(get_raw(&mut buf)?).ok()?).ok()?;
    let tx = Tx::new(le_u64(take(&mut buf, 8)?, 0)?)?;
    let manifest_sha256 = Sha256(take(&mut buf, 32)?.try_into().ok()?);
    let mark = Watermark {
        db_id,
        tx,
        manifest_sha256,
    };
    Some((mark, buf))
}

fn decode_watermark(
    store: &Arc<ChunkSpillStore>,
    mark: &Watermark,
    bytes: &[u8],
) -> Option<CompactSnapshot> {
    let (found, mut buf) = parse_watermark_head(bytes)?;
    if found != *mark {
        return None;
    }
    let as_of = match get_var(&mut buf)? {
        0 => None,
        t => Some(Tx::new(t)?),
    };
    let derives_resolution = match take_byte(&mut buf)? {
        0 => false,
        1 => true,
        _ => return None,
    };
    let mut exempt = Vec::new();
    for _ in 0..get_len(&mut buf)? {
        exempt.push(std::str::from_utf8(get_raw(&mut buf)?).ok()?.to_owned());
    }
    let policy = SupersessionPolicy::exempting(exempt);
    let mut snap = CompactSnapshot::restored(as_of, policy, derives_resolution);
    let mut reader = ImageReader {
        buf,
        store,
        seen: BTreeSet::new(),
    };
    snap.visit_maps_mut(&mut reader).ok()?;
    reader.buf.is_empty().then_some(snap)
}

/// The watermark saved in `dir`, when one is present and its checksum
/// verifies.
#[must_use]
pub fn read_watermark(dir: &Path) -> Option<Watermark> {
    let bytes = fs::read(watermark_path(dir)).ok()?;
    parse_watermark_head(&bytes).map(|(mark, _)| mark)
}

/// Saves `snap` as the watermark of `mark` in the store's directory: a
/// folded clone of `snap` has every chunk spilled (chunks `snap` already
/// spilled are referenced as they are), then its metadata, symbols,
/// patches and chunk table are written atomically and synced. Returns the
/// chunk IDs the watermark references, which the store keeps from then on.
///
/// # Errors
///
/// `unavailable` when a chunk file or the watermark cannot be written.
pub fn save_watermark(
    store: &Arc<ChunkSpillStore>,
    mark: &Watermark,
    snap: &CompactSnapshot,
) -> Result<BTreeSet<u64>> {
    let mut sealed = snap.clone();
    sealed.fold();
    sealed.spill_all_chunks(store)?;
    let bytes = encode_watermark(mark, &sealed)?;
    write_atomically(&store.watermark_path(), &bytes, true)?;
    let ids = sealed.spilled_chunk_ids();
    store.set_kept(ids.clone());
    drop(sealed);
    Ok(ids)
}

/// The snapshot [`save_watermark`] saved for exactly `mark`, with every
/// chunk file read and verified. `None` when there is no watermark, or on
/// any mismatch or damage: another database, commit or manifest hash, a
/// bad checksum, or a missing or corrupt chunk file. On success the store
/// keeps the watermark's chunks.
///
/// # Errors
///
/// `unavailable` when the watermark exists but cannot be read.
pub fn load_warm_snapshot(
    store: &Arc<ChunkSpillStore>,
    mark: &Watermark,
) -> Result<Option<CompactSnapshot>> {
    let path = store.watermark_path();
    let bytes = match fs::read(&path) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(io_failure("reading", &path, &e)),
    };
    let Some(snap) = decode_watermark(store, mark, &bytes) else {
        tracing::warn!(tx = %mark.tx, "warm restart watermark rejected");
        return Ok(None);
    };
    store.set_kept(snap.spilled_chunk_ids());
    Ok(Some(snap))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn chunk() -> Chunk {
        Chunk {
            slots: vec![1, 5, 9],
            keys: Vec::new(),
            key_offs: Vec::new(),
            vals: b"abcdef".to_vec(),
            val_offs: vec![0, 2, 4, 6],
            len: 3,
        }
    }

    fn store(dir: &Path, budget: usize) -> Arc<ChunkSpillStore> {
        ChunkSpillStore::open(&SpillConfig::new(dir, budget)).unwrap()
    }

    #[test]
    fn a_chunk_file_round_trips_and_any_flipped_byte_is_corrupt() {
        let dir = tempfile::tempdir().unwrap();
        let s = store(dir.path(), 0);
        let original = Arc::new(chunk());
        let handle = s.write_chunk(&original).unwrap();
        assert_eq!(s.stats().cached_chunks, 0, "a zero budget caches nothing");
        assert_eq!(*handle.load().unwrap(), *original);
        let path = s.chunk_path(handle.id());
        let clean = fs::read(&path).unwrap();
        for i in 0..clean.len() {
            let mut bad = clean.clone();
            bad[i] ^= 0x40;
            fs::write(&path, &bad).unwrap();
            let e = handle.verify().unwrap_err();
            assert_eq!(e.code(), ErrorCode::Corrupt, "byte {i}");
        }
        fs::write(&path, &clean[..clean.len() - 1]).unwrap();
        assert_eq!(handle.verify().unwrap_err().code(), ErrorCode::Corrupt);
        assert!(handle.load().is_none());
        assert_eq!(s.take_fault().unwrap().code(), ErrorCode::Corrupt);
        assert!(s.check().is_ok());
    }

    #[test]
    fn the_lru_stays_within_its_budget_and_evicts_the_least_recent() {
        let dir = tempfile::tempdir().unwrap();
        let one = chunk().heap_bytes();
        let s = store(dir.path(), one * 2);
        let handles: Vec<SpillHandle> = (0..4)
            .map(|_| s.write_chunk(&Arc::new(chunk())).unwrap())
            .collect();
        assert_eq!(s.stats().cached_chunks, 2);
        assert!(s.stats().cached_bytes <= one * 2);
        handles[0].load().unwrap();
        handles[3].load().unwrap();
        handles[0].load().unwrap();
        let before = s.stats().misses;
        handles[3].load().unwrap();
        handles[0].load().unwrap();
        assert_eq!(s.stats().misses, before, "the two most recent stay cached");
        handles[1].load().unwrap();
        assert_eq!(s.stats().misses, before + 1);
        assert!(s.stats().cached_bytes <= one * 2);
    }

    #[test]
    fn released_chunks_are_collected_unless_kept() {
        let dir = tempfile::tempdir().unwrap();
        let s = store(dir.path(), 0);
        let a = s.write_chunk(&Arc::new(chunk())).unwrap();
        let b = s.write_chunk(&Arc::new(chunk())).unwrap();
        let (pa, pb) = (s.chunk_path(a.id()), s.chunk_path(b.id()));
        s.set_kept(BTreeSet::from([b.id()]));
        let a2 = a.clone();
        drop(a);
        assert_eq!(s.collect_garbage(), 0, "a clone still holds it");
        drop(a2);
        drop(b);
        assert_eq!(s.collect_garbage(), 1);
        assert!(!pa.exists());
        assert!(pb.exists(), "the watermark keeps it");
        let held = s.write_chunk(&Arc::new(chunk())).unwrap();
        s.set_kept(BTreeSet::new());
        assert_eq!(s.sweep().unwrap(), 1);
        assert!(!pb.exists());
        assert!(
            s.chunk_path(held.id()).exists(),
            "a live chunk survives a sweep"
        );
        let reopened = store(dir.path(), 0);
        let next = reopened.write_chunk(&Arc::new(chunk())).unwrap();
        assert!(next.id() > held.id(), "IDs never repeat across reopenings");
    }
}
