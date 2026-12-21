//! Durable writes to a local directory (spec 02 §2).
//!
//! Every durable write to a `file://` store is made durable here: the bytes
//! go to a staged name `<key>#<n>` (hidden from listings), the staged file is
//! fsynced, then published with `link()` for create-if-absent (never
//! `rename()`, which would replace an existing manifest and break fencing)
//! or `rename()` for the documented overwrites, and the parent directory is
//! fsynced. A directory created on the way is made durable by fsyncing its
//! parent. A best-effort write of a hint or derived record skips both syncs.
//!
//! Directory syncs are coalesced per database root: a segment, patch or WAL
//! file only marks its directories dirty, and the next commit-visible write
//! (a manifest, or any other key) syncs every dirty directory once before it
//! publishes, while its own staged file is synced, so a group commit pays
//! one directory sync per directory per group. Nothing names a segment,
//! patch or WAL file before a manifest does, so a manifest never becomes
//! durable before the files it names.
//!
//! A manifest is staged with its contents synced while the files it names
//! are still being written ([`LocalDurable::stage_synced`]), and published
//! once they are ([`LocalDurable::publish_staged`]): every pending
//! directory is synced, then the manifest is linked before its own
//! directory entry is synced. The caller makes it durable with
//! [`LocalDurable::flush`] before acknowledging it. The next manifest's
//! pre-publish sync covers that directory too, so a manifest is never
//! linked before its predecessor is durable and the log never has a gap.
//!
//! A write cut short by a crash leaves its staged file behind.
//! [`LocalDurable::staged_files`] finds such files for garbage collection,
//! which removes them once they are old enough that no write can still
//! publish them.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{File, OpenOptions};
use std::io::{ErrorKind, Write as _};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Weak};
use std::time::{Instant, SystemTime};

use bytes::Bytes;
use normadb_canonical::ByteRangeReader;
use normadb_types::{ErrorCode, NormaError, Result};
use object_store::local::LocalFileSystem;
use parking_lot::{Condvar, Mutex, MutexGuard};
use tracing::warn;

use crate::backend::{map_err, within};

const COPY_CHUNK: u64 = 8 * 1024 * 1024;
const MAX_TRACKED_DURABLE_DIRS: usize = 65_536;

/// One completed step of a durable local write, in the order it happens.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LocalWriteStep<'a> {
    /// A missing directory was created; its entry is durable once its parent
    /// is synced.
    DirCreated(&'a Path),
    /// The staged file holds every byte, not yet synced.
    FileWritten(&'a Path),
    /// The staged file's contents are synced.
    FileSynced(&'a Path),
    /// The staged file was linked to its key (create-if-absent).
    Linked {
        /// The staged file.
        staged: &'a Path,
        /// The published key.
        dest: &'a Path,
    },
    /// The staged file was renamed over its key (overwrite).
    Renamed {
        /// The staged file.
        staged: &'a Path,
        /// The published key.
        dest: &'a Path,
    },
    /// The directory's entries are synced.
    DirSynced(&'a Path),
}

/// Observes the steps of durable local writes; used by crash tests to stop
/// the process, or simulate power loss, between any two steps, and by fault
/// tests to fail a sync.
pub trait LocalWriteProbe: Send + Sync + std::fmt::Debug {
    /// Called after each step completes.
    fn observe(&self, step: &LocalWriteStep<'_>);

    /// Called before each file or directory sync of `path`; an error fails
    /// that sync as the operating system's would.
    ///
    /// # Errors
    ///
    /// The injected sync failure.
    fn before_sync(&self, _path: &Path) -> std::io::Result<()> {
        Ok(())
    }
}

/// Where the bytes of a durable write come from.
pub(crate) enum Source {
    Bytes(Bytes),
    File { file: Arc<File>, len: u64 },
}

/// How a staged file is published.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Publish {
    CreateIfAbsent,
    Overwrite,
}

/// When the bytes and directory entry of a local write are synced.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Durability {
    /// Sync the staged bytes and the parent directory before returning.
    Now,
    /// Sync the staged bytes now and the parent directory before the next
    /// commit-visible write.
    Deferred,
    /// Sync neither the bytes nor the directory; only for hints and derived
    /// records that readers ignore, recover, or rebuild when missing or
    /// damaged.
    BestEffort,
}

#[derive(Debug, Default)]
struct SyncState {
    dirty: BTreeSet<PathBuf>,
    pending_durable: BTreeSet<PathBuf>,
    durable: BTreeSet<PathBuf>,
    requested: u64,
    completed: u64,
    running: bool,
}

#[derive(Debug, Default)]
struct SyncDomain {
    state: Mutex<SyncState>,
    flushed: Condvar,
}

static SYNC_DOMAINS: Mutex<BTreeMap<PathBuf, Weak<SyncDomain>>> = Mutex::new(BTreeMap::new());

fn sync_domain(root: &Path) -> Arc<SyncDomain> {
    let mut domains = SYNC_DOMAINS.lock();
    if let Some(domain) = domains.get(root).and_then(Weak::upgrade) {
        return domain;
    }
    domains.retain(|_, d| d.strong_count() > 0);
    let domain = Arc::new(SyncDomain::default());
    domain.state.lock().durable.insert(root.to_path_buf());
    domains.insert(root.to_path_buf(), Arc::downgrade(&domain));
    domain
}

/// The durable writer of one local database root.
pub(crate) struct LocalDurable {
    root: PathBuf,
    fs: Arc<LocalFileSystem>,
    domain: Arc<SyncDomain>,
    probe: Option<Arc<dyn LocalWriteProbe>>,
}

impl std::fmt::Debug for LocalDurable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LocalDurable")
            .field("root", &self.root)
            .field("probe", &self.probe)
            .finish_non_exhaustive()
    }
}

#[cold]
#[inline(never)]
fn io_err(what: &str, path: &Path, e: &std::io::Error) -> NormaError {
    NormaError::new(
        ErrorCode::Unavailable,
        format!("{what} {}: {e}", path.display()),
    )
}

#[cold]
#[inline(never)]
fn sync_thread_panicked() -> NormaError {
    NormaError::new(ErrorCode::Unavailable, "a sync thread panicked")
}

fn sync_dir(dir: &Path) -> std::io::Result<()> {
    if cfg!(unix) {
        File::open(dir)?.sync_all()
    } else {
        Ok(())
    }
}

fn staged_path(dest: &Path, n: u64) -> PathBuf {
    let mut name = dest.as_os_str().to_owned();
    name.push(format!("#{n}"));
    PathBuf::from(name)
}

/// The published name and the number of a staged name `<name>#<n>`.
#[inline]
pub(crate) fn split_staged(name: &str) -> Option<(&str, &str)> {
    let (published, n) = name.rsplit_once('#')?;
    (!published.is_empty() && !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
        .then_some((published, n))
}

/// A staged file found under a database root.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct StagedFile {
    /// Its key relative to the root, `<key>#<n>`.
    pub key: String,
    /// Its size in bytes.
    pub size: u64,
    /// When its contents last changed.
    pub modified: SystemTime,
}

fn remove_staged(staged: &Path) {
    if let Err(e) = std::fs::remove_file(staged) {
        if e.kind() != ErrorKind::NotFound {
            warn!(path = %staged.display(), error = %e, "cannot remove a staged file");
        }
    }
}

impl LocalDurable {
    /// Creates `root_dir` if absent, makes every directory it created
    /// durable, and returns the writer with the canonical root.
    pub(crate) fn open(root_dir: &Path, probe: Option<Arc<dyn LocalWriteProbe>>) -> Result<Self> {
        let absolute = std::path::absolute(root_dir)
            .map_err(|e| io_err("cannot resolve database directory", root_dir, &e))?;
        let deepest_existing = absolute
            .ancestors()
            .find(|a| a.exists())
            .map(Path::to_path_buf);
        std::fs::create_dir_all(&absolute)
            .map_err(|e| io_err("cannot create database directory", &absolute, &e))?;
        if let Some(existing) = deepest_existing.filter(|d| *d != absolute) {
            for dir in absolute.ancestors().skip(1) {
                sync_dir(dir).map_err(|e| io_err("cannot sync directory", dir, &e))?;
                if dir == existing {
                    break;
                }
            }
        }
        let root = std::fs::canonicalize(&absolute)
            .map_err(|e| io_err("cannot open database directory", &absolute, &e))?;
        let fs = LocalFileSystem::new_with_prefix(&root).map_err(|e| map_err(e, "local_fs"))?;
        let domain = sync_domain(&root);
        Ok(Self {
            root,
            fs: Arc::new(fs),
            domain,
            probe,
        })
    }

    /// The backend that serves reads, listings and deletes.
    pub(crate) fn file_system(&self) -> Arc<LocalFileSystem> {
        Arc::clone(&self.fs)
    }

    /// The file of an object key.
    pub(crate) fn file_of(&self, location: &object_store::path::Path) -> Result<PathBuf> {
        self.fs
            .path_to_filesystem(location)
            .map_err(|e| map_err(e, location.as_ref()))
    }

    fn observe(&self, step: &LocalWriteStep<'_>) {
        if let Some(probe) = &self.probe {
            probe.observe(step);
        }
    }

    /// Syncs the contents of every already-published file and then each
    /// distinct parent directory once, in one shared flush.
    pub(crate) fn make_durable(&self, files: &[PathBuf]) -> Result<()> {
        if files.is_empty() {
            return Ok(());
        }
        for path in files {
            let parent = self.parent_of(path)?;
            let file = File::open(path).map_err(|e| io_err("cannot open", path, &e))?;
            self.sync_file(&file, path)?;
            self.mark_dirty(parent);
        }
        self.flush()
    }

    /// Writes `source` durably to `dest`. Returns `false` when
    /// `Publish::CreateIfAbsent` found an existing file, which is left
    /// untouched. A write with a `deadline` neither starts nor publishes
    /// once it has passed.
    pub(crate) fn write(
        &self,
        dest: &Path,
        source: &Source,
        publish: Publish,
        durability: Durability,
        deadline: Option<Instant>,
    ) -> Result<bool> {
        within(deadline, dest)?;
        let parent = self.parent_of(dest)?;
        self.ensure_dirs(parent)?;
        let staged = match durability {
            Durability::Now => self.stage_while_flushing(dest, source)?,
            Durability::Deferred => self.stage(dest, source, true)?,
            Durability::BestEffort => self.stage(dest, source, false)?,
        };
        let published = within(deadline, dest).and_then(|()| self.publish(&staged, dest, publish));
        if published.is_err() {
            remove_staged(&staged);
        }
        let created = published?;
        if durability != Durability::BestEffort {
            self.mark_dirty(parent);
            if durability == Durability::Now {
                self.flush()?;
            }
        }
        Ok(created)
    }

    /// Writes `source` to a staged name beside `dest`, hidden from
    /// listings, with its contents synced, for
    /// [`LocalDurable::publish_staged`]. Nothing is staged once `deadline`
    /// has passed.
    pub(crate) fn stage_synced(
        &self,
        dest: &Path,
        source: &Source,
        deadline: Option<Instant>,
    ) -> Result<PathBuf> {
        within(deadline, dest)?;
        self.ensure_dirs(self.parent_of(dest)?)?;
        self.stage(dest, source, true)
    }

    /// Publishes the file `staged` by [`LocalDurable::stage_synced`] at
    /// `dest` with create-if-absent once every pending directory is synced,
    /// and leaves its own directory entry to the next
    /// [`LocalDurable::flush`]: the file is visible but not yet durable.
    /// Returns `false` when `dest` already exists, which is left untouched.
    /// The staged file is gone afterwards, and nothing is published once
    /// `deadline` has passed.
    pub(crate) fn publish_staged(
        &self,
        staged: &Path,
        dest: &Path,
        deadline: Option<Instant>,
    ) -> Result<bool> {
        let published = self.parent_of(dest).and_then(|parent| {
            self.flush()?;
            within(deadline, dest)?;
            let created = self.publish(staged, dest, Publish::CreateIfAbsent)?;
            self.mark_dirty(parent);
            Ok(created)
        });
        if published.is_err() {
            remove_staged(staged);
        }
        published
    }

    /// Removes a staged file that will not be published.
    pub(crate) fn discard_staged(staged: &Path) {
        remove_staged(staged);
    }

    fn parent_of<'a>(&self, dest: &'a Path) -> Result<&'a Path> {
        dest.parent()
            .filter(|p| p.starts_with(&self.root))
            .ok_or_else(|| {
                NormaError::invalid_request(format!(
                    "{} is outside the database directory",
                    dest.display()
                ))
            })
    }

    /// Deletes the file `path`; a missing file counts as deleted. Nothing is
    /// deleted once `deadline` has passed.
    pub(crate) fn delete(path: &Path, deadline: Option<Instant>) -> Result<()> {
        within(deadline, path)?;
        match std::fs::remove_file(path) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
            Err(e) => Err(io_err("cannot delete", path, &e)),
        }
    }

    /// Every staged file under the database root, sorted by key: the
    /// leftovers of writes that a crash stopped before they published.
    /// Symbolic links are neither followed nor reported.
    pub(crate) fn staged_files(&self) -> Result<Vec<StagedFile>> {
        let mut out = Vec::new();
        collect_staged(&self.root, "", &mut out)?;
        out.sort_unstable_by(|a, b| a.key.cmp(&b.key));
        Ok(out)
    }

    /// Removes every empty directory under the database root, bottom-up,
    /// including the root itself, and forgets the root's cached durability.
    /// Never touches anything above the root.
    pub(crate) fn remove_empty_dirs(&self) -> Result<()> {
        let result = remove_empty_dirs(&self.root);
        let mut state = self.domain.state.lock();
        state.dirty.clear();
        state.pending_durable.clear();
        state.durable.clear();
        result
    }

    fn ensure_dirs(&self, parent: &Path) -> Result<()> {
        let missing: Vec<PathBuf> = {
            let state = self.domain.state.lock();
            if state.durable.contains(parent) {
                return Ok(());
            }
            let mut out: Vec<PathBuf> = parent
                .ancestors()
                .take_while(|d| *d != self.root)
                .filter(|d| !state.durable.contains(*d))
                .map(Path::to_path_buf)
                .collect();
            drop(state);
            out.reverse();
            out
        };
        for dir in &missing {
            match std::fs::create_dir(dir) {
                Ok(()) => self.observe(&LocalWriteStep::DirCreated(dir)),
                Err(e) if e.kind() == ErrorKind::AlreadyExists => {}
                Err(e) => return Err(io_err("cannot create directory", dir, &e)),
            }
        }
        let mut state = self.domain.state.lock();
        for dir in missing {
            if let Some(p) = dir.parent() {
                state.dirty.insert(p.to_path_buf());
            }
            state.pending_durable.insert(dir);
        }
        drop(state);
        Ok(())
    }

    /// Stages `source` with its contents synced while every pending
    /// directory is synced: both must finish before the file is published,
    /// and neither waits for the other.
    fn stage_while_flushing(&self, dest: &Path, source: &Source) -> Result<PathBuf> {
        let pending = {
            let state = self.domain.state.lock();
            state.running || !state.dirty.is_empty()
        };
        if !pending {
            return self.stage(dest, source, true);
        }
        std::thread::scope(|s| {
            let flushing = s.spawn(|| self.flush());
            let staged = self.stage(dest, source, true);
            let flushed = flushing
                .join()
                .unwrap_or_else(|_| Err(sync_thread_panicked()));
            match (staged, flushed) {
                (Ok(staged), Ok(())) => Ok(staged),
                (Ok(staged), Err(e)) => {
                    remove_staged(&staged);
                    Err(e)
                }
                (Err(e), _) => Err(e),
            }
        })
    }

    fn stage(&self, dest: &Path, source: &Source, sync_contents: bool) -> Result<PathBuf> {
        let (mut file, staged) = create_staged(dest)?;
        let written = write_source(&mut file, source, &staged);
        let synced = written.and_then(|()| {
            self.observe(&LocalWriteStep::FileWritten(&staged));
            if sync_contents {
                self.sync_file(&file, &staged)
            } else {
                Ok(())
            }
        });
        if let Err(e) = synced {
            drop(file);
            remove_staged(&staged);
            return Err(e);
        }
        Ok(staged)
    }

    fn before_sync(&self, path: &Path) -> std::io::Result<()> {
        self.probe.as_ref().map_or(Ok(()), |p| p.before_sync(path))
    }

    fn sync_file(&self, file: &File, path: &Path) -> Result<()> {
        self.before_sync(path)
            .and_then(|()| file.sync_all())
            .map_err(|e| io_err("cannot sync", path, &e))?;
        self.observe(&LocalWriteStep::FileSynced(path));
        Ok(())
    }

    fn publish(&self, staged: &Path, dest: &Path, publish: Publish) -> Result<bool> {
        match publish {
            Publish::CreateIfAbsent => match std::fs::hard_link(staged, dest) {
                Ok(()) => {
                    self.observe(&LocalWriteStep::Linked { staged, dest });
                    remove_staged(staged);
                    Ok(true)
                }
                Err(e) if e.kind() == ErrorKind::AlreadyExists => {
                    remove_staged(staged);
                    Ok(false)
                }
                Err(e) => Err(io_err("cannot link", dest, &e)),
            },
            Publish::Overwrite => {
                std::fs::rename(staged, dest).map_err(|e| io_err("cannot rename", dest, &e))?;
                self.observe(&LocalWriteStep::Renamed { staged, dest });
                Ok(true)
            }
        }
    }

    fn mark_dirty(&self, dir: &Path) {
        let mut state = self.domain.state.lock();
        if !state.dirty.contains(dir) {
            state.dirty.insert(dir.to_path_buf());
        }
    }

    /// Syncs every directory marked dirty before this call, sharing the
    /// work with concurrent callers: once it returns, every file published
    /// before the call is durable.
    pub(crate) fn flush(&self) -> Result<()> {
        let mut state = self.domain.state.lock();
        state.requested += 1;
        let target = state.requested;
        loop {
            if state.completed >= target {
                return Ok(());
            }
            if state.running {
                self.domain.flushed.wait(&mut state);
                continue;
            }
            state.running = true;
            let generation = state.requested;
            let dirs = std::mem::take(&mut state.dirty);
            let fresh = std::mem::take(&mut state.pending_durable);
            let result = MutexGuard::unlocked(&mut state, || self.sync_dirs(&dirs));
            state.running = false;
            match result {
                Ok(()) => {
                    state.completed = generation;
                    state.durable.extend(fresh);
                    if state.durable.len() > MAX_TRACKED_DURABLE_DIRS {
                        state.durable.clear();
                        state.durable.insert(self.root.clone());
                    }
                    self.domain.flushed.notify_all();
                }
                Err(e) => {
                    state.dirty.extend(dirs);
                    state.pending_durable.extend(fresh);
                    drop(state);
                    self.domain.flushed.notify_all();
                    return Err(e);
                }
            }
        }
    }

    /// Syncs `dirs` concurrently, the first on this thread.
    fn sync_dirs(&self, dirs: &BTreeSet<PathBuf>) -> Result<()> {
        std::thread::scope(|s| {
            let mut dirs = dirs.iter();
            let first = dirs.next();
            let others: Vec<_> = dirs
                .map(|d| s.spawn(move || self.sync_one_dir(d)))
                .collect();
            let mut result = first.map_or(Ok(()), |d| self.sync_one_dir(d));
            for other in others {
                let joined = other.join().unwrap_or_else(|_| Err(sync_thread_panicked()));
                result = result.and(joined);
            }
            result
        })
    }

    fn sync_one_dir(&self, dir: &Path) -> Result<()> {
        match self.before_sync(dir).and_then(|()| sync_dir(dir)) {
            Ok(()) => {
                self.observe(&LocalWriteStep::DirSynced(dir));
                Ok(())
            }
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
            Err(e) => Err(io_err("cannot sync directory", dir, &e)),
        }
    }
}

fn collect_staged(dir: &Path, rel: &str, out: &mut Vec<StagedFile>) -> Result<()> {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(io_err("cannot read directory", dir, &e)),
    };
    for entry in entries {
        let entry = entry.map_err(|e| io_err("cannot read directory", dir, &e))?;
        let path = entry.path();
        let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        let key = if rel.is_empty() {
            name
        } else {
            format!("{rel}/{name}")
        };
        let kind = entry
            .file_type()
            .map_err(|e| io_err("cannot inspect", &path, &e))?;
        if kind.is_dir() {
            collect_staged(&path, &key, out)?;
        } else if kind.is_file() && split_staged(&key).is_some() {
            let meta = match entry.metadata() {
                Ok(meta) => meta,
                Err(e) if e.kind() == ErrorKind::NotFound => continue,
                Err(e) => return Err(io_err("cannot inspect", &path, &e)),
            };
            let modified = meta
                .modified()
                .map_err(|e| io_err("cannot inspect", &path, &e))?;
            out.push(StagedFile {
                key,
                size: meta.len(),
                modified,
            });
        }
    }
    Ok(())
}

fn remove_empty_dirs(dir: &Path) -> Result<()> {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(io_err("cannot read directory", dir, &e)),
    };
    for entry in entries {
        let entry = entry.map_err(|e| io_err("cannot read directory", dir, &e))?;
        let path = entry.path();
        let kind = entry
            .file_type()
            .map_err(|e| io_err("cannot inspect", &path, &e))?;
        if kind.is_dir() {
            remove_empty_dirs(&path)?;
        }
    }
    match std::fs::remove_dir(dir) {
        Ok(()) => Ok(()),
        Err(e) if matches!(e.kind(), ErrorKind::NotFound | ErrorKind::DirectoryNotEmpty) => Ok(()),
        Err(e) => Err(io_err("cannot remove directory", dir, &e)),
    }
}

fn create_staged(dest: &Path) -> Result<(File, PathBuf)> {
    let mut n = 1u64;
    loop {
        let staged = staged_path(dest, n);
        match OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&staged)
        {
            Ok(f) => return Ok((f, staged)),
            Err(e) if e.kind() == ErrorKind::AlreadyExists => n = n.saturating_add(1),
            Err(e) => return Err(io_err("cannot create", &staged, &e)),
        }
    }
}

fn write_source(file: &mut File, source: &Source, staged: &Path) -> Result<()> {
    match source {
        Source::Bytes(bytes) => file
            .write_all(bytes)
            .map_err(|e| io_err("cannot write", staged, &e)),
        Source::File { file: from, len } => {
            let mut offset = 0u64;
            while offset < *len {
                let end = offset.saturating_add(COPY_CHUNK).min(*len);
                let chunk = from.read_range(offset..end)?;
                file.write_all(&chunk)
                    .map_err(|e| io_err("cannot write", staged, &e))?;
                offset = end;
            }
            Ok(())
        }
    }
}
