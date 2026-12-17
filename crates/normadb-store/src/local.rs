//! Durable writes to a local directory (spec 02 §2).
//!
//! Every write to a `file://` store is made durable here: the bytes
//! go to a staged name `<key>#<n>` (hidden from listings), the staged file is
//! fsynced, then published with `link()` for create-if-absent (never
//! `rename()`, which would replace an existing manifest and break fencing)
//! or `rename()` for the documented overwrites, and the parent directory is
//! fsynced. A directory created on the way is made durable by fsyncing its
//! parent.
//!
//! Directory syncs are coalesced per database root: a segment or WAL file
//! only marks its directories dirty, and the next commit-visible write (a
//! manifest, or any other key) syncs every dirty directory once before it
//! publishes, so a group commit pays one directory sync per directory per
//! group. Nothing names a segment or WAL file before a manifest does, so a
//! manifest never becomes durable before the files it names.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{File, OpenOptions};
use std::io::{ErrorKind, Write as _};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Weak};

use bytes::Bytes;
use normadb_canonical::ByteRangeReader;
use normadb_types::{ErrorCode, NormaError, Result};
use object_store::local::LocalFileSystem;
use parking_lot::{Condvar, Mutex, MutexGuard};
use tracing::warn;

use crate::backend::map_err;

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
/// the process, or simulate power loss, between any two steps.
pub trait LocalWriteProbe: Send + Sync + std::fmt::Debug {
    /// Called after each step completes.
    fn observe(&self, step: &LocalWriteStep<'_>);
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

/// When the directories of a write are synced.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DirSync {
    BeforeReturning,
    BeforeNextCommitVisibleWrite,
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

    /// Writes `source` durably to `dest`. Returns `false` when
    /// `Publish::CreateIfAbsent` found an existing file, which is left
    /// untouched.
    pub(crate) fn write(
        &self,
        dest: &Path,
        source: &Source,
        publish: Publish,
        sync: DirSync,
    ) -> Result<bool> {
        let parent = dest
            .parent()
            .filter(|p| p.starts_with(&self.root))
            .ok_or_else(|| {
                NormaError::invalid_request(format!(
                    "{} is outside the database directory",
                    dest.display()
                ))
            })?;
        self.ensure_dirs(parent)?;
        let staged = self.stage(dest, source)?;
        let published = match sync {
            DirSync::BeforeReturning => self
                .flush()
                .and_then(|()| self.publish(&staged, dest, publish)),
            DirSync::BeforeNextCommitVisibleWrite => self.publish(&staged, dest, publish),
        };
        if published.is_err() {
            remove_staged(&staged);
        }
        let created = published?;
        self.mark_dirty(parent);
        if sync == DirSync::BeforeReturning {
            self.flush()?;
        }
        Ok(created)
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

    fn stage(&self, dest: &Path, source: &Source) -> Result<PathBuf> {
        let (mut file, staged) = create_staged(dest)?;
        let written = write_source(&mut file, source, &staged);
        let synced = written.and_then(|()| {
            self.observe(&LocalWriteStep::FileWritten(&staged));
            file.sync_all()
                .map_err(|e| io_err("cannot sync", &staged, &e))
        });
        if let Err(e) = synced {
            drop(file);
            remove_staged(&staged);
            return Err(e);
        }
        self.observe(&LocalWriteStep::FileSynced(&staged));
        Ok(staged)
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
    /// work with concurrent callers.
    fn flush(&self) -> Result<()> {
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

    fn sync_dirs(&self, dirs: &BTreeSet<PathBuf>) -> Result<()> {
        for dir in dirs {
            match sync_dir(dir) {
                Ok(()) => self.observe(&LocalWriteStep::DirSynced(dir)),
                Err(e) if e.kind() == ErrorKind::NotFound => {}
                Err(e) => return Err(io_err("cannot sync directory", dir, &e)),
            }
        }
        Ok(())
    }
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
