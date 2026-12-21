//! Commit adoption: the bounded cache of adopted commits, one adoption in
//! flight per commit shared by everyone who needs it, and the background
//! adopter that prepares each new head before a read asks for it.

#[expect(
    clippy::disallowed_types,
    reason = "LRU cache lookups are O(1); iteration order never affects output"
)]
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};

use futures::channel::oneshot;
use futures::future::{self, BoxFuture, Either, Shared};
use futures::FutureExt;
use normadb_store::{DatabaseStore, HeadWatch, Manifest};
use normadb_types::{ErrorCode, NormaError, Result, Sha256, Tx};
use parking_lot::Mutex;
use tokio::runtime::Handle;
use tokio::sync::Semaphore;
use tokio::task::AbortHandle;

use crate::state::{LoadedCommit, RowCache};

type Adoption = Shared<BoxFuture<'static, Result<Arc<LoadedCommit>>>>;

/// An adoption running on the blocking pool. Dropping it (when the engine
/// goes) cancels the load at its next await.
struct InFlight {
    done: Adoption,
    _cancel: oneshot::Sender<()>,
}

/// Who asked for an adoption.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Origin {
    /// A read that needs the commit now.
    Read,
    /// The background adopter, ahead of any read.
    Background,
}

/// How an engine's commits were adopted.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AdoptionStats {
    /// Reads that found their commit not adopted yet and started or
    /// awaited its adoption.
    pub on_read: u64,
    /// Adoptions the background adopter started or joined.
    pub background: u64,
}

/// The adopted commits, bounded, least recently used first out.
#[derive(Default)]
#[expect(
    clippy::disallowed_types,
    reason = "LRU cache lookups are O(1); iteration order never affects output"
)]
struct CommitCache {
    entries: HashMap<Tx, (Arc<LoadedCommit>, u64)>,
    clock: u64,
    max: usize,
    inflight: BTreeMap<(Tx, Sha256), InFlight>,
}

impl CommitCache {
    fn get(&mut self, tx: Tx) -> Option<Arc<LoadedCommit>> {
        self.clock += 1;
        let clock = self.clock;
        self.entries.get_mut(&tx).map(|(c, used)| {
            *used = clock;
            Arc::clone(c)
        })
    }

    /// Inserts `commit` and returns the commits evicted to stay within the
    /// bound (the one replaced at the same `tx` included).
    fn insert(&mut self, commit: &Arc<LoadedCommit>) -> Vec<Arc<LoadedCommit>> {
        self.clock += 1;
        let mut evicted = Vec::new();
        if let Some((old, _)) = self
            .entries
            .insert(commit.tx(), (Arc::clone(commit), self.clock))
        {
            if !Arc::ptr_eq(&old, commit) {
                evicted.push(old);
            }
        }
        while self.entries.len() > self.max.max(1) {
            let Some(oldest) = self
                .entries
                .iter()
                .min_by_key(|(_, (_, used))| *used)
                .map(|(tx, _)| *tx)
            else {
                break;
            };
            if let Some((c, _)) = self.entries.remove(&oldest) {
                evicted.push(c);
            }
        }
        evicted
    }

    /// The most recently used commit.
    fn latest(&self) -> Option<&Arc<LoadedCommit>> {
        self.entries
            .values()
            .max_by_key(|(_, used)| *used)
            .map(|(c, _)| c)
    }

    fn holds(&self, sha: Sha256) -> bool {
        self.entries.values().any(|(c, _)| c.manifest_sha256 == sha)
    }
}

/// The commits one engine adopted and the adoptions in flight: a commit is
/// adopted once however many reads and background runs ask for it at once.
pub(crate) struct Commits {
    store: Arc<DatabaseStore>,
    row_cache: Arc<RowCache>,
    cache: Mutex<CommitCache>,
    on_read: AtomicU64,
    background: AtomicU64,
}

impl Commits {
    pub(crate) fn new(store: Arc<DatabaseStore>, max: usize) -> Self {
        Self {
            store,
            row_cache: Arc::new(RowCache::default()),
            cache: Mutex::new(CommitCache {
                max,
                ..CommitCache::default()
            }),
            on_read: AtomicU64::new(0),
            background: AtomicU64::new(0),
        }
    }

    pub(crate) fn set_max(&self, max: usize) {
        self.cache.lock().max = max.max(1);
    }

    pub(crate) fn max(&self) -> usize {
        self.cache.lock().max
    }

    pub(crate) fn len(&self) -> usize {
        self.cache.lock().entries.len()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.cache.lock().entries.is_empty()
    }

    /// The adopted commit at `tx`, if kept, without counting as a use.
    pub(crate) fn peek(&self, tx: Tx) -> Option<Arc<LoadedCommit>> {
        self.cache
            .lock()
            .entries
            .get(&tx)
            .map(|(c, _)| Arc::clone(c))
    }

    /// The adopted commit at `tx`, if kept, counting as a use.
    pub(crate) fn get(&self, tx: Tx) -> Option<Arc<LoadedCommit>> {
        self.cache.lock().get(tx)
    }

    /// Drops every adopted commit and releases their manifests' pinned
    /// files.
    pub(crate) fn clear(&self) {
        let dropped: Vec<Arc<LoadedCommit>> = {
            let mut cache = self.cache.lock();
            cache.entries.drain().map(|(_, (c, _))| c).collect()
        };
        for c in dropped {
            self.store.cache().unpin_manifest_set(c.manifest_sha256);
        }
    }

    pub(crate) fn stats(&self) -> AdoptionStats {
        AdoptionStats {
            on_read: self.on_read.load(Ordering::Relaxed),
            background: self.background.load(Ordering::Relaxed),
        }
    }

    /// The commit of `manifest` (stored hash `sha`): kept, joined while
    /// its adoption is in flight, or adopted now on the blocking pool,
    /// reusing the kept commits' segments and pack. The adoption runs to
    /// the end even when every caller stops waiting, and the commit is
    /// then kept.
    ///
    /// # Errors
    ///
    /// Fails when the pack, a sidecar or a canonical table cannot be read,
    /// verified or decoded, or no Tokio runtime runs.
    pub(crate) async fn load(
        self: &Arc<Self>,
        manifest: Arc<Manifest>,
        sha: Sha256,
        origin: Origin,
    ) -> Result<Arc<LoadedCommit>> {
        let tx = manifest.tx;
        let adoption = {
            let mut cache = self.cache.lock();
            if let Some(c) = cache.get(tx) {
                if c.manifest_sha256 == sha {
                    return Ok(c);
                }
            }
            match origin {
                Origin::Read => &self.on_read,
                Origin::Background => &self.background,
            }
            .fetch_add(1, Ordering::Relaxed);
            if let Some(f) = cache.inflight.get(&(tx, sha)) {
                f.done.clone()
            } else {
                let f = self.start(&cache, manifest, sha)?;
                let done = f.done.clone();
                cache.inflight.insert((tx, sha), f);
                done
            }
        };
        adoption.await
    }

    fn start(
        self: &Arc<Self>,
        cache: &CommitCache,
        manifest: Arc<Manifest>,
        sha: Sha256,
    ) -> Result<InFlight> {
        let handle = Handle::try_current().map_err(|_| no_runtime())?;
        let tx = manifest.tx;
        let mut prior_segments = BTreeMap::new();
        for (c, _) in cache.entries.values() {
            for (k, s) in c.segment_map() {
                prior_segments.entry(k).or_insert_with(|| Arc::clone(s));
            }
        }
        let prior_pack = cache
            .latest()
            .filter(|c| c.pack.hash() == manifest.pack.sha256)
            .map(|c| (Arc::clone(&c.pack), Arc::clone(&c.analyzers)));
        let (cancel, cancelled) = oneshot::channel::<()>();
        let commits = Arc::downgrade(self);
        let store = Arc::clone(&self.store);
        let row_cache = Arc::clone(&self.row_cache);
        let runtime = handle.clone();
        let (orphan_of, orphan_store) = (commits.clone(), Arc::clone(&store));
        let task = handle.spawn_blocking(move || {
            let load = LoadedCommit::load_incremental(
                Arc::clone(&store),
                manifest,
                sha,
                &prior_segments,
                prior_pack,
                row_cache,
            );
            let loaded = match runtime.block_on(future::select(Box::pin(load), cancelled)) {
                Either::Left((r, _)) => r.map(Arc::new),
                Either::Right(_) => Err(cancelled_adoption(tx)),
            };
            drop(prior_segments);
            settle(&commits, &store, tx, sha, &loaded);
            loaded
        });
        let done = task
            .map(move |joined| {
                joined.unwrap_or_else(|e| {
                    let failed = Err(failed_adoption(tx, &e));
                    settle(&orphan_of, &orphan_store, tx, sha, &failed);
                    failed
                })
            })
            .boxed()
            .shared();
        Ok(InFlight {
            done,
            _cancel: cancel,
        })
    }
}

/// Ends the adoption of `(tx, sha)`: keeps a loaded commit and releases
/// the commits it evicts; releases the files a failed or orphaned
/// adoption pinned.
fn settle(
    commits: &Weak<Commits>,
    store: &DatabaseStore,
    tx: Tx,
    sha: Sha256,
    loaded: &Result<Arc<LoadedCommit>>,
) {
    let Some(commits) = commits.upgrade() else {
        store.cache().unpin_manifest_set(sha);
        return;
    };
    let (finished, evicted, kept) = {
        let mut cache = commits.cache.lock();
        let finished = cache.inflight.remove(&(tx, sha));
        let evicted = match loaded {
            Ok(c) => cache.insert(c),
            Err(_) => Vec::new(),
        };
        let kept = cache.holds(sha);
        drop(cache);
        (finished, evicted, kept)
    };
    drop(finished);
    if !kept {
        store.cache().unpin_manifest_set(sha);
    }
    for old in evicted {
        if old.manifest_sha256 != sha {
            store.cache().unpin_manifest_set(old.manifest_sha256);
        }
    }
}

/// Aborts the background adopter when the engine is dropped.
#[derive(Debug)]
pub(crate) struct AbortOnDrop(AbortHandle);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Starts the background adopter of `commits`, or `None` outside a Tokio
/// runtime.
pub(crate) fn spawn_adopter(
    commits: &Arc<Commits>,
    permits: Arc<Semaphore>,
) -> Option<AbortOnDrop> {
    let handle = Handle::try_current().ok()?;
    let heads = commits.store.watch_head();
    let task = handle.spawn(adopt_new_heads(Arc::downgrade(commits), heads, permits));
    Some(AbortOnDrop(task.abort_handle()))
}

/// Adopts each new head the store learns of, one at a time on one of
/// `permits`, skipping to the newest when heads advance meanwhile. An
/// engine that holds no commit stays cold, and the loop ends with the
/// engine.
async fn adopt_new_heads(commits: Weak<Commits>, mut heads: HeadWatch, permits: Arc<Semaphore>) {
    while heads.changed().await {
        let Ok(permit) = permits.acquire().await else {
            return;
        };
        let Some(commits) = commits.upgrade() else {
            return;
        };
        if let Some((manifest, sha)) = heads.newest().filter(|_| !commits.is_empty()) {
            let tx = manifest.tx;
            if let Err(e) = commits.load(manifest, sha, Origin::Background).await {
                tracing::debug!(%tx, error = %e,
                    "background adoption failed; the next read adopts the commit");
            }
        }
        drop(commits);
        drop(permit);
    }
}

#[cold]
#[inline(never)]
fn no_runtime() -> NormaError {
    NormaError::new(
        ErrorCode::Unavailable,
        "commit adoption needs a Tokio runtime",
    )
}

#[cold]
#[inline(never)]
fn cancelled_adoption(tx: Tx) -> NormaError {
    NormaError::new(
        ErrorCode::Unavailable,
        format!("the adoption of commit {tx} was cancelled: the engine closed"),
    )
}

#[cold]
#[inline(never)]
fn failed_adoption(tx: Tx, e: &tokio::task::JoinError) -> NormaError {
    NormaError::new(
        ErrorCode::Unavailable,
        format!("the adoption of commit {tx} did not finish: {e}"),
    )
}
