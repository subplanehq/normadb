//! Shared server state: the configured databases, their query engines and
//! committers, and the token verifier.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use normadb_build::{CompactSnapshot, SnapshotView};
use normadb_commit::{
    Committer, GroupCommitOutcome, GroupCommitter, GroupConfig, OverlayBase, WalFlushHook,
};
use normadb_maint::{LeaseGuard, LeaseManager};
use normadb_query::QueryEngine;
use normadb_store::{
    layout, DatabaseStore, Manifest, ManifestCache, ObjectStoreClient, TwoTierCache,
};
use normadb_types::{ErrorCode, NormaError, Sha256, TimestampUs, Tx};
use parking_lot::RwLock;

use crate::auth::Verifier;
use crate::batches::BatchStatus;
use crate::config::{validate_db_name, DatabaseConfig, DbRootConfig, Role, ServerConfig};
use crate::error::{ApiError, ApiResult};
use crate::maintenance::{flush_wal, DirtyQueue, WalFlusher};
use crate::metrics::Metrics;

/// The process's monotonic time origin.
fn boot() -> Instant {
    static BOOT: OnceLock<Instant> = OnceLock::new();
    *BOOT.get_or_init(Instant::now)
}

/// Milliseconds on this process's monotonic clock (not wall-clock time;
/// used only for idle timers).
#[must_use]
#[inline]
pub fn mono_ms() -> u64 {
    u64::try_from(boot().elapsed().as_millis()).unwrap_or(u64::MAX)
}

/// How long an unused query-engine overlay base is kept.
pub const OVERLAY_BASE_IDLE: Duration = Duration::from_secs(60);

/// The longest interval of the idle reaper.
pub const REAPER_MAX_INTERVAL: Duration = Duration::from_secs(15);

/// Most names the `db_root` negative cache remembers.
pub const NEGATIVE_CACHE_CAPACITY: usize = 4096;

/// Most object deletions in flight while a database's data is deleted.
const DELETE_CONCURRENCY: usize = 16;

/// One database served by this process.
pub struct DbHandle {
    /// The configured name (`{db}` in paths).
    pub name: String,
    /// The storage URL, when known.
    pub storage: Option<String>,
    /// The store.
    pub store: Arc<DatabaseStore>,
    /// The query engine.
    pub engine: QueryEngine,
    writer_id: String,
    committer: tokio::sync::Mutex<Option<Arc<Committer>>>,
    /// The group committer over `committer`, started with the first
    /// interactive write and stopped with the committer.
    group: parking_lot::Mutex<Option<Arc<GroupCommitter>>>,
    /// Whether this process committed write-ahead log entries that no
    /// flush is known to have moved to segments yet.
    wal_dirty: Arc<AtomicBool>,
    /// `(tx, operations)` of the newest group commit seen, for
    /// `normad_wal_group_size`.
    group_track: parking_lot::Mutex<(u64, u64)>,
    last_tx: AtomicU64,
    /// The commit whose write-ahead log length `normad_wal_entries` last
    /// reported.
    wal_gauge_tx: parking_lot::Mutex<u64>,
    /// Batch statuses known to this process.
    pub(crate) batches: parking_lot::Mutex<HashMap<String, BatchStatus>>,
    /// Batches with a commit task running in this process.
    pub(crate) running: parking_lot::Mutex<HashSet<String>>,
    /// Serialises staging mutations (uploads, deletes, status changes).
    pub(crate) staging_lock: tokio::sync::Mutex<()>,
    /// The per-database write queue: batch commits take turns in arrival
    /// order (the lock is FIFO), so concurrent writers never race each
    /// other's builds into `stale_base`.
    pub(crate) commit_queue: tokio::sync::Mutex<()>,
    /// This process's reader lease (spec 07 §3.1), when it serves reads.
    lease: Option<LeaseManager>,
    /// The process's metrics registry, when the handle belongs to a server.
    metrics: Option<Arc<Metrics>>,
    /// False for a database opened or created under `db_root`.
    configured: bool,
    /// [`mono_ms`] of the last read served.
    last_read_at: AtomicU64,
    /// [`mono_ms`] of the last write or committer use.
    last_write_at: AtomicU64,
    /// Whether the published lease was deleted for read idleness; the next
    /// read writes it again.
    lease_released: AtomicBool,
    /// The queue of databases background maintenance should visit.
    dirty: Option<Arc<DirtyQueue>>,
}

impl Drop for DbHandle {
    fn drop(&mut self) {
        if let Some(m) = &self.metrics {
            if self.committer.get_mut().is_some() {
                m.committer_stopped();
            }
            m.forget_wal_entries(&self.name);
        }
    }
}

impl std::fmt::Debug for DbHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DbHandle")
            .field("name", &self.name)
            .field(
                "storage",
                &self.storage.as_deref().map(crate::config::redact_url),
            )
            .field("last_tx", &self.last_tx())
            .field("configured", &self.configured)
            .finish_non_exhaustive()
    }
}

impl DbHandle {
    /// A handle over an opened store.
    pub fn new(
        name: impl Into<String>,
        storage: Option<String>,
        store: Arc<DatabaseStore>,
        writer_id: impl Into<String>,
    ) -> Self {
        Self {
            name: name.into(),
            storage,
            engine: QueryEngine::new(Arc::clone(&store)),
            store,
            writer_id: writer_id.into(),
            committer: tokio::sync::Mutex::new(None),
            group: parking_lot::Mutex::new(None),
            wal_dirty: Arc::new(AtomicBool::new(false)),
            group_track: parking_lot::Mutex::new((0, 0)),
            last_tx: AtomicU64::new(0),
            wal_gauge_tx: parking_lot::Mutex::new(0),
            batches: parking_lot::Mutex::new(HashMap::new()),
            running: parking_lot::Mutex::new(HashSet::new()),
            staging_lock: tokio::sync::Mutex::new(()),
            commit_queue: tokio::sync::Mutex::new(()),
            lease: None,
            metrics: None,
            configured: true,
            last_read_at: AtomicU64::new(mono_ms()),
            last_write_at: AtomicU64::new(mono_ms()),
            lease_released: AtomicBool::new(false),
            dirty: None,
        }
    }

    /// Marks the handle as configured (`true`, the default) or opened from
    /// `db_root` (`false`), which decides its metrics label and whether the
    /// periodic maintenance loops visit it.
    #[must_use]
    pub fn with_configured(mut self, configured: bool) -> Self {
        self.configured = configured;
        self
    }

    /// Whether the database is configured rather than opened from
    /// `db_root`.
    #[must_use]
    #[inline]
    pub fn is_configured(&self) -> bool {
        self.configured
    }

    /// Reports commits to `queue`, which feeds background maintenance.
    #[must_use]
    pub fn with_dirty_queue(mut self, queue: Arc<DirtyQueue>) -> Self {
        self.dirty = Some(queue);
        self
    }

    /// The `db` metrics label of this database.
    #[must_use]
    pub fn metrics_db_label(&self) -> &str {
        match &self.metrics {
            Some(m) => m.effective_db_label(&self.name, self.configured),
            None => &self.name,
        }
    }

    /// Records a read served now.
    ///
    /// `Relaxed` is enough (`conc-atomic-ordering`): idle timers only.
    #[inline]
    pub fn touch_read(&self) {
        self.last_read_at.store(mono_ms(), Ordering::Relaxed);
    }

    /// Records a write (or committer use) now.
    #[inline]
    pub fn touch_write(&self) {
        self.last_write_at.store(mono_ms(), Ordering::Relaxed);
    }

    /// [`mono_ms`] of the last read served.
    #[must_use]
    #[inline]
    pub fn last_read_at(&self) -> u64 {
        self.last_read_at.load(Ordering::Relaxed)
    }

    /// [`mono_ms`] of the last write or committer use.
    #[must_use]
    #[inline]
    pub fn last_write_at(&self) -> u64 {
        self.last_write_at.load(Ordering::Relaxed)
    }

    /// Records query and commit metrics in `metrics`.
    #[must_use]
    pub fn with_metrics(mut self, metrics: Arc<Metrics>) -> Self {
        self.metrics = Some(metrics);
        self
    }

    /// The metrics registry, when attached.
    #[must_use]
    pub fn metrics(&self) -> Option<&Arc<Metrics>> {
        self.metrics.as_ref()
    }

    /// Records a query served by the engine for `endpoint`.
    pub fn record_query(&self, endpoint: &str, started: std::time::Instant) {
        self.touch_read();
        if let Some(m) = &self.metrics {
            m.record_query(self.metrics_db_label(), endpoint, started.elapsed());
        }
    }

    /// Records a commit of `kind` that started at `started`, and marks the
    /// database dirty for background maintenance (except after a
    /// compaction, which maintenance made itself).
    pub fn record_commit(&self, kind: &str, started: std::time::Instant) {
        self.touch_write();
        if let Some(m) = &self.metrics {
            m.record_commit(self.metrics_db_label(), kind, started.elapsed());
        }
        if kind != "compaction" && kind != "wal_flush" {
            self.mark_dirty();
        }
    }

    /// Records an operation committed through the write-ahead log that was
    /// submitted at `started`: its latency, the size of its group and, for
    /// a new WAL entry, that the log holds unflushed entries.
    pub fn record_wal_commit(&self, outcome: &GroupCommitOutcome, started: Instant) {
        if outcome.idempotent_replay {
            return;
        }
        if outcome.wal_id.is_some() {
            self.wal_dirty.store(true, Ordering::Relaxed);
        }
        let Some(m) = &self.metrics else {
            return;
        };
        let label = self.metrics_db_label();
        m.record_wal_commit(label, started.elapsed());
        let tx = outcome.tx.get();
        let finished = {
            let mut g = self.group_track.lock();
            let (cur, n) = *g;
            let (next, done) = if cur == tx {
                ((tx, n.saturating_add(1)), None)
            } else if tx > cur {
                ((tx, 1), (n > 0).then_some(n))
            } else {
                ((cur, n), None)
            };
            *g = next;
            drop(g);
            done
        };
        if let Some(n) = finished {
            m.record_wal_group_size(label, n);
        }
    }

    /// Records that this process committed write-ahead log entries outside
    /// the group committer (reviews, erasures).
    pub fn note_wal_written(&self) {
        self.wal_dirty.store(true, Ordering::Relaxed);
    }

    /// Records that the head holds no unflushed write-ahead log entry.
    pub fn note_wal_flushed(&self) {
        self.wal_dirty.store(false, Ordering::Relaxed);
    }

    /// Whether this process committed write-ahead log entries that no flush
    /// is known to have moved to segments yet.
    #[must_use]
    pub fn wal_dirty(&self) -> bool {
        self.wal_dirty.load(Ordering::Relaxed)
    }

    /// Flushes the whole write-ahead log through `committer` now (before a
    /// segment-path commit that the log blocks).
    ///
    /// # Errors
    ///
    /// Store, planning and commit errors of a flush.
    pub async fn flush_wal_now(&self, committer: &Committer) -> ApiResult<usize> {
        let n = flush_wal(committer, self.metrics.as_deref(), self.metrics_db_label()).await?;
        self.note_wal_flushed();
        if let Ok((head, _)) = self.store.read_head(None).await {
            self.observe_tx(head.tx);
        }
        Ok(n)
    }

    /// Queues the database for background maintenance.
    pub fn mark_dirty(&self) {
        if let Some(q) = &self.dirty {
            q.mark(&self.name);
        }
    }

    /// Keeps a reader lease as `reader_id` for every read served through
    /// [`DbHandle::read_lease`].
    ///
    /// # Errors
    ///
    /// `invalid_request` when `reader_id` is not a valid lease name.
    pub fn with_reader_lease(mut self, reader_id: &str) -> Result<Self, NormaError> {
        let head = Tx::new(self.last_tx()).unwrap_or(Tx::MIN);
        self.lease = Some(LeaseManager::new(Arc::clone(&self.store), reader_id, head)?);
        Ok(self)
    }

    /// Bounds how many commits' query state the engine caches.
    #[must_use]
    pub fn with_max_cached_commits(mut self, max: usize) -> Self {
        self.engine = QueryEngine::new(Arc::clone(&self.store)).with_max_cached_commits(max);
        self
    }

    /// The reader lease, when this process serves reads.
    #[must_use]
    pub fn lease(&self) -> Option<&LeaseManager> {
        self.lease.as_ref()
    }

    /// The reader lease once a read has written it to the store; `None`
    /// for an idle database, whose lease is neither renewed nor released,
    /// and after the lease was deleted for read idleness.
    #[must_use]
    pub fn published_lease(&self) -> Option<&LeaseManager> {
        if self.lease_released.load(Ordering::Relaxed) {
            return None;
        }
        self.lease
            .as_ref()
            .filter(|lease| lease.last_renewed_store().is_some())
    }

    /// Deletes the published reader lease of a read-idle database, keeping
    /// the handle open; the next read writes it again. Returns whether a
    /// lease was deleted.
    pub async fn release_idle_lease(&self) -> bool {
        let Some(lease) = self.published_lease() else {
            return false;
        };
        self.lease_released.store(true, Ordering::Relaxed);
        match lease.release().await {
            Ok(()) => {
                tracing::debug!(db = %self.name, reader = %lease.reader_id(),
                    "released the lease of a read-idle database");
                true
            }
            Err(e) => {
                self.lease_released.store(false, Ordering::Relaxed);
                tracing::warn!(db = %self.name, reader = %lease.reader_id(), error = %e,
                    "cannot release the lease of a read-idle database");
                false
            }
        }
    }

    /// Whether this process's committer for the database has been started
    /// or is starting.
    #[must_use]
    pub fn committer_started(&self) -> bool {
        match self.committer.try_lock() {
            Ok(guard) => guard.is_some(),
            Err(_) => true,
        }
    }

    /// Stops this process's committer when nothing uses it: no batch
    /// commit, queued commit or staging change runs, and only the handle
    /// holds it. The handle and its query engine stay open; the next write
    /// starts a committer again. Returns whether one was stopped.
    pub fn evict_committer(&self) -> bool {
        if !self.running.lock().is_empty()
            || self.commit_queue.try_lock().is_err()
            || self.staging_lock.try_lock().is_err()
        {
            return false;
        }
        let Ok(mut guard) = self.committer.try_lock() else {
            return false;
        };
        let mut group = self.group.lock();
        if group.as_ref().is_some_and(|g| Arc::strong_count(g) > 1) {
            return false;
        }
        let idle = guard.as_ref().is_some_and(|c| {
            let held_by_group = group
                .as_ref()
                .is_some_and(|g| Arc::ptr_eq(g.committer(), c));
            let expected = if held_by_group { 3 } else { 1 };
            Arc::strong_count(c) == expected
        });
        let (taken, taken_group) = if idle {
            (guard.take(), group.take())
        } else {
            (None, None)
        };
        drop(group);
        drop(guard);
        let Some(committer) = taken else {
            return false;
        };
        self.stop_committer(committer, taken_group);
        if let Some(m) = &self.metrics {
            m.committer_stopped();
            m.record_committer_eviction();
        }
        tracing::debug!(db = %self.name, "stopped an idle committer");
        true
    }

    /// Stops an evicted committer and its group committer: the group
    /// committer drains first, then, when this process left unflushed
    /// write-ahead log entries, the log is flushed once, best effort. Runs
    /// in the background on the current runtime (without one, both are
    /// dropped at once and the entries wait for the next committer).
    fn stop_committer(&self, committer: Arc<Committer>, group: Option<Arc<GroupCommitter>>) {
        let Ok(rt) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let dirty = Arc::clone(&self.wal_dirty);
        let flush = dirty.swap(false, Ordering::Relaxed);
        if group.is_none() && !flush {
            return;
        }
        let name = self.name.clone();
        let label = self.metrics_db_label().to_owned();
        let metrics = self.metrics.clone();
        rt.spawn(async move {
            if let Some(g) = group.and_then(|g| Arc::try_unwrap(g).ok()) {
                g.shutdown().await;
            }
            if flush {
                match flush_wal(&committer, metrics.as_deref(), &label).await {
                    Ok(n) => {
                        tracing::debug!(db = %name, flushes = n,
                            "flushed the write-ahead log of a stopped committer");
                    }
                    Err(e) => {
                        dirty.store(true, Ordering::Relaxed);
                        tracing::warn!(db = %name, error = %e,
                            "cannot flush the write-ahead log of a stopped committer");
                    }
                }
            }
            drop(committer);
        });
    }

    /// Pins the commit a read is about to use in the reader lease; hold the
    /// guard until the read finishes. `tx` is the commit the request names;
    /// `historical` marks a request resolving an older commit by time
    /// (`as_of_tx_time`), which pins the whole log for its duration. A read
    /// of the head pins the last verified head.
    ///
    /// The lease is written first when it never was, renewal is due or it
    /// does not cover the commit.
    ///
    /// # Errors
    ///
    /// `unavailable` when the lease went unrenewed for 240 s and the read
    /// names a commit older than the last verified head.
    pub async fn read_lease(
        &self,
        tx: Option<Tx>,
        historical: bool,
    ) -> ApiResult<Option<LeaseGuard>> {
        self.touch_read();
        let Some(lease) = &self.lease else {
            return Ok(None);
        };
        let tx = match (tx, historical) {
            (Some(tx), _) => tx,
            (None, true) => Tx::MIN,
            (None, false) => lease.head(),
        };
        if (lease.last_renewed_store().is_none() || self.lease_released.load(Ordering::Relaxed))
            && self.renew_lease(lease).await
        {
            self.lease_released.store(false, Ordering::Relaxed);
        }
        let guard = lease.acquire_tx(tx)?;
        if lease.needs_write_for(tx, TimestampUs::now()) {
            self.renew_lease(lease).await;
        }
        Ok(Some(guard))
    }

    async fn renew_lease(&self, lease: &LeaseManager) -> bool {
        match lease.renew().await {
            Ok(_) => true,
            Err(e) => {
                tracing::warn!(db = %self.name, reader = %lease.reader_id(), error = %e,
                    "lease renewal failed");
                false
            }
        }
    }

    /// The newest commit this process has served or observed (0 if none).
    ///
    /// `Relaxed` is enough (`conc-atomic-ordering`): the value is a
    /// monotonic hint for response headers and lease heads, and publishes no
    /// other memory.
    #[must_use]
    #[inline]
    pub fn last_tx(&self) -> u64 {
        self.last_tx.load(Ordering::Relaxed)
    }

    /// Records an observed commit.
    #[inline]
    pub fn observe_tx(&self, tx: Tx) {
        self.last_tx.fetch_max(tx.get(), Ordering::Relaxed);
        if let Some(lease) = &self.lease {
            lease.adopt_head(tx);
        }
        self.report_wal_entries(tx);
    }

    /// Reports the write-ahead log length of commit `tx` to
    /// `normad_wal_entries` when `tx` is newer than the last reported one
    /// and its manifest is cached; never reads the object store.
    fn report_wal_entries(&self, tx: Tx) {
        let Some(m) = &self.metrics else {
            return;
        };
        let mut reported = self.wal_gauge_tx.lock();
        if tx.get() <= *reported {
            return;
        }
        let Some((manifest, _)) = self.store.cached_manifest(tx) else {
            return;
        };
        *reported = tx.get();
        let entries = u64::try_from(manifest.wal.len()).unwrap_or(u64::MAX);
        m.set_wal_entries(&self.name, self.metrics_db_label(), entries);
        drop(reported);
    }

    /// Reads the head manifest.
    ///
    /// # Errors
    ///
    /// `unavailable` when the database has no commit yet; store errors.
    pub async fn head(&self) -> ApiResult<(Manifest, Sha256)> {
        if self.store.find_head_tx(None).await?.is_none() {
            return Err(self.no_commit_yet());
        }
        let (m, sha) = self.store.read_head(None).await.map_err(ApiError::from)?;
        self.observe_tx(m.tx);
        Ok((m, sha))
    }

    /// This process's committer for the database, started (with an epoch
    /// commit, spec 03 §12) on the first write, commit or fenced operation,
    /// never at start-up, and restarted after being fenced.
    ///
    /// # Errors
    ///
    /// Store errors, or a database without commits.
    pub async fn committer(&self) -> ApiResult<Arc<Committer>> {
        let mut held_across_startup_guard = self.committer.lock().await;
        self.touch_write();
        if let Some(c) = held_across_startup_guard.as_ref() {
            if !c.is_fenced() {
                return Ok(Arc::clone(c));
            }
            tracing::warn!(db = %self.name, "committer was fenced; taking over again");
        }
        if self.store.find_head_tx(None).await?.is_none() {
            return Err(self.no_commit_yet());
        }
        let replacing = held_across_startup_guard.is_some();
        let c = Arc::new(Committer::start(Arc::clone(&self.store), self.writer_id.clone()).await?);
        *held_across_startup_guard = Some(Arc::clone(&c));
        drop(held_across_startup_guard);
        if !replacing {
            if let Some(m) = &self.metrics {
                m.committer_started();
            }
        }
        Ok(c)
    }

    /// This process's group committer for the database (spec 03 §7.3),
    /// started over [`DbHandle::committer`] with the first interactive
    /// write and replaced when that committer is replaced. Its back-pressure
    /// hook flushes the write-ahead log.
    ///
    /// # Errors
    ///
    /// The errors of [`DbHandle::committer`].
    pub async fn group_committer(&self) -> ApiResult<Arc<GroupCommitter>> {
        for _ in 0..3 {
            let c = self.committer().await?;
            let guard = self.committer.lock().await;
            if !guard.as_ref().is_some_and(|r| Arc::ptr_eq(r, &c)) {
                drop(guard);
                continue;
            }
            let mut slot = self.group.lock();
            let g = match slot.as_ref() {
                Some(g) if Arc::ptr_eq(g.committer(), &c) => Arc::clone(g),
                _ => {
                    let hook: Arc<dyn WalFlushHook> = Arc::new(WalFlusher::new(
                        &c,
                        self.metrics.clone(),
                        self.metrics_db_label(),
                    ));
                    let g = Arc::new(GroupCommitter::with_config(
                        c,
                        GroupConfig::default(),
                        Some(hook),
                    ));
                    let old = slot.replace(Arc::clone(&g));
                    drop(old);
                    g
                }
            };
            drop(slot);
            drop(guard);
            return Ok(g);
        }
        Err(ApiError::new(
            ErrorCode::Unavailable,
            format!("the committer of {:?} keeps restarting", self.name),
        ))
    }

    /// The `unavailable` error of a database without commits.
    #[cold]
    #[inline(never)]
    fn no_commit_yet(&self) -> ApiError {
        ApiError::new(
            ErrorCode::Unavailable,
            format!("database {:?} has no commit yet", self.name),
        )
    }

    /// The committer of this process when it is running and not fenced,
    /// without starting one or waiting for one being started.
    #[must_use]
    pub fn running_committer(&self) -> Option<Arc<Committer>> {
        let guard = self.committer.try_lock().ok()?;
        let c = guard.as_ref().filter(|c| !c.is_fenced()).map(Arc::clone);
        drop(guard);
        c
    }

    /// The state at the head, borrowed from whoever already keeps it: the
    /// running committer's head snapshot, or else the query engine's head
    /// state (shared with overlay evaluation). The handle keeps no copy of
    /// its own.
    ///
    /// # Errors
    ///
    /// Store errors reading the head or loading its state.
    pub async fn head_state(&self) -> ApiResult<HeadState> {
        if let Some(c) = self.running_committer() {
            match c.snapshot().await {
                Ok(s) => return Ok(HeadState::Committer(s)),
                Err(e) if e.code() == ErrorCode::NotCommitter => {}
                Err(e) => return Err(e.into()),
            }
        }
        let (head, sha) = self.head().await?;
        let base = self.engine.head_overlay_base(&Arc::new(head), sha).await?;
        Ok(HeadState::Engine(base))
    }
}

/// The state at a database's head, as [`DbHandle::head_state`] found it.
#[derive(Clone, Debug)]
pub enum HeadState {
    /// The running committer's cached head snapshot.
    Committer(Arc<CompactSnapshot>),
    /// The query engine's head state, shared with overlay evaluation.
    Engine(Arc<OverlayBase>),
}

impl HeadState {
    /// The snapshot.
    #[must_use]
    pub fn snapshot(&self) -> &dyn SnapshotView {
        match self {
            Self::Committer(s) => &**s,
            Self::Engine(b) => b.snapshot(),
        }
    }

    /// The commit the state is at.
    #[must_use]
    pub fn tx(&self) -> Option<Tx> {
        self.snapshot().as_of()
    }
}

/// Opens the store of a database configuration over `shared`, the
/// server's read cache, unless the database sets cache fields of its own
/// (then it gets a dedicated cache), and over `manifests`, the server's
/// manifest cache.
///
/// # Errors
///
/// Fails on a bad URL, an unreachable local directory, an unusable ring
/// directory, or a dedicated ring directory that is the shared cache's.
pub fn open_store(
    config: &DatabaseConfig,
    shared: &Arc<TwoTierCache>,
    manifests: &Arc<ManifestCache>,
) -> Result<Arc<DatabaseStore>, NormaError> {
    let client = ObjectStoreClient::from_url(&config.storage)?;
    let cache = match config.dedicated_cache_config() {
        None => Arc::clone(shared),
        Some(dedicated) => {
            if dedicated.ring_dir.is_some() && dedicated.ring_dir.as_deref() == shared.ring_dir() {
                return Err(shared_ring_dir_reused(shared));
            }
            Arc::new(TwoTierCache::try_new(dedicated)?)
        }
    };
    Ok(Arc::new(
        DatabaseStore::with_cache(client, cache).with_manifest_cache(Arc::clone(manifests)),
    ))
}

/// The error of a dedicated ring directory that is the shared cache's.
#[cold]
#[inline(never)]
fn shared_ring_dir_reused(shared: &TwoTierCache) -> NormaError {
    NormaError::invalid_request(format!(
        "ring directory {} belongs to the shared cache",
        shared
            .ring_dir()
            .map_or_else(String::new, |d| d.display().to_string())
    ))
}

/// Opens [`open_store`] on the blocking pool: a local directory or a
/// dedicated ring directory is created on disk.
///
/// # Errors
///
/// As [`open_store`]; `unavailable` when the blocking task fails.
pub async fn open_store_blocking(
    config: DatabaseConfig,
    shared: Arc<TwoTierCache>,
    manifests: Arc<ManifestCache>,
) -> Result<Arc<DatabaseStore>, NormaError> {
    tokio::task::spawn_blocking(move || open_store(&config, &shared, &manifests))
        .await
        .map_err(|e| {
            NormaError::new(
                ErrorCode::Unavailable,
                format!("cannot open the store: {e}"),
            )
        })?
}

/// Whether `url` names an in-memory store, whose data lives only in its
/// opened client.
fn is_memory_url(url: &str) -> bool {
    url.split_once(':')
        .is_some_and(|(scheme, _)| scheme.eq_ignore_ascii_case("memory"))
}

/// A registered database whose handle is open.
struct OpenDatabase {
    handle: Arc<DbHandle>,
    last_used: AtomicU64,
    touched_ms: AtomicU64,
}

impl OpenDatabase {
    fn new(handle: Arc<DbHandle>, stamp: u64) -> Self {
        Self {
            handle,
            last_used: AtomicU64::new(stamp),
            touched_ms: AtomicU64::new(mono_ms()),
        }
    }

    fn touch(&self, stamp: u64) {
        self.last_used.store(stamp, Ordering::Relaxed);
        self.touched_ms.store(mono_ms(), Ordering::Relaxed);
    }

    /// Whether nothing but the registry holds the handle and no batch
    /// commit runs on it: evicting it interrupts nothing.
    fn is_idle(&self) -> bool {
        Arc::strong_count(&self.handle) == 1 && self.handle.running.lock().is_empty()
    }
}

/// How the handle of a registered database is opened again after an
/// eviction.
#[derive(Clone)]
enum HandleSource {
    /// From its configuration, over the shared or a dedicated cache.
    Config(DatabaseConfig),
    /// Over the store it was registered with (kept while evicted).
    Store(Arc<DatabaseStore>),
}

/// A database served by this process, open or evicted.
#[derive(Clone)]
struct KnownDatabase {
    storage: Option<String>,
    source: HandleSource,
    dynamic: bool,
}

/// The databases of this process: every known one, and the subset whose
/// handle is open. Every open name is known.
#[derive(Default)]
struct Registry {
    open: BTreeMap<String, OpenDatabase>,
    known: BTreeMap<String, KnownDatabase>,
}

/// What [`AppState::unmount`] did.
#[derive(Debug)]
pub enum Unmount {
    /// The database is not served by this process.
    NotMounted,
    /// A batch commit runs on the database.
    Busy,
    /// The database was removed; its handle, when it was open.
    Unmounted(Option<Arc<DbHandle>>),
}

/// One database known to this process, as `GET /v1/databases` lists it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DatabaseEntry {
    /// The database name.
    pub name: String,
    /// Whether its handle is open.
    pub open: bool,
    /// Whether this process's committer for it runs or is starting.
    pub committer_active: bool,
    /// False for a database opened or created under `db_root`.
    pub configured: bool,
}

/// What [`AppState::probe_db_root`] found under `db_root/<name>`.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum RootProbe {
    /// No database (no `db_root`, or neither marker exists).
    Absent,
    /// A database (`_normadb.json`) with no deletion in progress.
    Present,
    /// A deletion in progress (`_deleting.json`).
    Deleting,
}

/// What one pass of [`AppState::reap_idle`] did.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct ReapReport {
    /// Idle committers stopped (their handles stay open).
    pub committers_evicted: usize,
    /// Idle handles evicted.
    pub handles_evicted: usize,
    /// Idle query-engine overlay bases dropped.
    pub overlay_bases_dropped: usize,
}

type Gates = parking_lot::Mutex<BTreeMap<String, Arc<tokio::sync::Mutex<()>>>>;

/// A turn of the per-name single-flight opener: concurrent cold opens of
/// one name wait for each other instead of each probing the store. The map
/// entry is removed by the last holder.
pub(crate) struct OpenGate<'a> {
    gates: &'a Gates,
    name: String,
    gate: Arc<tokio::sync::Mutex<()>>,
    turn: Option<tokio::sync::OwnedMutexGuard<()>>,
}

impl Drop for OpenGate<'_> {
    fn drop(&mut self) {
        drop(self.turn.take());
        let mut gates = self.gates.lock();
        let last = gates
            .get(&self.name)
            .is_some_and(|g| Arc::ptr_eq(g, &self.gate))
            && Arc::strong_count(&self.gate) == 2;
        if last {
            gates.remove(&self.name);
        }
        drop(gates);
    }
}

/// The `db_root` of a process: its client (opened on first use), the
/// negative cache of probes that found no database, and the single-flight
/// gates.
struct DbRoot {
    config: DbRootConfig,
    client: OnceLock<ObjectStoreClient>,
    negative: parking_lot::Mutex<BTreeMap<String, Instant>>,
    gates: Gates,
    probes: AtomicU64,
}

impl DbRoot {
    fn new(config: DbRootConfig) -> Self {
        Self {
            config,
            client: OnceLock::new(),
            negative: parking_lot::Mutex::new(BTreeMap::new()),
            gates: parking_lot::Mutex::new(BTreeMap::new()),
            probes: AtomicU64::new(0),
        }
    }

    /// The root client, opened on the blocking pool on first use (a local
    /// root directory is created).
    async fn client(&self) -> ApiResult<ObjectStoreClient> {
        if let Some(c) = self.client.get() {
            return Ok(c.clone());
        }
        let url = self.config.storage.clone();
        let client = tokio::task::spawn_blocking(move || ObjectStoreClient::from_url(&url))
            .await
            .map_err(|e| {
                ApiError::new(ErrorCode::Unavailable, format!("cannot open db_root: {e}"))
            })??;
        Ok(self.client.get_or_init(|| client).clone())
    }

    fn negative_ttl(&self) -> Option<Duration> {
        (self.config.negative_cache_secs > 0)
            .then(|| Duration::from_secs(self.config.negative_cache_secs))
    }

    fn is_negative(&self, name: &str) -> bool {
        let Some(ttl) = self.negative_ttl() else {
            return false;
        };
        let mut cache = self.negative.lock();
        let fresh = cache.get(name).map(|at| at.elapsed() < ttl);
        if fresh == Some(false) {
            cache.remove(name);
        }
        drop(cache);
        fresh == Some(true)
    }

    fn remember_negative(&self, name: &str) {
        let Some(ttl) = self.negative_ttl() else {
            return;
        };
        let mut cache = self.negative.lock();
        if cache.len() >= NEGATIVE_CACHE_CAPACITY && !cache.contains_key(name) {
            cache.retain(|_, at| at.elapsed() < ttl);
            if cache.len() >= NEGATIVE_CACHE_CAPACITY {
                let oldest = cache
                    .iter()
                    .min_by_key(|(_, at)| **at)
                    .map(|(n, _)| n.clone());
                if let Some(oldest) = oldest {
                    cache.remove(&oldest);
                }
            }
        }
        cache.insert(name.to_owned(), Instant::now());
        drop(cache);
    }

    fn forget_negative(&self, name: &str) {
        self.negative.lock().remove(name);
    }

    async fn gate(&self, name: &str) -> OpenGate<'_> {
        let gate = {
            let mut gates = self.gates.lock();
            Arc::clone(gates.entry(name.to_owned()).or_default())
        };
        let turn = Arc::clone(&gate).lock_owned().await;
        OpenGate {
            gates: &self.gates,
            name: name.to_owned(),
            gate,
            turn: Some(turn),
        }
    }
}

/// Deletes every object of the database in `store`, `_normadb.json` and
/// then `_deleting.json` last, so a deletion interrupted midway is resumed
/// by running it again. Returns how many objects were deleted.
///
/// # Errors
///
/// Store errors; `unavailable` when a deletion task fails.
pub async fn delete_database_objects(store: &DatabaseStore) -> Result<usize, NormaError> {
    let client = store.client().clone();
    let metas = client.list_prefix("").await?;
    let mut deleted = 0usize;
    let mut tasks: tokio::task::JoinSet<Result<(), NormaError>> = tokio::task::JoinSet::new();
    for meta in metas {
        if meta.path == layout::MARKER || meta.path == layout::DELETING {
            continue;
        }
        while tasks.len() >= DELETE_CONCURRENCY {
            if let Some(done) = tasks.join_next().await {
                done.map_err(|e| deletion_task_failed(&e))??;
            }
        }
        let c = client.clone();
        tasks.spawn(async move { c.delete(&meta.path).await });
        deleted = deleted.saturating_add(1);
    }
    while let Some(done) = tasks.join_next().await {
        done.map_err(|e| deletion_task_failed(&e))??;
    }
    client.delete(layout::MARKER).await?;
    client.delete(layout::DELETING).await?;
    Ok(deleted.saturating_add(2))
}

#[cold]
#[inline(never)]
fn deletion_task_failed(e: &tokio::task::JoinError) -> NormaError {
    NormaError::new(
        ErrorCode::Unavailable,
        format!("a deletion task failed: {e}"),
    )
}

/// The state shared by every request.
pub struct AppState {
    /// The configuration the server started with.
    pub config: ServerConfig,
    /// The roles held.
    pub roles: BTreeSet<Role>,
    /// The token verifier.
    pub verifier: Verifier,
    /// The metrics registry.
    pub metrics: Arc<Metrics>,
    cache: Arc<TwoTierCache>,
    manifests: Arc<ManifestCache>,
    registry: Arc<RwLock<Registry>>,
    clock: AtomicU64,
    /// Serialises `POST /v1/databases` and the `mount`/`unmount` routes.
    pub(crate) create_lock: tokio::sync::Mutex<()>,
    db_root: Option<DbRoot>,
    dirty: Arc<DirtyQueue>,
}

impl std::fmt::Debug for AppState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AppState")
            .field("roles", &self.roles)
            .field("databases", &self.database_names())
            .field("open_databases", &self.open_database_count())
            .finish_non_exhaustive()
    }
}

impl AppState {
    /// State with a verifier and no databases yet. The shared read cache
    /// follows [`ServerConfig::shared_cache_config`], keeping its ring in
    /// memory when the configured ring directory is unusable.
    #[must_use]
    pub fn new(config: ServerConfig, verifier: Verifier) -> Self {
        let cache = Arc::new(TwoTierCache::new(config.shared_cache_config()));
        Self::with_cache(config, verifier, cache)
    }

    /// State with a verifier, `cache` as the read cache shared by every
    /// database without cache settings of its own, a manifest cache shared
    /// by every database ([`ServerConfig::manifest_cache_budget`]), and no
    /// databases yet.
    #[must_use]
    pub fn with_cache(config: ServerConfig, verifier: Verifier, cache: Arc<TwoTierCache>) -> Self {
        let manifests = Arc::new(ManifestCache::new(config.manifest_cache_budget()));
        let metrics =
            Arc::new(Metrics::new().with_db_label_mode(config.effective_metrics_db_label_mode()));
        let db_root = config.db_root.clone().map(DbRoot::new);
        Self {
            roles: config.role_set(),
            config,
            verifier,
            metrics,
            cache,
            manifests,
            registry: Arc::new(RwLock::new(Registry::default())),
            clock: AtomicU64::new(0),
            create_lock: tokio::sync::Mutex::new(()),
            db_root,
            dirty: Arc::new(DirtyQueue::default()),
        }
    }

    /// The queue of databases background maintenance should visit.
    #[must_use]
    pub fn dirty_queue(&self) -> &Arc<DirtyQueue> {
        &self.dirty
    }

    /// Queues database `name` for background maintenance.
    pub fn mark_dirty(&self, name: &str) {
        self.dirty.mark(name);
    }

    /// How many times `db_root` was probed for a database (one probe reads
    /// `_deleting.json` and `_normadb.json`).
    #[must_use]
    pub fn db_root_probes(&self) -> u64 {
        self.db_root
            .as_ref()
            .map_or(0, |r| r.probes.load(Ordering::Relaxed))
    }

    /// Whether a recent probe found no database `name` under `db_root`.
    #[must_use]
    pub fn is_negatively_cached(&self, name: &str) -> bool {
        self.db_root.as_ref().is_some_and(|r| r.is_negative(name))
    }

    /// Remembers that `db_root` holds no database `name`.
    pub fn remember_absent(&self, name: &str) {
        if let Some(r) = &self.db_root {
            r.remember_negative(name);
        }
    }

    /// Forgets a remembered absence of `name` (it was just created).
    pub fn forget_absent(&self, name: &str) {
        if let Some(r) = &self.db_root {
            r.forget_negative(name);
        }
    }

    /// The single-flight turn for `name` under `db_root`, when one is
    /// configured.
    pub(crate) async fn db_root_gate(&self, name: &str) -> Option<OpenGate<'_>> {
        match &self.db_root {
            Some(r) => Some(r.gate(name).await),
            None => None,
        }
    }

    /// Looks for database `name` under `db_root`: `_deleting.json`, then
    /// `_normadb.json`. Nothing is created.
    ///
    /// # Errors
    ///
    /// `invalid_request` for an invalid name; store errors.
    pub async fn probe_db_root(&self, name: &str) -> ApiResult<RootProbe> {
        let Some(root) = &self.db_root else {
            return Ok(RootProbe::Absent);
        };
        validate_db_name(name).map_err(ApiError::invalid)?;
        let client = root.client().await?;
        root.probes.fetch_add(1, Ordering::Relaxed);
        let deleting = format!("{name}/{}", layout::DELETING);
        if client.get_opt(&deleting).await?.is_some() {
            return Ok(RootProbe::Deleting);
        }
        let marker = format!("{name}/{}", layout::MARKER);
        Ok(if client.get_opt(&marker).await?.is_some() {
            RootProbe::Present
        } else {
            RootProbe::Absent
        })
    }

    /// The read cache shared by every database without cache settings of
    /// its own: one budget for the whole process.
    #[must_use]
    pub fn cache(&self) -> &Arc<TwoTierCache> {
        &self.cache
    }

    /// The manifest cache shared by every database: one byte budget for
    /// the whole process.
    #[must_use]
    pub fn manifest_cache(&self) -> &Arc<ManifestCache> {
        &self.manifests
    }

    /// A store over `client` that uses the shared read and manifest caches.
    #[must_use]
    pub fn shared_store(&self, client: ObjectStoreClient) -> Arc<DatabaseStore> {
        Arc::new(
            DatabaseStore::with_cache(client, Arc::clone(&self.cache))
                .with_manifest_cache(Arc::clone(&self.manifests)),
        )
    }

    /// Whether this process holds `role`.
    #[must_use]
    #[inline]
    pub fn has_role(&self, role: Role) -> bool {
        self.roles.contains(&role)
    }

    /// The database names served, open or evicted, sorted.
    #[must_use]
    pub fn database_names(&self) -> Vec<String> {
        self.registry.read().known.keys().cloned().collect()
    }

    /// The next recency stamp.
    ///
    /// `Relaxed` is enough (`conc-atomic-ordering`): stamps only order
    /// handles for eviction, which reads them under the registry's write
    /// lock.
    #[inline]
    fn tick(&self) -> u64 {
        self.clock.fetch_add(1, Ordering::Relaxed)
    }

    /// The open handle of `name`, marked most recently used; `None` when
    /// the database is unknown or its handle was evicted (see
    /// [`AppState::open_database`]).
    #[must_use]
    pub fn database(&self, name: &str) -> Option<Arc<DbHandle>> {
        let stamp = self.tick();
        let registry = self.registry.read();
        let handle = registry.open.get(name).map(|entry| {
            entry.touch(stamp);
            Arc::clone(&entry.handle)
        });
        drop(registry);
        handle
    }

    /// The open handle of `name` without marking it used (background work
    /// must not keep a handle from being evicted).
    #[must_use]
    pub fn peek_database(&self, name: &str) -> Option<Arc<DbHandle>> {
        self.registry
            .read()
            .open
            .get(name)
            .map(|entry| Arc::clone(&entry.handle))
    }

    /// The handle of `name`, marked most recently used, reopening it when
    /// it was evicted, or opening it from `db_root` when it exists there
    /// (a read of the head, never a commit); `None` when the database is not
    /// served.
    ///
    /// # Errors
    ///
    /// Store errors opening the database.
    pub async fn open_database(&self, name: &str) -> ApiResult<Option<Arc<DbHandle>>> {
        if let Some(handle) = self.database(name) {
            return Ok(Some(handle));
        }
        match Box::pin(self.reopen(name)).await? {
            Some(handle) => Ok(Some(handle)),
            None => Box::pin(self.open_from_db_root(name)).await,
        }
    }

    /// Opens database `name` under `db_root` on demand: checks the name and
    /// the negative cache, takes the name's single-flight turn, probes the
    /// markers and registers a handle that has read only the head.
    async fn open_from_db_root(&self, name: &str) -> ApiResult<Option<Arc<DbHandle>>> {
        let Some(root) = self.db_root.as_ref().filter(|r| r.config.auto_open) else {
            return Ok(None);
        };
        if validate_db_name(name).is_err() || root.is_negative(name) {
            return Ok(None);
        }
        let gate = root.gate(name).await;
        if let Some(handle) = self.database(name) {
            drop(gate);
            return Ok(Some(handle));
        }
        if self.is_known(name) {
            let reopened = Box::pin(self.reopen(name)).await;
            drop(gate);
            return reopened;
        }
        if root.is_negative(name) {
            drop(gate);
            return Ok(None);
        }
        let opened = Box::pin(self.open_root_handle(root, name)).await;
        drop(gate);
        opened
    }

    async fn open_root_handle(
        &self,
        root: &DbRoot,
        name: &str,
    ) -> ApiResult<Option<Arc<DbHandle>>> {
        match self.probe_db_root(name).await? {
            RootProbe::Present => {}
            RootProbe::Deleting | RootProbe::Absent => {
                root.remember_negative(name);
                return Ok(None);
            }
        }
        let url = root.config.storage_url_for(name);
        let config = DatabaseConfig::new(url.clone());
        let store = open_store_blocking(
            config.clone(),
            Arc::clone(&self.cache),
            Arc::clone(&self.manifests),
        )
        .await?;
        let handle = Arc::new(
            self.new_handle_with(name, Some(url), store, None)?
                .with_configured(false),
        );
        match handle.store.find_head_tx(None).await {
            Ok(Some(tx)) => handle.observe_tx(tx),
            Ok(None) => {}
            Err(e) => tracing::warn!(db = %name, error = %e, "cannot read the head yet"),
        }
        if !self.insert(Arc::clone(&handle), HandleSource::Config(config)) {
            return Ok(self.database(name));
        }
        tracing::debug!(db = %name, "opened a database from db_root");
        Ok(Some(handle))
    }

    /// Opens the handle of a known database that is not open.
    async fn reopen(&self, name: &str) -> ApiResult<Option<Arc<DbHandle>>> {
        let known = self.registry.read().known.get(name).cloned();
        let Some(known) = known else {
            return Ok(None);
        };
        let (store, max_cached_commits) = match known.source {
            HandleSource::Config(config) => {
                let max_cached_commits = config.max_cached_commits;
                let store = open_store_blocking(
                    config,
                    Arc::clone(&self.cache),
                    Arc::clone(&self.manifests),
                )
                .await?;
                (store, max_cached_commits)
            }
            HandleSource::Store(store) => (store, self.configured_max_cached_commits(name)),
        };
        let handle = Arc::new(
            self.new_handle_with(name, known.storage, store, max_cached_commits)?
                .with_configured(!known.dynamic),
        );
        match handle.store.find_head_tx(None).await {
            Ok(Some(tx)) => handle.observe_tx(tx),
            Ok(None) => {}
            Err(e) => tracing::warn!(db = %name, error = %e, "cannot read the head yet"),
        }
        let stamp = self.tick();
        let mut registry = self.registry.write();
        if !registry.known.contains_key(name) {
            drop(registry);
            return Ok(None);
        }
        if let Some(entry) = registry.open.get(name) {
            entry.touch(stamp);
            let existing = Arc::clone(&entry.handle);
            drop(registry);
            return Ok(Some(existing));
        }
        registry.open.insert(
            name.to_owned(),
            OpenDatabase::new(Arc::clone(&handle), stamp),
        );
        let evicted = self.evict_idle(&mut registry);
        drop(registry);
        tracing::debug!(db = %name, "reopened an evicted database handle");
        self.after_eviction(evicted);
        Ok(Some(handle))
    }

    /// Registers a database over the store it was opened with, kept to
    /// reopen it after an eviction; `false` if the name is taken.
    pub fn register(&self, handle: Arc<DbHandle>) -> bool {
        let source = HandleSource::Store(Arc::clone(&handle.store));
        self.insert(handle, source)
    }

    /// Registers a database reopened from `config` after an eviction (an
    /// in-memory store is kept instead, as its data lives only there);
    /// `false` if the name is taken.
    pub fn register_configured(&self, handle: Arc<DbHandle>, config: DatabaseConfig) -> bool {
        let source = if is_memory_url(&config.storage) {
            HandleSource::Store(Arc::clone(&handle.store))
        } else {
            HandleSource::Config(config)
        };
        self.insert(handle, source)
    }

    fn insert(&self, handle: Arc<DbHandle>, source: HandleSource) -> bool {
        use std::collections::btree_map::Entry;
        let name = handle.name.clone();
        let known = KnownDatabase {
            storage: handle.storage.clone(),
            source,
            dynamic: !handle.is_configured(),
        };
        let stamp = self.tick();
        let mut registry = self.registry.write();
        let inserted = match registry.known.entry(name.clone()) {
            Entry::Occupied(_) => false,
            Entry::Vacant(slot) => {
                slot.insert(known);
                true
            }
        };
        if !inserted {
            drop(registry);
            return false;
        }
        registry.open.insert(name, OpenDatabase::new(handle, stamp));
        let evicted = self.evict_idle(&mut registry);
        drop(registry);
        self.after_eviction(evicted);
        true
    }

    /// Removes the least recently used idle handles until at most
    /// `max_open_databases` stay open (fewer evictions when too few are
    /// idle). The databases stay known. Returns the evicted handles.
    fn evict_idle(&self, registry: &mut Registry) -> Vec<Arc<DbHandle>> {
        let mut evicted = Vec::new();
        if let Some(max) = self.config.max_open_databases {
            let max = max.max(1);
            while registry.open.len() > max {
                let victim = registry
                    .open
                    .iter()
                    .filter(|(_, entry)| entry.is_idle())
                    .min_by_key(|(_, entry)| entry.last_used.load(Ordering::Relaxed))
                    .map(|(name, _)| name.clone());
                let Some(entry) = victim.and_then(|name| registry.open.remove(&name)) else {
                    break;
                };
                evicted.push(entry.handle);
            }
        }
        self.metrics.set_databases_open(registry.open.len());
        evicted
    }

    /// Counts the evictions and releases, in the background, the reader
    /// leases the evicted handles published, unless a database was opened
    /// again meanwhile (the new handle then owns the lease).
    fn after_eviction(&self, evicted: Vec<Arc<DbHandle>>) {
        if evicted.is_empty() {
            return;
        }
        self.metrics.record_evictions(evicted.len());
        for handle in &evicted {
            tracing::info!(db = %handle.name, "evicted an idle database handle");
        }
        let leased: Vec<Arc<DbHandle>> = evicted
            .into_iter()
            .filter(|handle| handle.published_lease().is_some())
            .collect();
        if leased.is_empty() {
            return;
        }
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => {
                let registry = Arc::clone(&self.registry);
                drop(runtime.spawn(async move {
                    for handle in leased {
                        let reopened = registry.read().open.contains_key(&handle.name);
                        if reopened {
                            continue;
                        }
                        let Some(lease) = handle.published_lease() else {
                            continue;
                        };
                        if let Err(e) = lease.release().await {
                            tracing::warn!(db = %handle.name, reader = %lease.reader_id(),
                                error = %e, "cannot release the lease of an evicted database");
                        }
                    }
                }));
            }
            Err(_) => tracing::warn!(
                evicted = leased.len(),
                "no runtime to release the leases of evicted databases; they expire instead"
            ),
        }
    }

    /// Removes `name` from this process (its data stays in the store)
    /// unless a batch commit runs on it.
    pub fn unmount(&self, name: &str) -> Unmount {
        let mut registry = self.registry.write();
        if !registry.known.contains_key(name) {
            drop(registry);
            return Unmount::NotMounted;
        }
        let busy = registry
            .open
            .get(name)
            .is_some_and(|entry| !entry.handle.running.lock().is_empty());
        if busy {
            drop(registry);
            return Unmount::Busy;
        }
        registry.known.remove(name);
        let handle = registry.open.remove(name).map(|entry| entry.handle);
        self.metrics.set_databases_open(registry.open.len());
        drop(registry);
        self.dirty.remove(name);
        Unmount::Unmounted(handle)
    }

    /// The names of the databases under `db_root` (keys
    /// `<name>/_normadb.json`), sorted. Lists every object under the root:
    /// an administrative operation, never run on a request path.
    ///
    /// # Errors
    ///
    /// Store errors.
    pub async fn list_db_root(&self) -> ApiResult<Vec<String>> {
        let Some(root) = &self.db_root else {
            return Ok(Vec::new());
        };
        let client = root.client().await?;
        let metas = client.list_prefix("").await?;
        let mut names: Vec<String> = metas
            .iter()
            .filter_map(|m| m.path.strip_suffix(layout::MARKER)?.strip_suffix('/'))
            .filter(|n| !n.contains('/') && validate_db_name(n).is_ok())
            .map(str::to_owned)
            .collect();
        names.dedup();
        Ok(names)
    }

    /// Every known database with its open, committer and configured state,
    /// sorted by name.
    #[must_use]
    pub fn database_entries(&self) -> Vec<DatabaseEntry> {
        let registry = self.registry.read();
        let entries = registry
            .known
            .iter()
            .map(|(name, known)| {
                let open = registry.open.get(name);
                DatabaseEntry {
                    name: name.clone(),
                    open: open.is_some(),
                    committer_active: open.is_some_and(|e| e.handle.committer_started()),
                    configured: !known.dynamic,
                }
            })
            .collect();
        drop(registry);
        entries
    }

    /// Before `handle` starts a committer, stops the least recently written
    /// idle committers of other databases so at most
    /// `max_active_committers` run.
    pub fn make_room_for_committer(&self, handle: &DbHandle) {
        let Some(max) = self.config.max_active_committers else {
            return;
        };
        if handle.committer_started() {
            return;
        }
        let evicted = self.enforce_committer_cap(max.max(1), Some(handle.name.as_str()));
        if evicted > 0 {
            tracing::debug!(db = %handle.name, evicted, "stopped idle committers to make room");
        }
    }

    /// Stops the least recently written idle committers until at most
    /// `max` run (counting `keep`'s, which is never stopped, as one).
    /// Returns how many were stopped.
    pub fn enforce_committer_cap(&self, max: usize, keep: Option<&str>) -> usize {
        let mut active: Vec<Arc<DbHandle>> = self
            .handles()
            .into_iter()
            .filter(|h| keep != Some(h.name.as_str()) && h.committer_started())
            .collect();
        let limit = if keep.is_some() {
            max.saturating_sub(1)
        } else {
            max
        };
        if active.len() <= limit {
            return 0;
        }
        active.sort_by_key(|h| h.last_write_at());
        let mut excess = active.len().saturating_sub(limit);
        let mut evicted = 0usize;
        for h in &active {
            if excess == 0 {
                break;
            }
            if h.evict_committer() {
                excess -= 1;
                evicted += 1;
            }
        }
        evicted
    }

    /// One pass of the idle reaper: stops committers idle for
    /// `committer_idle_secs` and those beyond `max_active_committers`
    /// (keeping their handles open), drops overlay bases unused for
    /// [`OVERLAY_BASE_IDLE`], and evicts handles idle for
    /// `handle_idle_secs` (their published leases are deleted in the
    /// background).
    pub fn reap_idle(&self) -> ReapReport {
        let now = mono_ms();
        let mut report = ReapReport::default();
        let handles = self.handles();
        if let Some(secs) = self.config.committer_idle_secs {
            let ttl = secs.saturating_mul(1000);
            for h in &handles {
                if h.committer_started()
                    && now.saturating_sub(h.last_write_at()) >= ttl
                    && h.evict_committer()
                {
                    report.committers_evicted += 1;
                }
            }
        }
        for h in &handles {
            if h.engine.evict_idle_overlay_base(OVERLAY_BASE_IDLE) {
                report.overlay_bases_dropped += 1;
            }
        }
        drop(handles);
        if let Some(max) = self.config.max_active_committers {
            report.committers_evicted += self.enforce_committer_cap(max.max(1), None);
        }
        if let Some(secs) = self.config.handle_idle_secs {
            report.handles_evicted = self.evict_idle_handles(secs.saturating_mul(1000), now);
        }
        report
    }

    /// Evicts every idle handle untouched for `ttl_ms`.
    fn evict_idle_handles(&self, ttl_ms: u64, now: u64) -> usize {
        let mut registry = self.registry.write();
        let victims: Vec<String> = registry
            .open
            .iter()
            .filter(|(_, e)| {
                e.is_idle() && now.saturating_sub(e.touched_ms.load(Ordering::Relaxed)) >= ttl_ms
            })
            .map(|(n, _)| n.clone())
            .collect();
        let evicted: Vec<Arc<DbHandle>> = victims
            .iter()
            .filter_map(|n| registry.open.remove(n))
            .map(|e| e.handle)
            .collect();
        self.metrics.set_databases_open(registry.open.len());
        drop(registry);
        let n = evicted.len();
        self.after_eviction(evicted);
        n
    }

    /// How often the idle reaper runs: every [`REAPER_MAX_INTERVAL`], or
    /// half the shortest configured idle timeout (at least 1 s).
    #[must_use]
    pub fn idle_reaper_interval(&self) -> Duration {
        let mut secs = REAPER_MAX_INTERVAL.as_secs();
        for s in [
            self.config.committer_idle_secs,
            self.config.handle_idle_secs,
        ]
        .into_iter()
        .flatten()
        {
            secs = secs.min((s / 2).max(1));
        }
        Duration::from_secs(secs)
    }

    /// The storage URL `name` is served from, when it is served and the URL
    /// is known.
    #[must_use]
    pub fn storage_of(&self, name: &str) -> Option<Option<String>> {
        self.registry
            .read()
            .known
            .get(name)
            .map(|known| known.storage.clone())
    }

    /// Whether `name` is served by this process, open or evicted.
    #[must_use]
    pub fn is_known(&self, name: &str) -> bool {
        self.registry.read().known.contains_key(name)
    }

    /// Whether the handle of `name` is open.
    #[must_use]
    pub fn is_open(&self, name: &str) -> bool {
        self.registry.read().open.contains_key(name)
    }

    /// The `max_cached_commits` configured for `name`, if any.
    fn configured_max_cached_commits(&self, name: &str) -> Option<usize> {
        self.config
            .databases
            .get(name)
            .and_then(|d| d.max_cached_commits)
    }

    /// A handle over `store` configured for this process: a reader lease
    /// when it holds the `query` role, and the database's engine settings.
    ///
    /// # Errors
    ///
    /// `invalid_request` on an invalid reader ID.
    pub fn new_handle(
        &self,
        name: &str,
        storage: Option<String>,
        store: Arc<DatabaseStore>,
    ) -> Result<DbHandle, NormaError> {
        let max_cached_commits = self.configured_max_cached_commits(name);
        self.new_handle_with(name, storage, store, max_cached_commits)
    }

    /// [`AppState::new_handle`] with an explicit engine cache bound.
    ///
    /// # Errors
    ///
    /// `invalid_request` on an invalid reader ID.
    pub fn new_handle_with(
        &self,
        name: &str,
        storage: Option<String>,
        store: Arc<DatabaseStore>,
        max_cached_commits: Option<usize>,
    ) -> Result<DbHandle, NormaError> {
        let mut h = DbHandle::new(name, storage, store, self.writer_id().to_owned())
            .with_metrics(Arc::clone(&self.metrics))
            .with_dirty_queue(Arc::clone(&self.dirty));
        if let Some(n) = max_cached_commits.or(self.config.default_max_cached_commits) {
            h = h.with_max_cached_commits(n);
        }
        if self.has_role(Role::Query) {
            h = h.with_reader_lease(&self.config.reader_id_for(name))?;
        }
        Ok(h)
    }

    /// How many databases are served, open or evicted.
    #[must_use]
    pub fn database_count(&self) -> usize {
        self.registry.read().known.len()
    }

    /// How many database handles are open.
    #[must_use]
    pub fn open_database_count(&self) -> usize {
        self.registry.read().open.len()
    }

    /// Every open handle (cloned out of the lock, so callers may `.await`
    /// while iterating). Evicted databases are not listed.
    #[must_use]
    pub fn handles(&self) -> Vec<Arc<DbHandle>> {
        self.registry
            .read()
            .open
            .values()
            .map(|entry| Arc::clone(&entry.handle))
            .collect()
    }

    /// The writer ID used by this process's committers.
    #[must_use]
    pub fn writer_id(&self) -> &str {
        &self.config.writer_id
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn state_with(max_open: Option<usize>) -> AppState {
        let config = ServerConfig {
            max_open_databases: max_open,
            ..ServerConfig::default()
        };
        let verifier = Verifier::from_config(&config.auth).unwrap();
        AppState::new(config, verifier)
    }

    fn register_memory(state: &AppState, name: &str) -> Arc<DbHandle> {
        let url = format!("memory:///{name}");
        let store = state.shared_store(ObjectStoreClient::from_url(&url).unwrap());
        let handle = Arc::new(state.new_handle(name, Some(url.clone()), store).unwrap());
        assert!(state.register_configured(Arc::clone(&handle), DatabaseConfig::new(url)));
        handle
    }

    #[test]
    fn recognises_in_memory_urls() {
        assert!(is_memory_url("memory:///law"));
        assert!(is_memory_url("MEMORY:///law"));
        assert!(!is_memory_url("file:///data/memory"));
        assert!(!is_memory_url("s3://memory/law"));
        assert!(!is_memory_url("memory"));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn evicts_the_least_recently_used_idle_handle_and_reopens_it() {
        let state = state_with(Some(2));
        let a_store = Arc::clone(&register_memory(&state, "a").store);
        drop(register_memory(&state, "b"));
        drop(register_memory(&state, "c"));
        assert_eq!(state.database_names(), ["a", "b", "c"]);
        assert_eq!(state.open_database_count(), 2);
        assert!(!state.is_open("a") && state.is_known("a"));
        assert_eq!(state.metrics.databases_open(), 2);

        let busy = state.database("b").unwrap();
        drop(state.database("c").unwrap());
        drop(register_memory(&state, "d"));
        assert!(state.is_open("b"), "a handle in use is never evicted");
        assert!(!state.is_open("c"));
        assert!(state.is_open("d"));
        drop(busy);

        let reopened = state.open_database("a").await.unwrap().unwrap();
        assert!(Arc::ptr_eq(&reopened.store, &a_store), "the store is kept");
        assert!(state.is_open("a"));
        assert_eq!(state.open_database_count(), 2);
        assert!(!state.is_open("b"), "b became the least recently used");
        assert_eq!(state.metrics.handles_evicted(), 3);
        assert!(state.open_database("zz").await.unwrap().is_none());
        assert!(!state.register(Arc::clone(&reopened)), "the name is taken");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn unmount_refuses_a_running_commit_and_forgets_the_database() {
        let state = state_with(None);
        let handle = register_memory(&state, "law");
        handle.running.lock().insert("batch".to_owned());
        assert!(matches!(state.unmount("law"), Unmount::Busy));
        assert!(state.is_known("law"));
        handle.running.lock().clear();
        match state.unmount("law") {
            Unmount::Unmounted(Some(removed)) => assert!(Arc::ptr_eq(&removed, &handle)),
            other => panic!("unexpected {other:?}"),
        }
        assert!(!state.is_known("law"));
        assert!(state.open_database("law").await.unwrap().is_none());
        assert!(matches!(state.unmount("law"), Unmount::NotMounted));
        assert_eq!(state.storage_of("law"), None);
    }
}
