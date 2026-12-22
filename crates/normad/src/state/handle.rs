#[expect(
    clippy::disallowed_types,
    reason = "in-memory batch tracking keyed by ID; iteration order never affects output"
)]
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use normadb_maint::{LeaseManager, WalFlushTrigger};
use normadb_query::QueryEngine;
use normadb_store::DatabaseStore;
use normadb_types::{ErrorCode, NormaError, Tx};
use normadb_write::commit::{
    Committer, GroupCommitOutcome, GroupCommitter, BACKPRESSURE_RULE, WAL_FLUSH_REQUIRED_RULE,
};
use tokio::sync::Semaphore;

use crate::batches::BatchStatus;
use crate::config::DEFAULT_MAINTENANCE_CONCURRENCY;
use crate::error::{ApiError, ApiResult};
use crate::maintenance::{flush_wal, DirtyQueue};
use crate::metrics::{MaintenanceTask, Metrics};

use super::committer::CommitterSlot;
use super::mono_ms;

/// Whether `e` refuses an operation until the write-ahead log is flushed.
fn needs_flush(e: &NormaError) -> bool {
    e.code() == ErrorCode::Unavailable
        && e.details().iter().any(|d| {
            matches!(
                d.rule.as_deref(),
                Some(BACKPRESSURE_RULE | WAL_FLUSH_REQUIRED_RULE)
            )
        })
}

/// One database served by this process.
#[expect(
    clippy::disallowed_types,
    reason = "in-memory batch tracking keyed by ID; iteration order never affects output"
)]
pub struct DbHandle {
    /// The configured name (`{db}` in paths).
    pub name: String,
    /// The storage URL, when known.
    pub storage: Option<String>,
    /// The store.
    pub store: Arc<DatabaseStore>,
    /// The query engine.
    pub engine: QueryEngine,
    pub(super) writer_id: String,
    pub(super) committer: tokio::sync::Mutex<CommitterSlot>,
    /// Every committer this handle started that may still be held, by a
    /// stopping or replaced one's last flush or a request still using it.
    pub(super) started: parking_lot::Mutex<Vec<Weak<Committer>>>,
    /// The group committer over `committer`, started with the first
    /// interactive write and stopped with the committer.
    pub(super) group: parking_lot::Mutex<Option<Arc<GroupCommitter>>>,
    /// Whether this process committed write-ahead log entries that no
    /// flush is known to have moved to segments yet.
    pub(super) wal_dirty: Arc<AtomicBool>,
    /// Whether the live segments may still hold stale derived sidecars:
    /// set when the handle opens and when a read meets one, cleared by the
    /// maintenance pass that checks for them.
    sidecars_unchecked: AtomicBool,
    /// `(tx, operations)` of the newest group commit seen, for
    /// `normad_wal_group_size`.
    group_track: parking_lot::Mutex<(u64, u64)>,
    last_tx: AtomicU64,
    /// The commit whose write-ahead log length `normad_wal_entries` last
    /// reported.
    wal_gauge_tx: parking_lot::Mutex<u64>,
    /// The statuses of batches this process has not finished, and final
    /// ones the store refused.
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
    pub(super) lease: Option<LeaseManager>,
    /// The process's metrics registry, when the handle belongs to a server.
    pub(super) metrics: Option<Arc<Metrics>>,
    /// False for a database opened or created under `db_root`.
    configured: bool,
    /// [`mono_ms`] of the last read served.
    last_read_at: AtomicU64,
    /// [`mono_ms`] of the last write or committer use.
    last_write_at: AtomicU64,
    /// Whether the published lease was deleted for read idleness; the next
    /// read writes it again.
    pub(super) lease_released: AtomicBool,
    /// The queue of databases background maintenance should visit.
    pub(super) dirty: Arc<DirtyQueue>,
    /// The background maintenance permits this handle's background flushes
    /// take turns on: the process's when the handle belongs to a server.
    pub(super) maintenance: Arc<Semaphore>,
}

impl Drop for DbHandle {
    fn drop(&mut self) {
        if let Some(m) = &self.metrics {
            if matches!(self.committer.get_mut(), CommitterSlot::Running(_)) {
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
    #[expect(
        clippy::disallowed_types,
        reason = "in-memory batch tracking keyed by ID; iteration order never affects output"
    )]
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
            committer: tokio::sync::Mutex::new(CommitterSlot::Stopped),
            started: parking_lot::Mutex::new(Vec::new()),
            group: parking_lot::Mutex::new(None),
            wal_dirty: Arc::new(AtomicBool::new(false)),
            sidecars_unchecked: AtomicBool::new(true),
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
            dirty: Arc::default(),
            maintenance: Arc::new(Semaphore::new(DEFAULT_MAINTENANCE_CONCURRENCY)),
        }
    }

    /// Marks the handle as configured (`true`, the default) or opened from
    /// `db_root` (`false`), which decides its metrics label and whether
    /// background maintenance visits it even when it is not queued.
    #[must_use]
    pub fn with_configured(mut self, configured: bool) -> Self {
        self.configured = configured;
        self
    }

    /// Whether this process may never write to the database again: its
    /// write permit was revoked because the database was deleted or
    /// another one was created at its location.
    #[must_use]
    pub fn is_fenced_out(&self) -> bool {
        self.store
            .client()
            .write_permit()
            .is_some_and(|permit| permit.is_revoked())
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
        self.dirty = queue;
        self
    }

    /// Takes turns with every other background run on `permits`.
    #[must_use]
    pub fn with_maintenance_permits(mut self, permits: Arc<Semaphore>) -> Self {
        self.maintenance = permits;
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

    /// Records a commit of `kind` that started at `started`, and queues the
    /// database for background maintenance: also after a commit maintenance
    /// made itself, which leaves files for GC and may leave more to compact.
    pub fn record_commit(&self, kind: &str, started: std::time::Instant) {
        self.touch_write();
        if let Some(m) = &self.metrics {
            m.record_commit(self.metrics_db_label(), kind, started.elapsed());
        }
        self.mark_dirty();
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

    /// Records that this process committed write-ahead log entries that
    /// [`DbHandle::record_wal_commit`] does not see (a sync).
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
        let n = flush_wal(
            committer,
            WalFlushTrigger::Force,
            self.metrics.as_deref(),
            self.metrics_db_label(),
        )
        .await?;
        self.note_wal_flushed();
        self.mark_dirty();
        if let Ok((head, _)) = self.store.read_head(None).await {
            self.observe_tx(head.tx);
        }
        Ok(n)
    }

    /// Runs `op` on `committer`; when it is refused because the write-ahead
    /// log is full or holds what it changes, flushes the whole log and runs
    /// it once more. A refused operation changed no data and neither does a
    /// flush, and `op` reads the head again each time it runs, so the
    /// request's pins, preconditions and idempotency key keep their meaning.
    ///
    /// # Errors
    ///
    /// The errors of the last run of `op`, or of the flush.
    pub async fn flush_and_retry<T, E, F>(
        &self,
        committer: &Committer,
        op: impl Fn() -> F,
    ) -> ApiResult<T>
    where
        F: Future<Output = Result<T, E>>,
        ApiError: From<E>,
    {
        match Box::pin(op()).await.map_err(ApiError::from) {
            Err(e) if needs_flush(&e.error) => {
                self.flush_wal_now(committer).await?;
                Ok(Box::pin(op()).await?)
            }
            r => r,
        }
    }

    /// Queues the database for every background maintenance task.
    pub fn mark_dirty(&self) {
        self.dirty.mark(&self.name);
    }

    /// Queues the database for `task`, which has more to do on it.
    pub(crate) fn mark_dirty_for(&self, task: MaintenanceTask) {
        self.dirty.mark_for(task, &self.name);
    }

    /// Records that a read met a stale derived sidecar: the next
    /// maintenance pass checks the live segments again.
    pub fn note_stale_sidecar(&self) {
        self.sidecars_unchecked.store(true, Ordering::Relaxed);
        self.mark_dirty();
    }

    /// Claims the pending stale-sidecar check, returning whether one was
    /// pending; a failed check hands it back with
    /// [`DbHandle::note_stale_sidecar`].
    pub fn take_sidecar_check(&self) -> bool {
        self.sidecars_unchecked.swap(false, Ordering::Relaxed)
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
    pub fn with_max_cached_commits(self, max: usize) -> Self {
        self.with_engine(|e| e.with_max_cached_commits(max))
    }

    /// Lets reads without `tx` serve the newest head confirmed up to `max`
    /// ago ([`QueryEngine::with_max_staleness`]).
    #[must_use]
    pub fn with_read_max_staleness(self, max: Duration) -> Self {
        self.with_engine(|e| e.with_max_staleness(max))
    }

    /// Adopts each new head in the background on `permits`
    /// ([`QueryEngine::with_background_adoption`]).
    #[must_use]
    pub fn with_background_adoption(self, permits: Arc<Semaphore>) -> Self {
        self.with_engine(|e| e.with_background_adoption(permits))
    }

    fn with_engine(mut self, configure: impl FnOnce(QueryEngine) -> QueryEngine) -> Self {
        let engine = std::mem::replace(&mut self.engine, QueryEngine::new(Arc::clone(&self.store)));
        self.engine = configure(engine);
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
}
