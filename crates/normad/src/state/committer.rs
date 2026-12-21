use std::sync::atomic::Ordering;
use std::sync::{Arc, Weak};

use normadb_maint::{LeaseGuard, LeaseManager, WalFlushTrigger};
use normadb_store::{is_write_refused, Manifest};
use normadb_types::{ErrorCode, Sha256, TimestampUs, Tx};
use normadb_write::build::{CompactSnapshot, SnapshotView};
use normadb_write::commit::{Committer, GroupCommitter, GroupConfig, OverlayBase, WalFlushHook};

use crate::error::{no_commit, ApiError, ApiResult};
use crate::maintenance::{flush_wal, WalFlusher};

use super::handle::DbHandle;

/// This process's committer for one database.
#[derive(Debug)]
pub(crate) enum CommitterSlot {
    /// None runs; the next write starts one.
    Stopped,
    /// Started, possibly fenced out since (the next write takes over).
    Running(Arc<Committer>),
    /// The database is being deleted: no committer starts again.
    Retired,
}

impl CommitterSlot {
    fn running(&self) -> Option<&Arc<Committer>> {
        match self {
            Self::Running(c) => Some(c),
            Self::Stopped | Self::Retired => None,
        }
    }
}

impl DbHandle {
    /// Whether this process's committer for the database has been started
    /// or is starting.
    #[must_use]
    pub fn committer_started(&self) -> bool {
        match self.committer.try_lock() {
            Ok(guard) => guard.running().is_some(),
            Err(_) => true,
        }
    }

    /// Retires the handle for the deletion of its database: every
    /// committer it started is retired now, so their writes in flight fail,
    /// and no committer starts on it again once a startup in progress, if
    /// any, has finished. Returns at once and waits for no holder: the
    /// write permit and the deletion's fixed wait bound what anyone holding
    /// the handle can still write.
    pub fn retire(self: Arc<Self>) {
        self.retire_started();
        let Ok(rt) = tokio::runtime::Handle::try_current() else {
            return;
        };
        rt.spawn(async move {
            let slot = std::mem::replace(&mut *self.committer.lock().await, CommitterSlot::Retired);
            if let (CommitterSlot::Running(_), Some(m)) = (&slot, &self.metrics) {
                m.committer_stopped();
            }
            drop(slot);
            self.retire_started();
        });
    }

    fn retire_started(&self) {
        let group = self.group.lock().take();
        drop(group);
        let started = std::mem::take(&mut *self.started.lock());
        for c in started.iter().filter_map(Weak::upgrade) {
            c.retire();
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
        let idle = guard.running().is_some_and(|c| {
            let held_by_group = group
                .as_ref()
                .is_some_and(|g| Arc::ptr_eq(g.committer(), c));
            let expected = if held_by_group { 3 } else { 1 };
            Arc::strong_count(c) == expected
        });
        if !idle {
            return false;
        }
        let taken = std::mem::replace(&mut *guard, CommitterSlot::Stopped);
        let taken_group = group.take();
        drop(group);
        drop(guard);
        let CommitterSlot::Running(committer) = taken else {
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
    /// write-ahead log entries, the log is flushed once, best effort, on
    /// one of the handle's maintenance permits. Runs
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
        let permits = Arc::clone(&self.maintenance);
        rt.spawn(async move {
            if let Some(g) = group.and_then(|g| Arc::try_unwrap(g).ok()) {
                g.shutdown().await;
            }
            if flush {
                let turn = permits.acquire_owned().await;
                let flushed = flush_wal(
                    &committer,
                    WalFlushTrigger::Force,
                    metrics.as_deref(),
                    &label,
                )
                .await;
                drop(turn);
                match flushed {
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
    /// names a commit older than the last verified head; the write-permit
    /// refusal of a lease write (`not_found` once the database was deleted
    /// or replaced). Other lease write failures are logged, not returned.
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
            && self.renew_lease(lease).await?
        {
            self.lease_released.store(false, Ordering::Relaxed);
        }
        let guard = lease.acquire_tx(tx)?;
        if lease.needs_write_for(tx, TimestampUs::now()) {
            self.renew_lease(lease).await?;
        }
        Ok(Some(guard))
    }

    /// Writes the lease; whether it was written. A write the permit
    /// refuses fails the read; other failures are logged.
    async fn renew_lease(&self, lease: &LeaseManager) -> ApiResult<bool> {
        match lease.renew().await {
            Ok(_) => Ok(true),
            Err(e) if is_write_refused(&e) => Err(e.into()),
            Err(e) => {
                tracing::warn!(db = %self.name, reader = %lease.reader_id(), error = %e,
                    "lease renewal failed");
                Ok(false)
            }
        }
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
        match &*held_across_startup_guard {
            CommitterSlot::Retired => return Err(self.deleted()),
            CommitterSlot::Running(c) if !c.is_fenced() => return Ok(Arc::clone(c)),
            CommitterSlot::Running(_) => {
                tracing::warn!(db = %self.name, "committer was fenced; taking over again");
            }
            CommitterSlot::Stopped => {}
        }
        if self.store.find_head_tx(None).await?.is_none() {
            return Err(self.no_commit_yet());
        }
        let replacing = held_across_startup_guard.running().is_some();
        let c = Arc::new(Committer::start(Arc::clone(&self.store), self.writer_id.clone()).await?);
        let mut started = self.started.lock();
        started.retain(|w| w.strong_count() > 0);
        started.push(Arc::downgrade(&c));
        drop(started);
        let hook: Arc<dyn WalFlushHook> = Arc::new(WalFlusher::new(
            &c,
            self.metrics.clone(),
            self.metrics_db_label(),
            Arc::clone(&self.maintenance),
        ));
        c.install_flush_hook(hook);
        *held_across_startup_guard = CommitterSlot::Running(Arc::clone(&c));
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
            if !guard.running().is_some_and(|r| Arc::ptr_eq(r, &c)) {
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
                        Arc::clone(&self.maintenance),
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

    /// The `not_found` error of a database being deleted.
    #[cold]
    #[inline(never)]
    fn deleted(&self) -> ApiError {
        ApiError::not_found(format!("database {:?} was deleted", self.name))
    }

    /// The `unavailable` error of a database without commits.
    #[cold]
    #[inline(never)]
    fn no_commit_yet(&self) -> ApiError {
        no_commit(&self.name).into()
    }

    /// The committer of this process when it is running and not fenced,
    /// without starting one or waiting for one being started.
    #[must_use]
    pub fn running_committer(&self) -> Option<Arc<Committer>> {
        let guard = self.committer.try_lock().ok()?;
        let c = guard.running().filter(|c| !c.is_fenced()).map(Arc::clone);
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
        let committer = {
            let guard = self.committer.lock().await;
            guard.running().filter(|c| !c.is_fenced()).map(Arc::clone)
        };
        if let Some(c) = committer {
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
