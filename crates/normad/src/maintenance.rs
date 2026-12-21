//! Optional automatic background maintenance (committer role): periodic
//! compaction, garbage collection and verification of every configured
//! database, each on its own interval and cancelled on shutdown; and, with a
//! `db_root`, a dirty-database worker that maintains only the databases
//! opened from it that committed since its last pass, with bounded
//! concurrency, so idle tenant databases cost no background store calls.
//!
//! Every run is recorded in `normad_maintenance_runs_total{db,task,outcome}`.
//!
//! The write-ahead log is flushed to level-0 segments by the `wal_flush`
//! task when the head's `wal.flush_max_*` thresholds are met, by the group
//! committer's back-pressure hook ([`WalFlusher`]) when the log is full, and
//! once more, best effort, when an idle committer with unflushed entries is
//! stopped.
//!
//! Every background run (a periodic or dirty-database run on one database,
//! a soft-threshold flush, a stopped committer's last flush) holds one of
//! the process's `maintenance_concurrency` permits, so the segments being
//! written at once, and the memory they take, stay bounded however many
//! databases go idle together.

use std::collections::BTreeSet;
use std::fmt::Write as _;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use normadb_maint::{
    compact_all, execute_compaction, execute_wal_flush, gc_run, plan_wal_flush,
    select_compaction_plan, select_wal_flush_plan, verify, WalFlushTrigger,
};
use normadb_types::{ErrorCode, NormaError, TimestampUs};
use normadb_write::commit::{Committer, WalFlushHook};
use tokio::sync::{watch, Notify, Semaphore};
use tokio::task::{JoinHandle, JoinSet};

use crate::config::MaintenanceConfig;
use crate::error::ApiError;
use crate::metrics::{MaintenanceOutcome, MaintenanceTask, Metrics};
use crate::state::{AppState, DbHandle};

/// Most flushes one forced flush of the whole write-ahead log runs (each
/// takes the longest prefix that fits the segment passage limit).
pub const MAX_FORCED_FLUSH_ROUNDS: usize = 16;

/// What one run did.
type RunResult = Result<MaintenanceOutcome, ApiError>;

/// The databases that committed since background maintenance last visited
/// them, by name.
#[derive(Debug, Default)]
pub struct DirtyQueue {
    names: parking_lot::Mutex<BTreeSet<String>>,
    notify: Notify,
}

impl DirtyQueue {
    /// Queues database `name`.
    pub fn mark(&self, name: &str) {
        let inserted = self.names.lock().insert(name.to_owned());
        if inserted {
            self.notify.notify_one();
        }
    }

    /// Removes database `name` from the queue.
    pub fn remove(&self, name: &str) {
        self.names.lock().remove(name);
    }

    /// Takes every queued name, emptying the queue.
    #[must_use]
    pub fn take(&self) -> BTreeSet<String> {
        std::mem::take(&mut *self.names.lock())
    }

    /// Whether database `name` is queued.
    #[must_use]
    pub fn contains(&self, name: &str) -> bool {
        self.names.lock().contains(name)
    }

    /// How many databases are queued.
    #[must_use]
    pub fn len(&self) -> usize {
        self.names.lock().len()
    }

    /// Whether the queue is empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.names.lock().is_empty()
    }

    /// Waits until a name is queued.
    pub async fn notified(&self) {
        self.notify.notified().await;
    }
}

/// Whether an error only means "nothing to maintain yet" (no commit).
fn is_empty_db(e: &ApiError) -> bool {
    let msg = e.error.message();
    matches!(e.error.code(), ErrorCode::Unavailable | ErrorCode::NotFound)
        && (msg.contains("no commit") || msg.contains("empty"))
}

/// `Ok(Skipped)` when `e` only means the database is empty, else `Err(e)`.
fn skip_if_empty(e: impl Into<ApiError>) -> RunResult {
    let e = e.into();
    if is_empty_db(&e) {
        Ok(MaintenanceOutcome::Skipped)
    } else {
        Err(e)
    }
}

/// Rebuilds stale derived sidecars of `db` (a known older lexical kind
/// version) at the next layout epoch through the committer, flushing the
/// write-ahead log first when needed. Detects staleness from sidecar
/// headers alone, once per open handle and again after a read meets a
/// stale sidecar (new segments are always written current); a database
/// whose sidecars are current takes no committer and no commit.
///
/// # Errors
///
/// Store, rebuild and commit errors.
pub async fn rebuild_stale_sidecars_once(db: &DbHandle) -> RunResult {
    if !db.take_sidecar_check() {
        return Ok(MaintenanceOutcome::Skipped);
    }
    let checked = check_and_rebuild_stale_sidecars(db).await;
    if checked.is_err() {
        db.note_stale_sidecar();
    }
    checked
}

async fn check_and_rebuild_stale_sidecars(db: &DbHandle) -> RunResult {
    let (head, _) = match db.head().await {
        Ok(h) => h,
        Err(e) if is_empty_db(&e) => return Ok(MaintenanceOutcome::Skipped),
        Err(e) => return Err(e),
    };
    if normadb_maint::stale_sidecar_segments(&db.store, &head)
        .await?
        .is_empty()
    {
        return Ok(MaintenanceOutcome::Skipped);
    }
    let committer = db.committer().await?;
    if !head.wal.is_empty() {
        db.flush_wal_now(&committer).await?;
    }
    let started = Instant::now();
    let Some((m, sha)) = normadb_maint::rebuild_stale_sidecars(&committer).await? else {
        return Ok(MaintenanceOutcome::Skipped);
    };
    db.record_commit("sidecar_rebuild", started);
    db.observe_tx(m.tx);
    tracing::info!(db = %db.name, tx = %m.tx, layout_epoch = %m.layout_epoch,
        manifest_sha256 = %sha.to_hex(), "stale lexical sidecars rebuilt");
    Ok(MaintenanceOutcome::Ok)
}

/// One compaction pass over `db`: first rebuilds stale derived sidecars
/// when present, then runs the database's policy plan, or every live
/// segment when at least `min_segments` (≥ 2) are live and the policy picks
/// nothing.
///
/// # Errors
///
/// Store, planning and commit errors.
pub async fn compact_once(db: &DbHandle, min_segments: Option<usize>) -> RunResult {
    if rebuild_stale_sidecars_once(db).await? == MaintenanceOutcome::Ok {
        return Ok(MaintenanceOutcome::Ok);
    }
    let (mut head, _) = match db.head().await {
        Ok(h) => h,
        Err(e) if is_empty_db(&e) => return Ok(MaintenanceOutcome::Skipped),
        Err(e) => return Err(e),
    };
    if !head.wal.is_empty() {
        let committer = db.committer().await?;
        db.flush_wal_now(&committer).await?;
        head = db.head().await?.0;
    }
    let state = db.head_state().await?;
    if state.tx() != Some(head.tx) {
        return Ok(MaintenanceOutcome::Skipped);
    }
    let snap = state.snapshot();
    let plan = select_compaction_plan(&head, snap, TimestampUs::now()).or_else(|| {
        min_segments
            .filter(|n| head.segments.len() >= (*n).max(2))
            .and_then(|_| compact_all(&head))
    });
    let Some(plan) = plan else {
        return Ok(MaintenanceOutcome::Skipped);
    };
    let started = Instant::now();
    let committer = db.committer().await?;
    let outcome = execute_compaction(&committer, &plan).await?;
    db.record_commit("compaction", started);
    db.observe_tx(outcome.tx);
    tracing::info!(db = %db.name, tx = %outcome.tx, reason = ?plan.reason,
        removed = outcome.removed.len(), "background compaction committed");
    Ok(MaintenanceOutcome::Ok)
}

/// Flushes the write-ahead log of `committer`'s database to level-0
/// segments while `trigger` selects a flush, one capped prefix per round,
/// recording each flush in `metrics` under `db_label`. With
/// [`WalFlushTrigger::Force`] that is the whole log. A round that conflicts
/// with a concurrent flush plans again. Returns how many flushes committed.
///
/// # Errors
///
/// Store, planning and commit errors of a flush.
pub async fn flush_wal(
    committer: &Committer,
    trigger: WalFlushTrigger,
    metrics: Option<&Metrics>,
    db_label: &str,
) -> Result<usize, NormaError> {
    let mut flushed = 0usize;
    for _ in 0..MAX_FORCED_FLUSH_ROUNDS {
        let (head, _) = committer.store().read_head(None).await?;
        let Some(plan) = select_wal_flush_plan(&head, trigger, TimestampUs::now()) else {
            break;
        };
        drop(head);
        match Box::pin(execute_wal_flush(committer, &plan)).await {
            Ok(_) => {}
            Err(e) if e.code() == ErrorCode::Conflict => continue,
            Err(e) => return Err(e),
        }
        if let Some(m) = metrics {
            m.record_wal_flush(db_label, plan.reason.as_str());
        }
        flushed += 1;
    }
    Ok(flushed)
}

/// The back-pressure hook of a database's group committer: flushes the
/// whole write-ahead log through the committer it was made for, and
/// flushes in the background, one maintenance permit at a time, once the
/// soft thresholds are met.
pub struct WalFlusher {
    committer: Weak<Committer>,
    metrics: Option<Arc<Metrics>>,
    db_label: String,
    background: Arc<AtomicBool>,
    permits: Arc<Semaphore>,
}

impl std::fmt::Debug for WalFlusher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WalFlusher")
            .field("db", &self.db_label)
            .finish_non_exhaustive()
    }
}

impl WalFlusher {
    /// A hook flushing through `committer` (held weakly, so the hook never
    /// keeps a stopped committer alive), its background flushes taking
    /// turns on `permits`.
    #[must_use]
    pub fn new(
        committer: &Arc<Committer>,
        metrics: Option<Arc<Metrics>>,
        db_label: impl Into<String>,
        permits: Arc<Semaphore>,
    ) -> Self {
        Self {
            committer: Arc::downgrade(committer),
            metrics,
            db_label: db_label.into(),
            background: Arc::new(AtomicBool::new(false)),
            permits,
        }
    }
}

fn soft_threshold_met(head: &normadb_store::Manifest) -> bool {
    !head.wal.is_empty()
        && select_wal_flush_plan(
            head,
            WalFlushTrigger::Thresholds {
                oldest_committed_at: None,
            },
            TimestampUs::now(),
        )
        .is_some()
}

impl WalFlushHook for WalFlusher {
    fn flush(&self) -> Pin<Box<dyn Future<Output = normadb_types::Result<()>> + Send + '_>> {
        Box::pin(async move {
            let committer = self.committer.upgrade().ok_or_else(|| {
                NormaError::new(ErrorCode::Unavailable, "the committer was stopped")
            })?;
            let n = flush_wal(
                &committer,
                WalFlushTrigger::Force,
                self.metrics.as_deref(),
                &self.db_label,
            )
            .await?;
            tracing::info!(db = %self.db_label, flushes = n,
                "write-ahead log flushed under back-pressure");
            Ok(())
        })
    }

    fn wal_committed(&self, head: &normadb_store::Manifest) {
        if !soft_threshold_met(head) || self.background.swap(true, Ordering::AcqRel) {
            return;
        }
        let Ok(rt) = tokio::runtime::Handle::try_current() else {
            self.background.store(false, Ordering::Release);
            return;
        };
        let committer = self.committer.clone();
        let metrics = self.metrics.clone();
        let db_label = self.db_label.clone();
        let background = Arc::clone(&self.background);
        let permits = Arc::clone(&self.permits);
        rt.spawn(async move {
            let turn = permits.acquire_owned().await;
            let result = match committer.upgrade() {
                Some(committer) => {
                    let trigger = WalFlushTrigger::Thresholds {
                        oldest_committed_at: None,
                    };
                    flush_wal(&committer, trigger, metrics.as_deref(), &db_label).await
                }
                None => Err(NormaError::new(
                    ErrorCode::Unavailable,
                    "the committer was stopped",
                )),
            };
            drop(turn);
            match result {
                Ok(n) => tracing::info!(db = %db_label, flushes = n,
                    "write-ahead log flushed in the background"),
                Err(e) => tracing::warn!(db = %db_label, error = %e,
                    "background write-ahead log flush failed"),
            }
            background.store(false, Ordering::Release);
        });
    }
}

/// One write-ahead log flush pass over `db`: when the head holds WAL
/// entries and a `wal.flush_max_*` threshold is met, flushes the oldest
/// entries to one level-0 segment. A database without entries starts no
/// committer.
///
/// # Errors
///
/// Store, planning and commit errors.
pub async fn wal_flush_once(db: &DbHandle) -> RunResult {
    let (head, _) = match db.head().await {
        Ok(h) => h,
        Err(e) if is_empty_db(&e) => return Ok(MaintenanceOutcome::Skipped),
        Err(e) => return Err(e),
    };
    if head.wal.is_empty() {
        db.note_wal_flushed();
        return Ok(MaintenanceOutcome::Skipped);
    }
    drop(head);
    let Some(plan) = plan_wal_flush(&db.store, TimestampUs::now()).await? else {
        return Ok(MaintenanceOutcome::Skipped);
    };
    let started = Instant::now();
    let committer = db.committer().await?;
    let outcome = Box::pin(execute_wal_flush(&committer, &plan)).await?;
    db.record_commit("wal_flush", started);
    db.observe_tx(outcome.tx);
    if let Some(m) = db.metrics() {
        m.record_wal_flush(db.metrics_db_label(), plan.reason.as_str());
    }
    tracing::info!(db = %db.name, tx = %outcome.tx, reason = plan.reason.as_str(),
        entries = plan.entries.len(), "background write-ahead log flush committed");
    Ok(MaintenanceOutcome::Ok)
}

/// One GC pass over `db` by the store's clock ([`gc_run`]): writes a
/// deletion plan for the head, then sweeps the plans whose grace window
/// (the database's `grace_secs`) has passed.
///
/// # Errors
///
/// Store errors.
pub async fn gc_once(db: &DbHandle) -> RunResult {
    let sweep = match gc_run(&db.store).await {
        Ok(sweep) => sweep,
        Err(e) => return skip_if_empty(e),
    };
    if !sweep.deleted.is_empty() {
        tracing::info!(db = %db.name, deleted = sweep.deleted.len(), "background GC swept files");
    }
    Ok(MaintenanceOutcome::Ok)
}

/// One verification pass over `db` with `checks`. A failed check is an
/// error (and is logged loudly).
///
/// # Errors
///
/// Store errors or a failed check.
pub async fn verify_once(db: &DbHandle, checks: &[normadb_maint::VerifyCheck]) -> RunResult {
    let report = match verify(&db.store, checks).await {
        Ok(r) => r,
        Err(e) => return skip_if_empty(e),
    };
    db.observe_tx(report.tx);
    for c in &report.checks {
        for w in &c.warnings {
            tracing::warn!(db = %db.name, check = c.check.as_str(), rule = %w.rule,
                target = ?w.target, "{}", w.message);
        }
    }
    if report.passed {
        return Ok(MaintenanceOutcome::Ok);
    }
    let mut failed = String::new();
    for c in report.checks.iter().filter(|c| !c.passed) {
        if !failed.is_empty() {
            failed.push_str(", ");
        }
        let _ = write!(failed, "{} ({} issues)", c.check.as_str(), c.issues.len());
    }
    tracing::error!(db = %db.name, tx = %report.tx, failed = %failed,
        "BACKGROUND VERIFICATION FAILED");
    Err(NormaError::new(
        ErrorCode::Corrupt,
        format!("verification of {:?} failed at tx {}", db.name, report.tx),
    )
    .into())
}

async fn run_task(
    state: &AppState,
    db: &DbHandle,
    task: MaintenanceTask,
    cfg: &MaintenanceConfig,
) -> MaintenanceOutcome {
    let result = match task {
        MaintenanceTask::WalFlush => match rebuild_stale_sidecars_once(db).await {
            Ok(MaintenanceOutcome::Skipped) => wal_flush_once(db).await,
            other => other,
        },
        MaintenanceTask::Compact => compact_once(db, cfg.compact_min_segments).await,
        MaintenanceTask::Gc => match rebuild_stale_sidecars_once(db).await {
            Ok(MaintenanceOutcome::Skipped) => gc_once(db).await,
            other => other,
        },
        MaintenanceTask::Verify => verify_once(db, &cfg.verify_checks).await,
    };
    let outcome = result.unwrap_or_else(|e| {
        if task != MaintenanceTask::Verify {
            tracing::warn!(db = %db.name, task = task.as_str(), error = %e,
                "background maintenance failed");
        }
        MaintenanceOutcome::Error
    });
    state
        .metrics
        .record_maintenance(db.metrics_db_label(), task, outcome);
    outcome
}

fn spawn_loop(
    state: Arc<AppState>,
    task: MaintenanceTask,
    every: Duration,
    mut stop: watch::Receiver<bool>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let cfg = state.config.maintenance.clone();
        let mut tick = tokio::time::interval_at(tokio::time::Instant::now() + every, every);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        tracing::info!(
            task = task.as_str(),
            interval_ms = every.as_millis(),
            "background maintenance loop started"
        );
        loop {
            tokio::select! {
                biased;
                _ = stop.wait_for(|s| *s) => break,
                _ = tick.tick() => {}
            }
            for name in state.open_database_names() {
                if *stop.borrow() {
                    break;
                }
                let Some(db) = state.peek_database(&name) else {
                    continue;
                };
                if !db.is_configured() {
                    continue;
                }
                let Ok(turn) = state.maintenance_permits().acquire().await else {
                    break;
                };
                run_task(&state, &db, task, &cfg).await;
                drop(turn);
            }
        }
        tracing::info!(task = task.as_str(), "background maintenance loop stopped");
    })
}

/// Logs one warning naming the intervals without which nothing merges
/// segments or deletes files.
fn warn_if_nothing_reclaims(cfg: &MaintenanceConfig) {
    let unset: Vec<&str> = [
        ("compact_interval_secs", cfg.compact_interval()),
        ("gc_interval_secs", cfg.gc_interval()),
    ]
    .into_iter()
    .filter_map(|(key, every)| every.is_none().then_some(key))
    .collect();
    if !unset.is_empty() {
        tracing::warn!(
            unset = unset.join(", "),
            "[maintenance] leaves these intervals unset: storage grows and erased content stays in its files until compaction and GC run"
        );
    }
}

/// Spawns one loop per enabled task. Returns no task without the committer
/// role or when every interval is disabled; with the role, a missing
/// compaction or GC interval is logged as a warning.
///
/// Each loop stops once `stop` turns `true` (the server's cancellation
/// signal); a run in progress finishes first, so join the handles to wait
/// for a clean stop.
#[must_use = "join the handles on shutdown to wait for runs in progress"]
pub fn spawn(state: &Arc<AppState>, stop: &watch::Receiver<bool>) -> Vec<JoinHandle<()>> {
    let cfg = &state.config.maintenance;
    if !state.has_role(crate::config::Role::Committer) {
        return Vec::new();
    }
    warn_if_nothing_reclaims(cfg);
    [
        (MaintenanceTask::WalFlush, cfg.wal_flush_interval()),
        (MaintenanceTask::Compact, cfg.compact_interval()),
        (MaintenanceTask::Gc, cfg.gc_interval()),
        (MaintenanceTask::Verify, cfg.verify_interval()),
    ]
    .into_iter()
    .filter_map(|(task, every)| every.map(|d| spawn_loop(Arc::clone(state), task, d, stop.clone())))
    .collect()
}

/// The enabled tasks, in run order, and the shortest enabled interval.
fn enabled_tasks(cfg: &MaintenanceConfig) -> (Vec<MaintenanceTask>, Option<Duration>) {
    let mut tasks = Vec::with_capacity(4);
    let mut shortest: Option<Duration> = None;
    for (task, every) in [
        (MaintenanceTask::WalFlush, cfg.wal_flush_interval()),
        (MaintenanceTask::Compact, cfg.compact_interval()),
        (MaintenanceTask::Gc, cfg.gc_interval()),
        (MaintenanceTask::Verify, cfg.verify_interval()),
    ] {
        if let Some(d) = every {
            tasks.push(task);
            shortest = Some(shortest.map_or(d, |s| s.min(d)));
        }
    }
    (tasks, shortest)
}

/// Visits once every dirty database opened from `db_root` that is still
/// open, each database's `tasks` taking one of the process's maintenance
/// permits ([`AppState::maintenance_permits`]), and
/// waits for every run. Configured databases are left to the periodic
/// loops. Returns how many databases were visited.
pub async fn run_dirty_pass(state: &Arc<AppState>, tasks: &[MaintenanceTask]) -> usize {
    let names = state.dirty_queue().take();
    if names.is_empty() || tasks.is_empty() {
        return 0;
    }
    let permits = state.maintenance_permits();
    let cfg = Arc::new(state.config.maintenance.clone());
    let tasks: Arc<[MaintenanceTask]> = Arc::from(tasks);
    let mut runs = JoinSet::new();
    let mut visited = 0usize;
    for name in names {
        let Ok(permit) = Arc::clone(permits).acquire_owned().await else {
            break;
        };
        let Some(db) = state.peek_database(&name) else {
            continue;
        };
        if db.is_configured() {
            continue;
        }
        let state = Arc::clone(state);
        let cfg = Arc::clone(&cfg);
        let tasks = Arc::clone(&tasks);
        visited += 1;
        runs.spawn(async move {
            for &task in &*tasks {
                run_task(&state, &db, task, &cfg).await;
            }
            drop(permit);
        });
    }
    while runs.join_next().await.is_some() {}
    visited
}

/// Spawns the dirty-database worker: with the committer role, a
/// `db_root` and at least one enabled task, it visits the dirty databases
/// opened from `db_root` once per shortest enabled interval
/// ([`run_dirty_pass`]), until `stop` turns `true`.
#[must_use = "join the handle on shutdown to wait for runs in progress"]
pub fn spawn_dirty_worker(
    state: &Arc<AppState>,
    stop: &watch::Receiver<bool>,
) -> Option<JoinHandle<()>> {
    if !state.has_role(crate::config::Role::Committer) || state.config.db_root.is_none() {
        return None;
    }
    let (tasks, Some(every)) = enabled_tasks(&state.config.maintenance) else {
        return None;
    };
    let state = Arc::clone(state);
    let mut stop = stop.clone();
    Some(tokio::spawn(async move {
        let concurrency = state.config.effective_maintenance_concurrency();
        let mut tick = tokio::time::interval_at(tokio::time::Instant::now() + every, every);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        tracing::info!(
            interval_ms = every.as_millis(),
            concurrency,
            "dirty-database maintenance worker started"
        );
        loop {
            tokio::select! {
                biased;
                _ = stop.wait_for(|s| *s) => break,
                _ = tick.tick() => {}
            }
            run_dirty_pass(&state, &tasks).await;
        }
        tracing::info!("dirty-database maintenance worker stopped");
    }))
}

#[cfg(test)]
mod tests;
