//! Batch lifecycle (spec 08 §6.1, §7): status records kept in
//! `staging/<batch_id>/status.json` and, until they are final, in memory,
//! and the background commit task.

use std::sync::Arc;

use bytes::Bytes;
use normadb_store::layout;
use normadb_types::{BatchId, ErrorCode, Identity, NormaError, Sha256};
use normadb_write::build::staging::{load_staged_batch, save_built};
use normadb_write::build::{AssignedIds, CommitRequest, SegmentBuilder, StagedBatch};
use normadb_write::commit::{
    estimate_ids, evaluate_overlay_on, is_retryable_conflict, is_wal_flush_required, BatchLocator,
    Committer,
};
use serde::{Deserialize, Serialize};

use crate::error::{ApiError, ApiResult};
use crate::state::DbHandle;

/// `staging/<batch_id>/status.json`.
pub const STATUS_FILE: &str = "status.json";

/// The state of a batch (spec 08 §6.1).
#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BatchState {
    /// Accepting uploads, unless `error` says why its last commit failed:
    /// then it waits to be committed again or discarded.
    Open,
    /// Waiting for the committer.
    Queued,
    /// Being built.
    Building,
    /// Being committed.
    Committing,
    /// Committed.
    Committed,
    /// Rejected for good; `error` says why.
    Rejected,
}

impl BatchState {
    /// Whether a commit is in flight.
    #[must_use]
    #[inline]
    pub const fn in_flight(self) -> bool {
        matches!(self, Self::Queued | Self::Building | Self::Committing)
    }

    /// Whether the batch is done: no later status replaces this one.
    #[must_use]
    #[inline]
    pub const fn is_final(self) -> bool {
        matches!(self, Self::Committed | Self::Rejected)
    }

    /// The wire name of the state (as serialized in `status.json`).
    #[must_use]
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Queued => "queued",
            Self::Building => "building",
            Self::Committing => "committing",
            Self::Committed => "committed",
            Self::Rejected => "rejected",
        }
    }
}

/// The error of a batch's last commit (spec 08 §8 body).
pub type BatchError = normadb_types::error::ErrorBody;

/// The status of a batch (spec 08 §6.1).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BatchStatus {
    /// The batch.
    pub batch_id: String,
    /// Its state.
    pub state: BatchState,
    /// The commit that made it visible.
    pub tx: Option<u64>,
    /// The hash of that manifest.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub manifest_sha256: Option<Sha256>,
    /// IDs assigned to batch-local names.
    #[serde(default)]
    pub assigned: AssignedIds,
    /// State rows produced by triggers.
    #[serde(default)]
    pub triggered: u64,
    /// Every violation, when rejected; why the last commit failed, when
    /// open.
    pub error: Option<BatchError>,
    /// Whether a build is staged for overlay queries (spec 08 §7).
    #[serde(default)]
    pub overlay_ready: bool,
    /// The commit the staged build is based on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_tx: Option<u64>,
}

impl BatchStatus {
    /// The status of a freshly opened batch.
    #[must_use]
    pub fn open(batch_id: &BatchId) -> Self {
        Self {
            batch_id: batch_id.as_str().to_owned(),
            state: BatchState::Open,
            tx: None,
            manifest_sha256: None,
            assigned: AssignedIds::default(),
            triggered: 0,
            error: None,
            overlay_ready: false,
            base_tx: None,
        }
    }

    /// Records a commit that failed with `e`: a failure that is not the
    /// batch's own (the store was unavailable, this process lost the
    /// committer role, the head moved during every attempt) leaves it open
    /// to be committed again, any other rejects it.
    fn fail(&mut self, e: NormaError) {
        let passing = matches!(e.code(), ErrorCode::Unavailable | ErrorCode::NotCommitter)
            || is_retryable_conflict(&e);
        self.state = if passing {
            BatchState::Open
        } else {
            BatchState::Rejected
        };
        self.error = Some(e.into_envelope().error);
    }

    /// Refuses an upload unless the batch is open and no commit of it
    /// failed: that commit may have landed, and committing the batch again
    /// then returns it without the rows uploaded since.
    ///
    /// # Errors
    ///
    /// `conflict` when the batch takes no more rows.
    pub fn check_accepts_rows(&self) -> ApiResult<()> {
        let id = &self.batch_id;
        let why = match (self.state, &self.error) {
            (BatchState::Open, None) => return Ok(()),
            (BatchState::Open, Some(_)) => {
                format!("a commit of batch {id} failed; commit it again or discard it")
            }
            _ => format!("batch {id} is not open"),
        };
        Err(ApiError::new(ErrorCode::Conflict, why))
    }
}

/// Writes a status record to `status.json`, then to memory, so a status
/// read from memory is durable unless its write failed. Memory takes the
/// record either way, since it is what happened in this process, but keeps
/// no final status the store holds: it carries every assigned ID. A batch
/// not in flight leaves the running ones at the moment its status shows.
///
/// # Errors
///
/// Store errors.
pub async fn save_status(db: &DbHandle, status: &BatchStatus) -> ApiResult<()> {
    let id = BatchId::parse(&status.batch_id)?;
    let bytes = serde_json::to_vec(status)
        .map_err(|e| ApiError::new(ErrorCode::Corrupt, format!("cannot encode status: {e}")))?;
    let written = db
        .store
        .client()
        .put_overwrite(&layout::staging_path(&id, STATUS_FILE)?, Bytes::from(bytes))
        .await;
    let mut known = db.batches.lock();
    if !status.state.in_flight() {
        db.running.lock().remove(&status.batch_id);
    }
    if written.is_ok() && status.state.is_final() {
        known.remove(&status.batch_id);
    } else {
        known.insert(status.batch_id.clone(), status.clone());
    }
    drop(known);
    Ok(written?)
}

/// Reads the status of a batch: memory first, then `status.json`, then
/// `open` if only its metadata exists.
///
/// # Errors
///
/// `not_found` for an unknown batch.
pub async fn load_status(db: &DbHandle, id: &BatchId) -> ApiResult<BatchStatus> {
    let cached = db.batches.lock().get(id.as_str()).cloned();
    if let Some(s) = cached {
        return Ok(s);
    }
    let client = db.store.client();
    if let Some(bytes) = client
        .get_opt(&layout::staging_path(id, STATUS_FILE)?)
        .await?
    {
        let s: BatchStatus = serde_json::from_slice(&bytes)
            .map_err(|e| ApiError::new(ErrorCode::Corrupt, format!("status of batch {id}: {e}")))?;
        return Ok(s);
    }
    if client
        .get_opt(&layout::staging_path(
            id,
            normadb_write::build::staging::META_FILE,
        )?)
        .await?
        .is_some()
    {
        return Ok(BatchStatus::open(id));
    }
    Err(ApiError::not_found(format!("unknown batch {id}")))
}

/// Parses a batch ID from a path segment.
///
/// # Errors
///
/// `not_found` for a malformed ID (it cannot name a batch).
pub fn parse_batch_id(s: &str) -> ApiResult<BatchId> {
    BatchId::parse(s).map_err(|_| ApiError::not_found(format!("unknown batch {s:?}")))
}

/// The conflict error of a batch that is not in the state an operation
/// needs. The message is lowercased as a whole, as it always was.
#[cold]
#[inline(never)]
fn state_conflict(id: &BatchId, state: BatchState, what: &str) -> ApiError {
    ApiError::new(
        ErrorCode::Conflict,
        format!(
            "batch {} is {}{what}",
            id.as_str().to_ascii_lowercase(),
            state.as_str()
        ),
    )
}

/// Starts committing `id` in the background unless it is committed, in
/// flight or rejected; returns the status after the transition. A batch
/// whose earlier commit landed is not written again: the committer returns
/// that commit.
///
/// # Errors
///
/// `not_found` for an unknown batch; committer start-up errors.
pub async fn start_commit(
    db: &Arc<DbHandle>,
    id: &BatchId,
    identity: &Identity,
) -> ApiResult<BatchStatus> {
    let _guard = db.staging_lock.lock().await;
    let running = db.running.lock().contains(id.as_str());
    let status = load_status(db, id).await?;
    let resume = status.state.in_flight() && !running;
    if status.state != BatchState::Open && !resume {
        return Ok(status);
    }
    let committer = db.committer().await?;
    let mut queued = status.clone();
    queued.state = BatchState::Queued;
    queued.error = None;
    save_status(db, &queued).await?;
    db.running.lock().insert(id.as_str().to_owned());
    let db2 = Arc::clone(db);
    let id2 = id.clone();
    let identity = identity.clone();
    tokio::spawn(async move {
        let started = std::time::Instant::now();
        let (db3, id3) = (Arc::clone(&db2), id2.clone());
        let result =
            tokio::spawn(async move { run_commit(&db3, &committer, &id3, &identity).await })
                .await
                .unwrap_or_else(|e| {
                    Err(NormaError::new(
                        ErrorCode::Unavailable,
                        format!("commit task failed: {e}"),
                    ))
                });
        let mut st = load_status(&db2, &id2)
            .await
            .unwrap_or_else(|_| BatchStatus::open(&id2));
        match result {
            Ok(o) => {
                db2.record_commit("batch", started);
                db2.observe_tx(o.tx);
                st.state = BatchState::Committed;
                st.tx = Some(o.tx.get());
                st.manifest_sha256 = Some(o.manifest_sha256);
                st.assigned = o.assigned;
                st.triggered = o.triggered;
                st.error = None;
                st.overlay_ready = false;
                tracing::info!(db = %db2.name, batch = %id2, tx = %o.tx, "batch committed");
            }
            Err(e) => {
                tracing::info!(db = %db2.name, batch = %id2, error = %e, "batch commit failed");
                st.fail(e);
            }
        }
        if let Err(e) = save_status(&db2, &st).await {
            tracing::warn!(db = %db2.name, batch = %id2, error = %e, "cannot save batch status");
        }
    });
    Ok(queued)
}

async fn set_state(db: &DbHandle, id: &BatchId, state: BatchState) {
    if let Ok(mut s) = load_status(db, id).await {
        s.state = state;
        if let Err(e) = save_status(db, &s).await {
            tracing::warn!(batch = %id, error = %e, "cannot save batch status");
        }
    }
}

async fn run_commit(
    db: &DbHandle,
    committer: &Committer,
    id: &BatchId,
    identity: &Identity,
) -> Result<normadb_write::commit::CommitOutcome, NormaError> {
    let turn = db.commit_queue.lock().await;
    set_state(db, id, BatchState::Building).await;
    let outcome = match load_staged_batch(&db.store, id).await {
        Ok(batch) => {
            set_state(db, id, BatchState::Committing).await;
            let commit = || async {
                committer
                    .stage_build_and_commit(&batch, identity)
                    .await
                    .map_err(|e| locate_in_batch(&batch, e))
            };
            db.flush_and_retry(committer, commit)
                .await
                .map_err(|e| e.error)
        }
        Err(e) => Err(e),
    };
    drop(turn);
    outcome
}

/// `e` with its `param` set to the staged row its first violated rule is
/// about (`versions[3].state`), unless it names one.
fn locate_in_batch(batch: &StagedBatch, e: NormaError) -> NormaError {
    if e.param().is_some() {
        return e;
    }
    match BatchLocator::of_batch(batch).find(&e) {
        Some(at) => e.with_param(at.path()),
        None => e,
    }
}

/// Builds `id` without committing and stores `built.json` for overlay
/// queries (spec 03 §13, spec 08 §7). The write-ahead log is flushed first,
/// since an overlay is evaluated against segments only, and once more when
/// a commit that landed since then keeps the overlay from being read.
///
/// # Errors
///
/// `conflict` when the batch is not open; build errors (`invariant_violation`
/// and friends) as returned by the builder.
pub async fn build_overlay(
    db: &Arc<DbHandle>,
    id: &BatchId,
    identity: &Identity,
) -> ApiResult<BatchStatus> {
    let _guard = db.staging_lock.lock().await;
    let mut status = load_status(db, id).await?;
    if status.state != BatchState::Open {
        return Err(state_conflict(id, status.state, ", not open"));
    }
    let committer = db.committer().await?;
    db.flush_wal_now(&committer).await?;
    let batch = load_staged_batch(&db.store, id).await?;
    let build = || async {
        build_on_head(db, &committer, &batch, identity)
            .await
            .map_err(|e| locate_in_batch(&batch, e))
    };
    let req = db.flush_and_retry(&committer, build).await?;
    save_built(&db.store, &req).await?;
    status.overlay_ready = true;
    status.base_tx = Some(req.base_tx.get());
    status.assigned = req.assigned.clone();
    save_status(db, &status).await?;
    Ok(status)
}

/// Builds `batch` on the committer's head. A commit that landed since the
/// flush leaves entries in the write-ahead log: a batch that changes items
/// of one fails with rule `wal_flush_required`, since no query could read it
/// as an overlay on that head.
async fn build_on_head(
    db: &DbHandle,
    committer: &Committer,
    batch: &StagedBatch,
    identity: &Identity,
) -> Result<CommitRequest, NormaError> {
    let reservation = committer.reserve_ids(estimate_ids(batch)).await?;
    let snapshot = committer.snapshot().await?;
    let (req, _) = SegmentBuilder::new()
        .build_batch(&db.store, batch, reservation, identity, &snapshot)
        .await?;
    drop(snapshot);
    let (base, sha) = db.store.read_manifest_arc(req.base_tx).await?;
    if !base.wal.is_empty() {
        let base = db.engine.head_overlay_base(&base, sha).await?;
        match Box::pin(evaluate_overlay_on(&db.store, &base, &req)).await {
            Err(e) if is_wal_flush_required(&e) => return Err(e),
            _ => {}
        }
    }
    Ok(req)
}

/// Discards an uncommitted batch.
///
/// # Errors
///
/// `conflict` for a committed or in-flight batch; `not_found` for an
/// unknown one.
pub async fn discard(db: &DbHandle, id: &BatchId) -> ApiResult<()> {
    let _guard = db.staging_lock.lock().await;
    let status = load_status(db, id).await?;
    if status.state == BatchState::Committed || status.state.in_flight() {
        return Err(state_conflict(id, status.state, " and cannot be discarded"));
    }
    db.store.delete_staging(id).await?;
    db.batches.lock().remove(id.as_str());
    Ok(())
}

#[cfg(test)]
mod tests;
