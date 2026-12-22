//! Pipelined leader/follower group commit over the write-ahead log
//! (spec 03 §7.3).
//!
//! [`GroupCommitter`] owns a bounded ingress channel and one coordinator
//! task. The first operation to arrive while no commit is in flight starts a
//! group at once (or after `group_coalesce_ms` when the head's settings ask
//! for it); every operation that arrives while a commit's object-store round
//! trips are in flight waits in the channel and joins the next group, up to
//! [`GroupConfig::max_ops`] operations and [`GroupConfig::max_bytes`] bytes.
//! Each operation gets its own result: a sibling's failure never fails it.
//!
//! Commits are pipelined across full groups. The coordinator hands a group
//! whose manifest is published to an acknowledger that runs beside it in
//! the same task. When the queue already holds a full next group, it plans
//! that group at once, so group N+1 is validated, encoded and written while
//! group N's last directory sync runs; otherwise it waits until group N is
//! answered, so N's callers can join N+1 and groups stay large. The acknowledger answers groups one
//! at a time, in commit order, each only once it is durable; group N+1's
//! manifest is itself published only after group N is durable.

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use crate::build::{AssignedIds, StagedBatch};
use normadb_types::{
    BatchId, CommitKind, ErrorCode, Identity, NormaError, Result, SegmentId, Sha256, TargetType, Tx,
};
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, oneshot};

use crate::commit::committer::Committer;
use crate::commit::reviews::{ReviewMode, ReviewsOutcome};

/// Capacity of the ingress channel.
pub const GROUP_QUEUE_CAP: usize = 1024;
/// Most operations in one group commit.
pub const GROUP_MAX_OPS: usize = 128;
/// Most staged bytes (estimated) in one group commit.
pub const GROUP_MAX_BYTES: usize = 4 * 1024 * 1024;
/// Published groups that may wait for the acknowledger before the
/// coordinator stops planning new ones.
pub const GROUP_PIPELINE_DEPTH: usize = 2;
/// How often an operation that conflicted with a sibling of its group is
/// retried in a later group before its conflict is returned.
pub const GROUP_MAX_REQUEUES: u32 = 8;

/// A state-hash precondition (`expect_state_hash`, spec 08 §6): the item's
/// current state must hash to `state_hash`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StateHash {
    /// `version` or `edge`.
    pub target_type: TargetType,
    /// The item.
    pub target_id: u64,
    /// The state hash.
    pub state_hash: Sha256,
}

/// One operation of a group commit.
#[derive(Clone, Debug)]
pub struct GroupOp {
    /// The batch; its `batch_id` is the idempotency key.
    pub batch: StagedBatch,
    /// The writing principal.
    pub identity: Identity,
    /// Commit only while no commit after this one changed data
    /// (`expected_head_tx`).
    pub expected_head_tx: Option<Tx>,
    /// State `tx` preconditions: the `tx` of the state row each item must
    /// still have, checked like the state hashes.
    pub expect_txs: Vec<(TargetType, u64, u64)>,
    /// State-hash preconditions, checked against the state the operation
    /// commits on.
    pub expect_state_hashes: Vec<StateHash>,
    /// The request digest recorded with the batch and compared when the
    /// batch is replayed (see [`request_digest`](crate::commit::request_digest)).
    pub request_digest: Option<Sha256>,
    /// Set for a review request (`POST /reviews`): the batch holds only its
    /// reviews, and the commit adds the lifecycle changes they earn on the
    /// state it lands on and answers what became of every target.
    pub reviews: Option<ReviewMode>,
}

impl GroupOp {
    /// An operation without preconditions.
    #[must_use]
    pub fn new(batch: StagedBatch, identity: Identity) -> Self {
        Self {
            batch,
            identity,
            expected_head_tx: None,
            expect_txs: Vec::new(),
            expect_state_hashes: Vec::new(),
            request_digest: None,
            reviews: None,
        }
    }

    /// Makes the operation a review request.
    #[must_use]
    pub fn with_reviews(mut self, mode: ReviewMode) -> Self {
        self.reviews = Some(mode);
        self
    }

    /// Records `digest` as the request digest of the batch: a replay of
    /// the committed batch with another digest is refused with `conflict`
    /// (rule [`IDEMPOTENCY_MISMATCH_RULE`](crate::commit::IDEMPOTENCY_MISMATCH_RULE)).
    #[must_use]
    pub fn with_request_digest(mut self, digest: Sha256) -> Self {
        self.request_digest = Some(digest);
        self
    }

    /// Adds an `expected_head_tx` precondition.
    #[must_use]
    pub fn with_expected_head_tx(mut self, tx: Tx) -> Self {
        self.expected_head_tx = Some(tx);
        self
    }

    /// Adds an `expect_tx` precondition.
    #[must_use]
    pub fn with_expect_tx(mut self, target_type: TargetType, target_id: u64, tx: u64) -> Self {
        self.expect_txs.push((target_type, target_id, tx));
        self
    }

    /// Adds an `expect_state_hash` precondition.
    #[must_use]
    pub fn with_expect_state_hash(
        mut self,
        target_type: TargetType,
        target_id: u64,
        state_hash: Sha256,
    ) -> Self {
        self.expect_state_hashes.push(StateHash {
            target_type,
            target_id,
            state_hash,
        });
        self
    }

    /// The idempotency key.
    #[must_use]
    pub fn batch_id(&self) -> &BatchId {
        &self.batch.meta.batch_id
    }

    /// A size estimate of the operation, for group byte limits.
    #[must_use]
    pub fn estimated_bytes(&self) -> usize {
        let texts: usize = self.batch.versions.iter().map(|v| v.text.len()).sum();
        let vectors: usize = self
            .batch
            .passages
            .iter()
            .map(|p| p.vectors.values().map(|v| v.len() * 4).sum::<usize>())
            .chain(self.batch.vectors.iter().map(|v| v.vector.len() * 4))
            .sum();
        let rows = self.batch.nodes.len()
            + self.batch.versions.len()
            + self.batch.passages.len()
            + self.batch.vectors.len()
            + self.batch.edges.len()
            + self.batch.mentions.len()
            + self.batch.state_changes.len()
            + self.batch.reviews.len()
            + self.batch.resolutions.len()
            + self.batch.redirects.len()
            + self.batch.erasures.len();
        texts
            .saturating_add(vectors)
            .saturating_add(rows.saturating_mul(256))
    }
}

/// The outcome of one committed operation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupCommitOutcome {
    /// The batch.
    pub batch_id: BatchId,
    /// The commit that made it visible.
    pub tx: Tx,
    /// Hash of that manifest.
    pub manifest_sha256: Sha256,
    /// The commit kind.
    pub kind: CommitKind,
    /// Whether the batch was already committed and this is its original
    /// outcome.
    pub idempotent_replay: bool,
    /// IDs assigned to the batch's local names.
    pub assigned: AssignedIds,
    /// The state hash of every version and edge whose state the batch set.
    pub state_hashes: Vec<StateHash>,
    /// State rows produced by triggers for the batch.
    pub triggered: u64,
    /// The WAL entry holding the batch's rows, when it was committed
    /// through the write-ahead log.
    pub wal_id: Option<SegmentId>,
    /// What a review request did; on a replay, its targets as they are now.
    pub reviews: Option<ReviewsOutcome>,
}

/// Flushes the write-ahead log when commits meet back-pressure (installed
/// by maintenance, which owns the flush procedure).
pub trait WalFlushHook: Send + Sync {
    /// Flushes enough of the write-ahead log for commits to proceed.
    fn flush(&self) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>>;

    /// Notified after a commit added a write-ahead log entry, with the new
    /// head; starts a background flush when the soft thresholds are met.
    fn wal_committed(&self, _head: &normadb_store::Manifest) {}
}

/// Limits of [`GroupCommitter`].
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct GroupConfig {
    /// Capacity of the ingress channel.
    pub queue_cap: usize,
    /// Most operations in one group.
    pub max_ops: usize,
    /// Most estimated bytes in one group.
    pub max_bytes: usize,
    /// Coalescing wait; `None` follows the head's `wal.group_coalesce_ms`.
    pub coalesce: Option<Duration>,
}

impl Default for GroupConfig {
    fn default() -> Self {
        Self {
            queue_cap: GROUP_QUEUE_CAP,
            max_ops: GROUP_MAX_OPS,
            max_bytes: GROUP_MAX_BYTES,
            coalesce: None,
        }
    }
}

type Reply = oneshot::Sender<Result<GroupCommitOutcome>>;

struct Request {
    op: GroupOp,
    bytes: usize,
    requeues: u32,
    reply: Reply,
}

struct PublishedGroup {
    replies: Vec<Reply>,
    results: Vec<Result<GroupCommitOutcome>>,
    commit: Option<crate::commit::wal_commit::Published>,
    answered: oneshot::Sender<()>,
}

fn is_full(pending: &VecDeque<Request>, config: &GroupConfig) -> bool {
    pending.len() >= config.max_ops
        || pending
            .iter()
            .fold(0usize, |b, r| b.saturating_add(r.bytes))
            >= config.max_bytes
}

fn fill(pending: &mut VecDeque<Request>, rx: &mut mpsc::Receiver<Request>, config: &GroupConfig) {
    while !is_full(pending, config) {
        match rx.try_recv() {
            Ok(r) => pending.push_back(r),
            Err(_) => break,
        }
    }
}

/// The group committer of one database; see the module documentation.
pub struct GroupCommitter {
    committer: Arc<Committer>,
    ingress: Option<mpsc::Sender<Request>>,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl std::fmt::Debug for GroupCommitter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GroupCommitter")
            .field("committer", &self.committer)
            .field("open", &self.ingress.is_some())
            .finish_non_exhaustive()
    }
}

fn closed() -> NormaError {
    NormaError::new(ErrorCode::Unavailable, "the group committer is shut down")
}

fn is_sibling_conflict(e: &NormaError) -> bool {
    e.code() == ErrorCode::Conflict
        && e.details()
            .iter()
            .any(|d| d.rule.as_deref() == Some(crate::commit::wal_commit::GROUP_CONFLICT_RULE))
}

fn is_backpressure(e: &NormaError) -> bool {
    e.code() == ErrorCode::Unavailable
        && e.details()
            .iter()
            .any(|d| d.rule.as_deref() == Some(crate::commit::wal_commit::BACKPRESSURE_RULE))
}

impl GroupCommitter {
    /// Starts the coordinator task on the current Tokio runtime with the
    /// default limits.
    #[must_use]
    pub fn new(committer: Arc<Committer>) -> Self {
        Self::with_config(committer, GroupConfig::default(), None)
    }

    /// Starts the coordinator task with `config`; `flush_hook` is called on
    /// back-pressure before a group is retried once.
    #[must_use]
    pub fn with_config(
        committer: Arc<Committer>,
        config: GroupConfig,
        flush_hook: Option<Arc<dyn WalFlushHook>>,
    ) -> Self {
        let (tx, rx) = mpsc::channel(config.queue_cap.max(1));
        if let Some(hook) = &flush_hook {
            committer.install_flush_hook(Arc::clone(hook));
        }
        let task = tokio::spawn(coordinate(Arc::clone(&committer), config, flush_hook, rx));
        Self {
            committer,
            ingress: Some(tx),
            task: Some(task),
        }
    }

    /// The committer.
    #[must_use]
    pub fn committer(&self) -> &Arc<Committer> {
        &self.committer
    }

    /// Submits one operation and waits for its own outcome.
    ///
    /// # Errors
    ///
    /// The operation's own error from [`Committer::commit_wal_group`], and
    /// `unavailable` when the group committer is shut down.
    pub async fn submit(&self, op: GroupOp) -> Result<GroupCommitOutcome> {
        let ingress = self.ingress.as_ref().ok_or_else(closed)?;
        let (reply, rx) = oneshot::channel();
        let bytes = op.estimated_bytes();
        ingress
            .send(Request {
                op,
                bytes,
                requeues: 0,
                reply,
            })
            .await
            .map_err(|_| closed())?;
        rx.await.map_err(|_| closed())?
    }

    /// Stops accepting operations, lets every queued one commit and waits
    /// for the coordinator to finish.
    pub async fn shutdown(mut self) {
        self.ingress = None;
        if let Some(task) = self.task.take() {
            if let Err(e) = task.await {
                tracing::warn!(error = %e, "the group commit coordinator failed");
            }
        }
    }
}

impl Drop for GroupCommitter {
    fn drop(&mut self) {
        self.ingress = None;
    }
}

async fn acknowledge(committer: &Committer, mut rx: mpsc::Receiver<PublishedGroup>) {
    while let Some(mut p) = rx.recv().await {
        committer.acknowledge(&mut p.results, p.commit).await;
        for (reply, result) in p.replies.into_iter().zip(p.results) {
            if reply.send(result).is_err() {
                tracing::debug!("a group commit caller went away");
            }
        }
        drop(p.answered);
    }
}

async fn coordinate(
    committer: Arc<Committer>,
    config: GroupConfig,
    flush_hook: Option<Arc<dyn WalFlushHook>>,
    rx: mpsc::Receiver<Request>,
) {
    let (acks, acks_rx) = mpsc::channel(GROUP_PIPELINE_DEPTH);
    tokio::join!(
        plan(&committer, config, flush_hook, rx, acks),
        acknowledge(&committer, acks_rx),
    );
}

async fn plan(
    committer: &Committer,
    config: GroupConfig,
    flush_hook: Option<Arc<dyn WalFlushHook>>,
    mut rx: mpsc::Receiver<Request>,
    acks: mpsc::Sender<PublishedGroup>,
) {
    let mut pending: VecDeque<Request> = VecDeque::new();
    let mut answered: Option<oneshot::Receiver<()>> = None;
    loop {
        if let Some(previous) = answered.take() {
            fill(&mut pending, &mut rx, &config);
            if !is_full(&pending, &config) {
                previous.await.unwrap_or(());
            }
        }
        if pending.is_empty() {
            match rx.recv().await {
                Some(r) => pending.push_back(r),
                None => break,
            }
            let wait = match config.coalesce {
                Some(d) => d,
                None => Duration::from_millis(u64::from(committer.group_coalesce_ms())),
            };
            if !wait.is_zero() {
                tokio::time::sleep(wait).await;
            }
        }
        for _ in 0..4 {
            fill(&mut pending, &mut rx, &config);
            if is_full(&pending, &config) {
                break;
            }
            tokio::task::yield_now().await;
        }
        fill(&mut pending, &mut rx, &config);
        let mut group: Vec<Request> = Vec::new();
        let mut bytes = 0usize;
        while let Some(r) = pending.pop_front() {
            if !group.is_empty()
                && (group.len() >= config.max_ops
                    || bytes.saturating_add(r.bytes) > config.max_bytes)
            {
                pending.push_front(r);
                break;
            }
            bytes = bytes.saturating_add(r.bytes);
            group.push(r);
        }
        let ops: Vec<GroupOp> = group.iter().map(|r| r.op.clone()).collect();
        let (mut results, mut commit) = Box::pin(committer.publish_wal_group(&ops)).await;
        if let Some(hook) = &flush_hook {
            if results
                .iter()
                .any(|r| r.as_ref().err().is_some_and(is_backpressure))
            {
                match hook.flush().await {
                    Ok(()) => (results, commit) = Box::pin(committer.publish_wal_group(&ops)).await,
                    Err(e) => tracing::warn!(error = %e, "back-pressure flush failed"),
                }
            }
        }
        let (answered_tx, answered_rx) = oneshot::channel();
        answered = Some(answered_rx);
        let mut published = PublishedGroup {
            replies: Vec::with_capacity(group.len()),
            results: Vec::with_capacity(group.len()),
            commit,
            answered: answered_tx,
        };
        let mut requeue = Vec::new();
        for (mut r, result) in group.into_iter().zip(results) {
            match result {
                Err(e) if is_sibling_conflict(&e) && r.requeues < GROUP_MAX_REQUEUES => {
                    r.requeues += 1;
                    requeue.push(r);
                }
                result => {
                    published.replies.push(r.reply);
                    published.results.push(result);
                }
            }
        }
        if acks.send(published).await.is_err() {
            tracing::warn!("the group commit acknowledger stopped; outcomes dropped");
        }
        for r in requeue.into_iter().rev() {
            pending.push_front(r);
        }
    }
}
