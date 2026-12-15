//! The fenced single committer (spec 03 §6.1, §7, §12).
//!
//! [`Committer`] processes commits one at a time under an async lock:
//!
//! * **Fencing.** [`Committer::start`] commits an `epoch` manifest with
//!   `writer.epoch = H.writer.epoch + 1`. Before every commit the head is
//!   reloaded; if its epoch is above ours the committer is fenced: it fails
//!   with `not_committer` now and on every later call.
//! * **ID reservation.** [`Committer::reserve_ids`] hands out IDs from a
//!   block made durable by a `reserve` commit that raised the `next` marks
//!   *before* any ID of the block was handed out. IDs of a block that is
//!   never used are lost, so IDs are never reused. IDs the committer uses
//!   itself inside a commit (trigger and rebuilt segment IDs, review IDs of
//!   `POST /reviews`) are drawn above the head's marks and made durable by
//!   that same commit's manifest.
//! * **Commit pipeline** (spec 03 §7): conflicts, validation, triggers, a
//!   second segment for trigger rows, cumulative state patches, change log,
//!   manifest create, view.
//! * **Head snapshot cache.** The committer keeps the [`CompactSnapshot`]
//!   of the head it last saw, keyed by `(tx, manifest hash)`. A commit on an
//!   unchanged head reuses it without reading any canonical table; after a
//!   commit of ours it becomes the commit's post-state; when the head moved
//!   by a few commits it is advanced in place with just the segments they
//!   added, read from the store one at a time, and a compaction remaps the
//!   compacted segments' entries in place
//!   ([`CompactSnapshot::remap_compacted_segments`]) from the output's rows
//!   alone. It is reloaded only after a broken or long jump, or a foreign
//!   writer epoch. No copy of the segments' rows is kept beside it.
//! * **Idempotency** (spec 08 §6.1, spec 03 §7.2): committing a `batch_id`
//!   that is already committed returns the original [`CommitOutcome`], also
//!   across restarts. The committer indexes every `batch_id` of the manifest
//!   log with its commit. A starting committer adopts the verified
//!   sharded checkpoint `_batches/` (or, on a database written before it,
//!   the legacy `_batches.json`) and reads only the manifests above it; the
//!   commit, hash, kind, added segments and trigger count of a hit are read
//!   from its manifest.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::Arc;

use bytes::Bytes;
use normadb_build::{
    load_segment_data, load_warm_snapshot, read_watermark, save_watermark, segment::load_wal_data,
    write_segment_to_store, AssignedIds, ChunkSpillStore, CommitRequest, CompactSnapshot, IdRange,
    IdReservation, LoadScope, PackAnalyzers, ReservationRequest, SegmentBuilder, SegmentData,
    SnapshotView, SpillConfig, StagedBatch, Watermark,
};
use normadb_store::{
    layout, CommitSummary, DatabaseStore, LexicalFieldStats, Manifest, NextIds, SegmentEntry,
    WalEntry, WriterInfo,
};
use normadb_types::{
    BatchId, CommitKind, DbId, ErrorCode, Identity, NormaError, Result, SegmentId, Sha256,
    TimestampUs, Tx,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::attrs::{AttrIndex, AttrIndexSpec};
use crate::changelog::{encode_change_log, put_change_log, write_view, ChangeEntry, ChangeLog};
use crate::conflict::{check_conflicts, is_retryable_conflict};
use crate::context::{marks_above, max_next, policy_of, Adjacency, AdjacencySpec};
use crate::idempotency::{check_replay, record_digests};
use crate::overlay::{evaluate, EvalRequest};
use crate::patches::write_patches;
use crate::validate::ValidationMode;
use crate::wal_commit::is_wal_flush_required;

/// How many IDs of each space a caller asks for (spec 03 §6.1).
pub type IdCountRequest = ReservationRequest;

/// Smallest block reserved per space when the pool runs low.
pub const RESERVE_BLOCK: ReservationRequest = ReservationRequest {
    node_id: 4096,
    version_id: 16_384,
    edge_id: 65_536,
    mention_id: 16_384,
    review_id: 4096,
    acl_set_id: 256,
    segment_id: 64,
};

/// How often [`Committer::stage_build_and_commit`] rebuilds after a
/// retryable conflict before giving up.
pub const MAX_BUILD_ATTEMPTS: usize = 8;

/// The result of a committed batch (spec 08 §6.1 batch status).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommitOutcome {
    /// The batch.
    pub batch_id: BatchId,
    /// The commit that made it visible.
    pub tx: Tx,
    /// Hash of that manifest.
    pub manifest_sha256: Sha256,
    /// The commit kind.
    pub kind: CommitKind,
    /// IDs assigned to the batch's local names.
    pub assigned: AssignedIds,
    /// State rows produced by triggers.
    pub triggered: u64,
    /// Segments the commit added.
    pub segments: Vec<SegmentId>,
}

/// Preconditions and idempotency data of
/// [`Committer::stage_build_and_commit_with`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StageOptions {
    /// Commit only while the head is this commit (`expected_head_tx`).
    pub expected_head_tx: Option<Tx>,
    /// The request digest recorded with the batch and compared when the
    /// batch is replayed.
    pub request_digest: Option<Sha256>,
}

impl StageOptions {
    /// Adds an `expected_head_tx` precondition.
    #[must_use]
    pub fn with_expected_head_tx(mut self, tx: Tx) -> Self {
        self.expected_head_tx = Some(tx);
        self
    }

    /// Records `digest` as the batch's request digest.
    #[must_use]
    pub fn with_request_digest(mut self, digest: Sha256) -> Self {
        self.request_digest = Some(digest);
        self
    }
}

#[cold]
#[inline(never)]
pub(crate) fn head_moved(head: Tx, expected: Tx) -> NormaError {
    let msg = format!("the head is tx {head}, expected {expected}");
    NormaError::with_details(
        ErrorCode::Conflict,
        msg.clone(),
        vec![normadb_types::ErrorDetail::rule("expected_head_tx", msg)],
    )
}

fn check_pinned_head(head: Tx, expected: Option<Tx>) -> Result<()> {
    match expected {
        Some(t) if t != head => Err(head_moved(head, t)),
        _ => Ok(()),
    }
}

#[derive(Clone, Copy, Debug)]
struct Pool {
    cursor: [u64; 7],
    limit: [u64; 7],
}

fn arr(n: &NextIds) -> [u64; 7] {
    [
        u64::from(n.node_id),
        n.version_id,
        n.edge_id,
        n.mention_id,
        n.review_id,
        u64::from(n.acl_set_id),
        n.segment_id,
    ]
}

fn req_arr(r: &ReservationRequest) -> [u64; 7] {
    [
        r.node_id,
        r.version_id,
        r.edge_id,
        r.mention_id,
        r.review_id,
        r.acl_set_id,
        r.segment_id,
    ]
}

fn from_arr(a: [u64; 7]) -> Result<NextIds> {
    let u32_of = |v: u64, what: &str| {
        u32::try_from(v)
            .map_err(|_| NormaError::invalid_request(format!("{what} mark exceeds u32")))
    };
    Ok(NextIds {
        node_id: u32_of(a[0], "node_id")?,
        version_id: a[1],
        edge_id: a[2],
        mention_id: a[3],
        review_id: a[4],
        acl_set_id: u32_of(a[5], "acl_set_id")?,
        segment_id: a[6],
    })
}

/// How many commits the head snapshot is advanced across before it is
/// loaded from the store instead.
pub const MAX_SNAPSHOT_CATCH_UP: u64 = 64;

/// How many batch outcomes a committer keeps in memory. An older batch is
/// still answered, from the manifest log through the batch index.
pub const MAX_CACHED_OUTCOMES: usize = 4_096;

#[derive(Debug)]
pub(crate) struct OutcomeCache<T = CommitOutcome> {
    entries: BTreeMap<String, CachedOutcome<T>>,
    order: BTreeMap<u64, String>,
    clock: u64,
}

#[derive(Debug)]
struct CachedOutcome<T> {
    outcome: T,
    digest: Option<Sha256>,
    used: u64,
}

impl<T> Default for OutcomeCache<T> {
    fn default() -> Self {
        Self {
            entries: BTreeMap::new(),
            order: BTreeMap::new(),
            clock: 0,
        }
    }
}

impl<T: Clone> OutcomeCache<T> {
    pub(crate) fn get(&mut self, batch_id: &str) -> Option<(T, Option<Sha256>)> {
        let e = self.entries.get_mut(batch_id)?;
        self.clock += 1;
        if let Some(key) = self.order.remove(&e.used) {
            self.order.insert(self.clock, key);
        }
        e.used = self.clock;
        Some((e.outcome.clone(), e.digest))
    }

    pub(crate) fn insert(&mut self, batch_id: String, outcome: T, digest: Option<Sha256>) {
        self.clock += 1;
        let entry = CachedOutcome {
            outcome,
            digest,
            used: self.clock,
        };
        if let Some(old) = self.entries.insert(batch_id.clone(), entry) {
            self.order.remove(&old.used);
        }
        self.order.insert(self.clock, batch_id);
        while self.entries.len() > MAX_CACHED_OUTCOMES {
            let Some((_, oldest)) = self.order.pop_first() else {
                break;
            };
            self.entries.remove(&oldest);
        }
    }
}

pub(crate) struct CompactedHead {
    snap: CompactSnapshot,
    adj: Option<Arc<Adjacency>>,
    attrs: Option<AttrIndex>,
}

impl CompactedHead {
    #[must_use]
    pub(crate) fn snapshot(&self) -> &CompactSnapshot {
        &self.snap
    }
}

async fn load_metadata(
    store: &DatabaseStore,
    entries: &[SegmentEntry],
) -> Result<Vec<(SegmentId, SegmentData)>> {
    let mut out = Vec::with_capacity(entries.len());
    for e in entries {
        out.push((
            e.id,
            load_segment_data(store, e, LoadScope::Metadata).await?,
        ));
    }
    Ok(out)
}

/// A commit leaves a map's batch delta unfolded while another holder still
/// shares its base (folding would copy the database), unless the delta has
/// reached this many entries.
pub(crate) const FOLD_DELTA_CAP: usize = 1 << 16;

/// The head snapshot the committer last saw.
#[derive(Clone, Debug)]
pub(crate) struct CachedSnapshot {
    pub(crate) tx: Tx,
    pub(crate) sha: Sha256,
    snap: Arc<CompactSnapshot>,
    /// The adjacency of `snap`, once built (kept up to date by commits of
    /// ours, built again after any other change of rows).
    adj: Option<Arc<Adjacency>>,
    /// The attribute index of `snap`, once built (kept up to date like
    /// `adj`, and built again when the pack's keys change).
    attrs: Option<Arc<AttrIndex>>,
}

impl CachedSnapshot {
    pub(crate) fn new(
        tx: Tx,
        sha: Sha256,
        snap: Arc<CompactSnapshot>,
        adj: Option<Arc<Adjacency>>,
        attrs: Option<Arc<AttrIndex>>,
    ) -> Self {
        Self {
            tx,
            sha,
            snap,
            adj,
            attrs,
        }
    }
}

/// A batch committed earlier, as recorded by the manifest log.
#[derive(Clone, Debug)]
pub(crate) struct PriorCommit {
    pub(crate) tx: Tx,
    pub(crate) sha: Sha256,
    pub(crate) kind: CommitKind,
    /// The segments the commit added, by ID (main first, then trigger).
    pub(crate) segments: Vec<SegmentEntry>,
    pub(crate) triggered: u64,
    /// The write-ahead log entry the commit added, if it went through it.
    pub(crate) wal: Option<WalEntry>,
    /// Trigger rows per batch of a write-ahead log commit.
    pub(crate) triggered_by_batch: BTreeMap<String, u64>,
    /// The request digest recorded per batch of the commit.
    pub(crate) request_digests: BTreeMap<String, Sha256>,
}

/// Every `batch_id` of the manifest log up to `scanned`, with its commit.
#[derive(Debug, Default)]
struct BatchHistory {
    /// Whether the persisted checkpoint was looked at.
    loaded: bool,
    scanned: u64,
    /// The `scanned` of the last checkpoint read or written (0: none).
    saved: u64,
    /// Manifests read to index the log, since this committer started.
    reads: u64,
    batches: BTreeMap<String, Tx>,
    /// Shards with a `batch_id` indexed since the last checkpoint.
    dirty: BTreeSet<String>,
    /// Every shard of the checkpoint.
    shards: BTreeSet<String>,
}

/// The legacy persisted form of a [`BatchHistory`], `_batches.json`
/// (spec 03 §7.2): read on a database written before the sharded index.
#[derive(Debug, Serialize, Deserialize)]
struct BatchIndexCheckpoint {
    format: u32,
    scanned: u64,
    sha256: Sha256,
    batches: BTreeMap<String, Tx>,
}

/// The format of `_batches.json`.
const BATCH_INDEX_FORMAT: u32 = 1;

/// The root of the sharded checkpoint, `_batches/_index.json`: the commit
/// every listed shard is complete up to, with its manifest hash.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct BatchShardIndex {
    format: u32,
    scanned: u64,
    sha256: Sha256,
    shards: BTreeSet<String>,
}

/// One shard of the checkpoint, `_batches/<shard>.json`.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct BatchShard {
    format: u32,
    shard: String,
    batches: BTreeMap<String, Tx>,
}

/// The format of `_batches/`.
const BATCH_SHARD_FORMAT: u32 = 2;

/// The `prev_drop_tx` of `m` (spec 03 §2): the last commit before it that
/// dropped a file its predecessor named, and the `prev_drop_tx` its own
/// successor will carry. `known` is the committer's record of its last
/// commit (`tx` and the `prev_drop_tx` of its successor); without a match,
/// the two manifests below `m` are read (usually from the manifest cache).
async fn drop_history(
    store: &DatabaseStore,
    known: Option<(Tx, Option<Tx>)>,
    m: &Manifest,
) -> Result<(Option<Tx>, Option<Tx>)> {
    let Some(prev_tx) = m.tx.get().checked_sub(1).and_then(Tx::new) else {
        return Ok((None, None));
    };
    let (prev, _) = store.read_manifest_arc(prev_tx).await?;
    let mine = match known {
        Some((t, d)) if t == prev_tx => d,
        _ => {
            let dropped = match prev_tx.get().checked_sub(1).and_then(Tx::new) {
                None => false,
                Some(pp) => {
                    let (before, _) = store.read_manifest_arc(pp).await?;
                    prev.drops_files_from(&before)
                }
            };
            Manifest::successor_prev_drop_tx(&prev, dropped)
        }
    };
    let next = if m.format == normadb_store::MANIFEST_FORMAT_V1 || m.drops_files_from(&prev) {
        Some(m.tx)
    } else {
        mine
    };
    Ok((mine, next))
}

/// How many newly indexed commits trigger a rewrite of the batch index
/// checkpoint.
const BATCH_INDEX_CHECKPOINT_EVERY: u64 = 256;

pub(crate) struct State {
    pub(crate) last_head: Option<(Tx, Sha256)>,
    pool: Option<Pool>,
    pub(crate) outcomes: OutcomeCache,
    pub(crate) wal_outcomes: OutcomeCache<crate::group::GroupCommitOutcome>,
    history: BatchHistory,
    /// The state at `last_head`, when known.
    pub(crate) cached_snapshot: Option<CachedSnapshot>,
    pub(crate) spill: Option<SpillRuntime>,
    /// For the last commit this committer made, its `tx` and the
    /// `prev_drop_tx` its successor carries.
    pub(crate) drop_chain: Option<(Tx, Option<Tx>)>,
    /// The least WAL ID this committer may still use: above every WAL key
    /// it uploaded without a winning manifest.
    pub(crate) wal_floor: u64,
    /// The analyzers of the last pack a WAL entry was built for.
    pub(crate) analyzers: Option<(Sha256, Arc<PackAnalyzers>)>,
}

#[derive(Debug)]
pub(crate) struct SpillRuntime {
    cfg: SpillConfig,
    store: Option<Arc<ChunkSpillStore>>,
    db_id: Option<DbId>,
    warm_tried: bool,
    pub(crate) since_watermark: u64,
    warm_loads: u64,
}

impl SpillRuntime {
    fn new(cfg: SpillConfig) -> Self {
        let since_watermark = cfg.watermark_every;
        Self {
            cfg,
            store: None,
            db_id: None,
            warm_tried: false,
            since_watermark,
            warm_loads: 0,
        }
    }
}

pub(crate) fn take_spill_fault(st: &State) -> Option<NormaError> {
    st.spill.as_ref()?.store.as_ref()?.take_fault()
}

/// The committer's main segment for a fact commit.
pub(crate) enum MainSegment {
    /// Built by a builder; validated as-is, rebuilt only for mention
    /// re-indexing.
    Built {
        entry: SegmentEntry,
        lexical: BTreeMap<String, LexicalFieldStats>,
    },
    /// Rows the committer produced itself (reviews, rollback, erase); the
    /// segment is built here. Rows must carry `tx = H + 1`.
    Fresh { data: SegmentData },
}

/// A commit that adds facts.
pub(crate) struct FactCommit {
    pub(crate) kind: CommitKind,
    pub(crate) batch_id: String,
    pub(crate) batches: Vec<BatchId>,
    pub(crate) main: MainSegment,
    pub(crate) mode: ValidationMode,
    pub(crate) reservation: Option<IdReservation>,
    pub(crate) added_counts: BTreeMap<String, u64>,
    pub(crate) state_change_count: u64,
    pub(crate) extra_summary: BTreeMap<String, Value>,
    pub(crate) cause: &'static str,
    pub(crate) extra_changes: Vec<ChangeEntry>,
    pub(crate) run_triggers: bool,
    /// Whether rows the committer produced go through the write-ahead log
    /// even when it is empty.
    pub(crate) wal: bool,
}

/// What a fact commit produced.
pub(crate) struct FactResult {
    pub(crate) manifest: Manifest,
    pub(crate) sha: Sha256,
    pub(crate) triggered: u64,
    pub(crate) segments: Vec<SegmentId>,
}

pub(crate) fn not_committer(epoch: u64) -> NormaError {
    NormaError::new(
        ErrorCode::NotCommitter,
        format!("this committer (epoch {epoch}) is fenced out by newer epoch"),
    )
}

pub(crate) fn add_stats(
    into: &mut BTreeMap<String, LexicalFieldStats>,
    delta: &BTreeMap<String, LexicalFieldStats>,
) {
    for (k, v) in delta {
        let e = into.entry(k.clone()).or_default();
        e.docs = e.docs.saturating_add(v.docs);
        e.total_len = e.total_len.saturating_add(v.total_len);
    }
}

/// An upper bound of the IDs a batch can consume.
#[must_use]
pub fn estimate_ids(batch: &StagedBatch) -> IdCountRequest {
    let n = |x: usize| u64::try_from(x).unwrap_or(u64::MAX);
    ReservationRequest {
        node_id: n(batch.nodes.len()),
        version_id: n(batch.versions.len()),
        edge_id: n(batch.edges.len()),
        mention_id: n(batch.mentions.len()),
        review_id: n(batch.reviews.len()),
        acl_set_id: n(batch.versions.len() + batch.edges.len() + batch.state_changes.len()),
        segment_id: 1,
    }
}

/// The single active committer of one database.
pub struct Committer {
    store: Arc<DatabaseStore>,
    writer_id: String,
    epoch: u64,
    fenced: AtomicBool,
    pub(crate) coalesce_ms: AtomicU32,
    state: tokio::sync::Mutex<State>,
}

impl std::fmt::Debug for Committer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Committer")
            .field("writer_id", &self.writer_id)
            .field("epoch", &self.epoch)
            .field("fenced", &self.fenced.load(Ordering::SeqCst))
            .finish_non_exhaustive()
    }
}

impl Committer {
    /// Takes over the committer role (spec 03 §12): commits an `epoch`
    /// manifest with the head's epoch plus one, retrying if another writer
    /// commits first.
    ///
    /// # Errors
    ///
    /// Store errors reading the head or committing the manifest, `conflict`
    /// when the log keeps moving for 16 attempts, and `invalid_request` on
    /// `tx` overflow.
    pub async fn start(store: Arc<DatabaseStore>, writer_id: impl Into<String>) -> Result<Self> {
        let writer_id = writer_id.into();
        for _ in 0..16 {
            let (head, sha) = store.read_head(None).await?;
            let epoch = head.writer.epoch + 1;
            let mut m = head.clone();
            m.tx = head
                .tx
                .checked_next()
                .ok_or_else(|| NormaError::invalid_request("tx overflow"))?;
            m.prev_sha256 = Some(sha);
            m.committed_at = TimestampUs(TimestampUs::now().0.max(head.committed_at.0));
            m.writer = WriterInfo {
                epoch,
                id: writer_id.clone(),
            };
            m.kind = CommitKind::Epoch;
            m.batches = Vec::new();
            m.summary = CommitSummary::default();
            m.format = normadb_store::MANIFEST_FORMAT;
            let (prev_drop_tx, next_drop_tx) = drop_history(&store, None, &m).await?;
            m.prev_drop_tx = prev_drop_tx;
            match store.commit_manifest(&m).await {
                Ok(Some(new_sha)) => {
                    if let Err(e) = write_view(&store, &m, new_sha).await {
                        tracing::warn!(tx = %m.tx, error = %e, "view write failed (commit is durable)");
                    }
                    tracing::info!(epoch, tx = %m.tx, writer = %writer_id, "committer started");
                    return Ok(Self {
                        store,
                        writer_id,
                        epoch,
                        fenced: AtomicBool::new(false),
                        coalesce_ms: AtomicU32::new(m.settings.wal.group_coalesce_ms),
                        state: tokio::sync::Mutex::new(State {
                            last_head: Some((m.tx, new_sha)),
                            pool: None,
                            outcomes: OutcomeCache::default(),
                            wal_outcomes: OutcomeCache::default(),
                            history: BatchHistory::default(),
                            cached_snapshot: None,
                            spill: None,
                            drop_chain: Some((m.tx, next_drop_tx)),
                            wal_floor: 0,
                            analyzers: None,
                        }),
                    });
                }
                Ok(None) => continue,
                Err(e) if e.code() == ErrorCode::NotCommitter => continue,
                Err(e) => return Err(e),
            }
        }
        Err(NormaError::new(
            ErrorCode::Conflict,
            "could not commit an epoch manifest: the log keeps moving",
        ))
    }

    /// Spills the sealed chunks of the cached head snapshot to `cfg.dir`
    /// once they exceed `cfg.ram_budget_bytes`, keeps a warm-restart
    /// watermark there, and tries a warm load on the first head load. Any
    /// mismatch or damage falls back to a load from the store.
    #[must_use]
    pub fn with_spill(mut self, cfg: SpillConfig) -> Self {
        self.state.get_mut().spill = Some(SpillRuntime::new(cfg));
        self
    }

    /// Saves the warm-restart watermark of the cached head snapshot now.
    /// Returns whether one was saved: `false` without a spill directory or
    /// a cached head.
    ///
    /// # Errors
    ///
    /// `unavailable` when the spill directory cannot be written.
    pub async fn save_spill_watermark(&self) -> Result<bool> {
        let mut st = self.state.lock().await;
        let State {
            spill,
            cached_snapshot,
            ..
        } = &mut *st;
        let (Some(rt), Some(c)) = (spill.as_mut(), cached_snapshot.as_mut()) else {
            return Ok(false);
        };
        let (Some(store), Some(db_id)) = (rt.store.clone(), rt.db_id) else {
            return Ok(false);
        };
        let mark = Watermark {
            db_id,
            tx: c.tx,
            manifest_sha256: c.sha,
        };
        let snap = Arc::clone(&c.snap);
        let (work, saved) = tokio::task::spawn_blocking(move || {
            let mut work = CompactSnapshot::clone(&snap);
            drop(snap);
            let saved = work
                .spill_all_chunks(&store)
                .and_then(|_| save_watermark(&store, &mark, &work));
            store.collect_garbage();
            (work, saved)
        })
        .await
        .map_err(|e| {
            NormaError::new(
                ErrorCode::Unavailable,
                format!("the watermark task failed: {e}"),
            )
        })?;
        c.snap = Arc::new(work);
        saved?;
        rt.since_watermark = 0;
        drop(st);
        Ok(true)
    }

    /// The store.
    #[must_use]
    pub fn store(&self) -> &Arc<DatabaseStore> {
        &self.store
    }

    /// This committer's epoch.
    #[must_use]
    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    /// This committer's writer ID.
    #[must_use]
    pub fn writer_id(&self) -> &str {
        &self.writer_id
    }

    /// Whether a newer epoch has fenced this committer out.
    #[must_use]
    pub fn is_fenced(&self) -> bool {
        self.fenced.load(Ordering::SeqCst)
    }

    /// The outcome of a batch this committer committed, if any. Batches
    /// committed before this committer started are answered by
    /// [`commit_request`](Self::commit_request) and
    /// [`stage_build_and_commit`](Self::stage_build_and_commit).
    pub async fn outcome(&self, batch_id: &BatchId) -> Option<CommitOutcome> {
        self.state
            .lock()
            .await
            .outcomes
            .get(batch_id.as_str())
            .map(|(o, _)| o)
    }

    pub(crate) async fn lock(&self) -> tokio::sync::MutexGuard<'_, State> {
        self.state.lock().await
    }

    pub(crate) fn fence(&self) {
        self.fenced.store(true, Ordering::SeqCst);
    }

    pub(crate) async fn drop_history_of(
        &self,
        st: &State,
        m: &Manifest,
    ) -> Result<(Option<Tx>, Option<Tx>)> {
        self.drop_history(st, m).await
    }

    pub(crate) async fn settle_snapshot(
        &self,
        st: &mut State,
        tx: Tx,
        sha: Sha256,
        snap: Arc<CompactSnapshot>,
    ) -> Arc<CompactSnapshot> {
        self.settle(st, tx, sha, snap).await
    }

    /// Reloads the head and enforces fencing (spec 03 §7 step 1, §12).
    pub(crate) async fn load_head(&self, st: &mut State) -> Result<(Manifest, Sha256)> {
        if self.is_fenced() {
            return Err(not_committer(self.epoch));
        }
        let (m, sha) = self.store.read_head(st.last_head).await?;
        if m.writer.epoch > self.epoch {
            self.fenced.store(true, Ordering::SeqCst);
            tracing::warn!(
                ours = self.epoch,
                theirs = m.writer.epoch,
                "fenced out by a newer committer"
            );
            return Err(not_committer(self.epoch));
        }
        st.last_head = Some((m.tx, sha));
        Ok((m, sha))
    }

    /// A successor of `head` with this committer's identity.
    pub(crate) fn successor(
        &self,
        head: &Manifest,
        head_sha: Sha256,
        kind: CommitKind,
    ) -> Result<Manifest> {
        let mut m = head.clone();
        m.tx = head
            .tx
            .checked_next()
            .ok_or_else(|| NormaError::invalid_request("tx overflow"))?;
        m.prev_sha256 = Some(head_sha);
        m.committed_at = TimestampUs(TimestampUs::now().0.max(head.committed_at.0));
        m.writer = WriterInfo {
            epoch: self.epoch,
            id: self.writer_id.clone(),
        };
        m.kind = kind;
        m.batches = Vec::new();
        m.summary = CommitSummary::default();
        m.format = normadb_store::MANIFEST_FORMAT;
        Ok(m)
    }

    /// Writes the change log (if any), creates the manifest and writes the
    /// view (spec 03 §7 steps 6–8).
    pub(crate) async fn finish_commit(
        &self,
        st: &mut State,
        m: &mut Manifest,
        log: Option<&ChangeLog>,
    ) -> Result<Sha256> {
        if let Some(fault) = take_spill_fault(st) {
            st.cached_snapshot = None;
            return Err(fault);
        }
        let (prev_drop_tx, next_drop_tx) = self.drop_history(st, m).await?;
        m.prev_drop_tx = prev_drop_tx;
        let m: &Manifest = m;
        let log_bytes = log
            .map(|log| encode_change_log(m.db_id, m.tx, log, m.settings.changelog_uris))
            .transpose()?;
        if let Some(bytes) = &log_bytes {
            put_change_log(&self.store, m.tx, bytes.clone()).await?;
        }
        match self.store.commit_manifest(m).await {
            Ok(Some(sha)) => {
                st.last_head = Some((m.tx, sha));
                st.drop_chain = Some((m.tx, next_drop_tx));
                if let Some(rt) = st.spill.as_mut() {
                    rt.since_watermark = rt.since_watermark.saturating_add(1);
                }
                roll_snapshot(st, m, sha);
                if let Err(e) = write_view(&self.store, m, sha).await {
                    tracing::warn!(tx = %m.tx, error = %e, "view write failed (commit is durable)");
                }
                if let Some(bytes) = log_bytes {
                    put_change_log(&self.store, m.tx, bytes).await?;
                }
                Ok(sha)
            }
            Ok(None) => {
                let (h, _) = self.store.read_head(None).await?;
                if h.writer.epoch > self.epoch {
                    self.fenced.store(true, Ordering::SeqCst);
                    return Err(not_committer(self.epoch));
                }
                Err(NormaError::with_details(
                    ErrorCode::Conflict,
                    format!("another writer committed tx {} first", m.tx),
                    vec![normadb_types::ErrorDetail::rule(
                        "stale_base",
                        "the head moved during the commit",
                    )],
                ))
            }
            Err(e) if e.code() == ErrorCode::NotCommitter => {
                self.fenced.store(true, Ordering::SeqCst);
                Err(e)
            }
            Err(e) => Err(e),
        }
    }

    async fn drop_history(&self, st: &State, m: &Manifest) -> Result<(Option<Tx>, Option<Tx>)> {
        drop_history(&self.store, st.drop_chain, m).await
    }

    /// The state at the current head, from the committer's snapshot cache
    /// (no canonical table is scanned when it is current).
    ///
    /// # Errors
    ///
    /// `not_committer` when fenced out, and store errors reading the head,
    /// the pack or segments.
    pub async fn snapshot(&self) -> Result<Arc<CompactSnapshot>> {
        let mut st = self.state.lock().await;
        let (head, sha) = self.load_head(&mut st).await?;
        let snap = self.head_snapshot(&mut st, &head, sha).await;
        drop(st);
        snap
    }

    /// The state at `head` (with hash `sha`), from the cached snapshot when
    /// possible: reused as-is when it is at `head`, advanced in place with
    /// the segments the intervening commits added when it is a few commits
    /// behind, and otherwise loaded from the store. The caller
    /// holds the lock and has loaded `head`.
    pub(crate) async fn head_snapshot(
        &self,
        st: &mut State,
        head: &Manifest,
        sha: Sha256,
    ) -> Result<Arc<CompactSnapshot>> {
        let pack = self.store.read_pack(&head.pack).await?;
        let policy = policy_of(&pack);
        if let Some(e) = take_spill_fault(st) {
            tracing::warn!(error = %e, "a spilled chunk failed to read; the head snapshot is rebuilt");
            st.cached_snapshot = None;
        }
        if st.cached_snapshot.is_none() {
            Box::pin(self.warm_start(st, head)).await;
        }
        if let Some(c) = &mut st.cached_snapshot {
            if c.tx == head.tx && c.sha == sha {
                if c.snap.supersession_policy() != &policy {
                    Arc::make_mut(&mut c.snap).set_supersession_policy(policy);
                }
                return Ok(Arc::clone(&c.snap));
            }
        }
        if let Some(c) = st.cached_snapshot.take() {
            if c.tx < head.tx && head.tx.get() - c.tx.get() <= MAX_SNAPSHOT_CATCH_UP {
                if let Some(mut c) = self.advance_snapshot(c, head, sha).await? {
                    if c.snap.supersession_policy() != &policy {
                        Arc::make_mut(&mut c.snap).set_supersession_policy(policy);
                    }
                    c.snap = Box::pin(self.settle(st, c.tx, c.sha, c.snap)).await;
                    let snap = Arc::clone(&c.snap);
                    st.cached_snapshot = Some(c);
                    return Ok(snap);
                }
            }
        }
        let snap = Arc::new(CompactSnapshot::load_with_policy(&self.store, head, policy).await?);
        let snap = Box::pin(self.settle(st, head.tx, sha, snap)).await;
        st.cached_snapshot = Some(CachedSnapshot {
            tx: head.tx,
            sha,
            snap: Arc::clone(&snap),
            adj: None,
            attrs: None,
        });
        tracing::debug!(tx = %head.tx, "head snapshot rebuilt");
        Ok(snap)
    }

    /// Opens the spill directory and installs the snapshot of its
    /// watermark as the cached head when it belongs to this database and
    /// to a commit of the log, then removes every chunk file it does not
    /// reference. Runs once; every failure leaves the cache empty.
    async fn warm_start(&self, st: &mut State, head: &Manifest) {
        let Some(rt) = st.spill.as_mut() else {
            return;
        };
        rt.db_id = Some(head.db_id);
        if rt.warm_tried {
            return;
        }
        rt.warm_tried = true;
        let cfg = rt.cfg.clone();
        let opened = tokio::task::spawn_blocking(move || {
            ChunkSpillStore::open(&cfg).map(|store| {
                let mark = read_watermark(store.dir());
                (store, mark)
            })
        })
        .await;
        let (store, mark) = match opened {
            Ok(Ok(found)) => found,
            Ok(Err(e)) => {
                tracing::warn!(error = %e, "spill directory unavailable; the head snapshot stays in RAM");
                return;
            }
            Err(e) => {
                tracing::warn!(error = %e, "the spill directory task failed");
                return;
            }
        };
        rt.store = Some(Arc::clone(&store));
        let mut warm = None;
        if let Some(mark) = mark.filter(|m| m.db_id == head.db_id && m.tx <= head.tx) {
            match self.store.read_manifest_arc(mark.tx).await {
                Ok((_, sha)) if sha == mark.manifest_sha256 => {
                    let loader = Arc::clone(&store);
                    match tokio::task::spawn_blocking(move || load_warm_snapshot(&loader, &mark))
                        .await
                    {
                        Ok(Ok(Some(snap))) => warm = Some((mark, snap)),
                        Ok(Ok(None)) => {}
                        Ok(Err(e)) => {
                            tracing::warn!(error = %e, "warm restart watermark unreadable");
                        }
                        Err(e) => tracing::warn!(error = %e, "the warm restart task failed"),
                    }
                }
                Ok(_) => tracing::debug!(tx = %mark.tx, "warm restart watermark is not on the log"),
                Err(e) => tracing::debug!(error = %e, "warm restart manifest unreadable"),
            }
        }
        let sweeper = Arc::clone(&store);
        match tokio::task::spawn_blocking(move || sweeper.sweep()).await {
            Ok(Ok(removed)) => tracing::debug!(removed, "stale spill files removed"),
            Ok(Err(e)) => tracing::warn!(error = %e, "stale spill files not removed"),
            Err(e) => tracing::warn!(error = %e, "the spill sweep task failed"),
        }
        if let Some((mark, snap)) = warm {
            rt.warm_loads += 1;
            rt.since_watermark = 0;
            st.cached_snapshot = Some(CachedSnapshot {
                tx: mark.tx,
                sha: mark.manifest_sha256,
                snap: Arc::new(snap),
                adj: None,
                attrs: None,
            });
            tracing::info!(tx = %mark.tx, "head snapshot warm-loaded from the spill directory");
        }
    }

    /// `snap` (the state at `tx`, hash `sha`) with its sealed chunks
    /// spilled past the RAM budget, saving the watermark when one is due.
    /// Spill failures keep chunks in RAM; `snap` itself is returned when
    /// no spill directory is open or the spill task fails.
    async fn settle(
        &self,
        st: &mut State,
        tx: Tx,
        sha: Sha256,
        snap: Arc<CompactSnapshot>,
    ) -> Arc<CompactSnapshot> {
        let Some(rt) = st.spill.as_mut() else {
            return snap;
        };
        let Some(store) = rt.store.clone() else {
            return snap;
        };
        let save = rt
            .db_id
            .filter(|_| rt.since_watermark >= rt.cfg.watermark_every)
            .map(|db_id| Watermark {
                db_id,
                tx,
                manifest_sha256: sha,
            });
        let shared = Arc::clone(&snap);
        let task = tokio::task::spawn_blocking(move || {
            let mut work = CompactSnapshot::clone(&shared);
            drop(shared);
            let spilled = match save {
                Some(_) => work.spill_all_chunks(&store),
                None => work.spill_sealed_chunks(&store),
            };
            let saved = save
                .filter(|_| spilled.is_ok())
                .map(|mark| save_watermark(&store, &mark, &work));
            store.collect_garbage();
            (work, spilled, saved)
        });
        match task.await {
            Ok((work, spilled, saved)) => {
                if let Err(e) = spilled {
                    tracing::warn!(error = %e, "sealed chunks not spilled");
                }
                match saved {
                    Some(Ok(_)) => rt.since_watermark = 0,
                    Some(Err(e)) => tracing::warn!(error = %e, "warm restart watermark not saved"),
                    None => {}
                }
                Arc::new(work)
            }
            Err(e) => {
                tracing::warn!(error = %e, "the spill task failed; the head snapshot stays in RAM");
                snap
            }
        }
    }

    /// Advances `c` to `head` across the commits in between, applying the
    /// segments each one added and remapping the segments a compaction
    /// replaced ([`CompactSnapshot::remap_compacted_segments`], from the
    /// output's rows only). `None` when that is not exact: a broken hash
    /// chain, a segment removed by anything but a compaction, or another
    /// writer epoch.
    async fn advance_snapshot(
        &self,
        mut c: CachedSnapshot,
        head: &Manifest,
        sha: Sha256,
    ) -> Result<Option<CachedSnapshot>> {
        let store = &*self.store;
        let (base, base_sha) = store.read_manifest_arc(c.tx).await?;
        if base_sha != c.sha {
            return Ok(None);
        }
        let mut live: BTreeSet<SegmentId> = base
            .segments
            .iter()
            .map(|s| s.id)
            .chain(base.wal.iter().map(|w| w.id))
            .collect();
        let mut prev_sha = c.sha;
        let snap = Arc::make_mut(&mut c.snap);
        for t in c.tx.get() + 1..=head.tx.get() {
            let tx = Tx::try_new(t)?;
            let (m, m_sha) = store.read_manifest_arc(tx).await?;
            if m.prev_sha256 != Some(prev_sha) || m.writer.epoch != self.epoch {
                return Ok(None);
            }
            let now: BTreeSet<SegmentId> = m
                .segments
                .iter()
                .map(|s| s.id)
                .chain(m.wal.iter().map(|w| w.id))
                .collect();
            let compaction = m.kind == CommitKind::Compaction;
            if !compaction && !live.is_subset(&now) {
                return Ok(None);
            }
            snap.advance_as_of(tx)?;
            let added: Vec<SegmentEntry> = m
                .segments
                .iter()
                .filter(|s| !live.contains(&s.id))
                .cloned()
                .collect();
            if compaction {
                let removed: BTreeSet<SegmentId> = live.difference(&now).copied().collect();
                let data = load_metadata(store, &added).await?;
                let rows: Vec<(SegmentId, &SegmentData)> =
                    data.iter().map(|(id, d)| (*id, d)).collect();
                snap.remap_compacted_segments(&removed, &rows);
            } else {
                for entry in &added {
                    snap.apply_segment_from_store(store, entry).await?;
                }
            }
            for w in m.wal.iter().filter(|w| !live.contains(&w.id)) {
                let data = load_wal_data(store, w).await?;
                snap.apply_segment_data(w.id, &data);
            }
            live = now;
            prev_sha = m_sha;
        }
        if prev_sha != sha {
            return Ok(None);
        }
        c.tx = head.tx;
        c.sha = sha;
        c.adj = None;
        c.attrs = None;
        tracing::debug!(tx = %head.tx, "head snapshot advanced");
        Ok(Some(c))
    }

    pub(crate) async fn compacted_head(
        &self,
        st: &mut State,
        head: &Manifest,
        sha: Sha256,
        tx: Tx,
        removed: &BTreeSet<SegmentId>,
        added: &[SegmentEntry],
    ) -> Result<CompactedHead> {
        let pre = self.head_snapshot(st, head, sha).await?;
        let data = load_metadata(&self.store, added).await?;
        let rows: Vec<(SegmentId, &SegmentData)> = data.iter().map(|(id, d)| (*id, d)).collect();
        let mut snap = CompactSnapshot::clone(&pre);
        snap.advance_as_of(tx)?;
        snap.remap_compacted_segments(removed, &rows);
        let (adj, attrs) = match st
            .cached_snapshot
            .as_ref()
            .filter(|c| Arc::ptr_eq(&c.snap, &pre))
        {
            Some(c) => {
                let segs: Vec<&SegmentData> = data.iter().map(|(_, d)| d).collect();
                let attrs = c.attrs.as_ref().map(|a| a.advanced(&*pre, &snap, &segs));
                (c.adj.clone(), attrs)
            }
            None => (None, None),
        };
        drop(pre);
        Ok(CompactedHead { snap, adj, attrs })
    }

    pub(crate) async fn install_compacted(
        &self,
        st: &mut State,
        tx: Tx,
        sha: Sha256,
        head: CompactedHead,
    ) {
        let CompactedHead {
            mut snap,
            adj,
            attrs,
        } = head;
        snap.fold_if_unshared(FOLD_DELTA_CAP);
        let snap = Box::pin(self.settle(st, tx, sha, Arc::new(snap))).await;
        let attrs = attrs.map(|mut a| {
            a.fold_if_unshared(FOLD_DELTA_CAP);
            Arc::new(a)
        });
        st.cached_snapshot = Some(CachedSnapshot {
            tx,
            sha,
            snap,
            adj,
            attrs,
        });
        tracing::debug!(tx = %tx, "head snapshot remapped across a compaction");
    }

    /// The commit of `batch_id` in the manifest log up to the current head,
    /// if any. The index starts from the verified checkpoint, catches up
    /// with the commits since the last look and is checkpointed again
    /// after its first catch-up and every
    /// [`BATCH_INDEX_CHECKPOINT_EVERY`] newly indexed commits.
    pub(crate) async fn prior_commit(
        &self,
        st: &mut State,
        batch_id: &str,
    ) -> Result<Option<PriorCommit>> {
        let (head_tx, _) = match st.last_head {
            Some(h) => h,
            None => {
                let (m, sha) = self.store.read_head(None).await?;
                (m.tx, sha)
            }
        };
        self.catch_up_batches(&mut st.history, head_tx).await?;
        let h = &st.history;
        if h.scanned > h.saved
            && (h.saved == 0 || h.scanned - h.saved >= BATCH_INDEX_CHECKPOINT_EVERY)
        {
            self.save_batch_index(&mut st.history).await;
        }
        let Some(tx) = st.history.batches.get(batch_id).copied() else {
            return Ok(None);
        };
        let (m, sha) = self.store.read_manifest_arc(tx).await?;
        if !m.batches.iter().any(|b| b.as_str() == batch_id) {
            return Err(NormaError::corrupt(format!(
                "the batch index places {batch_id} at tx {tx}, whose manifest does not list it"
            )));
        }
        Ok(Some(crate::wal_commit::prior_from_manifest(&m, sha)))
    }

    /// Indexes the manifest log up to `head_tx`: from the checkpoint on the
    /// first call when it verifies, then from where the last call stopped.
    async fn catch_up_batches(&self, h: &mut BatchHistory, head_tx: Tx) -> Result<()> {
        let store = &*self.store;
        if !h.loaded {
            h.loaded = true;
            if let Some((scanned, shards, batches)) = self.load_batch_shards(head_tx).await? {
                h.scanned = scanned;
                h.saved = scanned;
                h.shards = shards;
                h.batches = batches;
            } else if let Some(cp) = self.load_batch_index(head_tx).await? {
                h.scanned = cp.scanned;
                h.batches = cp.batches;
                h.dirty = h.batches.keys().map(|b| layout::batch_shard(b)).collect();
            }
        }
        while h.scanned < head_tx.get() {
            let t = h.scanned + 1;
            h.scanned = t;
            let tx = Tx::try_new(t)?;
            h.reads += 1;
            let m = match store.read_manifest_arc(tx).await {
                Ok((m, _)) => m,
                Err(e) if e.code() == ErrorCode::NotFound => continue,
                Err(e) => return Err(e),
            };
            if !matches!(
                m.kind,
                CommitKind::Ingest | CommitKind::State | CommitKind::Erase | CommitKind::Rollback
            ) {
                continue;
            }
            for b in &m.batches {
                if !h.batches.contains_key(b.as_str()) {
                    h.batches.insert(b.as_str().to_owned(), tx);
                    h.dirty.insert(layout::batch_shard(b.as_str()));
                }
            }
        }
        tracing::debug!(
            scanned = h.scanned,
            reads = h.reads,
            "batch index caught up"
        );
        Ok(())
    }

    /// The sharded checkpoint of the batch index (its `scanned`, shards and
    /// entries), when its root is readable and verifies against the log at
    /// or below `head_tx` and every shard it lists is readable. A shard may
    /// hold entries above `scanned` (written before a root that was never
    /// written): they are true, since manifests never change.
    async fn load_batch_shards(
        &self,
        head_tx: Tx,
    ) -> Result<Option<(u64, BTreeSet<String>, BTreeMap<String, Tx>)>> {
        let root = layout::batch_shard_path(layout::BATCH_SHARD_INDEX)?;
        let Some(bytes) = self.store.client().get_opt(&root).await? else {
            return Ok(None);
        };
        let ix: BatchShardIndex = match serde_json::from_slice(&bytes) {
            Ok(ix) => ix,
            Err(e) => {
                tracing::warn!(error = %e, "ignoring an unreadable batch index root");
                return Ok(None);
            }
        };
        if ix.format != BATCH_SHARD_FORMAT || ix.scanned > head_tx.get() {
            return Ok(None);
        }
        let Some(tx) = Tx::new(ix.scanned) else {
            return Ok(None);
        };
        match self.store.read_manifest_arc(tx).await {
            Ok((_, sha)) if sha == ix.sha256 => {}
            Ok(_) => return Ok(None),
            Err(e) if e.code() == ErrorCode::NotFound => return Ok(None),
            Err(e) => return Err(e),
        }
        let mut batches = BTreeMap::new();
        for shard in &ix.shards {
            let path = layout::batch_shard_path(shard)?;
            let Some(bytes) = self.store.client().get_opt(&path).await? else {
                tracing::warn!(shard = %shard, "ignoring a batch index with a missing shard");
                return Ok(None);
            };
            let s: BatchShard = match serde_json::from_slice(&bytes) {
                Ok(s) => s,
                Err(e) => {
                    tracing::warn!(shard = %shard, error = %e, "ignoring a batch index with an unreadable shard");
                    return Ok(None);
                }
            };
            if s.format != BATCH_SHARD_FORMAT || s.shard != *shard {
                return Ok(None);
            }
            batches.extend(s.batches);
        }
        Ok(Some((ix.scanned, ix.shards, batches)))
    }

    /// The legacy checkpoint `_batches.json`, when it is readable and
    /// verifies against the log at or below `head_tx`.
    async fn load_batch_index(&self, head_tx: Tx) -> Result<Option<BatchIndexCheckpoint>> {
        let Some(bytes) = self.store.client().get_opt(layout::BATCH_INDEX).await? else {
            return Ok(None);
        };
        let cp: BatchIndexCheckpoint = match serde_json::from_slice(&bytes) {
            Ok(cp) => cp,
            Err(e) => {
                tracing::warn!(error = %e, "ignoring an unreadable batch index checkpoint");
                return Ok(None);
            }
        };
        if cp.format != BATCH_INDEX_FORMAT || cp.scanned > head_tx.get() {
            return Ok(None);
        }
        let Some(tx) = Tx::new(cp.scanned) else {
            return Ok(None);
        };
        match self.store.read_manifest_arc(tx).await {
            Ok((_, sha)) if sha == cp.sha256 => Ok(Some(cp)),
            Ok(_) => Ok(None),
            Err(e) if e.code() == ErrorCode::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Writes the checkpoint of `h`, best-effort: a failure only costs a
    /// later committer more reads. Only the shards that gained entries since
    /// the last checkpoint are rewritten, then the root.
    async fn save_batch_index(&self, h: &mut BatchHistory) {
        let Some(tx) = Tx::new(h.scanned) else {
            return;
        };
        let written: Result<()> = async {
            let (_, sha256) = self.store.read_manifest_arc(tx).await?;
            let mut by_shard: BTreeMap<String, BTreeMap<String, Tx>> = h
                .dirty
                .iter()
                .map(|s| (s.clone(), BTreeMap::new()))
                .collect();
            for (b, t) in &h.batches {
                if let Some(m) = by_shard.get_mut(&layout::batch_shard(b)) {
                    m.insert(b.clone(), *t);
                }
            }
            for (shard, batches) in by_shard {
                let record = BatchShard {
                    format: BATCH_SHARD_FORMAT,
                    shard,
                    batches,
                };
                let bytes = serde_json::to_vec(&record).map_err(|e| {
                    NormaError::invalid_request(format!("encoding a batch index shard: {e}"))
                })?;
                self.store
                    .client()
                    .put_overwrite(
                        &layout::batch_shard_path(&record.shard)?,
                        Bytes::from(bytes),
                    )
                    .await?;
            }
            let mut shards = h.shards.clone();
            shards.extend(h.dirty.iter().cloned());
            let root = BatchShardIndex {
                format: BATCH_SHARD_FORMAT,
                scanned: h.scanned,
                sha256,
                shards,
            };
            let bytes = serde_json::to_vec(&root).map_err(|e| {
                NormaError::invalid_request(format!("encoding the batch index root: {e}"))
            })?;
            self.store
                .client()
                .put_overwrite(
                    &layout::batch_shard_path(layout::BATCH_SHARD_INDEX)?,
                    Bytes::from(bytes),
                )
                .await
        }
        .await;
        match written {
            Ok(()) => {
                h.saved = h.scanned;
                let dirty = std::mem::take(&mut h.dirty);
                h.shards.extend(dirty);
            }
            Err(e) => tracing::warn!(error = %e, "batch index checkpoint not written"),
        }
    }

    /// The outcome of a batch that is already committed, if it is: from
    /// this committer's own record, or reconstructed from the manifest log.
    /// The assigned IDs are recovered from `source` and the committed main
    /// segment.
    async fn committed_outcome(
        &self,
        st: &mut State,
        batch_id: &BatchId,
        source: AssignedSource<'_>,
        digest: Option<&Sha256>,
    ) -> Result<Option<CommitOutcome>> {
        if let Some((o, recorded)) = st.outcomes.get(batch_id.as_str()) {
            check_replay(batch_id.as_str(), recorded.as_ref(), digest)?;
            return Ok(Some(o));
        }
        let Some(p) = self.prior_commit(st, batch_id.as_str()).await? else {
            return Ok(None);
        };
        let recorded = p.request_digests.get(batch_id.as_str()).copied();
        check_replay(batch_id.as_str(), recorded.as_ref(), digest)?;
        let wal_data = match &p.wal {
            Some(w) => Some(load_wal_data(&self.store, w).await?),
            None => None,
        };
        let assigned = match (source, p.segments.first()) {
            (AssignedSource::Batch(b), _) if wal_data.is_some() => wal_data
                .as_ref()
                .map(|d| crate::wal_commit::recover_assigned_wal(b, d))
                .unwrap_or_default(),
            (AssignedSource::Request { assigned, .. }, _) if wal_data.is_some() => assigned.clone(),
            (AssignedSource::Request { assigned, segment }, Some(main)) => {
                remap_assigned(&self.store, assigned, segment, main).await
            }
            (AssignedSource::Batch(b), Some(main)) => recover_assigned(&self.store, b, main).await,
            (AssignedSource::Request { assigned, .. }, None) => assigned.clone(),
            (AssignedSource::Batch(_), None) => AssignedIds::default(),
        };
        let outcome = CommitOutcome {
            batch_id: batch_id.clone(),
            tx: p.tx,
            manifest_sha256: p.sha,
            kind: p.kind,
            assigned,
            triggered: match &p.wal {
                Some(_) => p
                    .triggered_by_batch
                    .get(batch_id.as_str())
                    .copied()
                    .unwrap_or(0),
                None => p.triggered,
            },
            segments: p.segments.iter().map(|s| s.id).collect(),
        };
        tracing::debug!(batch = %batch_id, tx = %p.tx, "batch already committed");
        st.outcomes
            .insert(batch_id.as_str().to_owned(), outcome.clone(), recorded);
        Ok(Some(outcome))
    }

    /// Reserves IDs for a build (spec 03 §6.1). When the durable block runs
    /// low in any space, a `reserve` commit raises the marks first.
    ///
    /// # Errors
    ///
    /// `not_committer` when fenced out, `invalid_request` when a mark would
    /// overflow, and the errors of the `reserve` commit.
    pub async fn reserve_ids(&self, request: IdCountRequest) -> Result<IdReservation> {
        Ok(self.reserve_ids_pinned(request, None).await?.0)
    }

    async fn reserve_ids_pinned(
        &self,
        request: IdCountRequest,
        mut pin: Option<Tx>,
    ) -> Result<(IdReservation, Option<Tx>)> {
        let mut st = self.state.lock().await;
        let (head, sha) = self.load_head(&mut st).await?;
        check_pinned_head(head.tx, pin)?;
        let head_next = arr(&head.next);
        let want = req_arr(&request);
        let block = req_arr(&RESERVE_BLOCK);
        let mut pool = st.pool.unwrap_or(Pool {
            cursor: head_next,
            limit: head_next,
        });
        for (k, &h) in head_next.iter().enumerate() {
            if pool.limit[k] > h || pool.cursor[k] > pool.limit[k] {
                pool.cursor[k] = h;
                pool.limit[k] = h;
            }
        }
        let short: Vec<usize> = (0..7)
            .filter(|&k| pool.cursor[k].saturating_add(want[k]) > pool.limit[k])
            .collect();
        if !short.is_empty() {
            let mut raised = head_next;
            for &k in &short {
                pool.cursor[k] = head_next[k];
                raised[k] = head_next[k]
                    .checked_add(want[k].max(block[k]))
                    .ok_or_else(|| NormaError::invalid_request("ID mark overflow"))?;
                pool.limit[k] = raised[k];
            }
            let mut m = self.successor(&head, sha, CommitKind::Reserve)?;
            m.next = from_arr(raised)?;
            self.finish_commit(&mut st, &mut m, None).await?;
            tracing::debug!(tx = %m.tx, "reserved a new ID block");
            pin = pin.map(|_| m.tx);
        }
        let range = |k: usize| IdRange {
            start: pool.cursor[k],
            end: pool.cursor[k] + want[k],
        };
        let r = IdReservation {
            node_id: range(0),
            version_id: range(1),
            edge_id: range(2),
            mention_id: range(3),
            review_id: range(4),
            acl_set_id: range(5),
            segment_id: range(6),
        };
        for (c, w) in pool.cursor.iter_mut().zip(want) {
            *c += w;
        }
        st.pool = Some(pool);
        drop(st);
        Ok((r, pin))
    }

    /// Commits a builder's request (spec 03 §7). A `batch_id` that is
    /// already committed (by this committer or, before a restart, by an
    /// earlier one) returns its original outcome without a new commit.
    ///
    /// # Errors
    ///
    /// `not_committer` when fenced out, `conflict` (see
    /// [`is_retryable_conflict`]) when the request conflicts with the head,
    /// `invariant_violation` when validation fails, and store errors.
    pub async fn commit_request(&self, req: CommitRequest) -> Result<CommitOutcome> {
        Box::pin(self.commit_request_with(req, StageOptions::default())).await
    }

    async fn commit_request_with(
        &self,
        req: CommitRequest,
        opts: StageOptions,
    ) -> Result<CommitOutcome> {
        let digest = opts.request_digest.as_ref();
        let mut st = self.state.lock().await;
        if let Some((o, recorded)) = st.outcomes.get(req.batch_id.as_str()) {
            check_replay(req.batch_id.as_str(), recorded.as_ref(), digest)?;
            return Ok(o);
        }
        let (head, sha) = self.load_head(&mut st).await?;
        let source = AssignedSource::Request {
            assigned: &req.assigned,
            segment: &req.segment,
        };
        if let Some(o) = self
            .committed_outcome(&mut st, &req.batch_id, source, digest)
            .await?
        {
            return Ok(o);
        }
        check_pinned_head(head.tx, opts.expected_head_tx)?;
        let pack = self.store.read_pack(&head.pack).await?;
        let pre = self.head_snapshot(&mut st, &head, sha).await?;
        check_conflicts(&self.store, &req, &head, &*pre, &pack).await?;
        drop(pre);
        let mut extra_summary = BTreeMap::new();
        if !req.immediate_erasures.is_empty() {
            extra_summary.insert(
                "immediate_erasures".to_owned(),
                serde_json::json!(req
                    .immediate_erasures
                    .iter()
                    .map(
                        |(t, id)| serde_json::json!({"type": crate::target_type_name(*t), "id": id})
                    )
                    .collect::<Vec<_>>()),
            );
        }
        record_digests(
            &mut extra_summary,
            digest.map(|d| (req.batch_id.as_str(), d)),
        );
        let fc = FactCommit {
            kind: req.kind,
            batch_id: req.batch_id.as_str().to_owned(),
            batches: vec![req.batch_id.clone()],
            main: MainSegment::Built {
                entry: req.segment,
                lexical: req.lexical_stats_delta,
            },
            mode: ValidationMode::Full,
            reservation: Some(req.reservation),
            added_counts: req.added_counts,
            state_change_count: req.state_change_count,
            extra_summary,
            cause: "request",
            extra_changes: Vec::new(),
            run_triggers: true,
            wal: false,
        };
        let r = Box::pin(self.commit_facts(&mut st, &head, sha, fc)).await?;
        let key = req.batch_id.as_str().to_owned();
        let outcome = CommitOutcome {
            batch_id: req.batch_id,
            tx: r.manifest.tx,
            manifest_sha256: r.sha,
            kind: r.manifest.kind,
            assigned: req.assigned,
            triggered: r.triggered,
            segments: r.segments,
        };
        st.outcomes
            .insert(key, outcome.clone(), opts.request_digest);
        drop(st);
        Ok(outcome)
    }

    /// Reserves IDs, builds `batch` on the head and commits it, rebuilding
    /// on the new head after a retryable conflict (up to
    /// [`MAX_BUILD_ATTEMPTS`] times). Each attempt uses a fresh reservation;
    /// unused IDs of a failed attempt are lost, never reused. The build uses
    /// the committer's head snapshot, so no canonical table is scanned.
    ///
    /// A batch that is already committed (also before a restart) returns
    /// its original outcome, with the assigned IDs recovered from `batch`
    /// and the committed segment.
    ///
    /// # Errors
    ///
    /// The errors of [`reserve_ids`](Self::reserve_ids), of the build and of
    /// [`commit_request`](Self::commit_request); the last retryable
    /// `conflict` once [`MAX_BUILD_ATTEMPTS`] attempts are exhausted.
    pub async fn stage_build_and_commit(
        &self,
        batch: &StagedBatch,
        identity: &Identity,
    ) -> Result<CommitOutcome> {
        Box::pin(self.stage_build_and_commit_with(batch, identity, StageOptions::default())).await
    }

    /// [`stage_build_and_commit`](Self::stage_build_and_commit) under
    /// `opts`: with `expected_head_tx`, every attempt builds on that head
    /// and the commit is refused once the head has moved, atomically with
    /// the commit (a `reserve` commit written for the build's own IDs moves
    /// the pin along); a `request_digest` is recorded with the batch, and a
    /// replay of an already committed batch whose recorded digest differs
    /// is refused.
    ///
    /// # Errors
    ///
    /// The errors of [`stage_build_and_commit`](Self::stage_build_and_commit);
    /// `conflict` with rule `expected_head_tx` when the head is not
    /// `expected_head_tx`, and with rule
    /// [`IDEMPOTENCY_MISMATCH_RULE`](crate::IDEMPOTENCY_MISMATCH_RULE) when
    /// the batch was committed with another request digest.
    pub async fn stage_build_and_commit_with(
        &self,
        batch: &StagedBatch,
        identity: &Identity,
        mut opts: StageOptions,
    ) -> Result<CommitOutcome> {
        let digest = opts.request_digest.as_ref();
        {
            let mut st = self.state.lock().await;
            if let Some((o, recorded)) = st.outcomes.get(batch.meta.batch_id.as_str()) {
                check_replay(batch.meta.batch_id.as_str(), recorded.as_ref(), digest)?;
                return Ok(o);
            }
            self.load_head(&mut st).await?;
            let source = AssignedSource::Batch(batch);
            if let Some(o) = self
                .committed_outcome(&mut st, &batch.meta.batch_id, source, digest)
                .await?
            {
                return Ok(o);
            }
            drop(st);
        }
        let mut last = None;
        for attempt in 0..MAX_BUILD_ATTEMPTS {
            let wal_head = {
                let mut st = self.state.lock().await;
                let (head, _) = self.load_head(&mut st).await?;
                drop(st);
                !head.wal.is_empty()
            };
            if wal_head {
                return self.stage_through_wal(batch, identity, opts).await;
            }
            let (reservation, pin) = self
                .reserve_ids_pinned(estimate_ids(batch), opts.expected_head_tx)
                .await?;
            opts.expected_head_tx = pin;
            let (head, snapshot) = {
                let mut st = self.state.lock().await;
                let (head, sha) = self.load_head(&mut st).await?;
                let snap = self.head_snapshot(&mut st, &head, sha).await?;
                drop(st);
                (head, snap)
            };
            check_pinned_head(head.tx, opts.expected_head_tx)?;
            let target = head
                .tx
                .checked_next()
                .ok_or_else(|| NormaError::invalid_request("tx overflow"))?;
            let req = Box::pin(SegmentBuilder::new().build_batch_with_snapshot(
                &self.store,
                batch,
                head.tx,
                target,
                reservation,
                identity,
                &snapshot,
            ))
            .await?;
            drop(snapshot);
            match Box::pin(self.commit_request_with(req, opts)).await {
                Ok(o) => return Ok(o),
                Err(e) if is_wal_flush_required(&e) => {
                    return self.stage_through_wal(batch, identity, opts).await;
                }
                Err(e) if is_retryable_conflict(&e) => {
                    tracing::debug!(attempt, error = %e, "rebuilding after a conflict");
                    last = Some(e);
                }
                Err(e) => return Err(e),
            }
        }
        Err(last
            .unwrap_or_else(|| NormaError::new(ErrorCode::Conflict, "commit attempts exhausted")))
    }

    async fn stage_through_wal(
        &self,
        batch: &StagedBatch,
        identity: &Identity,
        opts: StageOptions,
    ) -> Result<CommitOutcome> {
        let mut op = crate::group::GroupOp::new(batch.clone(), identity.clone());
        op.expected_head_tx = opts.expected_head_tx;
        op.request_digest = opts.request_digest;
        let o = Box::pin(self.commit_wal_batch(op)).await?;
        Ok(CommitOutcome {
            batch_id: o.batch_id,
            tx: o.tx,
            manifest_sha256: o.manifest_sha256,
            kind: o.kind,
            assigned: o.assigned,
            triggered: o.triggered,
            segments: Vec::new(),
        })
    }

    /// The commit pipeline for fact commits (spec 03 §7 steps 3–8). The
    /// caller holds the lock, has loaded `head` and checked conflicts.
    /// Steps 3–5 run in memory ([`evaluate`]); this writes what they built,
    /// the change log and the manifest.
    pub(crate) async fn commit_facts(
        &self,
        st: &mut State,
        head: &Manifest,
        head_sha: Sha256,
        fc: FactCommit,
    ) -> Result<FactResult> {
        if matches!(fc.main, MainSegment::Fresh { .. }) && (fc.wal || !head.wal.is_empty()) {
            return Box::pin(self.commit_fresh_wal(st, head, head_sha, fc)).await;
        }
        let store = &*self.store;
        let pack = store.read_pack(&head.pack).await?;
        let pre = self.head_snapshot(st, head, head_sha).await?;
        let pre_adj = head_adjacency(st, &pre, &AdjacencySpec::from_pack(&pack));
        let pre_attrs = head_attrs(st, &pre, &AttrIndexSpec::from_pack(&pack));
        let ev = evaluate(
            store,
            EvalRequest {
                pack: &pack,
                head,
                pre: &pre,
                pre_adj: &pre_adj,
                pre_attrs: &pre_attrs,
                main: fc.main,
                mode: fc.mode,
                reservation: fc.reservation.as_ref(),
                batch_id: &fc.batch_id,
                run_triggers: fc.run_triggers,
            },
        )
        .await?;
        drop((pre, pre_adj, pre_attrs));
        let tx = ev.tx;

        let main_entry = match (ev.main_entry, &ev.main_sidecars) {
            (_, Some(sidecars)) => {
                write_segment_to_store(
                    store,
                    head.db_id,
                    0,
                    tx,
                    tx,
                    ev.main_id,
                    head.layout_epoch,
                    &ev.main_data,
                    sidecars,
                    &pack,
                )
                .await?
            }
            (Some(entry), None) => entry,
            (None, None) => return Err(NormaError::invalid_request("missing segment")),
        };
        let main_sorted = ev.main_data;
        let mut trig_seg: Option<(SegmentEntry, SegmentData)> = None;
        if let Some(t) = ev.trigger {
            let entry = write_segment_to_store(
                store,
                head.db_id,
                0,
                tx,
                tx,
                t.id,
                head.layout_epoch,
                &t.data,
                &t.sidecars,
                &pack,
            )
            .await?;
            trig_seg = Some((entry, t.data));
        }
        let main_id = main_entry.id;
        let mut segments = Vec::with_capacity(head.segments.len() + 2);
        segments.extend_from_slice(&head.segments);
        segments.push(main_entry);
        if let Some((e, _)) = &trig_seg {
            segments.push(e.clone());
        }
        segments.sort_by_key(|s| s.id);
        write_patches(store, &mut segments, ev.patches, tx).await?;

        let post = ev.post;
        let trig = ev.trig;
        let reindex_causes: BTreeMap<u64, &String> = trig
            .reindexed
            .iter()
            .map(|(r, c)| (r.edge_id.get(), c))
            .collect();
        let mut log = ChangeLog::default();
        log.record_segment(&main_sorted, &post, &fc.batch_id, fc.cause);
        for e in &mut log.entries {
            if e.op == "state" && e.entity == "edge" {
                if let Some(c) = reindex_causes.get(&e.id) {
                    e.cause.clone_from(c);
                }
            }
        }
        for (r, cause) in &trig.version_states {
            let uri = post
                .version_content(r.version_id)
                .and_then(|v| post.node(v.node_id))
                .map(|n| n.row.uri.clone());
            log.push(
                "state",
                "version",
                r.version_id.get(),
                uri,
                &fc.batch_id,
                cause,
            );
        }
        for (r, cause) in &trig.edge_states {
            let uri = post
                .edge_content(r.edge_id)
                .and_then(|e| post.node(e.src_node))
                .map(|n| n.row.uri.clone());
            log.push("state", "edge", r.edge_id.get(), uri, &fc.batch_id, cause);
        }
        log.entries.extend(fc.extra_changes);

        let mut m = self.successor(head, head_sha, fc.kind)?;
        m.batches = fc.batches;
        let mut next = max_next(&head.next, &ev.ids.next);
        next = max_next(&next, &marks_above(&main_sorted, main_id));
        if let Some((e, d)) = &trig_seg {
            next = max_next(&next, &marks_above(d, e.id));
        }
        m.next = next;
        m.segments = segments;
        add_stats(&mut m.lexical_stats, &ev.lexical);
        let triggered = trig.triggered_count();
        m.summary = CommitSummary {
            added: fc.added_counts,
            state_changes: fc.state_change_count,
            triggered,
            extra: fc.extra_summary,
        };
        if !trig.fired.is_empty() {
            m.summary.extra.insert(
                "triggers".to_owned(),
                serde_json::json!(trig
                    .fired
                    .iter()
                    .map(|(n, c)| serde_json::json!({"name": n, "targets": c}))
                    .collect::<Vec<_>>()),
            );
        }
        let fact = matches!(
            m.kind,
            CommitKind::Ingest | CommitKind::State | CommitKind::Erase | CommitKind::Rollback
        );
        let sha = self
            .finish_commit(st, &mut m, if fact { Some(&log) } else { None })
            .await?;
        let mut post = post;
        post.fold_if_unshared(FOLD_DELTA_CAP);
        let post = Box::pin(self.settle(st, m.tx, sha, Arc::new(post))).await;
        let mut adj = ev.adj;
        adj.fold();
        let mut attrs = ev.attrs;
        attrs.fold_if_unshared(FOLD_DELTA_CAP);
        st.cached_snapshot = Some(CachedSnapshot {
            tx: m.tx,
            sha,
            snap: post,
            adj: Some(Arc::new(adj)),
            attrs: Some(Arc::new(attrs)),
        });
        let mut segs = Vec::with_capacity(2);
        segs.push(main_id);
        segs.extend(trig_seg.as_ref().map(|(e, _)| e.id));
        tracing::info!(tx = %m.tx, kind = ?m.kind, triggered, "committed");
        Ok(FactResult {
            manifest: m,
            sha,
            triggered,
            segments: segs,
        })
    }
}

/// The adjacency of `snap` for the pairs of `spec`, the snapshot
/// [`Committer::head_snapshot`] just returned: cached with it, and built
/// (O(database)) only when missing or built for other pairs.
pub(crate) fn head_adjacency(
    st: &mut State,
    snap: &Arc<CompactSnapshot>,
    spec: &AdjacencySpec,
) -> Arc<Adjacency> {
    match &mut st.cached_snapshot {
        Some(c) if Arc::ptr_eq(&c.snap, snap) => {
            if let Some(a) = c.adj.as_ref().filter(|a| a.spec() == spec) {
                return Arc::clone(a);
            }
            let a = Arc::new(Adjacency::build(&**snap, spec.clone()));
            c.adj = Some(Arc::clone(&a));
            a
        }
        _ => Arc::new(Adjacency::build(&**snap, spec.clone())),
    }
}

/// The attribute index of `snap` for the keys of `spec`, the snapshot
/// [`Committer::head_snapshot`] just returned: cached with it, and built
/// (O(database)) only when missing or built for other keys.
pub(crate) fn head_attrs(
    st: &mut State,
    snap: &Arc<CompactSnapshot>,
    spec: &AttrIndexSpec,
) -> Arc<AttrIndex> {
    match &mut st.cached_snapshot {
        Some(c) if Arc::ptr_eq(&c.snap, snap) => {
            if let Some(a) = c.attrs.as_ref().filter(|a| a.spec() == spec) {
                return Arc::clone(a);
            }
            let a = Arc::new(AttrIndex::build(spec.clone(), &**snap));
            c.attrs = Some(Arc::clone(&a));
            a
        }
        _ => Arc::new(AttrIndex::build(spec.clone(), &**snap)),
    }
}

/// Keeps the cached snapshot in step with a commit `m` (hash `sha`) that
/// adds no facts (`reserve`, `settings`, `pack`, `epoch`): only `as_of`
/// moves. Any other commit takes it out: a fact commit installs its own
/// post-state afterwards, and a compaction the remapped one
/// ([`Committer::install_compacted`]), so neither reloads the database.
fn roll_snapshot(st: &mut State, m: &Manifest, sha: Sha256) {
    let Some(mut c) = st.cached_snapshot.take() else {
        return;
    };
    let follows = c.tx.checked_next() == Some(m.tx) && m.prev_sha256 == Some(c.sha);
    let rows_unchanged = matches!(
        m.kind,
        CommitKind::Reserve | CommitKind::Settings | CommitKind::Pack | CommitKind::Epoch
    );
    if follows && rows_unchanged && Arc::make_mut(&mut c.snap).advance_as_of(m.tx).is_ok() {
        c.tx = m.tx;
        c.sha = sha;
        st.cached_snapshot = Some(c);
    }
}

/// Where the assigned IDs of an already committed batch are recovered from.
#[derive(Clone, Copy)]
enum AssignedSource<'a> {
    /// A commit request: its IDs, from its own build of the batch.
    Request {
        assigned: &'a AssignedIds,
        segment: &'a SegmentEntry,
    },
    /// The staged batch.
    Batch(&'a StagedBatch),
}

/// Sorted IDs of the rows of `d`.
fn sorted_ids(d: &SegmentData) -> (Vec<u64>, Vec<u64>, Vec<u64>) {
    let mut v: Vec<u64> = d.versions.iter().map(|x| x.version_id.get()).collect();
    let mut e: Vec<u64> = d.edges.iter().map(|x| x.edge_id.get()).collect();
    let mut m: Vec<u64> = d.mentions.iter().map(|x| x.mention_id.get()).collect();
    v.sort_unstable();
    e.sort_unstable();
    m.sort_unstable();
    (v, e, m)
}

/// The IDs `assigned` (from a build of the batch whose segment is `built`)
/// translated to the committed main segment `committed` of the same batch:
/// both builds drew IDs in batch row order, so a row's rank among its
/// segment's IDs is the same in both. The request's own IDs when it is the
/// committed build, or when the segments cannot be matched.
async fn remap_assigned(
    store: &DatabaseStore,
    assigned: &AssignedIds,
    built: &SegmentEntry,
    committed: &SegmentEntry,
) -> AssignedIds {
    if built.id == committed.id {
        return assigned.clone();
    }
    let (Ok(b), Ok(c)) = futures::join!(
        load_segment_data(store, built, LoadScope::Metadata),
        load_segment_data(store, committed, LoadScope::Metadata),
    ) else {
        tracing::warn!(segment = %committed.id, "cannot remap assigned IDs");
        return assigned.clone();
    };
    let (bv, be, bm) = sorted_ids(&b);
    let (cv, ce, cm) = sorted_ids(&c);
    if bv.len() != cv.len() || be.len() != ce.len() || bm.len() != cm.len() {
        tracing::warn!(segment = %committed.id, "committed segment does not match the request");
        return assigned.clone();
    }
    let rank = |ids: &[u64], id: u64| ids.binary_search(&id).ok();
    let mut out = AssignedIds::default();
    for n in &c.nodes {
        out.nodes.insert(n.uri.clone(), n.node_id);
    }
    for (r, id) in &assigned.versions {
        if let Some(v) = rank(&bv, id.get()).and_then(|i| normadb_types::VersionId::new(cv[i])) {
            out.versions.insert(r.clone(), v);
        }
    }
    for (r, id) in &assigned.edges {
        if let Some(e) = rank(&be, id.get()).and_then(|i| normadb_types::EdgeId::new(ce[i])) {
            out.edges.insert(r.clone(), e);
        }
    }
    for (r, id) in &assigned.mentions {
        if let Some(m) = rank(&bm, id.get()).and_then(|i| normadb_types::MentionId::new(cm[i])) {
            out.mentions.insert(r.clone(), m);
        }
    }
    out
}

/// The IDs a committed batch was assigned, recovered from the batch and its
/// committed main segment: IDs are drawn in batch row order from contiguous
/// reservation ranges, so the i-th version (edge, mention) of the batch has
/// the i-th smallest version (edge, mention) ID of the segment, and new
/// nodes are named by their URIs. Empty when the segment cannot be read or
/// does not match the batch.
pub(crate) async fn recover_assigned(
    store: &DatabaseStore,
    batch: &StagedBatch,
    main: &SegmentEntry,
) -> AssignedIds {
    let data = match load_segment_data(store, main, LoadScope::Metadata).await {
        Ok(d) => d,
        Err(e) => {
            tracing::warn!(segment = %main.id, error = %e, "cannot recover assigned IDs");
            return AssignedIds::default();
        }
    };
    let mut a = AssignedIds::default();
    for n in &data.nodes {
        a.nodes.insert(n.uri.clone(), n.node_id);
    }
    let mut versions: Vec<_> = data.versions.iter().map(|v| v.version_id).collect();
    let mut edges: Vec<_> = data.edges.iter().map(|e| e.edge_id).collect();
    let mut mentions: Vec<_> = data.mentions.iter().map(|m| m.mention_id).collect();
    versions.sort_unstable();
    edges.sort_unstable();
    mentions.sort_unstable();
    if versions.len() != batch.versions.len()
        || edges.len() != batch.edges.len()
        || mentions.len() != batch.mentions.len()
    {
        tracing::warn!(segment = %main.id, "committed segment does not match the batch");
        return AssignedIds::default();
    }
    for (row, id) in batch.versions.iter().zip(versions) {
        if let Some(r) = &row.ref_ {
            a.versions.insert(r.clone(), id);
        }
    }
    for (row, id) in batch.edges.iter().zip(edges) {
        if let Some(r) = &row.ref_ {
            a.edges.insert(r.clone(), id);
        }
    }
    for (row, id) in batch.mentions.iter().zip(mentions) {
        if let Some(r) = &row.ref_ {
            a.mentions.insert(r.clone(), id);
        }
    }
    a
}

#[cfg(test)]
mod tests {
    use normadb_build::{
        build_all_sidecars, load_version_texts, sort_segment_data, BatchMetadata, DatabaseSnapshot,
        Layered, SidecarBuildContext,
    };
    use normadb_pack::DomainPack;
    use normadb_store::ObjectStoreClient;
    use normadb_types::{DbSettings, Permission, VersionId};
    use serde_json::json;

    use super::*;

    fn batch(n: usize) -> StagedBatch {
        let mut b = StagedBatch::new(BatchMetadata::new(BatchId::generate(), "test"));
        let uri = format!("/s/{n}");
        b.nodes.push(
            serde_json::from_value(json!({"uri": uri, "kind": "section", "scope": "x"})).unwrap(),
        );
        b.versions.push(
            serde_json::from_value(json!({
                "ref": "v", "node": uri, "variant": "en", "text": format!("Section {n}."),
                "source": {"uri": "https://example.org", "producer": "test"},
                "state": {"valid_from": "2000-01-01", "tier": "machine"}
            }))
            .unwrap(),
        );
        b
    }

    /// `batch(n)` plus, from the second on, a later version of `/s/1` (the
    /// same key) and a `refines` edge to it.
    fn growing_batch(n: usize) -> StagedBatch {
        let mut b = batch(n);
        if n > 1 {
            b.versions.push(
                serde_json::from_value(json!({
                    "ref": "w", "node": "/s/1", "variant": "en",
                    "text": format!("Section 1, revision {n}."),
                    "source": {"uri": "https://example.org", "producer": "test"},
                    "state": {"valid_from": format!("{}-01-01", 2000 + n), "tier": "machine"}
                }))
                .unwrap(),
            );
            b.edges.push(
                serde_json::from_value(json!({
                    "ref": "e", "kind": "refines", "src": format!("/s/{n}"), "dst": "/s/1",
                    "source": {"uri": "https://example.org", "producer": "test"},
                    "state": {"valid_from": "2000-01-01", "tier": "machine"}
                }))
                .unwrap(),
            );
        }
        b
    }

    /// The committer's cached head state equals a fresh load of the head,
    /// with every batch delta folded and the adjacency kept incrementally.
    async fn assert_cache_is_the_head(c: &Committer, pack: &DomainPack) {
        let (head, sha) = c.store.read_head(None).await.unwrap();
        let policy = normadb_build::SupersessionPolicy::from_pack(pack);
        let loaded = DatabaseSnapshot::load_with_policy(&c.store, &head, policy)
            .await
            .unwrap();
        let st = c.lock().await;
        let cached = st.cached_snapshot.as_ref().unwrap();
        assert_eq!((cached.tx, cached.sha), (head.tx, sha));
        assert_eq!(cached.snap.convert::<Layered>(), loaded, "tx {}", head.tx);
        assert_eq!(cached.snap.delta_len(), 0, "folded");
        let adj = cached.adj.as_ref().expect("adjacency kept");
        assert_eq!(
            **adj,
            Adjacency::build(&loaded, AdjacencySpec::from_pack(pack)),
            "tx {}",
            head.tx
        );
        let attrs = cached.attrs.as_ref().expect("attribute index kept");
        assert_eq!(
            **attrs,
            AttrIndex::build(AttrIndexSpec::from_pack(pack), &loaded),
            "tx {}",
            head.tx
        );
        drop(st);
    }

    #[tokio::test]
    async fn every_commit_folds_into_a_head_state_equal_to_a_fresh_load() {
        let store = Arc::new(DatabaseStore::new(
            ObjectStoreClient::in_memory("db").unwrap(),
        ));
        let pack = DomainPack::parse(include_str!("../tests/common/kt.pack.toml")).unwrap();
        crate::create_database(&store, &pack, None, "creator")
            .await
            .unwrap();
        let c = Committer::start(Arc::clone(&store), "w").await.unwrap();
        let who = Identity::new(
            "alice",
            "human",
            Vec::<String>::new(),
            ["db"],
            [Permission::Read, Permission::Write],
        )
        .unwrap();
        for n in 1..=8 {
            c.stage_build_and_commit(&growing_batch(n), &who)
                .await
                .unwrap();
            assert_cache_is_the_head(&c, &pack).await;
            if n == 4 {
                c.commit_settings(DbSettings::default()).await.unwrap();
                assert_cache_is_the_head(&c, &pack).await;
            }
        }
        let mut bad = StagedBatch::new(BatchMetadata::new(BatchId::generate(), "test"));
        bad.nodes.push(
            serde_json::from_value(json!({"uri": "/h/1", "kind": "holding", "scope": "x"}))
                .unwrap(),
        );
        bad.versions.push(
            serde_json::from_value(json!({
                "ref": "h", "node": "/h/1", "variant": "en", "text": "A claim.",
                "source": {"uri": "https://example.org", "producer": "test"},
                "state": {"valid_from": "2000-01-01", "tier": "machine"}
            }))
            .unwrap(),
        );
        let e = c.stage_build_and_commit(&bad, &who).await.unwrap_err();
        assert_eq!(e.code(), ErrorCode::InvariantViolation, "{e:?}");
        assert_cache_is_the_head(&c, &pack).await;
        c.stage_build_and_commit(&growing_batch(9), &who)
            .await
            .unwrap();
        assert_cache_is_the_head(&c, &pack).await;
    }

    #[tokio::test]
    async fn a_commit_never_copies_a_base_another_holder_shares() {
        let store = Arc::new(DatabaseStore::new(
            ObjectStoreClient::in_memory("db").unwrap(),
        ));
        let pack = DomainPack::parse(include_str!("../tests/common/kt.pack.toml")).unwrap();
        crate::create_database(&store, &pack, None, "creator")
            .await
            .unwrap();
        let c = Committer::start(Arc::clone(&store), "w").await.unwrap();
        let who = Identity::new(
            "alice",
            "human",
            Vec::<String>::new(),
            ["db"],
            [Permission::Read, Permission::Write],
        )
        .unwrap();
        c.stage_build_and_commit(&growing_batch(1), &who)
            .await
            .unwrap();
        let held = c.snapshot().await.unwrap();
        c.stage_build_and_commit(&growing_batch(2), &who)
            .await
            .unwrap();
        {
            let (head, _) = c.store.read_head(None).await.unwrap();
            let policy = normadb_build::SupersessionPolicy::from_pack(&pack);
            let loaded = DatabaseSnapshot::load_with_policy(&c.store, &head, policy)
                .await
                .unwrap();
            let st = c.lock().await;
            let cached = st.cached_snapshot.as_ref().unwrap();
            assert_eq!(
                cached.snap.convert::<Layered>(),
                loaded,
                "same logical state"
            );
            assert!(cached.snap.delta_len() > 0, "shared bases were not copied");
            drop(st);
        }
        drop(held);
        c.stage_build_and_commit(&growing_batch(3), &who)
            .await
            .unwrap();
        assert_cache_is_the_head(&c, &pack).await;
    }

    #[tokio::test]
    async fn a_stale_head_snapshot_is_advanced_incrementally() {
        let store = Arc::new(DatabaseStore::new(
            ObjectStoreClient::in_memory("db").unwrap(),
        ));
        let pack = DomainPack::parse(include_str!("../tests/common/kt.pack.toml")).unwrap();
        crate::create_database(&store, &pack, None, "creator")
            .await
            .unwrap();
        let c = Committer::start(Arc::clone(&store), "w").await.unwrap();
        let who = Identity::new(
            "alice",
            "human",
            Vec::<String>::new(),
            ["db"],
            [Permission::Read, Permission::Write],
        )
        .unwrap();
        let first = c.stage_build_and_commit(&batch(1), &who).await.unwrap();
        let stale = c.lock().await.cached_snapshot.clone().unwrap();
        assert_eq!(stale.tx, first.tx, "a commit installs its post-state");
        c.stage_build_and_commit(&batch(2), &who).await.unwrap();
        c.commit_settings(DbSettings::default()).await.unwrap();
        let last = c.stage_build_and_commit(&batch(3), &who).await.unwrap();

        c.lock().await.cached_snapshot = Some(stale.clone());
        let snap = c.snapshot().await.unwrap();
        let (head, sha) = store.read_head(None).await.unwrap();
        assert_eq!(head.tx, last.tx);
        let policy = normadb_build::SupersessionPolicy::from_pack(&pack);
        let loaded = DatabaseSnapshot::load_with_policy(&store, &head, policy)
            .await
            .unwrap();
        assert_eq!(snap.supersession_policy(), loaded.supersession_policy());
        assert_eq!(snap.convert::<Layered>(), loaded);
        {
            let st = c.lock().await;
            let cached = st.cached_snapshot.as_ref().unwrap();
            assert_eq!((cached.tx, cached.sha), (head.tx, sha));
            assert!(cached.snap.delta_len() > 0, "advanced, not rebuilt");
            assert!(cached.attrs.is_none());
            drop(st);
        }

        c.lock().await.cached_snapshot = Some(CachedSnapshot {
            sha: Sha256::digest(b"another history"),
            ..stale
        });
        let snap = c.snapshot().await.unwrap();
        assert_eq!(snap.convert::<Layered>(), loaded);
        assert_eq!(snap.delta_len(), 0, "rebuilt");
    }

    #[tokio::test]
    async fn a_restarted_committer_warm_loads_its_spilled_head_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(DatabaseStore::new(
            ObjectStoreClient::in_memory("db").unwrap(),
        ));
        let pack = DomainPack::parse(include_str!("../tests/common/kt.pack.toml")).unwrap();
        crate::create_database(&store, &pack, None, "creator")
            .await
            .unwrap();
        let who = Identity::new(
            "alice",
            "human",
            Vec::<String>::new(),
            ["db"],
            [Permission::Read, Permission::Write],
        )
        .unwrap();
        let cfg = SpillConfig::new(dir.path(), 1);
        let c = Committer::start(Arc::clone(&store), "w")
            .await
            .unwrap()
            .with_spill(cfg.clone());
        for n in 1..=4 {
            c.stage_build_and_commit(&growing_batch(n), &who)
                .await
                .unwrap();
            assert_cache_is_the_head(&c, &pack).await;
        }
        {
            let st = c.lock().await;
            let cached = st.cached_snapshot.as_ref().unwrap();
            assert_eq!(cached.snap.resident_chunk_bytes(), 0, "every chunk spilled");
            let ids = cached.snap.spilled_chunk_ids();
            assert!(!ids.is_empty());
            assert_eq!(cached.snap.verify_spilled_chunks().unwrap(), ids.len());
            drop(st);
        }
        assert!(c.save_spill_watermark().await.unwrap());
        let saved = read_watermark(dir.path()).unwrap();
        drop(c);

        let c2 = Committer::start(Arc::clone(&store), "w2")
            .await
            .unwrap()
            .with_spill(cfg.clone());
        let snap = c2.snapshot().await.unwrap();
        let (head, _) = store.read_head(None).await.unwrap();
        assert_eq!(
            head.tx.get(),
            saved.tx.get() + 1,
            "only the epoch commit lies between"
        );
        let policy = normadb_build::SupersessionPolicy::from_pack(&pack);
        let loaded = DatabaseSnapshot::load_with_policy(&store, &head, policy)
            .await
            .unwrap();
        assert_eq!(
            snap.convert::<Layered>(),
            loaded,
            "the warm head equals a cold load"
        );
        drop(snap);
        assert_eq!(c2.lock().await.spill.as_ref().unwrap().warm_loads, 1);
        for n in 5..=7 {
            c2.stage_build_and_commit(&growing_batch(n), &who)
                .await
                .unwrap();
            assert_cache_is_the_head(&c2, &pack).await;
        }
        drop(c2);

        let path = dir.path().join("watermark.nrsw");
        let mut bytes = std::fs::read(&path).unwrap();
        let mid = bytes.len() / 2;
        bytes[mid] ^= 1;
        std::fs::write(&path, &bytes).unwrap();
        let c3 = Committer::start(Arc::clone(&store), "w3")
            .await
            .unwrap()
            .with_spill(cfg);
        c3.stage_build_and_commit(&growing_batch(8), &who)
            .await
            .unwrap();
        assert_cache_is_the_head(&c3, &pack).await;
        assert_eq!(
            c3.lock().await.spill.as_ref().unwrap().warm_loads,
            0,
            "a damaged watermark falls back to a cold load"
        );
    }

    /// The texts of chosen versions read by point reads (`rows` sidecar and
    /// a Parquet take) equal those of a whole-segment load.
    async fn check_point_read_texts() {
        let store = Arc::new(DatabaseStore::new(
            ObjectStoreClient::in_memory("db").unwrap(),
        ));
        let pack = DomainPack::parse(include_str!("../tests/common/kt.pack.toml")).unwrap();
        crate::create_database(&store, &pack, None, "creator")
            .await
            .unwrap();
        let c = Committer::start(Arc::clone(&store), "w").await.unwrap();
        let who = Identity::new(
            "alice",
            "human",
            Vec::<String>::new(),
            ["db"],
            [Permission::Read, Permission::Write],
        )
        .unwrap();
        for n in 1..=4 {
            c.stage_build_and_commit(&growing_batch(n), &who)
                .await
                .unwrap();
        }
        let (head, _) = store.read_head(None).await.unwrap();
        let mut checked = 0;
        for s in &head.segments {
            let whole = load_segment_data(&store, s, LoadScope::All)
                .await
                .unwrap()
                .version_texts()
                .unwrap();
            let ids: Vec<VersionId> = whole.keys().copied().collect();
            let Some(&first) = ids.iter().min() else {
                continue;
            };
            let all = load_version_texts(&store, s, &ids).await.unwrap();
            assert_eq!(all, whole, "segment {}", s.id);
            let one = load_version_texts(&store, s, &[first, first])
                .await
                .unwrap();
            assert_eq!(one.len(), 1);
            assert_eq!(one.get(&first), whole.get(&first));
            assert!(load_version_texts(&store, s, &[]).await.unwrap().is_empty());
            checked += 1;
        }
        assert!(checked >= 4, "every ingest segment holds texts");
    }

    #[tokio::test]
    async fn point_read_texts_equal_whole_segment_texts_on_a_current_thread_runtime() {
        check_point_read_texts().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn point_read_texts_equal_whole_segment_texts_on_a_multi_thread_runtime() {
        check_point_read_texts().await;
    }

    #[tokio::test]
    async fn a_restarted_committer_reads_only_the_log_above_the_batch_index_checkpoint() {
        let store = Arc::new(DatabaseStore::new(
            ObjectStoreClient::in_memory("db").unwrap(),
        ));
        let pack = DomainPack::parse(include_str!("../tests/common/kt.pack.toml")).unwrap();
        crate::create_database(&store, &pack, None, "creator")
            .await
            .unwrap();
        let who = Identity::new(
            "alice",
            "human",
            Vec::<String>::new(),
            ["db"],
            [Permission::Read, Permission::Write],
        )
        .unwrap();
        let c = Committer::start(Arc::clone(&store), "w").await.unwrap();
        let batches: Vec<StagedBatch> = (1..=3).map(batch).collect();
        let mut outcomes = Vec::new();
        for b in &batches {
            outcomes.push(c.stage_build_and_commit(b, &who).await.unwrap());
        }
        {
            let head = store.read_head(None).await.unwrap().0;
            let mut st = c.lock().await;
            assert!(st.history.saved > 0, "the first catch-up is checkpointed");
            c.catch_up_batches(&mut st.history, head.tx).await.unwrap();
            c.save_batch_index(&mut st.history).await;
            assert_eq!(st.history.saved, head.tx.get());
            drop(st);
        }
        drop(c);

        let c2 = Committer::start(Arc::clone(&store), "w2").await.unwrap();
        let started = store.read_head(None).await.unwrap().0;
        for (b, o) in batches.iter().zip(&outcomes) {
            assert_eq!(&c2.stage_build_and_commit(b, &who).await.unwrap(), o);
        }
        assert_eq!(store.read_head(None).await.unwrap().0.tx, started.tx);
        assert_eq!(
            c2.lock().await.history.reads,
            1,
            "only the commit above the checkpoint is read"
        );
        drop(c2);
        let root = layout::batch_shard_path(layout::BATCH_SHARD_INDEX).unwrap();
        for b in &batches {
            let shard =
                layout::batch_shard_path(&layout::batch_shard(b.meta.batch_id.as_str())).unwrap();
            assert!(store.client().get_opt(&shard).await.unwrap().is_some());
        }
        assert!(store
            .client()
            .get_opt(layout::BATCH_INDEX)
            .await
            .unwrap()
            .is_none());

        store
            .client()
            .put_overwrite(&root, Bytes::from_static(b"{not json"))
            .await
            .unwrap();
        let c3 = Committer::start(Arc::clone(&store), "w3").await.unwrap();
        let head = store.read_head(None).await.unwrap().0;
        assert_eq!(
            c3.stage_build_and_commit(&batches[0], &who).await.unwrap(),
            outcomes[0]
        );
        let st = c3.lock().await;
        assert_eq!(
            st.history.reads,
            head.tx.get(),
            "an unreadable checkpoint is ignored"
        );
        assert_eq!(st.history.saved, head.tx.get(), "and replaced");
        drop(st);
    }

    #[tokio::test]
    async fn a_legacy_batch_index_is_adopted_and_rewritten_as_shards() {
        let store = Arc::new(DatabaseStore::new(
            ObjectStoreClient::in_memory("db").unwrap(),
        ));
        let pack = DomainPack::parse(include_str!("../tests/common/kt.pack.toml")).unwrap();
        crate::create_database(&store, &pack, None, "creator")
            .await
            .unwrap();
        let who = Identity::new(
            "alice",
            "human",
            Vec::<String>::new(),
            ["db"],
            [Permission::Read, Permission::Write],
        )
        .unwrap();
        let c = Committer::start(Arc::clone(&store), "w").await.unwrap();
        let batches: Vec<StagedBatch> = (1..=3).map(batch).collect();
        let mut outcomes = Vec::new();
        for b in &batches {
            outcomes.push(c.stage_build_and_commit(b, &who).await.unwrap());
        }
        drop(c);
        let head = store.read_head(None).await.unwrap();
        let legacy = BatchIndexCheckpoint {
            format: BATCH_INDEX_FORMAT,
            scanned: head.0.tx.get(),
            sha256: head.1,
            batches: outcomes
                .iter()
                .map(|o| (o.batch_id.as_str().to_owned(), o.tx))
                .collect(),
        };
        store
            .client()
            .put_overwrite(
                layout::BATCH_INDEX,
                Bytes::from(serde_json::to_vec(&legacy).unwrap()),
            )
            .await
            .unwrap();
        store.delete_prefix_all(layout::BATCH_SHARDS).await.unwrap();

        let c2 = Committer::start(Arc::clone(&store), "w2").await.unwrap();
        for (b, o) in batches.iter().zip(&outcomes) {
            assert_eq!(&c2.stage_build_and_commit(b, &who).await.unwrap(), o);
        }
        let st = c2.lock().await;
        assert_eq!(
            st.history.reads, 1,
            "only the epoch commit above the legacy checkpoint is read"
        );
        assert_eq!(st.history.saved, head.0.tx.get() + 1);
        drop(st);
        let root = layout::batch_shard_path(layout::BATCH_SHARD_INDEX).unwrap();
        assert!(store.client().get_opt(&root).await.unwrap().is_some());
        drop(c2);

        let c3 = Committer::start(Arc::clone(&store), "w3").await.unwrap();
        for (b, o) in batches.iter().zip(&outcomes) {
            assert_eq!(&c3.stage_build_and_commit(b, &who).await.unwrap(), o);
        }
        assert_eq!(
            c3.lock().await.history.reads,
            1,
            "only the epoch commit above the shards is read"
        );
    }

    async fn merge_segments(
        c: &Committer,
        pack: &DomainPack,
        removed: &[SegmentEntry],
    ) -> SegmentEntry {
        let r = c
            .reserve_ids(ReservationRequest {
                node_id: 0,
                version_id: 0,
                edge_id: 0,
                mention_id: 0,
                review_id: 0,
                acl_set_id: 0,
                segment_id: 1,
            })
            .await
            .unwrap();
        let id = SegmentId::new(r.segment_id.start).unwrap();
        let head = c.store.read_head(None).await.unwrap().0;
        let mut merged = SegmentData::default();
        for s in removed {
            let d = load_segment_data(&c.store, s, LoadScope::All)
                .await
                .unwrap();
            merged.nodes.extend(d.nodes);
            merged.uri_aliases.extend(d.uri_aliases);
            merged.node_state.extend(d.node_state);
            merged.versions.extend(d.versions);
            merged.text_blocks.extend(d.text_blocks);
            merged.version_state.extend(d.version_state);
            merged.passages.extend(d.passages);
            for (k, v) in d.vectors {
                merged.vectors.entry(k).or_default().extend(v);
            }
            merged.edges.extend(d.edges);
            merged.edge_state.extend(d.edge_state);
            merged.mentions.extend(d.mentions);
            merged.mention_state.extend(d.mention_state);
            merged.reviews.extend(d.reviews);
            merged.acl_sets.extend(d.acl_sets);
            merged.erasures.extend(d.erasures);
            merged.withdrawals.extend(d.withdrawals);
        }
        let empty = DatabaseSnapshot::from_segments(None, std::iter::empty());
        let ctx = SidecarBuildContext::derive(&merged, &empty).unwrap();
        sort_segment_data(&mut merged, &ctx.valid_from_map()).unwrap();
        let sc = build_all_sidecars(&merged, &ctx, pack, head.layout_epoch, id).unwrap();
        let tx_min = removed.iter().map(|s| s.tx_min).min().unwrap();
        let tx_max = removed.iter().map(|s| s.tx_max).max().unwrap();
        write_segment_to_store(
            &c.store,
            head.db_id,
            1,
            tx_min,
            tx_max,
            id,
            head.layout_epoch,
            &merged,
            &sc,
            pack,
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn a_compaction_remaps_the_head_state_without_reading_untouched_segments() {
        let store = Arc::new(DatabaseStore::new(
            ObjectStoreClient::in_memory("db").unwrap(),
        ));
        let pack = DomainPack::parse(include_str!("../tests/common/kt.pack.toml")).unwrap();
        crate::create_database(&store, &pack, None, "creator")
            .await
            .unwrap();
        let c = Committer::start(Arc::clone(&store), "w").await.unwrap();
        let who = Identity::new(
            "alice",
            "human",
            Vec::<String>::new(),
            ["db"],
            [Permission::Read, Permission::Write],
        )
        .unwrap();
        let mut outs = Vec::new();
        for n in 1..=4 {
            outs.push(
                c.stage_build_and_commit(&growing_batch(n), &who)
                    .await
                    .unwrap(),
            );
        }
        let head = store.read_head(None).await.unwrap().0;
        let removed: Vec<SegmentEntry> = outs[..2]
            .iter()
            .flat_map(|o| o.segments.iter())
            .map(|id| head.segment(*id).unwrap().clone())
            .collect();
        assert!(removed.len() >= 2, "a multi-segment compaction");
        let entry = merge_segments(&c, &pack, &removed).await;
        let ids: Vec<SegmentId> = removed.iter().map(|s| s.id).collect();
        let kept: Vec<SegmentId> = head
            .segments
            .iter()
            .map(|s| s.id)
            .filter(|id| !ids.contains(id))
            .collect();
        assert!(!kept.is_empty());
        let mut hidden = Vec::new();
        for id in &kept {
            for meta in store
                .client()
                .list_prefix(&layout::segment_dir(*id))
                .await
                .unwrap()
            {
                let bytes = store.client().get(&meta.path).await.unwrap();
                store.client().delete(&meta.path).await.unwrap();
                hidden.push((meta.path, bytes));
            }
        }
        assert!(!hidden.is_empty());
        store.cache().clear_ring();

        let (m, sha) = c
            .commit_compaction(head.tx, &ids, vec![entry], None)
            .await
            .unwrap();
        {
            let st = c.lock().await;
            let cached = st.cached_snapshot.as_ref().unwrap();
            assert_eq!((cached.tx, cached.sha), (m.tx, sha), "remapped in place");
            drop(st);
        }
        for (path, bytes) in hidden {
            store.client().put_overwrite(&path, bytes).await.unwrap();
        }
        assert_cache_is_the_head(&c, &pack).await;
        c.stage_build_and_commit(&growing_batch(5), &who)
            .await
            .unwrap();
        assert_cache_is_the_head(&c, &pack).await;

        let policy = normadb_build::SupersessionPolicy::from_pack(&pack);
        let (pre, pre_sha) = store.read_manifest_arc(head.tx).await.unwrap();
        let stale = CompactSnapshot::load_with_policy(&store, &pre, policy.clone())
            .await
            .unwrap();
        c.lock().await.cached_snapshot = Some(CachedSnapshot {
            tx: pre.tx,
            sha: pre_sha,
            snap: Arc::new(stale),
            adj: None,
            attrs: None,
        });
        let snap = c.snapshot().await.unwrap();
        let (head, sha) = store.read_head(None).await.unwrap();
        let loaded = DatabaseSnapshot::load_with_policy(&store, &head, policy)
            .await
            .unwrap();
        assert_eq!(snap.convert::<Layered>(), loaded, "advanced across it");
        drop(snap);
        let st = c.lock().await;
        let cached = st.cached_snapshot.as_ref().unwrap();
        assert_eq!((cached.tx, cached.sha), (head.tx, sha));
        assert!(cached.snap.delta_len() > 0, "advanced, not rebuilt");
        drop(st);
    }

    #[tokio::test]
    async fn outcomes_are_bounded_and_older_ones_come_from_the_log() {
        let store = Arc::new(DatabaseStore::new(
            ObjectStoreClient::in_memory("db").unwrap(),
        ));
        let pack = DomainPack::parse(include_str!("../tests/common/kt.pack.toml")).unwrap();
        crate::create_database(&store, &pack, None, "creator")
            .await
            .unwrap();
        let c = Committer::start(Arc::clone(&store), "w").await.unwrap();
        let who = Identity::new(
            "alice",
            "human",
            Vec::<String>::new(),
            ["db"],
            [Permission::Read, Permission::Write],
        )
        .unwrap();
        let b = batch(1);
        let o = c.stage_build_and_commit(&b, &who).await.unwrap();

        let mut cache = OutcomeCache::default();
        for i in 0..MAX_CACHED_OUTCOMES + 10 {
            cache.insert(format!("b{i}"), o.clone(), None);
            if i + 1 == MAX_CACHED_OUTCOMES {
                assert_eq!(cache.get("b0"), Some((o.clone(), None)));
            }
        }
        assert_eq!(cache.entries.len(), MAX_CACHED_OUTCOMES);
        assert_eq!(cache.order.len(), MAX_CACHED_OUTCOMES);
        assert!(cache.get("b0").is_some(), "recently used");
        assert!(cache.get("b1").is_none(), "least recently used");
        assert!(cache.get("b10").is_none());
        assert!(cache.get("b11").is_some());
        cache.insert("b11".to_owned(), o.clone(), Some(Sha256::digest(b"d")));
        assert_eq!(
            cache.get("b11").and_then(|(_, d)| d),
            Some(Sha256::digest(b"d"))
        );
        assert_eq!(cache.entries.len(), MAX_CACHED_OUTCOMES);
        assert_eq!(cache.order.len(), MAX_CACHED_OUTCOMES);

        c.lock().await.outcomes = OutcomeCache::default();
        assert_eq!(c.outcome(&b.meta.batch_id).await, None);
        assert_eq!(c.stage_build_and_commit(&b, &who).await.unwrap(), o);
        assert_eq!(c.outcome(&b.meta.batch_id).await, Some(o));
    }
}
