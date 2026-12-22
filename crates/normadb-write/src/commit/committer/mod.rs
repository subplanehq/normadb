//! The fenced single committer (spec 03 §6.1, §7, §12).
//!
//! [`Committer`] processes commits one at a time under an async lock:
//!
//! * **Fencing.** [`Committer::start`] commits an `epoch` manifest with
//!   `writer.epoch = H.writer.epoch + 1`. Before every commit the head is
//!   reloaded; if its epoch is above ours the committer is fenced: it fails
//!   with `not_committer` now and on every later call.
//!   [`Committer::retire`] fences it for the deletion of its database
//!   (`not_found` from then on), and [`Committer::released`] resolves once
//!   no one holds it.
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

mod commit_api;
mod facts;
mod lifecycle;
mod planning;
mod replay;
mod snapshot;
#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU32, AtomicU8, Ordering};
use std::sync::Arc;

use crate::build::{
    ChunkSpillStore, CompactSnapshot, IdReservation, PackAnalyzers, SegmentData, SpillConfig,
};
use normadb_store::{DatabaseStore, LexicalFieldStats, SegmentEntry, WalEntry};
use normadb_types::{BatchId, CommitKind, DbId, NormaError, SegmentId, Sha256, Tx};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::commit::attrs::AttrIndex;
use crate::commit::changelog::ChangeEntry;
use crate::commit::context::Adjacency;
use crate::commit::group::WalFlushHook;
use crate::commit::validate::ValidationMode;

pub use planning::{
    estimate_ids, pin_holds, CommitOutcome, IdCountRequest, StageOptions, MAX_BUILD_ATTEMPTS,
    MAX_CACHED_OUTCOMES, MAX_SNAPSHOT_CATCH_UP, RESERVE_BLOCK,
};

pub(crate) use planning::{add_stats, check_pinned_head, head_adjacency, head_attrs, OutcomeCache};
pub(crate) use replay::recover_assigned;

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
    /// The request digest recorded for the looked-up batch.
    pub(crate) request_digest: Option<Sha256>,
}

/// Every `batch_id` of the manifest log up to `scanned`, with its commit.
#[derive(Debug, Default)]
struct BatchHistory {
    /// Whether the persisted checkpoint was looked at.
    loaded: bool,
    scanned: u64,
    /// The `scanned` of the last checkpoint read or written (0: none, or
    /// one in an older format, which the next checkpoint replaces whole).
    saved: u64,
    /// Manifests read to index the log, since this committer started.
    reads: u64,
    batches: BTreeMap<String, Tx>,
    /// Every shard of the checkpoint, with the hash of its bytes.
    shards: BTreeMap<String, Sha256>,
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
/// every listed shard is complete up to, with its manifest hash, and the
/// hash of each shard's bytes, so that a shard the root outlived (an
/// unsynced overwrite lost to power loss) is detected.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct BatchShardIndex {
    format: u32,
    scanned: u64,
    sha256: Sha256,
    shards: BTreeMap<String, Sha256>,
}

/// One shard of the checkpoint, `_batches/<shard>.json`: the batches of
/// one window of `2^BATCH_SHARD_BITS` commits, named by its number.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct BatchShard {
    format: u32,
    shard: String,
    batches: BTreeMap<String, Tx>,
}

/// The format of `_batches/`.
const BATCH_SHARD_FORMAT: u32 = 4;

/// The format of a `_batches/` whose shards are named by the first two
/// characters of their `batch_id`s: read, and replaced whole.
const BATCH_SHARD_FORMAT_BY_ID: u32 = 3;

/// The width of a shard's window of commits, in bits of `tx`: a checkpoint
/// rewrites at most the last window and those after it, and a restart
/// reads one shard per window.
const BATCH_SHARD_BITS: u32 = 12;

/// How many newly indexed commits trigger a rewrite of the batch index
/// checkpoint.
const BATCH_INDEX_CHECKPOINT_EVERY: u64 = 256;

pub(crate) struct State {
    pub(crate) last_head: Option<(Tx, Sha256)>,
    pool: Option<planning::Pool>,
    pub(crate) outcomes: OutcomeCache,
    pub(crate) wal_outcomes: OutcomeCache<crate::commit::group::GroupCommitOutcome>,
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
    /// Rows the committer produced itself (reviews, rollback); the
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
    /// Changes no row of the commit records, logged after those that are.
    pub(crate) extra_changes: Vec<ChangeEntry>,
    pub(crate) run_triggers: bool,
    /// Whether rows the committer produced go through the write-ahead log
    /// even when it is empty.
    pub(crate) wal: bool,
}

/// What a fact commit produced.
pub(crate) struct FactResult {
    pub(crate) tx: Tx,
    pub(crate) kind: CommitKind,
    pub(crate) sha: Sha256,
    pub(crate) triggered: u64,
    pub(crate) segments: Vec<SegmentId>,
}

/// How far a committer is shut out of its database; it only ever rises.
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[repr(u8)]
pub(crate) enum Fence {
    Open = 0,
    /// A newer epoch took over; a new committer may take over again.
    Fenced = 1,
    /// The database is being deleted; no committer takes over again.
    Retired = 2,
}

impl Fence {
    fn of(level: u8) -> Self {
        match level {
            0 => Self::Open,
            1 => Self::Fenced,
            _ => Self::Retired,
        }
    }
}

/// The single active committer of one database.
pub struct Committer {
    store: Arc<DatabaseStore>,
    writer_id: String,
    epoch: u64,
    fence: AtomicU8,
    /// Closed when the committer is dropped: no one holds it anymore.
    alive: tokio::sync::watch::Sender<()>,
    pub(crate) coalesce_ms: AtomicU32,
    state: tokio::sync::Mutex<State>,
    flush: tokio::sync::Mutex<()>,
    compaction: tokio::sync::Mutex<()>,
    flush_hook: parking_lot::RwLock<Option<Arc<dyn WalFlushHook>>>,
}

impl std::fmt::Debug for Committer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Committer")
            .field("writer_id", &self.writer_id)
            .field("epoch", &self.epoch)
            .field("fence", &Fence::of(self.fence.load(Ordering::SeqCst)))
            .finish_non_exhaustive()
    }
}
