//! Liveness, two-phase garbage collection (spec 07 §4) and physical erasure
//! (spec 07 §5).
//!
//! # Liveness
//!
//! ```text
//! floor = min( the earliest commit with committed_at >= now - retention_secs,
//!              the smallest tx_min of any unexpired lease,
//!              the head )
//! ```
//!
//! A file is live when a manifest at or above the floor, or the manifest of
//! an unexpired pin, names it. Liveness reads only a few manifests: the
//! retention floor is found by a galloping binary search on `committed_at`
//! below the lease floor (or the head), and the files named anywhere in
//! `[floor, head]` are those of the head, its predecessor, the floor and
//! the predecessor `d - 1` of every commit `d` in the window that dropped a
//! file, found by following the `prev_drop_tx` chain of format 2 manifests
//! (a format 1 manifest sends the walk back to reading every commit down to
//! the floor). Pinned manifests are read by `tx`, and `immediate` erasures
//! are found in the erase commits that the head's erasure records name.
//! The cost follows the number of compactions in the window, not its
//! length, nor the length of the log.
//!
//! Write-ahead log files (`wal/`) are live like segment files; `drafts/`
//! records older than `draft_ttl_secs` are collected. A segment list
//! (`lists/<sha256>.json`, format 4) is live while the root of a retained
//! or pinned manifest names it; lists hold no item content, so erasure
//! never forces them. Below the floor a manifest may have lost its lists:
//! the floor search then reads its root alone, and the erase-commit lookup
//! always does ([`DatabaseStore::read_manifest_header`]).
//!
//! `manifests/`, `packs/`, `changes/`, `pins/`, `gc/`, `_batches/`,
//! `_normadb.json`, `_deleting.json` and `_head.json` are never collected
//! (expired pins and leases are deleted as records, not as data files). A view `views/<tx>.json` is live while
//! commit `tx` is retained.
//!
//! # Erasure overrides retention and pins (D28)
//!
//! A segment that is no longer live at the head but still holds content of
//! an erased (or purged) item is **erasure-forced**: its files are not kept
//! alive by retention or pins. They are planned for collection at once and
//! deleted after `grace_secs`, or immediately when the erasure asked for
//! `immediate: true` (recorded by the committer in the erase commit's
//! summary as `immediate_erasures`), or when [`run_erasure_pipeline`] is
//! called with `immediate = true`. A segment whose files are already
//! partly gone while a retained manifest still names it can only have lost
//! them to forced erasure, so it stays forced: a crashed collection resumes
//! and finishes.
//!
//! # Two phases
//!
//! [`gc_plan`] lists the database and writes `gc/<head tx>.json` naming
//! every file that is not live. [`gc_sweep`] deletes, for each plan older
//! than the `grace_secs` of the plan's head, every planned file that is
//! *still* not live by a fresh liveness computation, then deletes the plan.
//! A planned file whose store last-modified time is less than `grace_secs`
//! old is kept (an upload in flight) unless the sweep forces the grace
//! window or the file is erasure-forced. Both are idempotent and safe to
//! resume after a crash at any point.
//!
//! # Store time
//!
//! Every time GC compares (lease expiry, retention, grace, the age of a
//! plan, of a staged object or of a multipart record) is store time: the
//! `now_us` GC is given must not run ahead of the store's clock. [`gc_run`]
//! and [`run_erasure_pipeline`] read it with [`store_now`], the
//! last-modified time of a lease written just before, so a GC node whose
//! own clock runs ahead of the store cannot delete files a live lease, the
//! retention window or the grace window still protects.
//!
//! # Incomplete multipart uploads
//!
//! [`gc_sweep`] also aborts every journaled multipart segment upload whose
//! record is older than `grace_secs` by store time
//! ([`abort_stale_multipart_uploads`], spec 02 §2.1): such an upload was
//! orphaned by a crashed or failed writer. Younger uploads may still be in
//! progress and are left alone, whatever `force_grace_override` says.
//!
//! # Staged local files
//!
//! A write to a local directory stages its bytes as `<key>#<n>` before it
//! links or renames them into place; a crash in between leaves the staged
//! file behind, hidden from listings. [`gc_sweep`] removes every staged
//! file last modified at least `grace_secs`, and never less than
//! [`STAGED_MIN_AGE_SECS`], ago by store time
//! ([`remove_stale_staged_files`]): a write in progress keeps writing its
//! staged file or publishes it within the write bound, so it is never this
//! old.
//!
//! # Concurrency
//!
//! Independent *reads* (manifests, segment metadata, file heads) run in a
//! bounded window and are consumed in input order, so every decision and
//! report is identical to a sequential run. *Deletes* stay strictly
//! sequential and in plan order: a crash mid-sweep leaves a prefix deleted,
//! which a re-run finishes.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use normadb_store::{
    is_missing_object, layout, CommitSummary, DatabaseStore, GcPlan, Manifest, SegmentEntry,
    SegmentListRef, WalEntry,
};
use normadb_types::{
    ErrorCode, ErrorDetail, MentionId, NormaError, Result, SegmentId, TimestampUs, Tx,
};
use normadb_write::build::segment::{load_segment_data, load_wal_data, LoadScope, SegmentData};
use normadb_write::build::snapshot::parse_target_type;
use normadb_write::build::{removal_reaches, DatabaseSnapshot, Removed};
use normadb_write::commit::Committer;
use serde::{Deserialize, Serialize};

use crate::compaction::{
    execute_compaction, segments_with_removed_content, CompactionOutcome, CompactionPlan,
    CompactionReason,
};
use crate::content::{
    holds_removed_vectors, load_live_map, may_index_erased_nodes, segment_holds_removed_content,
    snapshot_of, version_has_content, Removal,
};
use crate::fanout::{find_first_ordered, try_join_ordered, IO_CONCURRENCY, REBUILD_CONCURRENCY};
use crate::leases::{list_active_leases, store_now};
use crate::scrub::{scrub_erasure_traces, ScrubReport};
use crate::wal_flush::{execute_wal_flush, select_wal_flush_plan, WalFlushTrigger};

mod sweep;

pub(crate) use sweep::plan_due;
pub use sweep::{
    abort_stale_multipart_uploads, gc_run, gc_sweep, remove_stale_staged_files, GcSweepReport,
    MultipartGcReport, StagedGcReport, STAGED_MIN_AGE_SECS,
};
use sweep::{sweep, SweepMode};

const MICROS: i64 = 1_000_000;

/// `secs` in microseconds, saturating.
#[inline]
fn secs_us(secs: u64) -> i64 {
    i64::try_from(secs)
        .unwrap_or(i64::MAX)
        .saturating_mul(MICROS)
}
/// `staging/` objects older than this are collected (spec 07 §4.2).
pub const STAGING_MAX_AGE_SECS: i64 = 7 * 24 * 3600;
/// Upper bound on flushes and compactions of one [`run_erasure_pipeline`].
const MAX_ERASURE_ROUNDS: usize = 256;

/// The liveness of every file at one moment (spec 07 §4.1, §5).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Liveness {
    /// The head.
    pub head_tx: Option<Tx>,
    /// The floor.
    pub floor: Option<Tx>,
    /// `grace_secs` of the head's settings.
    pub grace_secs: u64,
    /// `draft_ttl_secs` of the head's settings.
    #[serde(default)]
    pub draft_ttl_secs: u64,
    /// Commits kept exactly readable: at or above the floor, or pinned.
    pub retained: BTreeSet<Tx>,
    /// Data files (segments, patches, views) that must be kept.
    pub live: BTreeSet<String>,
    /// Files of segments that hold erased content and are no longer live at
    /// the head; retention and pins do not protect them.
    pub erasure_forced: BTreeSet<String>,
    /// The subset of `erasure_forced` whose erasure asked for `immediate`.
    pub immediate: BTreeSet<String>,
    /// Keys of expired leases.
    pub expired_leases: Vec<String>,
    /// Keys of expired pins.
    pub expired_pins: Vec<String>,
}

impl Liveness {
    /// Whether a data file must be kept.
    #[must_use]
    #[inline]
    pub fn is_live(&self, path: &str) -> bool {
        self.live.contains(path)
    }
}

pub(super) fn is_protected_prefix(path: &str) -> bool {
    path == layout::MARKER
        || path == layout::HEAD
        || path == layout::BATCH_INDEX
        || path == layout::DELETING
        || [
            layout::MANIFESTS,
            layout::PACKS,
            layout::CHANGES,
            layout::GC,
            layout::BATCH_SHARDS,
        ]
        .iter()
        .any(|p| is_under(path, p))
}

/// Whether `path` lies under the top-level directory `dir` (`dir/…`),
/// without allocating (mem-avoid-format).
#[inline]
pub(super) fn is_under(path: &str, dir: &str) -> bool {
    path.strip_prefix(dir).is_some_and(|r| r.starts_with('/'))
}

#[inline]
fn prev_tx(tx: Tx) -> Option<Tx> {
    tx.get().checked_sub(1).and_then(Tx::new)
}

type Lists = Arc<[SegmentListRef]>;

/// Reads the manifests of `txs` and their segment lists concurrently
/// (bounded), in input order.
async fn read_listed(store: &DatabaseStore, txs: &[Tx]) -> Result<Vec<(Tx, Arc<Manifest>, Lists)>> {
    let reads: Vec<_> = txs
        .iter()
        .map(|&tx| async move {
            store
                .read_manifest_with_lists(tx)
                .await
                .map(|(m, _, l)| (tx, m, l))
        })
        .collect();
    try_join_ordered(reads, IO_CONCURRENCY).await
}

/// The manifests read by one liveness computation, each read at most once,
/// with the segment lists their roots name.
#[derive(Default)]
struct ManifestCache {
    read: BTreeMap<Tx, Arc<Manifest>>,
    lists: BTreeMap<Tx, Lists>,
}

impl ManifestCache {
    async fn get(&mut self, store: &DatabaseStore, tx: Tx) -> Result<Arc<Manifest>> {
        if let Some(m) = self.read.get(&tx) {
            return Ok(Arc::clone(m));
        }
        let (m, _, lists) = store.read_manifest_with_lists(tx).await?;
        self.read.insert(tx, Arc::clone(&m));
        self.lists.insert(tx, lists);
        Ok(m)
    }

    async fn get_all(&mut self, store: &DatabaseStore, txs: &[Tx]) -> Result<()> {
        let missing: Vec<Tx> = txs
            .iter()
            .copied()
            .filter(|t| !self.read.contains_key(t))
            .collect();
        for (tx, m, lists) in read_listed(store, &missing).await? {
            self.read.insert(tx, m);
            self.lists.insert(tx, lists);
        }
        Ok(())
    }

    /// The commit time of `tx`. The floor search probes commits below
    /// the floor, whose segment lists may be gone: such a commit is read
    /// from its root alone.
    async fn committed_at(&mut self, store: &DatabaseStore, tx: Tx) -> Result<TimestampUs> {
        match self.get(store, tx).await {
            Ok(m) => Ok(m.committed_at),
            Err(e) if e.code() == ErrorCode::ReplayUnavailable => {
                Ok(store.read_manifest_header(tx).await?.0.committed_at)
            }
            Err(e) => Err(e),
        }
    }
}

/// The retention floor at or below `start`: the earliest commit whose
/// `committed_at` is at or after `cutoff` (never above `start`), or `start`
/// itself when its own commit is older. `committed_at` never decreases
/// along the log, so a galloping search followed by a binary search finds
/// it in `O(log window)` manifest reads.
async fn find_floor(
    store: &DatabaseStore,
    cache: &mut ManifestCache,
    start: Tx,
    cutoff: TimestampUs,
) -> Result<Tx> {
    if cache.committed_at(store, start).await? < cutoff {
        return Ok(start);
    }
    let mut good = start;
    let mut step = 1u64;
    let bad = loop {
        let Some(probe) = good.get().checked_sub(step).and_then(Tx::new) else {
            let Some(first) = Tx::new(1) else {
                return Ok(good);
            };
            if first == good {
                return Ok(good);
            }
            if cache.committed_at(store, first).await? < cutoff {
                break first;
            }
            return Ok(first);
        };
        if cache.committed_at(store, probe).await? < cutoff {
            break probe;
        }
        good = probe;
        step = step.saturating_mul(2);
    };
    let mut lo = bad.get();
    let mut hi = good.get();
    while hi - lo > 1 {
        let mid = lo + (hi - lo) / 2;
        let Some(t) = Tx::new(mid) else {
            break;
        };
        if cache.committed_at(store, t).await? < cutoff {
            lo = mid;
        } else {
            hi = mid;
        }
    }
    Ok(Tx::new(hi).unwrap_or(good))
}

/// The commits whose manifests together name every file named by any
/// commit in `[floor, head]` (spec 07 §4.1): the head, its predecessor,
/// the floor, and for each commit `d` in `(floor, head]` that dropped a
/// file, `d - 1`, found by following `prev_drop_tx` from the head. A file
/// named at `t` and not at `t + 1` was dropped by `t + 1`, so it is named
/// by the predecessor of a drop commit or by the head. Where the chain
/// meets a format 1 manifest, which records no drop history, the walk
/// falls back to reading every commit from there down to the floor.
async fn liveness_commits(
    store: &DatabaseStore,
    cache: &mut ManifestCache,
    floor: Tx,
    head: Tx,
) -> Result<BTreeSet<Tx>> {
    let mut out = BTreeSet::from([floor, head]);
    if let Some(p) = prev_tx(head).filter(|p| *p >= floor) {
        out.insert(p);
    }
    let mut cur = cache.get(store, head).await?;
    loop {
        if cur.format == normadb_store::MANIFEST_FORMAT_V1 {
            let rest: Vec<Tx> = (floor.get()..cur.tx.get()).filter_map(Tx::new).collect();
            cache.get_all(store, &rest).await?;
            out.extend(rest);
            break;
        }
        let Some(d) = cur.prev_drop_tx.filter(|d| *d > floor) else {
            break;
        };
        if let Some(p) = prev_tx(d).filter(|p| *p >= floor) {
            cache.get(store, p).await?;
            out.insert(p);
        }
        out.insert(d);
        cur = cache.get(store, d).await?;
    }
    for &t in &out {
        cache.get(store, t).await?;
    }
    Ok(out)
}

/// Adds the manifest of every pinned commit not yet in `retained`. A
/// pinned commit whose manifest is missing names no file.
async fn read_pinned(
    store: &DatabaseStore,
    retained: &mut BTreeMap<Tx, (Arc<Manifest>, Lists)>,
    pinned: &BTreeSet<Tx>,
) -> Result<()> {
    let reads: Vec<_> = pinned
        .iter()
        .copied()
        .filter(|tx| !retained.contains_key(tx))
        .map(|tx| async move {
            match store.read_manifest_with_lists(tx).await {
                Ok((m, _, lists)) => Ok(Some((tx, (m, lists)))),
                Err(e) if is_missing_object(&e) => Ok(None),
                Err(e) => Err(e),
            }
        })
        .collect();
    for (tx, m) in try_join_ordered(reads, IO_CONCURRENCY)
        .await?
        .into_iter()
        .flatten()
    {
        retained.insert(tx, m);
    }
    Ok(())
}

fn collect_immediate(summary: &CommitSummary, out: &mut BTreeSet<(String, u64)>) {
    let Some(list) = summary
        .extra
        .get("immediate_erasures")
        .and_then(|v| v.as_array())
    else {
        return;
    };
    for item in list {
        if let (Some(t), Some(id)) = (
            item.get("type").and_then(|v| v.as_str()),
            item.get("id").and_then(serde_json::Value::as_u64),
        ) {
            out.insert((t.to_owned(), id));
        }
    }
}

/// `(type, id)` of every erasure marked `immediate`. Only the commits named
/// by the head's erasure records are read (each record carries the `tx`
/// that erased it), reusing `known` manifests: the cost follows the number
/// of erase commits, not the length of the log.
async fn immediate_erasures(
    store: &DatabaseStore,
    head_meta: &BTreeMap<SegmentId, SegmentData>,
    known: &BTreeMap<Tx, Arc<Manifest>>,
) -> Result<BTreeSet<(String, u64)>> {
    let erase_txs: BTreeSet<Tx> = head_meta
        .values()
        .flat_map(|d| d.erasures.iter().map(|e| e.tx))
        .collect();
    let mut out = BTreeSet::new();
    let mut unread = Vec::with_capacity(erase_txs.len());
    for tx in erase_txs {
        match known.get(&tx) {
            Some(m) => collect_immediate(&m.summary, &mut out),
            None => unread.push(tx),
        }
    }
    let reads: Vec<_> = unread
        .iter()
        .map(|&tx| async move { store.read_manifest_header(tx).await })
        .collect();
    for (h, _) in try_join_ordered(reads, IO_CONCURRENCY).await? {
        collect_immediate(&h.summary, &mut out);
    }
    Ok(out)
}

/// Whether a segment's rows hold removed content of an item erased with
/// `immediate`.
fn holds_immediate(
    d: &SegmentData,
    removal: &Removal,
    immediate: &BTreeSet<(String, u64)>,
) -> bool {
    let has = |t: &str, id: u64| immediate.contains(&(t.to_owned(), id));
    d.versions.iter().any(|v| {
        removal.versions.contains(&v.version_id)
            && version_has_content(v)
            && has("version", v.version_id.get())
    }) || d
        .edges
        .iter()
        .any(|e| removal.edges.contains(&e.edge_id) && has("edge", e.edge_id.get()))
        || d.mentions
            .iter()
            .any(|m| has("mention", m.mention_id.get()) || has("version", m.span.version_id.get()))
        || d.nodes
            .iter()
            .map(|n| n.node_id)
            .chain(d.versions.iter().map(|v| v.node_id))
            .map(|n| u64::from(n.get()))
            .any(|n| has("node", n) || has("node_attrs", n))
}

/// The head's removal set and per-segment metadata.
async fn head_removal(
    store: &DatabaseStore,
    head: &Manifest,
) -> Result<(Removal, BTreeMap<SegmentId, SegmentData>)> {
    let (removal, meta, _) = head_state(store, head).await?;
    Ok((removal, meta))
}

/// The head's removal set, per-entry metadata (segments and write-ahead
/// log entries) and snapshot.
async fn head_state(
    store: &DatabaseStore,
    head: &Manifest,
) -> Result<(Removal, BTreeMap<SegmentId, SegmentData>, DatabaseSnapshot)> {
    let meta = load_live_map(store, head, LoadScope::Metadata).await?;
    let pack = store.read_pack(&head.pack).await?;
    let snap = snapshot_of(&pack, Some(head.tx), meta.iter().map(|(id, d)| (*id, d)));
    let mentions: BTreeSet<MentionId> = meta
        .values()
        .flat_map(|d| d.mentions.iter().map(|m| m.mention_id))
        .collect();
    Ok((Removal::from_snapshot(&snap, mentions), meta, snap))
}

/// Whether every file of a segment entry exists. Heads run concurrently
/// (bounded); the answer, and the error returned, are those of the first
/// non-existing or failing file in entry order, as a sequential scan finds.
async fn all_files_exist(store: &DatabaseStore, entry: &SegmentEntry) -> Result<bool> {
    let heads: Vec<_> = entry
        .files()
        .map(|f| async move {
            match store.client().head(&f.path).await {
                Ok(_) => Ok(true),
                Err(e) if is_missing_object(&e) => Ok(false),
                Err(e) => Err(e),
            }
        })
        .collect();
    find_first_ordered(heads, IO_CONCURRENCY, |r| !matches!(r, Ok(true)))
        .await
        .unwrap_or(Ok(true))
}

/// Whether a segment no longer live at the head is erasure-forced, and
/// whether its erasure asked for `immediate` (see the module docs).
async fn classify_old_segment(
    store: &DatabaseStore,
    entries: &[&SegmentEntry],
    removal: &Removal,
    immediate: &BTreeSet<(String, u64)>,
) -> Result<(bool, bool)> {
    let Some(first) = entries.first() else {
        return Ok((false, false));
    };
    let mut complete = true;
    for e in entries {
        complete &= all_files_exist(store, e).await?;
    }
    if !complete {
        return Ok((true, false));
    }
    if removal.is_empty() {
        return Ok((false, false));
    }
    let d = load_segment_data(store, first, LoadScope::Metadata).await?;
    let vectors = holds_removed_vectors(store, first, removal).await?;
    let removed = vectors
        || segment_holds_removed_content(&d, removal)
        || may_index_erased_nodes(first, &d, removal);
    let mut now = holds_immediate(&d, removal, immediate);
    if vectors && !now {
        let urgent = Removal {
            versions: removal
                .versions
                .iter()
                .copied()
                .filter(|v| immediate.contains(&("version".to_owned(), v.get())))
                .collect(),
            ..Removal::default()
        };
        now = holds_removed_vectors(store, first, &urgent).await?;
    }
    Ok((removed, now))
}

/// [`classify_old_segment`] for a write-ahead log entry no longer named by
/// the head (D28 applies to `wal/` as to segments).
async fn classify_old_wal(
    store: &DatabaseStore,
    entry: &WalEntry,
    removal: &Removal,
    immediate: &BTreeSet<(String, u64)>,
) -> Result<(bool, bool)> {
    let mut complete = true;
    for f in entry.files() {
        complete &= match store.client().head(&f.path).await {
            Ok(_) => true,
            Err(e) if is_missing_object(&e) => false,
            Err(e) => return Err(e),
        };
    }
    if !complete {
        return Ok((true, false));
    }
    if removal.is_empty() {
        return Ok((false, false));
    }
    let d = load_wal_data(store, entry).await?;
    Ok((
        segment_holds_removed_content(&d, removal),
        holds_immediate(&d, removal, immediate),
    ))
}

/// Computes liveness against the current manifests, leases and pins.
/// `now_us` is the store's notion of now (lease expiry is judged against
/// it, spec 07 §3.1); it must not run ahead of the store's clock, which
/// [`store_now`] guarantees.
///
/// Only the manifests that liveness depends on are read: the floor search,
/// the head, its predecessor, the floor, the drop commits of the window and
/// their predecessors (see the module docs), every pinned commit, and the
/// commits that the head's erasure records name. The cost follows the
/// compactions in the window, the pins and the erasures, never the length
/// of the window or of the log.
///
/// # Errors
///
/// Any store error while listing or reading manifests, leases, pins or
/// segment files, and an invalid lease or pin key.
pub async fn compute_liveness(store: &DatabaseStore, now_us: TimestampUs) -> Result<Liveness> {
    let Some(head_tx) = store.find_head_tx(None).await? else {
        return Ok(Liveness::default());
    };
    let (head, _, head_lists) = store.read_manifest_with_lists(head_tx).await?;
    let settings = &head.settings;
    let cutoff = TimestampUs(now_us.0.saturating_sub(secs_us(settings.retention_secs)));
    let (leases, expired_leases) = list_active_leases(store, now_us).await?;
    let lease_floor = leases
        .iter()
        .map(|l| l.tx_min)
        .min()
        .map_or(head_tx, |t| t.min(head_tx));

    let mut cache = ManifestCache::default();
    cache.read.insert(head_tx, Arc::clone(&head));
    cache.lists.insert(head_tx, head_lists);
    let floor = find_floor(store, &mut cache, lease_floor, cutoff).await?;
    let walked = liveness_commits(store, &mut cache, floor, head_tx).await?;

    let pins = store.list_pins().await?;
    let mut expired_pins = Vec::new();
    let mut pinned: BTreeSet<Tx> = BTreeSet::new();
    for p in &pins {
        if p.is_expired(now_us) {
            expired_pins.push(layout::pin_path(&p.pin_id)?);
        } else {
            pinned.insert(p.tx);
        }
    }
    let mut manifests: BTreeMap<Tx, (Arc<Manifest>, Lists)> = walked
        .iter()
        .filter_map(|t| {
            let m = cache.read.get(t)?;
            let lists = cache.lists.get(t)?;
            Some((*t, (Arc::clone(m), Arc::clone(lists))))
        })
        .collect();
    read_pinned(store, &mut manifests, &pinned).await?;
    let mut retained: BTreeSet<Tx> = (floor.get()..=head_tx.get()).filter_map(Tx::new).collect();
    retained.extend(pinned.iter().copied());
    retained.extend(manifests.keys().copied());

    let mut live: BTreeSet<String> = BTreeSet::new();
    let head_ids: BTreeSet<SegmentId> = head.segments.iter().map(|s| s.id).collect();
    let mut old_entries: BTreeMap<SegmentId, Vec<&SegmentEntry>> = BTreeMap::new();
    let head_wal: BTreeSet<SegmentId> = head.wal.iter().map(|w| w.id).collect();
    let mut old_wal: BTreeMap<SegmentId, &WalEntry> = BTreeMap::new();
    for tx in &retained {
        live.insert(layout::view_path(*tx));
    }
    for (m, lists) in manifests.values() {
        live.extend(lists.iter().map(|l| l.file().path));
        for s in &m.segments {
            live.extend(s.files().map(|f| f.path));
            if !head_ids.contains(&s.id) {
                old_entries.entry(s.id).or_default().push(s);
            }
        }
        for w in &m.wal {
            live.extend(w.files().map(|f| f.path));
            if !head_wal.contains(&w.id) {
                old_wal.entry(w.id).or_insert(w);
            }
        }
    }

    let mut erasure_forced = BTreeSet::new();
    let mut immediate = BTreeSet::new();
    if !old_entries.is_empty() || !old_wal.is_empty() {
        let (removal, head_meta) = head_removal(store, &head).await?;
        let imm = if removal.is_empty() {
            BTreeSet::new()
        } else {
            immediate_erasures(store, &head_meta, &cache.read).await?
        };
        drop(head_meta);
        let checks: Vec<_> = old_entries
            .values()
            .map(|entries| classify_old_segment(store, entries, &removal, &imm))
            .collect();
        let verdicts = try_join_ordered(checks, REBUILD_CONCURRENCY).await?;
        for ((id, entries), (forced, is_immediate)) in old_entries.iter().zip(verdicts) {
            if forced {
                tracing::debug!(segment = %id, "segment holds erased content; retention and pins do not apply");
                for e in entries {
                    for f in e.files() {
                        live.remove(&f.path);
                        if is_immediate {
                            immediate.insert(f.path.clone());
                        }
                        erasure_forced.insert(f.path);
                    }
                }
            }
        }
        let checks: Vec<_> = old_wal
            .values()
            .map(|w| classify_old_wal(store, w, &removal, &imm))
            .collect();
        let verdicts = try_join_ordered(checks, REBUILD_CONCURRENCY).await?;
        for ((id, w), (forced, is_immediate)) in old_wal.iter().zip(verdicts) {
            if forced {
                tracing::debug!(wal = %id, "wal entry holds erased content; retention and pins do not apply");
                for f in w.files() {
                    live.remove(&f.path);
                    if is_immediate {
                        immediate.insert(f.path.clone());
                    }
                    erasure_forced.insert(f.path);
                }
            }
        }
    }

    Ok(Liveness {
        head_tx: Some(head_tx),
        floor: Some(floor),
        grace_secs: settings.grace_secs,
        draft_ttl_secs: settings.draft_ttl_secs,
        retained,
        live,
        erasure_forced,
        immediate,
        expired_leases,
        expired_pins,
    })
}

/// The result of [`gc_plan`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GcPlanReport {
    /// The plan (the existing one when a plan for this head already
    /// existed).
    pub plan: GcPlan,
    /// Whether this call wrote the plan.
    pub created: bool,
    /// The floor used.
    pub floor: Option<Tx>,
    /// Planned files that are erasure-forced.
    pub erasure_forced: Vec<String>,
}

/// Phase 1 (spec 07 §4.2): lists the database and writes
/// `gc/<head tx>.json` naming every file that is not live: unreferenced
/// segment, patch and view files, `staging/` objects older than 7 days,
/// expired leases and expired pins.
///
/// A plan for the same head is never rewritten (plans are immutable); the
/// existing plan is returned with `created = false`.
///
/// # Errors
///
/// `not_found` when the manifest log is empty; any store error from the
/// liveness computation, the listings or the plan write.
pub async fn gc_plan(store: &DatabaseStore, now_us: TimestampUs) -> Result<GcPlanReport> {
    let lv = compute_liveness(store, now_us).await?;
    let Some(head_tx) = lv.head_tx else {
        return Err(NormaError::new(
            ErrorCode::NotFound,
            "the manifest log is empty",
        ));
    };
    let mut files: BTreeSet<String> = BTreeSet::new();
    for prefix in [
        layout::SEGMENTS,
        layout::PATCHES,
        layout::VIEWS,
        layout::WAL,
        layout::LISTS,
    ] {
        for m in store.client().list_prefix(prefix).await? {
            if !lv.is_live(&m.path) && !is_protected_prefix(&m.path) {
                files.insert(m.path);
            }
        }
    }
    let staging_cutoff = now_us
        .0
        .saturating_sub(STAGING_MAX_AGE_SECS.saturating_mul(MICROS));
    for m in store.client().list_prefix(layout::STAGING).await? {
        if m.last_modified.0 < staging_cutoff {
            files.insert(m.path);
        }
    }
    let draft_cutoff = now_us.0.saturating_sub(secs_us(lv.draft_ttl_secs));
    for (_, m) in store.list_drafts().await? {
        if m.last_modified.0 < draft_cutoff {
            files.insert(m.path);
        }
    }
    files.extend(lv.expired_leases.iter().cloned());
    files.extend(lv.expired_pins.iter().cloned());
    let plan = GcPlan {
        tx: head_tx,
        planned_at: now_us,
        files: files.into_iter().collect(),
    };
    let created = store.write_gc_plan(&plan).await?;
    let plan = if created {
        plan
    } else {
        store.read_gc_plan(head_tx).await?.unwrap_or(plan)
    };
    let erasure_forced = plan
        .files
        .iter()
        .filter(|f| lv.erasure_forced.contains(*f))
        .cloned()
        .collect();
    tracing::info!(tx = %head_tx, files = plan.files.len(), created, "gc plan");
    Ok(GcPlanReport {
        plan,
        created,
        floor: lv.floor,
        erasure_forced,
    })
}

/// The result of [`run_erasure_pipeline`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ErasureGcReport {
    /// The compactions that rewrote segments holding erased content.
    pub compactions: Vec<CompactionOutcome>,
    /// Change logs rewritten and staging inputs deleted (W9).
    #[serde(default)]
    pub scrub: ScrubReport,
    /// The GC plan made afterwards.
    pub plan: GcPlanReport,
    /// The immediate sweep, when `immediate` was requested.
    pub sweep: Option<GcSweepReport>,
}

/// Rewrites the first live entry that holds content of an erased or purged
/// item: a flush for the write-ahead log, up to the newest such entry,
/// before a compaction for a segment. `None` when no live entry holds any.
async fn rewrite_next(
    committer: &Committer,
    now_us: TimestampUs,
) -> Result<Option<CompactionOutcome>> {
    let store: &DatabaseStore = committer.store();
    let (head, _) = store.read_head(None).await?;
    let (removal, meta, snap) = Box::pin(head_state(store, &head)).await?;
    let holds = |id: SegmentId| {
        meta.get(&id)
            .is_some_and(|d| segment_holds_removed_content(d, &removal))
    };
    let logged = head.wal.iter().rev().find(|w| holds(w.id));
    if let Some(plan) = logged.and_then(|w| {
        select_wal_flush_plan(&head, WalFlushTrigger::Erasure { through: w.id }, now_us)
    }) {
        drop((meta, snap));
        return Box::pin(execute_wal_flush(committer, &plan))
            .await
            .map(Some);
    }
    let flagged = segments_with_removed_content(&head, &snap);
    let mut next = head
        .segments
        .iter()
        .find(|s| flagged.contains_key(&s.id))
        .or_else(|| head.segments.iter().find(|s| holds(s.id)));
    drop((meta, snap));
    if next.is_none() {
        for s in &head.segments {
            if holds_removed_vectors(store, s, &removal).await? {
                next = Some(s);
                break;
            }
        }
    }
    let Some(seg) = next else { return Ok(None) };
    let plan = CompactionPlan {
        reason: CompactionReason::Erasure,
        inputs: vec![seg.id],
        output_level: seg.level,
        planned_tx: head.tx,
        planned_at: now_us,
        detail: format!("segment {} holds erased or purged content", seg.id),
    };
    Box::pin(execute_compaction(committer, &plan))
        .await
        .map(Some)
}

/// Makes every effective erasure physical (spec 07 §5):
///
/// 1. flushes the write-ahead log up to the newest entry holding content
///    of an erased or purged item ([`execute_wal_flush`]), then compacts,
///    one by one, every live segment holding such content. A flush or
///    compaction that loses to a concurrent one is planned again from the
///    new head, so this ends only when no live entry holds such content;
/// 2. removes the URIs of erased nodes from `changes/<tx>.parquet` and
///    deletes the `staging/` inputs of batches that wrote erased items
///    ([`scrub_erasure_traces`]);
/// 3. plans collection of the obsolete files (segments and `wal/`
///    entries), overriding retention and pins;
/// 4. with `immediate`, deletes the erasure-forced files at once, after the
///    flush and the compaction that may still read them (other readers
///    scanning them may fail); otherwise they go after `grace_secs`.
///
/// A flush or compaction built before the erasure cannot bring the content
/// back: its inputs hold the content too, so they are live until it
/// commits, and step 1 waits for it to finish.
///
/// Time is the store's, read once at the start ([`store_now`]).
///
/// # Errors
///
/// Any error from [`store_now`], a flush or a compaction
/// ([`execute_compaction`]), [`gc_plan`] or the immediate sweep, and
/// `unavailable` when live entries still hold erased content after
/// `MAX_ERASURE_ROUNDS` rounds. Compactions committed before the error stay
/// committed.
pub async fn run_erasure_pipeline(
    committer: &Committer,
    immediate: bool,
) -> Result<ErasureGcReport> {
    let store: &DatabaseStore = committer.store();
    let now_us = store_now(store).await?;
    let mut compactions = Vec::new();
    let mut rounds = 0;
    loop {
        match Box::pin(rewrite_next(committer, now_us)).await {
            Ok(None) => break,
            Ok(Some(outcome)) => compactions.push(outcome),
            Err(e) if e.code() == ErrorCode::Conflict => {
                tracing::debug!(error = %e, "erasure rewrite lost a race; planning again");
            }
            Err(e) => return Err(e),
        }
        rounds += 1;
        if rounds == MAX_ERASURE_ROUNDS {
            return Err(NormaError::new(
                ErrorCode::Unavailable,
                format!("live entries still hold erased content after {rounds} rewrites"),
            ));
        }
    }
    let (head, _) = store.read_head(None).await?;
    let (_, meta, snap) = Box::pin(head_state(store, &head)).await?;
    drop(meta);
    let scrub = Box::pin(scrub_erasure_traces(store, &head, &snap)).await?;
    drop(snap);
    let plan = Box::pin(gc_plan(store, now_us)).await?;
    let sweep = if immediate {
        let _flush = committer.lock_flush().await;
        let _compaction = committer.lock_compaction().await;
        Some(Box::pin(sweep(store, now_us, SweepMode::ForceErasure)).await?)
    } else {
        None
    };
    Ok(ErasureGcReport {
        compactions,
        scrub,
        plan,
        sweep,
    })
}

/// Which of the head's erasures and purges count as reaching a commit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Reach {
    /// Only those committed after the commit: from each on, logical
    /// erasure hides content the commit's files still hold.
    Later,
    /// Every one, whenever committed: physical erasure collects the files
    /// that hold removed content of an item the commit holds, so each is
    /// counted as if committed right after the commit.
    Any,
}

/// The head's snapshot, which records every erasure and purge.
async fn head_snapshot(store: &DatabaseStore, head_tx: Tx) -> Result<DatabaseSnapshot> {
    let (head, _) = store.read_manifest_arc(head_tx).await?;
    DatabaseSnapshot::load_without_shadows(store, &head).await
}

/// Whether an erasure or purge recorded in `head` reaches content `m`
/// holds, in any of its rows, state rows included ([`removal_reaches`]),
/// counting the removals that `reach` names.
async fn reached_by_removal(
    store: &DatabaseStore,
    m: &Manifest,
    head: &DatabaseSnapshot,
    reach: Reach,
) -> Result<bool> {
    let after = m.tx.checked_next();
    let at = |tx: Tx| match (reach, after) {
        (Reach::Any, Some(a)) => tx.max(a),
        (Reach::Any | Reach::Later, _) => tx,
    };
    let removed = head
        .erasures()
        .filter_map(|e| {
            parse_target_type(&e.target_type).map(|t| Removed::Item(t, e.target_id, at(e.tx)))
        })
        .chain(
            head.withdrawals()
                .filter(|w| w.purge)
                .map(|w| Removed::Batch(w.batch_id.as_str(), at(w.tx))),
        );
    removal_reaches(store, m, removed).await
}

/// Whether commit `tx` is still exactly replayable: its manifest and every
/// file it names exist, and no later commit erases or purges content it
/// holds. Otherwise `replay_unavailable`, with the reason `erased` when a
/// later erasure or purge reaches the commit, or when a file is gone and
/// any erasure or purge the head records reaches it, so that erasure may
/// have forced the collection (spec 07 §5, D28), else `retention`.
///
/// # Errors
///
/// `replay_unavailable` as described above; any other store error while
/// reading the manifests or the head's snapshot or probing the files.
pub async fn check_exact_replay(store: &DatabaseStore, tx: Tx) -> Result<()> {
    let manifest = match store.read_manifest_arc(tx).await {
        Ok((m, _)) => m,
        Err(e) if is_missing_object(&e) => {
            return Err(NormaError::with_details(
                ErrorCode::ReplayUnavailable,
                format!("the manifest of commit {tx} is gone"),
                vec![ErrorDetail::rule("retention", "manifest missing")],
            ))
        }
        Err(e) if e.code() == ErrorCode::ReplayUnavailable => {
            return Err(NormaError::with_details(
                ErrorCode::ReplayUnavailable,
                e.message().to_owned(),
                vec![ErrorDetail::rule("retention", "segment list collected")],
            ))
        }
        Err(e) => return Err(e),
    };
    let head_tx = store.find_head_tx(None).await?.map_or(tx, |h| h.max(tx));
    let mut head = None;
    if head_tx > tx {
        let snap = head_snapshot(store, head_tx).await?;
        if reached_by_removal(store, &manifest, &snap, Reach::Later).await? {
            return Err(NormaError::with_details(
            ErrorCode::ReplayUnavailable,
            format!("commit {tx} cannot be replayed exactly: a later commit erases or purges content it holds"),
                vec![ErrorDetail::rule("erased", "a later erasure or purge reaches it")],
            ));
        }
        head = Some(snap);
    }
    let probes: Vec<_> = manifest
        .files()
        .map(|f| async move {
            match store.client().head(&f.path).await {
                Ok(meta) if meta.size == f.size => Ok(None),
                Ok(_) => Ok(Some(f.path)),
                Err(e) if is_missing_object(&e) => Ok(Some(f.path)),
                Err(e) => Err(e),
            }
        })
        .collect();
    let first = find_first_ordered(probes, IO_CONCURRENCY, |r| !matches!(r, Ok(None))).await;
    let Some(path) = first.transpose()?.flatten() else {
        return Ok(());
    };
    let head = match head {
        Some(snap) => snap,
        None => head_snapshot(store, head_tx).await?,
    };
    let reason = if reached_by_removal(store, &manifest, &head, Reach::Any).await? {
        "erased"
    } else {
        "retention"
    };
    Err(NormaError::with_details(
        ErrorCode::ReplayUnavailable,
        format!("commit {tx} cannot be replayed exactly: {path} was deleted ({reason})"),
        vec![ErrorDetail::rule(reason, format!("{path} is gone"))],
    ))
}
