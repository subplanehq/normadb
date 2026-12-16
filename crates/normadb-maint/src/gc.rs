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
//! records older than `draft_ttl_secs` are collected.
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
//! than `grace_secs`, every planned file that is *still* not live by a fresh
//! liveness computation, then deletes the plan. A planned file whose store
//! last-modified time is less than `grace_secs` old is kept (an upload in
//! flight, or clock skew between the caller and the store) unless the
//! sweep forces the grace window or the file is erasure-forced. Both are
//! idempotent and safe to resume after a crash at any point.
//!
//! # Incomplete multipart uploads
//!
//! [`gc_sweep`] also aborts every journaled multipart segment upload whose
//! record is older than `grace_secs` by store time
//! ([`abort_stale_multipart_uploads`], spec 02 §2.1): such an upload was
//! orphaned by a crashed or failed writer. Younger uploads may still be in
//! progress and are left alone, whatever `force_grace_override` says.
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

use normadb_store::{layout, DatabaseStore, GcPlan, Manifest, SegmentEntry, WalEntry};
use normadb_types::{
    CommitKind, ErrorCode, ErrorDetail, MentionId, NormaError, Result, SegmentId, TimestampUs, Tx,
};
use normadb_write::build::segment::{load_segment_data, load_wal_data, LoadScope, SegmentData};
use normadb_write::build::DatabaseSnapshot;
use normadb_write::commit::Committer;
use serde::{Deserialize, Serialize};

use crate::compaction::{execute_compaction, CompactionOutcome, CompactionPlan, CompactionReason};
use crate::content::{
    holds_removed_vectors, load_segment_map, segment_holds_removed_content, snapshot_of,
    version_has_content, Removal,
};
use crate::fanout::{find_first_ordered, try_join_ordered, IO_CONCURRENCY, REBUILD_CONCURRENCY};
use crate::leases::list_active_leases;
use crate::scrub::{scrub_erasure_traces, ScrubReport};
use crate::wal_flush::{execute_wal_flush, select_wal_flush_plan, WalFlushTrigger};

const MICROS: i64 = 1_000_000;
/// `staging/` objects older than this are collected (spec 07 §4.2).
pub const STAGING_MAX_AGE_SECS: i64 = 7 * 24 * 3600;
/// Upper bound on compaction rounds in [`run_erasure_pipeline`].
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

fn is_protected_prefix(path: &str) -> bool {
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
fn is_under(path: &str, dir: &str) -> bool {
    path.strip_prefix(dir).is_some_and(|r| r.starts_with('/'))
}

#[inline]
fn prev_tx(tx: Tx) -> Option<Tx> {
    tx.get().checked_sub(1).and_then(Tx::new)
}

/// Reads the manifests of `txs` concurrently (bounded), in input order.
async fn read_manifests(store: &DatabaseStore, txs: &[Tx]) -> Result<Vec<(Tx, Arc<Manifest>)>> {
    let reads: Vec<_> = txs
        .iter()
        .map(|&tx| async move { store.read_manifest_arc(tx).await.map(|(m, _)| (tx, m)) })
        .collect();
    try_join_ordered(reads, IO_CONCURRENCY).await
}

/// The manifests read by one liveness computation, each read at most once.
#[derive(Default)]
struct ManifestCache {
    read: BTreeMap<Tx, Arc<Manifest>>,
}

impl ManifestCache {
    async fn get(&mut self, store: &DatabaseStore, tx: Tx) -> Result<Arc<Manifest>> {
        if let Some(m) = self.read.get(&tx) {
            return Ok(Arc::clone(m));
        }
        let (m, _) = store.read_manifest_arc(tx).await?;
        self.read.insert(tx, Arc::clone(&m));
        Ok(m)
    }

    async fn get_all(&mut self, store: &DatabaseStore, txs: &[Tx]) -> Result<()> {
        let missing: Vec<Tx> = txs
            .iter()
            .copied()
            .filter(|t| !self.read.contains_key(t))
            .collect();
        for (tx, m) in read_manifests(store, &missing).await? {
            self.read.insert(tx, m);
        }
        Ok(())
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
    if cache.get(store, start).await?.committed_at < cutoff {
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
            if cache.get(store, first).await?.committed_at < cutoff {
                break first;
            }
            return Ok(first);
        };
        if cache.get(store, probe).await?.committed_at < cutoff {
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
        if cache.get(store, t).await?.committed_at < cutoff {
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
    retained: &mut BTreeMap<Tx, Arc<Manifest>>,
    pinned: &BTreeSet<Tx>,
) -> Result<()> {
    let reads: Vec<_> = pinned
        .iter()
        .copied()
        .filter(|tx| !retained.contains_key(tx))
        .map(|tx| async move {
            match store.read_manifest_arc(tx).await {
                Ok((m, _)) => Ok(Some((tx, m))),
                Err(e) if e.code() == ErrorCode::NotFound => Ok(None),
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

fn collect_immediate(m: &Manifest, out: &mut BTreeSet<(String, u64)>) {
    let Some(list) = m
        .summary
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
            Some(m) => collect_immediate(m, &mut out),
            None => unread.push(tx),
        }
    }
    for (_, m) in read_manifests(store, &unread).await? {
        collect_immediate(&m, &mut out);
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
    let mut meta = load_segment_map(store, &head.segments, LoadScope::Metadata).await?;
    for w in &head.wal {
        meta.insert(w.id, load_wal_data(store, w).await?);
    }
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
                Err(e) if e.code() == ErrorCode::NotFound => Ok(false),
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
    let removed = vectors || segment_holds_removed_content(&d, removal);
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
            Err(e) if e.code() == ErrorCode::NotFound => false,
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
/// it, spec 07 §3.1).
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
    let (head, _) = store.read_manifest_arc(head_tx).await?;
    let settings = &head.settings;
    let retention = i64::try_from(settings.retention_secs)
        .unwrap_or(i64::MAX)
        .saturating_mul(MICROS);
    let cutoff = TimestampUs(now_us.0.saturating_sub(retention));
    let (leases, expired_leases) = list_active_leases(store, now_us).await?;
    let lease_floor = leases
        .iter()
        .map(|l| l.tx_min)
        .min()
        .map_or(head_tx, |t| t.min(head_tx));

    let mut cache = ManifestCache::default();
    cache.read.insert(head_tx, Arc::clone(&head));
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
    let mut manifests: BTreeMap<Tx, Arc<Manifest>> = walked
        .iter()
        .filter_map(|t| cache.read.get(t).map(|m| (*t, Arc::clone(m))))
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
    for m in manifests.values() {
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
    let draft_ttl = i64::try_from(lv.draft_ttl_secs)
        .unwrap_or(i64::MAX)
        .saturating_mul(MICROS);
    let draft_cutoff = now_us.0.saturating_sub(draft_ttl);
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

/// The result of [`abort_stale_multipart_uploads`].
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MultipartGcReport {
    /// Keys of the segment files whose stale uploads were aborted.
    pub aborted: Vec<String>,
    /// Uploads younger than `grace_secs`, left alone.
    pub pending: u64,
    /// Stale uploads whose abort failed; a later sweep retries them.
    pub failed: u64,
}

/// Aborts every journaled multipart upload whose record is at least
/// `grace_secs` old at `now_us` (store time) and deletes its record
/// (spec 02 §2.1). A failed abort is logged and counted, not returned: the
/// record stays and a later run retries it.
///
/// # Errors
///
/// Store errors from listing or reading the journal, and `corrupt` for an
/// unreadable record.
pub async fn abort_stale_multipart_uploads(
    store: &DatabaseStore,
    now_us: TimestampUs,
    grace_secs: u64,
) -> Result<MultipartGcReport> {
    let grace = i64::try_from(grace_secs)
        .unwrap_or(i64::MAX)
        .saturating_mul(MICROS);
    let mut report = MultipartGcReport::default();
    for upload in store.client().list_multipart_uploads().await? {
        if now_us.0.saturating_sub(upload.last_modified.0) < grace {
            report.pending += 1;
            continue;
        }
        match store.client().abort_multipart_upload(&upload).await {
            Ok(()) => report.aborted.push(upload.record.path),
            Err(e) => {
                tracing::warn!(
                    path = %upload.record.path,
                    error = %e,
                    "cannot abort a stale multipart upload"
                );
                report.failed += 1;
            }
        }
    }
    Ok(report)
}

/// The result of [`gc_sweep`].
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GcSweepReport {
    /// Files (and lease / pin records) deleted by this call.
    pub deleted: Vec<String>,
    /// Planned files kept because they became live again.
    pub kept_live: Vec<String>,
    /// Planned files already gone (a resumed sweep).
    pub already_missing: u64,
    /// Planned files whose plan is still inside the grace window.
    pub pending: u64,
    /// Plans finished and deleted.
    pub plans_completed: Vec<Tx>,
    /// Plans still inside the grace window.
    pub plans_pending: Vec<Tx>,
    /// Stale multipart uploads aborted, by segment-file key.
    #[serde(default)]
    pub aborted_uploads: Vec<String>,
    /// Multipart uploads still inside the grace window.
    #[serde(default)]
    pub pending_uploads: u64,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum SweepMode {
    /// Only plans older than `grace_secs` (and `immediate` erasures).
    Normal,
    /// Every plan, whatever its age.
    ForceAll,
    /// Normal, plus every erasure-forced file at once.
    ForceErasure,
}

/// Deletes `path` when it exists. With `written_by = Some(t)`, an object the
/// store last modified after `t` is kept and counted as pending: it may be
/// an upload still in flight, or the caller's clock may run behind the
/// store's.
async fn delete_existing(
    store: &DatabaseStore,
    path: &str,
    written_by: Option<TimestampUs>,
    report: &mut GcSweepReport,
) -> Result<()> {
    match store.client().head(path).await {
        Ok(meta) if written_by.is_some_and(|t| meta.last_modified > t) => {
            report.pending += 1;
        }
        Ok(_) => {
            store.client().delete(path).await?;
            report.deleted.push(path.to_owned());
        }
        Err(e) if e.code() == ErrorCode::NotFound => report.already_missing += 1,
        Err(e) => return Err(e),
    }
    Ok(())
}

async fn sweep(
    store: &DatabaseStore,
    now_us: TimestampUs,
    mode: SweepMode,
) -> Result<GcSweepReport> {
    let lv = compute_liveness(store, now_us).await?;
    let grace = i64::try_from(lv.grace_secs)
        .unwrap_or(i64::MAX)
        .saturating_mul(MICROS);
    let grace_start = TimestampUs(now_us.0.saturating_sub(grace));
    let settled_by = (mode != SweepMode::ForceAll).then_some(grace_start);
    let draft_ttl = i64::try_from(lv.draft_ttl_secs)
        .unwrap_or(i64::MAX)
        .saturating_mul(MICROS);
    let draft_cutoff = TimestampUs(now_us.0.saturating_sub(draft_ttl));
    let mut report = GcSweepReport::default();
    let mut handled: BTreeSet<String> = BTreeSet::new();
    for (tx, _) in store.list_gc_plans().await? {
        let Some(plan) = store.read_gc_plan(tx).await? else {
            continue;
        };
        let due =
            mode == SweepMode::ForceAll || now_us.0.saturating_sub(plan.planned_at.0) >= grace;
        for f in &plan.files {
            if !handled.insert(f.clone()) {
                continue;
            }
            if let Some(reader) = layout::json_stem(layout::LEASES, f) {
                if !due {
                    report.pending += 1;
                    continue;
                }
                match store.read_lease(reader).await? {
                    None => report.already_missing += 1,
                    Some(l) if l.is_expired(now_us) => {
                        store.delete_lease(reader).await?;
                        report.deleted.push(f.clone());
                    }
                    Some(_) => report.kept_live.push(f.clone()),
                }
                continue;
            }
            if let Some(pin_id) = layout::json_stem(layout::PINS, f) {
                if !due {
                    report.pending += 1;
                    continue;
                }
                match store.read_pin(pin_id).await? {
                    None => report.already_missing += 1,
                    Some(p) if p.is_expired(now_us) => {
                        store.delete_pin(pin_id).await?;
                        report.deleted.push(f.clone());
                    }
                    Some(_) => report.kept_live.push(f.clone()),
                }
                continue;
            }
            if is_protected_prefix(f) {
                continue;
            }
            if is_under(f, layout::STAGING) {
                if due {
                    delete_existing(store, f, None, &mut report).await?;
                } else {
                    report.pending += 1;
                }
                continue;
            }
            if layout::parse_draft_path(f).is_some() {
                if due {
                    delete_existing(store, f, Some(draft_cutoff), &mut report).await?;
                } else {
                    report.pending += 1;
                }
                continue;
            }
            if lv.is_live(f) {
                report.kept_live.push(f.clone());
                continue;
            }
            let forced_now = lv.erasure_forced.contains(f)
                && (lv.immediate.contains(f) || mode == SweepMode::ForceErasure);
            if forced_now {
                delete_existing(store, f, None, &mut report).await?;
            } else if due {
                delete_existing(store, f, settled_by, &mut report).await?;
            } else {
                report.pending += 1;
            }
        }
        if due {
            store.delete_gc_plan(tx).await?;
            report.plans_completed.push(tx);
        } else {
            report.plans_pending.push(tx);
        }
    }
    for f in &lv.erasure_forced {
        if handled.contains(f) {
            continue;
        }
        if lv.immediate.contains(f) || mode == SweepMode::ForceErasure {
            delete_existing(store, f, None, &mut report).await?;
        }
    }
    if lv.head_tx.is_some() {
        let uploads = abort_stale_multipart_uploads(store, now_us, lv.grace_secs).await?;
        report.aborted_uploads = uploads.aborted;
        report.pending_uploads = uploads.pending;
    }
    tracing::info!(
        deleted = report.deleted.len(),
        kept = report.kept_live.len(),
        pending = report.pending,
        "gc sweep"
    );
    Ok(report)
}

/// Phase 2 (spec 07 §4.2): for each plan older than `grace_secs` (every
/// plan with `force_grace_override`), recomputes liveness against the
/// current manifests, leases and pins and deletes every planned file that
/// is still not live, then deletes the plan. Files of erasures marked
/// `immediate` are deleted without waiting. Without `force_grace_override`,
/// a planned data file the store modified less than `grace_secs` before
/// `now_us` is kept for a later sweep. Multipart uploads journaled more
/// than `grace_secs` ago are aborted ([`abort_stale_multipart_uploads`]).
/// Idempotent and crash-safe.
///
/// # Errors
///
/// Any store error from the liveness computation, reading plans, leases or
/// pins, or deleting a file. Files deleted before the error stay deleted; a
/// re-run finishes the sweep.
pub async fn gc_sweep(
    store: &DatabaseStore,
    now_us: TimestampUs,
    force_grace_override: bool,
) -> Result<GcSweepReport> {
    let mode = if force_grace_override {
        SweepMode::ForceAll
    } else {
        SweepMode::Normal
    };
    sweep(store, now_us, mode).await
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

/// Makes every effective erasure physical (spec 07 §5):
///
/// 1. flushes the write-ahead log up to the newest entry holding content
///    of an erased or purged item ([`execute_wal_flush`]), then compacts,
///    one by one, every live segment holding such content;
/// 2. removes the URIs of erased nodes from `changes/<tx>.parquet` and
///    deletes the `staging/` inputs of batches that wrote erased items
///    ([`scrub_erasure_traces`]);
/// 3. plans collection of the obsolete files (segments and `wal/`
///    entries), overriding retention and pins;
/// 4. with `immediate`, deletes the erasure-forced files at once (readers
///    scanning them may fail); otherwise they go after `grace_secs`.
///
/// # Errors
///
/// Any error from a flush or a compaction ([`execute_compaction`]), [`gc_plan`] or the
/// immediate sweep. Compactions committed before the error stay committed.
pub async fn run_erasure_pipeline(
    committer: &Committer,
    immediate: bool,
    now_us: TimestampUs,
) -> Result<ErasureGcReport> {
    let store: &DatabaseStore = committer.store();
    let mut compactions = Vec::new();
    for _ in 0..MAX_ERASURE_ROUNDS {
        let (head, _) = store.read_head(None).await?;
        let (removal, meta) = Box::pin(head_removal(store, &head)).await?;
        let wal_hit = head
            .wal
            .iter()
            .rev()
            .find(|w| {
                meta.get(&w.id)
                    .is_some_and(|d| segment_holds_removed_content(d, &removal))
            })
            .map(|w| w.id);
        if let Some(through) = wal_hit {
            drop(meta);
            let trigger = WalFlushTrigger::Erasure { through };
            let Some(plan) = select_wal_flush_plan(&head, trigger, now_us) else {
                break;
            };
            let outcome = Box::pin(execute_wal_flush(committer, &plan)).await?;
            compactions.push(outcome);
            continue;
        }
        let mut next = meta
            .iter()
            .filter(|(id, _)| head.segment(**id).is_some())
            .find(|(_, d)| segment_holds_removed_content(d, &removal))
            .map(|(id, _)| *id);
        drop(meta);
        if next.is_none() {
            for s in &head.segments {
                if holds_removed_vectors(store, s, &removal).await? {
                    next = Some(s.id);
                    break;
                }
            }
        }
        let Some(seg) = next else { break };
        let level = head.segment(seg).map_or(0, |s| s.level);
        let plan = CompactionPlan {
            reason: CompactionReason::Erasure,
            inputs: vec![seg],
            output_level: level,
            planned_tx: head.tx,
            planned_at: now_us,
            detail: format!("segment {seg} holds erased or purged content"),
        };
        let outcome = Box::pin(execute_compaction(committer, &plan)).await?;
        compactions.push(outcome);
    }
    let (head, _) = store.read_head(None).await?;
    let (_, meta, snap) = Box::pin(head_state(store, &head)).await?;
    drop(meta);
    let scrub = Box::pin(scrub_erasure_traces(store, &head, &snap)).await?;
    drop(snap);
    let plan = Box::pin(gc_plan(store, now_us)).await?;
    let sweep = if immediate {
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

/// Whether commit `tx` is still exactly replayable: its manifest and every
/// file it names exist. Otherwise `replay_unavailable`, with the reason
/// `erased` when a later erase or rollback commit explains the loss
/// (spec 07 §5), else `retention`.
///
/// # Errors
///
/// `replay_unavailable` as described above; any other store error while
/// reading the manifest or probing its files.
pub async fn check_exact_replay(store: &DatabaseStore, tx: Tx) -> Result<()> {
    let manifest = match store.read_manifest_arc(tx).await {
        Ok((m, _)) => m,
        Err(e) if e.code() == ErrorCode::NotFound => {
            return Err(NormaError::with_details(
                ErrorCode::ReplayUnavailable,
                format!("the manifest of commit {tx} is gone"),
                vec![ErrorDetail::rule("retention", "manifest missing")],
            ))
        }
        Err(e) => return Err(e),
    };
    let probes: Vec<_> = manifest
        .files()
        .map(|f| async move {
            match store.client().head(&f.path).await {
                Ok(meta) if meta.size == f.size => Ok(None),
                Ok(_) => Ok(Some(f.path)),
                Err(e) if e.code() == ErrorCode::NotFound => Ok(Some(f.path)),
                Err(e) => Err(e),
            }
        })
        .collect();
    let first = find_first_ordered(probes, IO_CONCURRENCY, |r| !matches!(r, Ok(None))).await;
    let Some(path) = first.transpose()?.flatten() else {
        return Ok(());
    };
    let head = store.find_head_tx(None).await?.unwrap_or(tx);
    let mut erased = false;
    let mut t = tx.checked_next();
    while let Some(cur) = t.filter(|c| *c <= head) {
        if let Ok((m, _)) = store.read_manifest_arc(cur).await {
            if matches!(m.kind, CommitKind::Erase | CommitKind::Rollback) {
                erased = true;
                break;
            }
        }
        t = cur.checked_next();
    }
    let reason = if erased { "erased" } else { "retention" };
    Err(NormaError::with_details(
        ErrorCode::ReplayUnavailable,
        format!("commit {tx} cannot be replayed exactly: {path} was deleted ({reason})"),
        vec![ErrorDetail::rule(reason, format!("{path} is gone"))],
    ))
}
