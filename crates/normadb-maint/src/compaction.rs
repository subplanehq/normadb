//! Compaction: the policy that picks input segments (spec 07 §2.1), the
//! procedure that rewrites them into one output segment (§2.2, §2.3), and
//! the rehome that moves vectors added to passages of another segment into
//! that segment (§2.4).
//!
//! # The output segment
//!
//! The output holds every row of its inputs, except:
//!
//! * content of erased items and of items withdrawn with `purge = true`
//!   (see the `content` module for exactly what is blanked or dropped);
//! * superseded state rows older than `state_history`.
//!
//! Its sidecars are built from scratch with the same build-context rule a
//! G-REBUILD rebuild uses ([`normadb_build::segment`]): the output's own
//! rows plus the rows of every *other* live segment with `tx` strictly
//! below the output's `tx_max`. This folds the inputs' state patches in,
//! keeps only the latest state of every edge in the graph sidecars, and
//! makes the output's sidecars rebuildable byte for byte from canonical
//! data (G-REBUILD, checked by `verify`).
//!
//! Folding includes the inputs' shadow lists (spec 07 §2.2): the build
//! context derives, for every key of an output version, its resolution set
//! at the build commit from the non-input segments **and** the output's own
//! rows, and the temporal sidecar carries the shadow records derived anew
//! from it under the pack's supersession policy (with `eto`, `frag`,
//! `vast` and `meta.assert_lo/hi`). The output's manifest zone map
//! (`min_asserted_at`, `has_undated`) comes from the same build. The
//! committer then writes the output's state patch for every override after
//! the output's `tx_max` (`normadb_commit::patches`), or none.
//!
//! The output's `tx_max` (call it `T`) is the latest commit `<= B` that no
//! row of a non-input segment carries, so that "rows below `T`" sees every
//! non-input row the output depends on. Any state change after `T` is
//! covered by the state patch the committer writes for the output.
//! When every candidate collides, the colliding segments join the inputs.
//!
//! # State history pruning
//!
//! With `state_history = Seconds(n)`, a state row is pruned when
//!
//! * a later state row of the same item exists (it is superseded),
//! * its commit is more than `n` seconds older than the base commit `B`,
//! * it is not the item's creation row (the row at the item's
//!   `created_tx`, which attributes the item to its batch for rollbacks and
//!   withdrawals, spec 03 §10), and
//! * no segment outside the inputs holds a row of the item (so the build
//!   context of every other segment, and therefore its G-REBUILD hash, is
//!   unchanged), and
//! * for a version state row: no segment outside the inputs holds a
//!   version row or a version state row of **any** version of the same
//!   version key `(node_id, variant)`. Shadow records of a version depend
//!   on the state of every member of its key, so a non-input segment whose
//!   sidecar (or state patch) was derived against an intermediate state of
//!   a sibling stays rebuildable byte for byte (spec 07 §2.2, "Protected
//!   state history").
//!
//! The latest state row of every item is always kept. IDs are never changed
//! or reused.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};

use normadb_build::segment::{
    build_all_sidecars_streamed, check_segment_passages, rebuild_segment_sidecars_from_canonical,
    sort_segment_data, write_segment_to_store_streamed, EmptyContext, LoadScope, SegmentData,
    SidecarBuildContext, DEFAULT_MAX_SEGMENT_PASSAGES,
};
use normadb_build::{PackAnalyzers, ReservationRequest, SnapshotView};
use normadb_canonical::VectorRow;
use normadb_commit::Committer;
use normadb_pack::DomainPack;
use normadb_sidecar::TempLocation;
use normadb_store::{DatabaseStore, LexicalFieldStats, Manifest, SegmentEntry, SegmentRowCounts};
use normadb_types::{
    DbSettings, EdgeId, ErrorCode, MentionId, NodeId, NormaError, Result, SegmentId, Sha256,
    StateHistoryPolicy, TargetType, TimestampUs, Tx, VersionId, VersionKey,
};
use serde::{Deserialize, Serialize};

use normadb_build::source_is_blank;

use crate::content::{
    created_batch, edge_has_content, load_segment_map, snapshot_of, strip_removed_content,
    version_has_content, Removal, RemovedContent,
};
use crate::fanout::{join_ordered, try_join_ordered, IO_CONCURRENCY, REBUILD_CONCURRENCY};
use crate::kway::load_inputs_streamed;

/// Why a compaction was planned (spec 07 §2.1).
#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CompactionReason {
    /// A live segment holds content of an erased or purged item.
    Erasure,
    /// The segment's state patch overrides too many of its versions.
    PatchRatio,
    /// Too many of the segment's indexed edges are tombstoned.
    TombstoneRatio,
    /// A level holds `fanout` segments.
    Fanout,
    /// Requested explicitly (`POST /v1/db/{db}/compact`, `normad compact`).
    Forced,
    /// A segment holds vectors added to passages of another segment
    /// (`ids.added_vectors`): each input is rewritten on its own and the
    /// vectors move to the segment holding their passages.
    Rehome,
}

/// The passage cap of a compaction merge: the database's
/// `compaction.max_segment_passages`, never above
/// [`DEFAULT_MAX_SEGMENT_PASSAGES`] until streaming builds land.
#[must_use]
#[inline]
pub fn effective_max_segment_passages(settings: &DbSettings) -> u64 {
    settings
        .compaction
        .max_segment_passages
        .min(DEFAULT_MAX_SEGMENT_PASSAGES)
}

/// Whether a compaction merges segments into a larger one (and so is bound
/// by [`DEFAULT_MAX_SEGMENT_PASSAGES`] when it runs); rewrites of one
/// segment never grow it.
fn is_merge(reason: CompactionReason, inputs: usize) -> bool {
    inputs > 1 && matches!(reason, CompactionReason::Fanout | CompactionReason::Forced)
}

/// A chosen set of input segments and the level of the output.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompactionPlan {
    /// Why.
    pub reason: CompactionReason,
    /// The input segments, ascending.
    pub inputs: Vec<SegmentId>,
    /// The level of the output segment.
    pub output_level: u32,
    /// The head the plan was made against.
    pub planned_tx: Tx,
    /// When the plan was made.
    pub planned_at: TimestampUs,
    /// A human-readable explanation.
    pub detail: String,
}

/// The result of [`execute_compaction`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompactionOutcome {
    /// The `compaction` commit.
    pub tx: Tx,
    /// Its manifest hash.
    pub manifest_sha256: Sha256,
    /// The base commit `B` the inputs were read at.
    pub base_tx: Tx,
    /// The segments removed (the plan's inputs, plus any that had to join).
    pub removed: Vec<SegmentId>,
    /// The output segment, if any row remained.
    pub added: Option<SegmentId>,
    /// The output's `tx_max`.
    pub output_tx_max: Option<Tx>,
    /// Row counts of the outputs, summed.
    pub rows: SegmentRowCounts,
    /// Content physically removed.
    pub removed_content: RemovedContent,
    /// Superseded state rows pruned by `state_history`.
    pub pruned_state_rows: u64,
    /// The further output segments, ascending: a rehome rewrites each input
    /// into its own output and `added` names only the first. Empty
    /// otherwise.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extra_outputs: Vec<SegmentId>,
}

fn level_of(m: &Manifest, ids: &[SegmentId]) -> u32 {
    ids.iter()
        .filter_map(|id| m.segment(*id))
        .map(|s| s.level)
        .max()
        .unwrap_or(0)
}

/// A plan that rewrites every live segment into one (`compact_all`).
/// `None` when the database has no segment.
#[must_use]
pub fn compact_all(manifest: &Manifest) -> Option<CompactionPlan> {
    let inputs: Vec<SegmentId> = manifest.segments.iter().map(|s| s.id).collect();
    if inputs.is_empty() {
        return None;
    }
    Some(CompactionPlan {
        reason: CompactionReason::Forced,
        output_level: level_of(manifest, &inputs),
        detail: format!("forced compaction of all {} live segments", inputs.len()),
        inputs,
        planned_tx: manifest.tx,
        planned_at: TimestampUs::now(),
    })
}

/// A plan that rewrites the listed live segments into one. Every ID must be
/// live; duplicates are ignored.
///
/// # Errors
///
/// `invalid_request` when `segment_ids` is empty; `not_found` when an ID is
/// not live at `manifest.tx`.
pub fn compact_segments(manifest: &Manifest, segment_ids: &[SegmentId]) -> Result<CompactionPlan> {
    let inputs: BTreeSet<SegmentId> = segment_ids.iter().copied().collect();
    if inputs.is_empty() {
        return Err(NormaError::invalid_request("no segment to compact"));
    }
    for id in &inputs {
        if manifest.segment(*id).is_none() {
            return Err(NormaError::new(
                ErrorCode::NotFound,
                format!("segment {id} is not live at tx {}", manifest.tx),
            ));
        }
    }
    let inputs: Vec<SegmentId> = inputs.into_iter().collect();
    Ok(CompactionPlan {
        reason: CompactionReason::Forced,
        output_level: level_of(manifest, &inputs),
        detail: format!("forced compaction of {} segment(s)", inputs.len()),
        inputs,
        planned_tx: manifest.tx,
        planned_at: TimestampUs::now(),
    })
}

/// Live segments holding content that must be physically removed, with the
/// earliest commit that requires it (erasure or purge `tx`), from the head
/// snapshot alone: blanked text, sources and state notes of erased or
/// purged items (W9), and the node row of an erased node or node
/// attributes that lies in a segment older than every segment that may
/// hold the erasure record (compaction outputs always take a fresh, higher
/// segment ID, so a stripped node row never stays flagged). A segment
/// whose `ids.added_vectors` range holds a removed version is flagged by
/// the same rule, as its vector rows are not in the snapshot. URI aliases,
/// reviews of erased items and added vectors are found from the segment
/// rows by `run_erasure_pipeline`.
pub(crate) fn segments_with_removed_content(
    manifest: &Manifest,
    snap: &dyn SnapshotView,
) -> BTreeMap<SegmentId, Tx> {
    let removal = Removal::from_snapshot(snap, std::iter::empty());
    let mut out: BTreeMap<SegmentId, Tx> = BTreeMap::new();
    let mut flag = |seg: SegmentId, tx: Tx| {
        if manifest.segment(seg).is_some() {
            let slot = out.entry(seg).or_insert(tx);
            *slot = (*slot).min(tx);
        }
    };
    let purge_tx = |batch: Option<String>| -> Option<Tx> {
        batch.and_then(|b| snap.withdrawal(&b).filter(|w| w.purge).map(|w| w.tx))
    };
    let record_seg = |tx: Tx| {
        manifest
            .segments
            .iter()
            .filter(|s| s.tx_min <= tx && tx <= s.tx_max)
            .map(|s| s.id)
            .chain(manifest.wal.iter().filter(|w| w.tx == tx).map(|w| w.id))
            .max()
    };
    let carriers: Vec<(SegmentId, [u64; 2])> = manifest
        .segments
        .iter()
        .filter_map(|s| Some((s.id, s.ids.added_vectors?)))
        .collect();
    for v in &removal.versions {
        let Some(entry) = snap.version(*v) else {
            continue;
        };
        let erased = snap.erasure(TargetType::Version, v.get()).map(|e| e.tx);
        let tx = erased.or_else(|| {
            purge_tx(created_batch(
                &entry,
                |c| c.created_tx,
                |s| s.tx,
                |s| &s.batch_id,
            ))
        });
        if let Some(tx) = tx {
            let record = record_seg(tx);
            for &(seg, [lo, hi]) in &carriers {
                if lo <= v.get() && v.get() <= hi && record.is_some_and(|r| seg < r) {
                    flag(seg, tx);
                }
            }
        }
        if let Some(tx) = erased {
            for st in &entry.states {
                if st.row.correction.is_some() || st.row.state_note.is_some() {
                    flag(st.segment, tx);
                }
            }
        }
        let Some(c) = &entry.content else { continue };
        if !version_has_content(&c.row) && (erased.is_none() || source_is_blank(&c.row.source)) {
            continue;
        }
        if let Some(tx) = tx {
            flag(c.segment, tx);
        }
    }
    for e in &removal.edges {
        let Some(entry) = snap.edge(*e) else { continue };
        let erased = snap.erasure(TargetType::Edge, e.get()).map(|r| r.tx);
        if let Some(tx) = erased {
            for st in &entry.states {
                if st.row.correction.is_some() || st.row.state_note.is_some() {
                    flag(st.segment, tx);
                }
            }
        }
        let Some(c) = &entry.content else { continue };
        if !edge_has_content(&c.row) && (erased.is_none() || source_is_blank(&c.row.source)) {
            continue;
        }
        let tx = snap
            .erasure(TargetType::Edge, e.get())
            .map(|r| r.tx)
            .or_else(|| {
                purge_tx(created_batch(
                    &entry,
                    |c| c.created_tx,
                    |s| s.tx,
                    |s| &s.batch_id,
                ))
            });
        if let Some(tx) = tx {
            flag(c.segment, tx);
        }
    }
    for m in &removal.mentions_erased {
        let Some(seg) = snap.mention(*m).and_then(|e| e.segment()) else {
            continue;
        };
        if let Some(r) = snap.erasure(TargetType::Mention, m.get()) {
            flag(seg, r.tx);
        }
    }
    for n in removal
        .nodes_erased
        .iter()
        .chain(&removal.node_attrs_erased)
    {
        let key = u64::from(n.get());
        let Some(tx) = snap
            .erasure(TargetType::Node, key)
            .or_else(|| snap.erasure(TargetType::NodeAttrs, key))
            .map(|e| e.tx)
        else {
            continue;
        };
        let Some(node_seg) = snap.node(*n).map(|e| e.segment) else {
            continue;
        };
        if record_seg(tx).is_some_and(|r| node_seg < r) {
            flag(node_seg, tx);
        }
    }
    out
}

/// The first live segment, by ID, holding vectors added to passages of
/// another live segment, with that other segment and the version that
/// links them: the lowest version of its `ids.added_vectors` range, which
/// is always a version of one of its added vectors. Exact from the
/// manifest and the snapshot alone.
fn rehome_pair(
    manifest: &Manifest,
    snap: &dyn SnapshotView,
) -> Option<(SegmentId, SegmentId, VersionId)> {
    manifest.segments.iter().find_map(|s| {
        let [lo, _] = s.ids.added_vectors?;
        let v = VersionId::new(lo)?;
        let home = snap.version(v)?.segment()?;
        (home != s.id && manifest.segment(home).is_some()).then_some((s.id, home, v))
    })
}

fn alive_version(snap: &dyn SnapshotView, v: VersionId) -> bool {
    !snap.is_erased(TargetType::Version, v.get())
        && !snap
            .version(v)
            .and_then(|e| created_batch(&e, |c| c.created_tx, |s| s.tx, |s| &s.batch_id))
            .is_some_and(|b| snap.is_withdrawn(&b))
}

/// The last commit at which a version of `key` was created, got a state row
/// or was withdrawn, for a key whose kind uses supersession under the
/// snapshot's policy (`None` otherwise). This is the key-activity rule of
/// the state patch (spec 04 §11, `normadb_commit::patches`): a version of
/// an older segment is overridden whenever its key was active after the
/// segment's `tx_max`, even if its own state never changed.
pub(crate) fn key_activity(snap: &dyn SnapshotView, key: &VersionKey) -> Option<Tx> {
    let applies = snap
        .node(key.node_id)
        .is_none_or(|n| snap.supersession_policy().applies(&n.row.kind));
    if !applies {
        return None;
    }
    snap.versions_of_key(key)
        .filter_map(|v| {
            let e = snap.version(v)?;
            let created = e.row().map(|r| r.created_tx);
            let changed = e.states.iter().map(|s| s.row.tx).max();
            let withdrawn = snap
                .version_created_batch(v)
                .and_then(|b| snap.withdrawal(&b))
                .map(|w| w.tx);
            created.into_iter().chain(changed).chain(withdrawn).max()
        })
        .max()
}

/// The latest commit `<= manifest.tx` that no live segment other than
/// `seg` can carry a row of (no other segment's `[tx_min, tx_max]` contains
/// it), or `None`. A rewrite of `seg` alone gets an output `tx_max` at or
/// after it, so every override triggered by a commit before it is folded.
fn rewrite_horizon(manifest: &Manifest, seg: SegmentId) -> Option<Tx> {
    let mut c = manifest.tx.get();
    'search: while c > 0 {
        for s in manifest.segments.iter().filter(|s| s.id != seg) {
            if s.tx_min.get() <= c && c <= s.tx_max.get() {
                c = s.tx_min.get() - 1;
                continue 'search;
            }
        }
        return Tx::new(c);
    }
    None
}

/// Per live segment: (versions held, versions overridden by the state patch
/// that a rewrite eliminates, edges indexed, edges superseded after
/// `tx_max` that a rewrite eliminates).
///
/// A live version is overridden when its own state changed after the
/// segment's `tx_max`, **or** when it is a shadow-only override: another
/// member of its version key was created, changed or withdrawn after
/// `tx_max` ([`key_activity`]), so supersession by later versions drives
/// compaction exactly as closing `valid_to` did (spec 07 §2.1). This is the
/// override rule of the committer's patches, except that only overrides a
/// rewrite of the segment eliminates are counted:
///
/// * an erased or withdrawn item stays overridden (`gone`) whatever the
///   rewrite, so it does not count;
/// * an override triggered at or after the segment's [`rewrite_horizon`]
///   survives a rewrite (the output's `tx_max` must stay below a commit
///   whose rows live in another segment), so it counts only once a later
///   commit makes it foldable.
///
/// Otherwise such a segment would be rewritten forever.
fn patch_pressure(
    manifest: &Manifest,
    snap: &dyn SnapshotView,
) -> BTreeMap<SegmentId, (u64, u64, u64, u64)> {
    let mut out: BTreeMap<SegmentId, (u64, u64, u64, u64)> = manifest
        .segments
        .iter()
        .map(|s| (s.id, (u64::from(s.rows.versions), 0, 0, 0)))
        .collect();
    let horizon: BTreeMap<SegmentId, Option<Tx>> = manifest
        .segments
        .iter()
        .map(|s| (s.id, rewrite_horizon(manifest, s.id)))
        .collect();
    let folds = |s: &SegmentEntry, trigger: Option<Tx>| {
        trigger.is_some_and(|t| {
            t > s.tx_max && horizon.get(&s.id).copied().flatten().is_some_and(|h| t < h)
        })
    };
    let mut activity: BTreeMap<VersionKey, Option<Tx>> = BTreeMap::new();
    for (v, entry) in snap.versions() {
        let Some(seg) = entry.segment() else { continue };
        let Some(s) = manifest.segment(seg) else {
            continue;
        };
        if !alive_version(snap, v) {
            continue;
        }
        let own = entry.states.iter().map(|st| st.row.tx).max();
        let key = snap.version_key(v).and_then(|k| {
            *activity
                .entry((*k).clone())
                .or_insert_with(|| key_activity(snap, &k))
        });
        if folds(s, own.max(key)) {
            if let Some(slot) = out.get_mut(&seg) {
                slot.1 += 1;
            }
        }
    }
    for (_, entry) in snap.edges() {
        let segs: BTreeSet<SegmentId> = entry.states.iter().map(|s| s.segment).collect();
        let last = entry.states.iter().map(|st| st.row.tx).max();
        for seg in segs {
            let Some(s) = manifest.segment(seg) else {
                continue;
            };
            if let Some(slot) = out.get_mut(&seg) {
                slot.2 += 1;
                if folds(s, last) {
                    slot.3 += 1;
                }
            }
        }
    }
    out
}

/// Chooses the next compaction (spec 07 §2.1), or `None` when nothing is
/// due. `snap` must be the head state of `manifest`, configured with the
/// active pack's policy
/// (`DatabaseSnapshot::load_with_policy(.., SupersessionPolicy::from_pack(&pack))`):
/// the policy decides which version keys count shadow-only overrides
/// towards the patch ratio.
///
/// 1. **Erasure compliance.** A live segment holding content of an erased
///    item, or of an item withdrawn with `purge = true`, is rewritten on its
///    own (keeping its level), the one with the oldest obligation first.
///    Rewriting as soon as the policy runs is what guarantees removal within
///    `erase_deadline_secs`.
/// 2. **Rehome.** A live segment holding vectors added to passages of
///    another live segment (`ids.added_vectors`) is rewritten together with
///    that segment, each into its own output at its own level, moving the
///    vectors to the segment holding their passages, where they become
///    searchable. The plan names the carrier with the lowest ID and one
///    home; running it takes in the carrier's further homes within the merge
///    cap. Each plan leaves fewer added vectors, so this settles.
/// 3. **Patch / tombstone ratio.** A segment whose state patch overrides
///    more than `max_patch_ratio_milli / 1000` of its versions, or whose
///    tombstoned edges exceed the same share of its indexed edges, is
///    rewritten on its own (keeping its level); the worst first.
/// 4. **Levelled fanout.** When a level holds `fanout` segments, the
///    `fanout` oldest are merged into one segment of the next level, unless
///    their passages together exceed [`effective_max_segment_passages`].
#[must_use]
pub fn select_compaction_plan(
    manifest: &Manifest,
    snap: &dyn SnapshotView,
    now_us: TimestampUs,
) -> Option<CompactionPlan> {
    let settings = &manifest.settings;
    let plan = |reason, inputs: Vec<SegmentId>, output_level, detail: String| CompactionPlan {
        reason,
        inputs,
        output_level,
        planned_tx: manifest.tx,
        planned_at: now_us,
        detail,
    };

    let erasure = segments_with_removed_content(manifest, snap);
    if let Some((seg, tx)) = erasure.iter().min_by_key(|(id, tx)| (**tx, **id)) {
        let deadline = settings.erase_deadline_secs;
        return Some(plan(
            CompactionReason::Erasure,
            vec![*seg],
            level_of(manifest, &[*seg]),
            format!(
                "segment {seg} holds content removed at tx {tx}; it must be rewritten within \
                 {deadline} s"
            ),
        ));
    }

    if let Some((carrier, home, v)) = rehome_pair(manifest, snap) {
        let mut inputs = vec![carrier, home];
        inputs.sort_unstable();
        return Some(plan(
            CompactionReason::Rehome,
            inputs,
            level_of(manifest, &[home]),
            format!(
                "segment {carrier} holds vectors added to passages of segment {home} (version \
                 {}); moving them there",
                v.get()
            ),
        ));
    }

    let milli = u64::from(settings.compaction.max_patch_ratio_milli);
    let mut worst: Option<(u128, SegmentId, CompactionReason, String)> = None;
    for (seg, (versions, changed, edges, tomb)) in patch_pressure(manifest, snap) {
        let mut consider = |num: u64, den: u64, reason: CompactionReason, what: &str| {
            if den == 0 || num.saturating_mul(1000) <= milli.saturating_mul(den) {
                return;
            }
            let score = u128::from(num) * 1_000_000 / u128::from(den);
            if worst.as_ref().is_none_or(|w| score > w.0) {
                worst = Some((
                    score,
                    seg,
                    reason,
                    format!("segment {seg}: {num} of {den} {what} exceed {milli}/1000"),
                ));
            }
        };
        consider(
            changed,
            versions,
            CompactionReason::PatchRatio,
            "versions overridden by the state patch",
        );
        consider(
            tomb,
            edges,
            CompactionReason::TombstoneRatio,
            "indexed edges tombstoned",
        );
    }
    if let Some((_, seg, reason, detail)) = worst {
        return Some(plan(reason, vec![seg], level_of(manifest, &[seg]), detail));
    }

    let fanout = usize::try_from(settings.compaction.fanout.max(2)).unwrap_or(usize::MAX);
    let mut levels: BTreeMap<u32, Vec<&SegmentEntry>> = BTreeMap::new();
    for s in &manifest.segments {
        levels.entry(s.level).or_default().push(s);
    }
    for (level, segs) in levels {
        let Some(chosen) = segs.get(..fanout) else {
            continue;
        };
        let passages: u64 = chosen.iter().map(|s| u64::from(s.rows.passages)).sum();
        if passages > effective_max_segment_passages(settings) {
            continue;
        }
        let inputs: Vec<SegmentId> = chosen.iter().map(|s| s.id).collect();
        return Some(plan(
            CompactionReason::Fanout,
            inputs,
            level.saturating_add(1),
            format!(
                "level {level} holds {} segments; merging {fanout} ({passages} passages) into \
                 level {}",
                segs.len(),
                level.saturating_add(1)
            ),
        ));
    }
    None
}

/// Every commit number a segment's rows carry.
fn row_txs(d: &SegmentData) -> BTreeSet<Tx> {
    let mut s = BTreeSet::new();
    s.extend(d.nodes.iter().map(|r| r.created_tx));
    s.extend(d.uri_aliases.iter().map(|r| r.created_tx));
    s.extend(d.node_state.iter().map(|r| r.tx));
    s.extend(d.versions.iter().map(|r| r.created_tx));
    s.extend(d.version_state.iter().map(|r| r.tx));
    s.extend(d.edges.iter().map(|r| r.created_tx));
    s.extend(d.edge_state.iter().map(|r| r.tx));
    s.extend(d.mentions.iter().map(|r| r.created_tx));
    s.extend(d.mention_state.iter().map(|r| r.tx));
    s.extend(d.reviews.iter().map(|r| r.tx));
    s.extend(d.acl_sets.iter().map(|r| r.created_tx));
    s.extend(d.erasures.iter().map(|r| r.tx));
    s.extend(d.withdrawals.iter().map(|r| r.tx));
    s
}

/// Items with any row in a segment outside the inputs, and the version keys
/// of which any version has a version row or a version state row there.
#[derive(Debug, Default)]
struct Protected {
    nodes: BTreeSet<NodeId>,
    versions: BTreeSet<VersionId>,
    edges: BTreeSet<EdgeId>,
    mentions: BTreeSet<MentionId>,
    keys: BTreeSet<VersionKey>,
}

impl Protected {
    /// Whether every state row of version `v` must be kept: it, or any
    /// version of its key, has a row outside the inputs.
    fn version(&self, snap: &dyn SnapshotView, v: VersionId) -> bool {
        self.versions.contains(&v) || snap.version_key(v).is_some_and(|k| self.keys.contains(&*k))
    }

    fn add(&mut self, d: &SegmentData, snap: &dyn SnapshotView) {
        self.keys.extend(
            d.versions
                .iter()
                .map(|r| VersionKey::new(r.node_id, r.variant.clone())),
        );
        self.keys.extend(
            d.version_state
                .iter()
                .filter_map(|r| snap.version_key(r.version_id).map(Cow::into_owned)),
        );
        self.nodes.extend(d.node_state.iter().map(|r| r.node_id));
        self.versions
            .extend(d.versions.iter().map(|r| r.version_id));
        self.versions
            .extend(d.version_state.iter().map(|r| r.version_id));
        self.edges.extend(d.edges.iter().map(|r| r.edge_id));
        self.edges.extend(d.edge_state.iter().map(|r| r.edge_id));
        self.mentions
            .extend(d.mentions.iter().map(|r| r.mention_id));
        self.mentions
            .extend(d.mention_state.iter().map(|r| r.mention_id));
        self.mentions
            .extend(d.edges.iter().filter_map(|e| e.dst_mention));
    }
}

/// Resolves and caches the `committed_at` of commits.
#[derive(Debug)]
struct CommitTimes<'a> {
    store: &'a DatabaseStore,
    cache: BTreeMap<Tx, Option<TimestampUs>>,
}

impl CommitTimes<'_> {
    /// Reads the manifests of every uncached commit in `txs` concurrently
    /// (bounded), so [`CommitTimes::get`] then answers from the cache. A
    /// manifest that cannot be read caches `None`, as `get` does.
    async fn prefetch(&mut self, txs: impl IntoIterator<Item = Tx>) {
        let missing: BTreeSet<Tx> = txs
            .into_iter()
            .filter(|t| !self.cache.contains_key(t))
            .collect();
        if missing.is_empty() {
            return;
        }
        let store = self.store;
        let reads: Vec<_> = missing
            .iter()
            .map(|&tx| async move {
                store
                    .read_manifest_arc(tx)
                    .await
                    .ok()
                    .map(|(m, _)| m.committed_at)
            })
            .collect();
        let times = join_ordered(reads, IO_CONCURRENCY).await;
        self.cache.extend(missing.into_iter().zip(times));
    }

    async fn get(&mut self, tx: Tx) -> Option<TimestampUs> {
        if let Some(t) = self.cache.get(&tx) {
            return *t;
        }
        let t = self
            .store
            .read_manifest_arc(tx)
            .await
            .ok()
            .map(|(m, _)| m.committed_at);
        self.cache.insert(tx, t);
        t
    }
}

/// Prunes superseded state rows of one table in place; returns how many.
///
/// `key` gives the item, `tx` the row's commit; `created` gives the item's
/// creation commit (whose row is kept); `keep_item` is true for protected
/// items.
#[expect(
    clippy::too_many_arguments,
    reason = "one accessor per column keeps the four call sites declarative"
)]
async fn prune_table<R, K: Ord + Copy>(
    rows: &mut Vec<R>,
    key: impl Fn(&R) -> K,
    tx: impl Fn(&R) -> Tx,
    latest: impl Fn(K) -> Option<Tx>,
    created: impl Fn(K) -> Option<Tx>,
    keep_item: impl Fn(K) -> bool,
    cutoff: TimestampUs,
    times: &mut CommitTimes<'_>,
) -> u64 {
    let candidates: Vec<(usize, Tx)> = rows
        .iter()
        .enumerate()
        .filter_map(|(i, r)| {
            let (k, t) = (key(r), tx(r));
            let keep = keep_item(k) || latest(k).is_none_or(|l| t >= l) || created(k) == Some(t);
            (!keep).then_some((i, t))
        })
        .collect();
    if candidates.is_empty() {
        return 0;
    }
    times.prefetch(candidates.iter().map(|&(_, t)| t)).await;
    let mut drop = vec![false; rows.len()];
    for (i, t) in candidates {
        if times.get(t).await.is_some_and(|at| at < cutoff) {
            if let Some(d) = drop.get_mut(i) {
                *d = true;
            }
        }
    }
    let n = drop.iter().filter(|d| **d).count();
    let mut it = drop.into_iter();
    rows.retain(|_| !it.next().unwrap_or(false));
    u64::try_from(n).unwrap_or(u64::MAX)
}

/// Applies `state_history` to the merged input rows.
async fn prune_state_history(
    store: &DatabaseStore,
    base: &Manifest,
    snap: &dyn SnapshotView,
    protected: &Protected,
    data: &mut SegmentData,
) -> u64 {
    let StateHistoryPolicy::Seconds(n) = base.settings.state_history else {
        return 0;
    };
    let micros = i64::try_from(n)
        .unwrap_or(i64::MAX)
        .saturating_mul(1_000_000);
    let cutoff = TimestampUs(base.committed_at.0.saturating_sub(micros));
    let mut times = CommitTimes {
        store,
        cache: BTreeMap::new(),
    };
    let mut pruned = 0;
    pruned += prune_table(
        &mut data.version_state,
        |r| r.version_id,
        |r| r.tx,
        |k| {
            snap.version(k)
                .and_then(|e| e.states.last().map(|s| s.row.tx))
        },
        |k| snap.version_content(k).map(|c| c.created_tx),
        |k| protected.version(snap, k),
        cutoff,
        &mut times,
    )
    .await;
    pruned += prune_table(
        &mut data.edge_state,
        |r| r.edge_id,
        |r| r.tx,
        |k| snap.edge(k).and_then(|e| e.states.last().map(|s| s.row.tx)),
        |k| snap.edge_content(k).map(|c| c.created_tx),
        |k| protected.edges.contains(&k),
        cutoff,
        &mut times,
    )
    .await;
    pruned += prune_table(
        &mut data.mention_state,
        |r| r.mention_id,
        |r| r.tx,
        |k| {
            snap.mention(k)
                .and_then(|e| e.states.last().map(|s| s.row.tx))
        },
        |k| snap.mention_content(k).map(|c| c.created_tx),
        |k| protected.mentions.contains(&k),
        cutoff,
        &mut times,
    )
    .await;
    pruned += prune_table(
        &mut data.node_state,
        |r| r.node_id,
        |r| r.tx,
        |k| snap.node(k).and_then(|e| e.states.last().map(|s| s.row.tx)),
        |_| None,
        |k| protected.nodes.contains(&k),
        cutoff,
        &mut times,
    )
    .await;
    pruned
}

fn add_stats(
    into: &mut BTreeMap<String, LexicalFieldStats>,
    from: &BTreeMap<String, LexicalFieldStats>,
) {
    for (f, s) in from {
        let e = into.entry(f.clone()).or_default();
        e.docs = e.docs.saturating_add(s.docs);
        e.total_len = e.total_len.saturating_add(s.total_len);
    }
}

fn sub_stats(
    into: &mut BTreeMap<String, LexicalFieldStats>,
    from: &BTreeMap<String, LexicalFieldStats>,
) {
    for (f, s) in from {
        if let Some(e) = into.get_mut(f) {
            e.docs = e.docs.saturating_sub(s.docs);
            e.total_len = e.total_len.saturating_sub(s.total_len);
        }
    }
}

/// Flushes the whole write-ahead log: compaction reads segments only.
async fn flush_wal(committer: &Committer) -> Result<()> {
    loop {
        let (head, _) = committer.store().read_head(None).await?;
        let Some(flush_plan) = crate::wal_flush::select_wal_flush_plan(
            &head,
            crate::wal_flush::WalFlushTrigger::Force,
            TimestampUs::now(),
        ) else {
            return Ok(());
        };
        Box::pin(crate::wal_flush::execute_wal_flush(committer, &flush_plan)).await?;
    }
}

fn check_inputs_live(base: &Manifest, inputs: &BTreeSet<SegmentId>) -> Result<()> {
    match inputs.iter().find(|id| base.segment(**id).is_none()) {
        Some(id) => Err(NormaError::new(
            ErrorCode::Conflict,
            format!("compaction input {id} is no longer live at tx {}", base.tx),
        )),
        None => Ok(()),
    }
}

/// The ID, level and commit range of one output segment.
#[derive(Clone, Copy, Debug)]
struct OutputSpec {
    id: SegmentId,
    level: u32,
    tx_min: Tx,
    tx_max: Tx,
}

/// Sorts `data` (spec 02 §4.1) and writes it as segment `out.id`, with
/// sidecars built from scratch against `others` (the live segments beside
/// the output after the commit, ascending) restricted to rows below
/// `out.tx_max`. Returns the entry and its lexical statistics, or `None`
/// when `data` holds no row.
async fn write_output(
    store: &DatabaseStore,
    base: &Manifest,
    pack: &DomainPack,
    data: &mut SegmentData,
    others: &[(SegmentId, &SegmentData)],
    out: OutputSpec,
) -> Result<Option<(SegmentEntry, BTreeMap<String, LexicalFieldStats>)>> {
    if data.is_empty() {
        return Ok(None);
    }
    let ctx = match out.tx_max.get().checked_sub(1).and_then(Tx::new) {
        Some(as_of) => {
            let others = snapshot_of(pack, Some(as_of), others.iter().copied());
            SidecarBuildContext::derive(data, &others)?
        }
        None => SidecarBuildContext::derive(data, &EmptyContext)?,
    };
    sort_segment_data(data, &ctx.valid_from_map())?;
    let analyzers = PackAnalyzers::compile(pack)?;
    let location = TempLocation::system();
    let mut sidecars = build_all_sidecars_streamed(
        data,
        &ctx,
        pack,
        &analyzers,
        base.layout_epoch,
        out.id,
        &location,
    )?;
    let stats = std::mem::take(&mut sidecars.lexical_stats);
    let entry = Box::pin(write_segment_to_store_streamed(
        store,
        base.db_id,
        out.level,
        out.tx_min,
        out.tx_max,
        out.id,
        base.layout_epoch,
        data,
        sidecars,
        pack,
        &location,
    ))
    .await?;
    Ok(Some((entry, stats)))
}

/// The head's lexical statistics once `inputs` are replaced by outputs
/// contributing `out_stats`: what each input contributed is recomputed by
/// rebuilding its sidecars from canonical rows at `base`.
async fn lexical_stats_after(
    store: &DatabaseStore,
    base: &Manifest,
    pack: &DomainPack,
    inputs: &[SegmentId],
    out_stats: &BTreeMap<String, LexicalFieldStats>,
) -> Result<BTreeMap<String, LexicalFieldStats>> {
    let rebuilds: Vec<_> = inputs
        .iter()
        .map(|&id| async move {
            rebuild_segment_sidecars_from_canonical(store, base, pack, id, base.layout_epoch)
                .await
                .map(|built| built.lexical_stats)
        })
        .collect();
    let per_input = try_join_ordered(rebuilds, REBUILD_CONCURRENCY).await?;
    let mut in_stats = BTreeMap::new();
    for s in &per_input {
        add_stats(&mut in_stats, s);
    }
    let (fresh, _) = store.read_head(None).await?;
    let mut stats = fresh.lexical_stats.clone();
    drop(fresh);
    sub_stats(&mut stats, &in_stats);
    add_stats(&mut stats, out_stats);
    Ok(stats)
}

/// Runs a compaction (spec 07 §2.2, §2.3) and commits it.
///
/// 1. Reserves the output's segment ID, then pins the current head as the
///    base commit `B` and reads the inputs' canonical tables (all of them)
///    and the metadata of every other live segment.
/// 2. Builds one output segment: removes erased and purged content, prunes
///    state history, sorts rows (spec 02 §4.1) and builds every sidecar from
///    scratch (see the module documentation).
/// 3. Recomputes `lexical_stats`: the head's, minus what the inputs
///    contributed, plus the output's.
/// 4. Submits a `compaction` commit; the committer writes the output's state
///    patch for every state change after the output's `tx_max`.
///
/// A plan whose inputs are no longer live is `conflict`.
///
/// # Errors
///
/// `invalid_request` for a plan without inputs or for a fanout or forced
/// merge whose output would exceed [`DEFAULT_MAX_SEGMENT_PASSAGES`];
/// `conflict` when an input is no longer live (or the commit loses a race);
/// `corrupt` when no output
/// `tx_max` can be chosen; any store, build or commit error otherwise. A
/// failed run leaves the head untouched (orphan files are collected by GC).
pub async fn execute_compaction(
    committer: &Committer,
    plan: &CompactionPlan,
) -> Result<CompactionOutcome> {
    let store: &DatabaseStore = committer.store();
    if plan.inputs.is_empty() {
        return Err(NormaError::invalid_request("compaction plan has no input"));
    }
    flush_wal(committer).await?;
    if plan.reason == CompactionReason::Rehome {
        return Box::pin(execute_rehome(committer, plan)).await;
    }
    let reservation = committer
        .reserve_ids(ReservationRequest {
            segment_id: 1,
            ..ReservationRequest::default()
        })
        .await?;
    let out_id = SegmentId::try_new(reservation.segment_id.start)?;

    let (base, _) = store.read_head(None).await?;
    let b = base.tx;
    let mut inputs: BTreeSet<SegmentId> = plan.inputs.iter().copied().collect();
    check_inputs_live(&base, &inputs)?;
    let pack = store.read_pack(&base.pack).await?;
    let meta = load_segment_map(store, &base.segments, LoadScope::Metadata).await?;
    let txs_of: BTreeMap<SegmentId, BTreeSet<Tx>> =
        meta.iter().map(|(id, d)| (*id, row_txs(d))).collect();

    let tx_max = loop {
        let max_in = inputs
            .iter()
            .filter_map(|id| base.segment(*id))
            .map(|s| s.tx_max)
            .max()
            .unwrap_or(b);
        let used: BTreeSet<Tx> = txs_of
            .iter()
            .filter(|(id, _)| !inputs.contains(id))
            .flat_map(|(_, txs)| txs.range(max_in..=b).copied())
            .collect();
        let found = (max_in.get()..=b.get())
            .rev()
            .filter_map(Tx::new)
            .find(|t| !used.contains(t));
        if let Some(t) = found {
            break t;
        }
        let joining: Vec<SegmentId> = txs_of
            .iter()
            .filter(|(id, txs)| !inputs.contains(id) && txs.contains(&b))
            .map(|(id, _)| *id)
            .collect();
        if joining.is_empty() {
            return Err(NormaError::corrupt(format!(
                "cannot choose a tx_max for compaction at base {b}"
            )));
        }
        inputs.extend(joining);
    };

    let snap = snapshot_of(&pack, Some(b), meta.iter().map(|(id, d)| (*id, d)));
    let mention_ids: BTreeSet<MentionId> = meta
        .values()
        .flat_map(|d| d.mentions.iter().map(|m| m.mention_id))
        .collect();
    let removal = Removal::from_snapshot(&snap, mention_ids);

    let mut protected = Protected::default();
    for s in &base.segments {
        if !inputs.contains(&s.id) {
            if let Some(d) = meta.get(&s.id) {
                protected.add(d, &snap);
            }
        }
    }
    let input_entries: Vec<SegmentEntry> = base
        .segments
        .iter()
        .filter(|s| inputs.contains(&s.id))
        .cloned()
        .collect();
    let mut data = Box::pin(load_inputs_streamed(store, &input_entries)).await?;
    let removed_content = strip_removed_content(&mut data, &removal);
    if is_merge(plan.reason, inputs.len()) {
        check_segment_passages(data.passages.len(), DEFAULT_MAX_SEGMENT_PASSAGES)?;
    }
    let pruned_state_rows = prune_state_history(store, &base, &snap, &protected, &mut data).await;

    let tx_min = inputs
        .iter()
        .filter_map(|id| base.segment(*id))
        .map(|s| s.tx_min)
        .min()
        .unwrap_or(tx_max)
        .min(tx_max);
    let others: Vec<(SegmentId, &SegmentData)> = meta
        .iter()
        .filter(|(id, _)| !inputs.contains(id))
        .map(|(id, d)| (*id, d))
        .collect();
    let output = OutputSpec {
        id: out_id,
        level: plan.output_level,
        tx_min,
        tx_max,
    };
    let built = Box::pin(write_output(
        store, &base, &pack, &mut data, &others, output,
    ))
    .await?;
    drop(others);
    let mut added = Vec::new();
    let mut out_stats = BTreeMap::new();
    let mut rows = SegmentRowCounts::default();
    if let Some((entry, stats)) = built {
        out_stats = stats;
        rows = entry.rows;
        added.push(entry);
    }
    let removed: Vec<SegmentId> = inputs.iter().copied().collect();
    let stats = lexical_stats_after(store, &base, &pack, &removed, &out_stats).await?;

    let (m, sha) = committer
        .commit_compaction(b, &removed, added, Some(stats))
        .await?;
    tracing::info!(
        tx = %m.tx,
        base = %b,
        removed = removed.len(),
        reason = ?plan.reason,
        "compaction committed"
    );
    let has_output = m.segment(out_id).is_some();
    Ok(CompactionOutcome {
        tx: m.tx,
        manifest_sha256: sha,
        base_tx: b,
        removed,
        added: has_output.then_some(out_id),
        output_tx_max: has_output.then_some(tx_max),
        rows,
        removed_content,
        pruned_state_rows,
        extra_outputs: Vec::new(),
    })
}

/// Moves every vector row one input holds for a passage of another input
/// into that input; returns how many rows moved.
fn rehome_vectors(data: &mut BTreeMap<SegmentId, SegmentData>) -> u64 {
    let wanted: BTreeSet<VersionId> = data
        .values()
        .flat_map(SegmentData::added_vector_versions)
        .collect();
    if wanted.is_empty() {
        return 0;
    }
    let owner: BTreeMap<VersionId, SegmentId> = data
        .iter()
        .flat_map(|(id, d)| {
            d.versions
                .iter()
                .filter(|v| wanted.contains(&v.version_id))
                .map(move |v| (v.version_id, *id))
        })
        .collect();
    let mut moving: BTreeMap<SegmentId, BTreeMap<String, Vec<VectorRow>>> = BTreeMap::new();
    let mut moved = 0usize;
    for (id, d) in &mut *data {
        for (space, rows) in &mut d.vectors {
            let mut kept = Vec::with_capacity(rows.len());
            let mut out: BTreeMap<SegmentId, Vec<VectorRow>> = BTreeMap::new();
            for r in rows.drain(..) {
                match owner.get(&r.version_id) {
                    Some(to) if to != id => out.entry(*to).or_default().push(r),
                    _ => kept.push(r),
                }
            }
            *rows = kept;
            for (to, rows) in out {
                moved += rows.len();
                moving
                    .entry(to)
                    .or_default()
                    .entry(space.clone())
                    .or_default()
                    .extend(rows);
            }
        }
        d.vectors.retain(|_, rows| !rows.is_empty());
    }
    for (to, spaces) in moving {
        if let Some(d) = data.get_mut(&to) {
            for (space, rows) in spaces {
                d.vectors.entry(space).or_default().extend(rows);
            }
        }
    }
    u64::try_from(moved).unwrap_or(u64::MAX)
}

/// The live segments holding the passages of vectors `data` holds for
/// passages of other segments, outside `inputs`, ascending, as many as fit
/// with `inputs` within `cap` passages.
fn further_homes(
    base: &Manifest,
    snap: &dyn SnapshotView,
    data: &BTreeMap<SegmentId, SegmentData>,
    inputs: &BTreeSet<SegmentId>,
    cap: u64,
) -> Vec<SegmentEntry> {
    let homes: BTreeSet<SegmentId> = data
        .values()
        .flat_map(SegmentData::added_vector_versions)
        .filter_map(|v| snap.version(v)?.segment())
        .filter(|id| !inputs.contains(id))
        .collect();
    let mut passages: u64 = inputs
        .iter()
        .filter_map(|id| base.segment(*id))
        .map(|s| u64::from(s.rows.passages))
        .sum();
    let mut out = Vec::new();
    for entry in homes.iter().filter_map(|id| base.segment(*id)) {
        passages = passages.saturating_add(u64::from(entry.rows.passages));
        if passages > cap {
            break;
        }
        out.push(entry.clone());
    }
    out
}

/// Runs a [`CompactionReason::Rehome`] plan (spec 07 §2.4). The plan's
/// inputs are joined by the further segments holding passages of vectors
/// they hold, ascending, while all inputs together stay within
/// [`effective_max_segment_passages`]. Every input is rewritten into its own
/// output, with its own level and commit range, after the vectors one input
/// holds for passages of another moved there and removed content stripped
/// (§2.3). No state history is pruned. Each output's sidecars are built as a
/// compaction output's, against the other live segments after the commit
/// (the other outputs included), so the moved vectors get slots in the
/// vector sidecar of their passages' segment. An output left without rows is
/// dropped. `lexical_stats` is recomputed only when stripping changed a
/// passage or a title.
async fn execute_rehome(committer: &Committer, plan: &CompactionPlan) -> Result<CompactionOutcome> {
    let store: &DatabaseStore = committer.store();
    let (base, _) = store.read_head(None).await?;
    let b = base.tx;
    let mut inputs: BTreeSet<SegmentId> = plan.inputs.iter().copied().collect();
    check_inputs_live(&base, &inputs)?;
    let pack = store.read_pack(&base.pack).await?;
    let (input_entries, other_entries): (Vec<SegmentEntry>, Vec<SegmentEntry>) = base
        .segments
        .iter()
        .cloned()
        .partition(|s| inputs.contains(&s.id));
    let mut meta = load_segment_map(store, &other_entries, LoadScope::Metadata).await?;
    drop(other_entries);
    let mut data = load_segment_map(store, &input_entries, LoadScope::All).await?;
    drop(input_entries);
    let snap = {
        let mut all: Vec<(SegmentId, &SegmentData)> =
            meta.iter().chain(&data).map(|(id, d)| (*id, d)).collect();
        all.sort_by_key(|(id, _)| *id);
        snapshot_of(&pack, Some(b), all)
    };
    let mention_ids: BTreeSet<MentionId> = meta
        .values()
        .chain(data.values())
        .flat_map(|d| d.mentions.iter().map(|m| m.mention_id))
        .collect();
    let removal = Removal::from_snapshot(&snap, mention_ids);
    let further = further_homes(
        &base,
        &snap,
        &data,
        &inputs,
        effective_max_segment_passages(&base.settings),
    );
    drop(snap);
    if !further.is_empty() {
        for s in &further {
            meta.remove(&s.id);
            inputs.insert(s.id);
        }
        data.extend(load_segment_map(store, &further, LoadScope::All).await?);
    }

    let passages_in: usize = data.values().map(|d| d.passages.len()).sum();
    let mut removed_content = RemovedContent::default();
    for d in data.values_mut() {
        removed_content.absorb(strip_removed_content(d, &removal));
    }
    let lexical_changed = removed_content.versions > 0
        || data.values().map(|d| d.passages.len()).sum::<usize>() != passages_in;
    let moved = rehome_vectors(&mut data);

    let reservation = committer
        .reserve_ids(ReservationRequest {
            segment_id: u64::try_from(data.len()).unwrap_or(u64::MAX),
            ..ReservationRequest::default()
        })
        .await?;
    let mut ids = reservation.segment_id.start..reservation.segment_id.end;
    let mut outputs: Vec<(OutputSpec, SegmentData)> = Vec::with_capacity(data.len());
    for (seg, d) in data {
        let (Some(entry), Some(id)) = (base.segment(seg), ids.next()) else {
            return Err(NormaError::corrupt(format!(
                "rehome of segment {seg} has no reserved output"
            )));
        };
        let spec = OutputSpec {
            id: SegmentId::try_new(id)?,
            level: entry.level,
            tx_min: entry.tx_min,
            tx_max: entry.tx_max,
        };
        outputs.push((spec, d));
    }
    let mut added = Vec::with_capacity(outputs.len());
    let mut out_stats = BTreeMap::new();
    let mut rows = SegmentRowCounts::default();
    for i in 0..outputs.len() {
        let (before, rest) = outputs.split_at_mut(i);
        let Some(((spec, cur), after)) = rest.split_first_mut() else {
            break;
        };
        let mut others: Vec<(SegmentId, &SegmentData)> = meta
            .iter()
            .map(|(id, d)| (*id, d))
            .chain(before.iter().chain(after.iter()).map(|(o, d)| (o.id, d)))
            .collect();
        others.sort_by_key(|(id, _)| *id);
        let built = Box::pin(write_output(store, &base, &pack, cur, &others, *spec)).await?;
        if let Some((entry, stats)) = built {
            add_stats(&mut out_stats, &stats);
            rows.nodes = rows.nodes.saturating_add(entry.rows.nodes);
            rows.versions = rows.versions.saturating_add(entry.rows.versions);
            rows.passages = rows.passages.saturating_add(entry.rows.passages);
            rows.edges = rows.edges.saturating_add(entry.rows.edges);
            added.push(entry);
        }
    }
    drop(outputs);
    drop(meta);
    let removed: Vec<SegmentId> = inputs.iter().copied().collect();
    let stats = if lexical_changed {
        Some(lexical_stats_after(store, &base, &pack, &removed, &out_stats).await?)
    } else {
        None
    };
    let outs: Vec<(SegmentId, Tx)> = added.iter().map(|s| (s.id, s.tx_max)).collect();
    let (m, sha) = committer
        .commit_compaction(b, &removed, added, stats)
        .await?;
    tracing::info!(
        tx = %m.tx,
        base = %b,
        removed = removed.len(),
        moved_vectors = moved,
        reason = ?plan.reason,
        "compaction committed"
    );
    let first = outs.first().copied();
    Ok(CompactionOutcome {
        tx: m.tx,
        manifest_sha256: sha,
        base_tx: b,
        removed,
        added: first.map(|(id, _)| id),
        output_tx_max: first.map(|(_, t)| t),
        extra_outputs: outs.iter().skip(1).map(|(id, _)| *id).collect(),
        rows,
        removed_content,
        pruned_state_rows: 0,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merges_are_capped_at_four_million_passages() {
        let mut settings = DbSettings::default();
        assert_eq!(effective_max_segment_passages(&settings), 4_000_000);
        settings.compaction.max_segment_passages = 10;
        assert_eq!(effective_max_segment_passages(&settings), 10);
        settings.compaction.max_segment_passages = u64::MAX;
        assert_eq!(
            effective_max_segment_passages(&settings),
            DEFAULT_MAX_SEGMENT_PASSAGES
        );
        assert!(is_merge(CompactionReason::Fanout, 2));
        assert!(is_merge(CompactionReason::Forced, 3));
        assert!(!is_merge(CompactionReason::Forced, 1));
        assert!(!is_merge(CompactionReason::Erasure, 2));
        assert!(!is_merge(CompactionReason::PatchRatio, 2));
        assert!(!is_merge(CompactionReason::TombstoneRatio, 2));
    }
}
