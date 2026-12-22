use std::collections::{BTreeMap, BTreeSet};

use normadb_store::{Manifest, SegmentEntry};
use normadb_types::{SegmentId, TargetType, Tx, VersionId, VersionKey};
use normadb_write::build::{source_is_blank, SnapshotView};

use crate::content::{
    created_batch, edge_has_content, may_hold_removed_at, version_has_content, Removal,
};

/// Live segments holding content that must be physically removed, with the
/// earliest commit that requires it (erasure or purge `tx`), from the head
/// snapshot alone:
///
/// * the rows of erased or purged items that still hold text, sources or
///   state notes (W9);
/// * of the segments that may predate the removal
///   ([`may_hold_removed_at`]): those whose `ids.added_vectors` range holds
///   a removed version, and those holding the row or a version of a node
///   that is erased or whose attributes are, as the snapshot hides both the
///   node's stored row and the node facets their bitmaps index.
///
/// A rewrite right after the removal may still end before it; the next one
/// ends at the first one's commit or later, so no segment stays flagged. A
/// node's own segment is left out while another flagged segment holds a
/// version of the node: rewritten last, it leaves no sidecar derived from
/// the row it blanks. URI aliases and reviews of erased items are found
/// from the segment rows by `run_erasure_pipeline`.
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
    let carriers: Vec<(&SegmentEntry, [u64; 2])> = manifest
        .segments
        .iter()
        .filter_map(|s| Some((s, s.ids.added_vectors?)))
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
            for &(seg, [lo, hi]) in &carriers {
                if lo <= v.get() && v.get() <= hi && may_hold_removed_at(seg, tx) {
                    flag(seg.id, tx);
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
    let mut last: BTreeSet<SegmentId> = BTreeSet::new();
    for (n, &tx) in removal
        .nodes_erased
        .iter()
        .chain(&removal.node_attrs_erased)
    {
        let stale = |seg: &SegmentId| {
            manifest
                .segment(*seg)
                .is_some_and(|s| may_hold_removed_at(s, tx))
        };
        let home = snap.node(*n).map(|e| e.segment);
        let holders: BTreeSet<SegmentId> = snap
            .versions_of_node(*n)
            .filter_map(|v| snap.version(v)?.segment())
            .chain(home)
            .filter(stale)
            .collect();
        for &seg in &holders {
            flag(seg, tx);
        }
        if holders.iter().any(|seg| Some(*seg) != home) {
            last.extend(home);
        }
    }
    if out.keys().any(|seg| !last.contains(seg)) {
        out.retain(|seg, _| !last.contains(seg));
    }
    out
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
/// the state patch (spec 04 §11, `normadb_write::commit::patches`): a version of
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

/// The commit ranges live entries can carry rows of: segments by ID, and
/// write-ahead log entries. The latest end comes first.
fn row_ranges(manifest: &Manifest) -> Vec<(SegmentId, Tx, Tx)> {
    let segments = manifest.segments.iter().map(|s| (s.id, s.tx_min, s.tx_max));
    let logged = manifest.wal.iter().map(|w| (w.id, w.tx, w.tx));
    let mut out: Vec<_> = segments.chain(logged).collect();
    out.sort_unstable_by_key(|r| std::cmp::Reverse(r.2));
    out
}

/// The latest commit `<= head` that no live entry other than `seg` can
/// carry a row of (none of the other `ranges`, [`row_ranges`], contains
/// it), or `None`. A rewrite of `seg` alone gets an output `tx_max` at or
/// after it, so every override triggered by a commit before it is folded.
pub(super) fn rewrite_horizon(
    head: Tx,
    ranges: &[(SegmentId, Tx, Tx)],
    seg: SegmentId,
) -> Option<Tx> {
    let mut free = head.get();
    for (_, lo, hi) in ranges.iter().filter(|r| r.0 != seg) {
        if hi.get() < free {
            break;
        }
        free = free.min(lo.get().saturating_sub(1));
    }
    Tx::new(free)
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
///   whose rows live in another segment or log entry), so it counts only
///   once a later commit makes it foldable.
///
/// Otherwise such a segment would be rewritten forever.
pub(super) fn patch_pressure(
    manifest: &Manifest,
    snap: &dyn SnapshotView,
) -> BTreeMap<SegmentId, (u64, u64, u64, u64)> {
    let mut out: BTreeMap<SegmentId, (u64, u64, u64, u64)> = manifest
        .segments
        .iter()
        .map(|s| (s.id, (u64::from(s.rows.versions), 0, 0, 0)))
        .collect();
    let ranges = row_ranges(manifest);
    let horizon: BTreeMap<SegmentId, Option<Tx>> = manifest
        .segments
        .iter()
        .map(|s| (s.id, rewrite_horizon(manifest.tx, &ranges, s.id)))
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
