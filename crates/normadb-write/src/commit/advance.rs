//! Stepping a head snapshot from one commit to the next with the rows that
//! commit added, instead of loading it again.

use std::collections::BTreeSet;

use crate::build::{
    load_segment_data, segment::load_wal_data, CompactSnapshot, LoadScope, SegmentData,
};
use normadb_store::offload::in_place;
use normadb_store::{DatabaseStore, Manifest};
use normadb_types::{CommitKind, Result, SegmentId, Sha256, Tx};

/// The live segments and write-ahead log entries of `m`.
pub(crate) fn live_ids(m: &Manifest) -> BTreeSet<SegmentId> {
    m.segments
        .iter()
        .map(|s| s.id)
        .chain(m.wal.iter().map(|w| w.id))
        .collect()
}

/// What one commit added to the state at the commit before it.
pub(crate) struct CommitStep {
    /// The stored hash of the commit's manifest.
    pub(crate) sha: Sha256,
    /// Its live segments and write-ahead log entries.
    pub(crate) live: BTreeSet<SegmentId>,
    /// The rows of the segments and log entries it added as new state.
    pub(crate) added: Vec<(SegmentId, SegmentData)>,
    /// The rows of the segments a compaction wrote in place of others.
    pub(crate) compacted: Vec<(SegmentId, SegmentData)>,
}

/// Steps `snap`, the state at the commit before `tx` (manifest hash
/// `prev_sha`, live segments `live`), to commit `tx`: applies the segments
/// it added, remaps the segments a compaction replaced (from the output's
/// rows only) and applies its new write-ahead log entries. `None` when that
/// is not exact: a broken hash chain, a segment removed by anything but a
/// compaction, or a writer epoch other than `epoch`; `snap` must then be
/// discarded.
///
/// # Errors
///
/// Store errors reading the manifest, segments or log entries.
pub(crate) async fn step_commit(
    store: &DatabaseStore,
    snap: &mut CompactSnapshot,
    tx: Tx,
    prev_sha: Sha256,
    live: &BTreeSet<SegmentId>,
    epoch: u64,
) -> Result<Option<CommitStep>> {
    let (m, sha) = store.read_manifest_arc(tx).await?;
    if m.prev_sha256 != Some(prev_sha) || m.writer.epoch != epoch {
        return Ok(None);
    }
    let now = live_ids(&m);
    let compaction = m.kind == CommitKind::Compaction;
    if !compaction && !live.is_subset(&now) {
        return Ok(None);
    }
    snap.advance_as_of(tx)?;
    let mut fresh = Vec::new();
    for entry in m.segments.iter().filter(|s| !live.contains(&s.id)) {
        fresh.push((
            entry.id,
            load_segment_data(store, entry, LoadScope::Metadata).await?,
        ));
    }
    let (mut added, compacted) = if compaction {
        let removed: BTreeSet<SegmentId> = live.difference(&now).copied().collect();
        let rows: Vec<(SegmentId, &SegmentData)> = fresh.iter().map(|(id, d)| (*id, d)).collect();
        in_place(|| snap.remap_compacted_segments(&removed, &rows));
        (Vec::new(), fresh)
    } else {
        in_place(|| {
            for (id, data) in &fresh {
                snap.apply_segment_data(*id, data);
            }
        });
        (fresh, Vec::new())
    };
    for w in m.wal.iter().filter(|w| !live.contains(&w.id)) {
        let data = load_wal_data(store, w).await?;
        snap.apply_segment_data(w.id, &data);
        added.push((w.id, data));
    }
    Ok(Some(CommitStep {
        sha,
        live: now,
        added,
        compacted,
    }))
}
