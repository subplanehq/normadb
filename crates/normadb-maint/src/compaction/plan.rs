use std::collections::{BTreeMap, BTreeSet};

use normadb_store::{Manifest, SegmentEntry};
use normadb_types::{
    DbSettings, ErrorCode, NormaError, Result, SegmentId, TimestampUs, Tx, VersionId,
};
use normadb_write::build::segment::DEFAULT_MAX_SEGMENT_PASSAGES;
use normadb_write::build::SnapshotView;
use serde::{Deserialize, Serialize};

use super::pressure::{patch_pressure, segments_with_removed_content};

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
pub(super) fn is_merge(reason: CompactionReason, inputs: usize) -> bool {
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
///    vectors into the vector sidecar of the segment holding their passages
///    (queries already serve them from the carrier before compaction). The
///    plan names the carrier with the lowest ID and one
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
