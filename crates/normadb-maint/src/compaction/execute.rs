use std::collections::{BTreeMap, BTreeSet};

use normadb_pack::DomainPack;
use normadb_sidecar::TempLocation;
use normadb_store::offload::in_place;
use normadb_store::{DatabaseStore, LexicalFieldStats, Manifest, SegmentEntry, SegmentRowCounts};
use normadb_types::{ErrorCode, MentionId, NormaError, Result, SegmentId, Sha256, Tx};
use normadb_write::build::segment::{
    build_all_sidecars_streamed, check_segment_passages, lexical_stats_only, load_segment_data,
    sort_segment_data, write_segment_to_store_streamed, EmptyContext, LoadScope, SegmentData,
    SidecarBuildContext, DEFAULT_MAX_SEGMENT_PASSAGES,
};
use normadb_write::build::{PackAnalyzers, ReservationRequest};
use normadb_write::commit::{Committer, LexicalStatsDelta};
use serde::{Deserialize, Serialize};

use crate::content::{
    add_stats, load_live_map, load_segment_map, snapshot_of, strip_removed_content, Removal,
    RemovedContent,
};
use crate::wal_flush::discard_output;

use super::fold::{further_homes, rehome_vectors, row_txs, Protected};
use super::plan::{effective_max_segment_passages, is_merge, CompactionPlan, CompactionReason};
use super::prune::prune_state_history;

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

fn check_inputs_live(base: &Manifest, inputs: &BTreeSet<SegmentId>) -> Result<()> {
    match inputs.iter().find(|id| base.segment(**id).is_none()) {
        Some(id) => Err(NormaError::new(
            ErrorCode::Conflict,
            format!("compaction input {id} is no longer live at tx {}", base.tx),
        )),
        None => Ok(()),
    }
}

/// The output's `tx_max` (`T` of the module documentation) for a build at
/// `base`, given the commits every live entry carries rows of and the
/// `tx_max` of every segment. Segments whose rows take every candidate
/// commit join `inputs`; a write-ahead log entry never does, so its commit
/// is never `T`.
pub(super) fn choose_tx_max(
    base: Tx,
    txs_of: &BTreeMap<SegmentId, BTreeSet<Tx>>,
    ends: &BTreeMap<SegmentId, Tx>,
    inputs: &mut BTreeSet<SegmentId>,
) -> Result<Tx> {
    loop {
        let max_in = inputs
            .iter()
            .filter_map(|id| ends.get(id))
            .max()
            .copied()
            .unwrap_or(base);
        let latest_free_of = |blocks: &dyn Fn(&SegmentId) -> bool| {
            let taken: BTreeSet<Tx> = txs_of
                .iter()
                .filter(|(id, _)| blocks(id))
                .flat_map(|(_, txs)| txs.range(max_in..=base).copied())
                .collect();
            (max_in.get()..=base.get())
                .rev()
                .filter_map(Tx::new)
                .find(|t| !taken.contains(t))
        };
        if let Some(t) = latest_free_of(&|id| !inputs.contains(id)) {
            return Ok(t);
        }
        let top = latest_free_of(&|id| !ends.contains_key(id));
        let joining: Vec<SegmentId> = txs_of
            .iter()
            .filter(|(id, txs)| !inputs.contains(id) && top.is_some_and(|t| txs.contains(&t)))
            .map(|(id, _)| *id)
            .collect();
        if joining.is_empty() {
            return Err(NormaError::corrupt(format!(
                "cannot choose a tx_max for compaction at base {base}"
            )));
        }
        inputs.extend(joining);
    }
}

/// Commits `added` in place of `removed`. The files of outputs the
/// committer refuses are deleted: content erased during their build must
/// not wait for GC.
async fn commit_outputs(
    committer: &Committer,
    base: &Manifest,
    removed: &[SegmentId],
    added: Vec<SegmentEntry>,
    stats: &LexicalStatsDelta,
) -> Result<(Manifest, Sha256)> {
    let written: Vec<String> = added
        .iter()
        .flat_map(|s| s.files().map(|f| f.path))
        .collect();
    let committed = committer
        .commit_compaction(base, removed, added, stats)
        .await;
    if committed
        .as_ref()
        .is_err_and(|e| e.code() == ErrorCode::Conflict)
    {
        discard_output(committer.store(), &written).await;
    }
    committed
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
    analyzers: &PackAnalyzers,
    data: &mut SegmentData,
    others: &[(SegmentId, &SegmentData)],
    out: OutputSpec,
) -> Result<Option<(SegmentEntry, BTreeMap<String, LexicalFieldStats>)>> {
    if data.is_empty() {
        return Ok(None);
    }
    let location = TempLocation::system();
    let mut sidecars = in_place(|| {
        let ctx = match out.tx_max.get().checked_sub(1).and_then(Tx::new) {
            Some(as_of) => {
                let others = snapshot_of(pack, Some(as_of), others.iter().copied());
                SidecarBuildContext::derive(data, &others)?
            }
            None => SidecarBuildContext::derive(data, &EmptyContext)?,
        };
        sort_segment_data(data, &ctx.valid_from_map())?;
        build_all_sidecars_streamed(
            data,
            &ctx,
            pack,
            analyzers,
            base.layout_epoch,
            out.id,
            &location,
        )
    })?;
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

/// Runs a compaction (spec 07 §2.2, §2.3) and commits it.
///
/// 1. Reserves the output's segment ID, then pins the current head as the
///    base commit `B` and reads the inputs' canonical tables (all of them)
///    and the metadata of every other live segment and write-ahead log
///    entry.
/// 2. Builds one output segment: removes erased and purged content, prunes
///    state history, sorts rows (spec 02 §4.1) and builds every sidecar from
///    scratch (see the module documentation).
/// 3. Submits a `compaction` commit; the committer takes what the inputs
///    contributed out of `lexical_stats`, adds the output's, and writes the
///    output's state patch for every state change after the output's
///    `tx_max`.
///
/// A plan whose inputs are no longer live is `conflict`, and so is a pack or
/// layout change committed during the build: the output's sidecars were built
/// under the old one. Other commits during the build do not refuse it (see
/// the module documentation).
///
/// # Errors
///
/// `invalid_request` for a plan without inputs or for a fanout or forced
/// merge whose output would exceed [`DEFAULT_MAX_SEGMENT_PASSAGES`];
/// `conflict` when an input is no longer live, the pack or layout changed or
/// the commit loses a race (the output's files are deleted); `corrupt` when
/// no output `tx_max` can be chosen; any store, build or commit error
/// otherwise. A failed run leaves the head untouched (orphan files are
/// collected by GC).
pub async fn execute_compaction(
    committer: &Committer,
    plan: &CompactionPlan,
) -> Result<CompactionOutcome> {
    let store: &DatabaseStore = committer.store();
    if plan.inputs.is_empty() {
        return Err(NormaError::invalid_request("compaction plan has no input"));
    }
    let _compaction = committer.lock_compaction().await;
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
    let meta = load_live_map(store, &base, LoadScope::Metadata).await?;
    let txs_of: BTreeMap<SegmentId, BTreeSet<Tx>> =
        meta.iter().map(|(id, d)| (*id, row_txs(d))).collect();

    let ends: BTreeMap<SegmentId, Tx> = base.segments.iter().map(|s| (s.id, s.tx_max)).collect();
    let tx_max = choose_tx_max(b, &txs_of, &ends, &mut inputs)?;

    let snap = snapshot_of(&pack, Some(b), meta.iter().map(|(id, d)| (*id, d)));
    let mention_ids: BTreeSet<MentionId> = meta
        .values()
        .flat_map(|d| d.mentions.iter().map(|m| m.mention_id))
        .collect();
    let removal = Removal::from_snapshot(&snap, mention_ids);

    let mut protected = Protected::default();
    in_place(|| {
        for (_, d) in meta.iter().filter(|(id, _)| !inputs.contains(id)) {
            protected.add(d, &snap);
        }
    });
    let analyzers = PackAnalyzers::compile(&pack)?;
    let mut stats = LexicalStatsDelta::default();
    let mut data = SegmentData::default();
    for s in base.segments.iter().filter(|s| inputs.contains(&s.id)) {
        let d = load_segment_data(store, s, LoadScope::All).await?;
        in_place(|| {
            add_stats(&mut stats.removed, &lexical_stats_only(&analyzers, &d)?);
            data.append(d);
            Ok::<_, NormaError>(())
        })?;
    }
    let removed_content = in_place(|| strip_removed_content(&mut data, &removal));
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
        store, &base, &pack, &analyzers, &mut data, &others, output,
    ))
    .await?;
    drop(others);
    in_place(|| drop((data, meta, snap)));
    let mut added = Vec::new();
    let mut rows = SegmentRowCounts::default();
    if let Some((entry, contributed)) = built {
        stats.added = contributed;
        rows = entry.rows;
        added.push(entry);
    }
    let removed: Vec<SegmentId> = inputs.iter().copied().collect();
    let (m, sha) = Box::pin(commit_outputs(committer, &base, &removed, added, &stats)).await?;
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
/// dropped.
async fn execute_rehome(committer: &Committer, plan: &CompactionPlan) -> Result<CompactionOutcome> {
    let store: &DatabaseStore = committer.store();
    let (base, _) = store.read_head(None).await?;
    let b = base.tx;
    let mut inputs: BTreeSet<SegmentId> = plan.inputs.iter().copied().collect();
    check_inputs_live(&base, &inputs)?;
    let pack = store.read_pack(&base.pack).await?;
    let mut meta = load_live_map(store, &base, LoadScope::Metadata).await?;
    let snap = snapshot_of(&pack, Some(b), meta.iter().map(|(id, d)| (*id, d)));
    let mention_ids: BTreeSet<MentionId> = meta
        .values()
        .flat_map(|d| d.mentions.iter().map(|m| m.mention_id))
        .collect();
    let removal = Removal::from_snapshot(&snap, mention_ids);
    let input_entries: Vec<SegmentEntry> = base
        .segments
        .iter()
        .filter(|s| inputs.contains(&s.id))
        .cloned()
        .collect();
    let mut data = load_segment_map(store, &input_entries, LoadScope::All).await?;
    drop(input_entries);
    let further = further_homes(
        &base,
        &snap,
        &data,
        &inputs,
        effective_max_segment_passages(&base.settings),
    );
    in_place(|| drop(snap));
    inputs.extend(further.iter().map(|s| s.id));
    data.extend(load_segment_map(store, &further, LoadScope::All).await?);
    meta.retain(|id, _| !inputs.contains(id));

    let analyzers = PackAnalyzers::compile(&pack)?;
    let mut stats = LexicalStatsDelta::default();
    let mut removed_content = RemovedContent::default();
    for d in data.values_mut() {
        in_place(|| {
            add_stats(&mut stats.removed, &lexical_stats_only(&analyzers, d)?);
            removed_content.absorb(strip_removed_content(d, &removal));
            Ok::<_, NormaError>(())
        })?;
    }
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
        let built = Box::pin(write_output(
            store, &base, &pack, &analyzers, cur, &others, *spec,
        ))
        .await?;
        if let Some((entry, contributed)) = built {
            add_stats(&mut stats.added, &contributed);
            rows.nodes = rows.nodes.saturating_add(entry.rows.nodes);
            rows.versions = rows.versions.saturating_add(entry.rows.versions);
            rows.passages = rows.passages.saturating_add(entry.rows.passages);
            rows.edges = rows.edges.saturating_add(entry.rows.edges);
            added.push(entry);
        }
    }
    in_place(|| drop((outputs, meta)));
    let removed: Vec<SegmentId> = inputs.iter().copied().collect();
    let outs: Vec<(SegmentId, Tx)> = added.iter().map(|s| (s.id, s.tx_max)).collect();
    let (m, sha) = Box::pin(commit_outputs(committer, &base, &removed, added, &stats)).await?;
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
