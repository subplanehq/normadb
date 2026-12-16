use std::collections::{BTreeMap, BTreeSet};

use normadb_pack::DomainPack;
use normadb_sidecar::TempLocation;
use normadb_store::{DatabaseStore, LexicalFieldStats, Manifest, SegmentEntry, SegmentRowCounts};
use normadb_types::{ErrorCode, MentionId, NormaError, Result, SegmentId, Sha256, TimestampUs, Tx};
use normadb_write::build::segment::{
    build_all_sidecars_streamed, check_segment_passages, rebuild_segment_sidecars_from_canonical,
    sort_segment_data, write_segment_to_store_streamed, EmptyContext, LoadScope, SegmentData,
    SidecarBuildContext, DEFAULT_MAX_SEGMENT_PASSAGES,
};
use normadb_write::build::{PackAnalyzers, ReservationRequest};
use normadb_write::commit::Committer;
use serde::{Deserialize, Serialize};

use crate::content::{
    load_segment_map, snapshot_of, strip_removed_content, Removal, RemovedContent,
};
use crate::fanout::{try_join_ordered, REBUILD_CONCURRENCY};
use crate::kway::load_inputs_streamed;

use super::fold::{add_stats, further_homes, rehome_vectors, row_txs, sub_stats, Protected};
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
