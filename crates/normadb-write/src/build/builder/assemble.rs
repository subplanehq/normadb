//! Steps 5–7 of spec 03 §6: sort the planned rows, build every sidecar,
//! write the segment's files and assemble the [`CommitRequest`].

use std::collections::BTreeMap;

use normadb_store::offload::in_place;
use normadb_types::Result;

use super::{BatchPlan, BuildJob, CommitRequest};
use crate::build::analyzers::PackAnalyzers;
use crate::build::family::MapFamily;
use crate::build::segment::{
    build_all_sidecars_with, check_segment_passages, sort_segment_data, write_segment_to_store,
    BuiltSidecars, SegmentData, SidecarBuildContext,
};
use crate::build::snapshot::Snapshot;

/// Sorts `plan`'s rows, builds every sidecar against `snapshot`, writes the
/// segment under `segments/<segment_id>/` and returns the request.
pub(super) async fn assemble<M: MapFamily>(
    job: BuildJob<'_>,
    snapshot: &Snapshot<M>,
    plan: BatchPlan,
) -> Result<(CommitRequest, BuiltSidecars)> {
    let BuildJob {
        store,
        manifest,
        pack,
        batch,
        base_tx,
        target_tx,
        reservation,
        principal,
        level,
        max_segment_passages,
    } = job;
    check_segment_passages(plan.data.passages.len(), max_segment_passages)?;
    let mut data = plan.data;
    let sidecars = in_place(|| {
        let (prepared, analyzers) = rayon::join(
            || -> Result<SidecarBuildContext> {
                let ctx = SidecarBuildContext::derive(&data, snapshot)?;
                sort_segment_data(&mut data, &ctx.valid_from_map())?;
                Ok(ctx)
            },
            || PackAnalyzers::compile(pack),
        );
        let ctx = prepared?;
        let analyzers = analyzers?;
        build_all_sidecars_with(
            &data,
            &ctx,
            pack,
            &analyzers,
            manifest.layout_epoch,
            plan.segment_id,
        )
    })?;
    let segment = write_segment_to_store(
        store,
        manifest.db_id,
        level,
        target_tx,
        target_tx,
        plan.segment_id,
        manifest.layout_epoch,
        &data,
        &sidecars,
        pack,
    )
    .await?;
    tracing::debug!(
        batch = %batch.meta.batch_id,
        segment = %plan.segment_id,
        versions = data.versions.len(),
        edges = data.edges.len(),
        "built delta segment"
    );
    let request = CommitRequest {
        batch_id: batch.meta.batch_id.clone(),
        base_tx,
        target_tx,
        kind: plan.kind,
        pack_sha256: pack.hash(),
        layout_epoch: manifest.layout_epoch,
        principal: principal.principal.clone(),
        principal_class: principal.principal_class.clone(),
        reservation,
        segment,
        lexical_stats_delta: sidecars.lexical_stats.clone(),
        touch_set: plan.touch_set,
        assigned: plan.assigned,
        added_counts: added_counts(&data),
        state_change_count: plan.state_change_count,
        immediate_erasures: plan.immediate_erasures,
        expect_txs: plan.expect_txs,
        import: batch.meta.import,
    };
    in_place(|| drop(data));
    Ok((request, sidecars))
}

fn added_counts(d: &SegmentData) -> BTreeMap<String, u64> {
    let mut m = BTreeMap::new();
    for (name, n) in [
        ("nodes", d.nodes.len()),
        ("versions", d.versions.len()),
        ("passages", d.passages.len()),
        ("edges", d.edges.len()),
        ("mentions", d.mentions.len()),
        ("reviews", d.reviews.len()),
    ] {
        if n > 0 {
            m.insert(name.to_owned(), u64::try_from(n).unwrap_or(u64::MAX));
        }
    }
    m
}
