//! Lookup preparation and materialization with one batched projection read.

use std::collections::BTreeMap;
use std::sync::Arc;

use futures::{StreamExt, TryStreamExt};
use normadb_canonical::VersionRow;
use normadb_types::{effective_intervals, NodeId, Result, VersionId};

use crate::types::{
    day_or_null, EffectiveInterval, LookupCurrentVersion, LookupHistoryVersion, LookupRequest,
    LookupResult, LookupVersion, VersionDetails,
};
use crate::view::{VRef, VState, View, Visibility};

const LOOKUP_TEXT_CONCURRENCY: usize = 16;

struct PreparedVersion {
    state: VState,
    row: Arc<VersionRow>,
    text: Option<String>,
}

struct Prepared {
    survivor: NodeId,
    versions: Vec<PreparedVersion>,
}

async fn prepare(view: &View, n: NodeId, req: &LookupRequest) -> Result<Option<Prepared>> {
    let survivor = view.redirects.resolve(n);
    let Some(info) = view.node_info(survivor).await? else {
        return Ok(None);
    };
    let mut versions: Vec<(VRef, VState)> = view
        .survivor_versions(survivor)
        .into_iter()
        .filter_map(|v| {
            let s = if req.history {
                view.visible_any_time_vstate(v)
            } else {
                view.eligible_vstate(v)
            };
            s.map(|s| (v, s))
        })
        .collect();
    if versions.is_empty() && view.visibility(survivor, Some(&info)) != Visibility::Visible {
        return Ok(None);
    }
    versions.sort_by(|(va, sa), (vb, sb)| {
        sa.valid_from
            .cmp(&sb.valid_from)
            .then(sa.asserted_at.cmp_asc_nulls_last(sb.asserted_at))
            .then(va.vid.cmp(&vb.vid))
    });
    let refs: Vec<VRef> = versions.iter().map(|(v, _)| *v).collect();
    let rows = view.version_rows(&refs).await?;
    let kept: Vec<((VRef, VState), Arc<VersionRow>)> = versions
        .into_iter()
        .zip(rows)
        .filter(|(_, row)| req.variants.is_empty() || req.variants.contains(&row.variant))
        .collect();
    let texts: Vec<Option<String>> = if req.include_text {
        let reads: Vec<_> = kept.iter().map(|((v, _), _)| view.full_text(*v)).collect();
        let read: Vec<(String, u32)> = futures::stream::iter(reads)
            .buffered(LOOKUP_TEXT_CONCURRENCY)
            .try_collect()
            .await?;
        read.into_iter().map(|(t, _)| Some(t)).collect()
    } else {
        vec![None; kept.len()]
    };
    let versions = kept
        .into_iter()
        .zip(texts)
        .map(|(((_, state), row), text)| PreparedVersion { state, row, text })
        .collect();
    Ok(Some(Prepared { survivor, versions }))
}

async fn finish(
    view: &View,
    prepared: Prepared,
    req: &LookupRequest,
    details: &BTreeMap<VersionId, VersionDetails>,
) -> Result<LookupResult> {
    let mut out = Vec::with_capacity(prepared.versions.len());
    for item in prepared.versions {
        let row = item.row;
        let state = item.state;
        let version_details = details.get(&row.version_id).cloned().unwrap_or_default();
        if req.history {
            let effective = effective_intervals(
                state.valid_from,
                state.valid_to,
                state.asserted_at,
                &state.shadows,
                view.ctx.assertion_cutoff,
            )
            .into_iter()
            .map(|(f, t)| EffectiveInterval {
                from: day_or_null(f),
                to: day_or_null(t),
            })
            .collect();
            out.push(LookupVersion::History(LookupHistoryVersion {
                version_id: row.version_id,
                variant: row.variant.clone(),
                title: row.title.clone(),
                void: state.void,
                valid_from: state.valid_from,
                valid_to: state.valid_to,
                asserted_at: state.asserted_at,
                effective,
                lifecycle: state.lifecycle,
                tier: state.tier.clone(),
                flags: view.flag_names(state.flags),
                text_sha256: row.text_sha256,
                source: row.source.clone(),
                details: version_details,
                text: item.text,
            }));
        } else {
            let version = view.version_out(&state, &row, version_details);
            out.push(LookupVersion::Current(LookupCurrentVersion {
                version,
                text: item.text,
            }));
        }
    }
    Ok(LookupResult {
        node: view.node_out(prepared.survivor).await?,
        versions: out,
    })
}

pub(crate) async fn results(
    view: &View,
    targets: Vec<Option<NodeId>>,
    req: &LookupRequest,
) -> Result<Vec<Option<LookupResult>>> {
    let survivors: Vec<NodeId> = targets
        .iter()
        .flatten()
        .map(|&n| view.redirects.resolve(n))
        .collect();
    view.node_infos(&survivors).await?;
    let mut prepared = Vec::with_capacity(targets.len());
    for target in targets {
        prepared.push(match target {
            None => None,
            Some(n) => prepare(view, n, req).await?,
        });
    }
    let rows: Vec<Arc<VersionRow>> = prepared
        .iter()
        .flatten()
        .flat_map(|p| p.versions.iter().map(|v| Arc::clone(&v.row)))
        .collect();
    let details = view.version_details_batch(&rows, &req.projection).await?;
    let mut out = Vec::with_capacity(prepared.len());
    for p in prepared {
        out.push(match p {
            None => None,
            Some(p) => Some(finish(view, p, req, &details).await?),
        });
    }
    Ok(out)
}
