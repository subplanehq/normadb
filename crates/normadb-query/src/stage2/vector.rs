use std::collections::BTreeMap;

use normadb_sidecar::{FetchedRanges, LazyVectorSidecar, VectorSearchPlan};
use normadb_types::{NormaError, PassageOrd, Result, VersionId};

use crate::stage1::{SegmentEligibility, Stage1};
use crate::state::CarrierVectors;
use crate::types::RetrievalConfig;
use crate::view::View;

use super::{
    map_ordered, passage_ids, query_code, search_options, top_hits, Channel, PassageHit,
    Prefetched, NOTHING, PARALLEL_MIN_WORK,
};

/// One piece of a vector channel's scoring, in the order a serial scan
/// meets it: per segment, the parts of its planned search, then its
/// carrier vectors.
enum Part<'a> {
    Search {
        e: &'a SegmentEligibility,
        sidecar: &'a LazyVectorSidecar,
        plan: VectorSearchPlan,
        fetched: &'a FetchedRanges,
    },
    Unplanned(NormaError),
    Carriers {
        e: &'a SegmentEligibility,
        vectors: &'a CarrierVectors,
    },
}

/// The parts of one segment's search: its plan, made by stage 2's
/// `prepare` or here, cut into runs of about [`PARALLEL_MIN_WORK`] slots so
/// one large segment spreads over the pool like several small ones.
fn search_parts<'a>(
    e: &'a SegmentEligibility,
    sidecar: &'a LazyVectorSidecar,
    planned: Option<(&VectorSearchPlan, &'a FetchedRanges)>,
    replan: impl FnOnce() -> Result<VectorSearchPlan>,
    out: &mut Vec<Part<'a>>,
) {
    let (plan, fetched) = match planned {
        Some((plan, fetched)) => (plan.clone(), fetched),
        None => match replan() {
            Ok(plan) => (plan, &NOTHING),
            Err(err) => return out.push(Part::Unplanned(err)),
        },
    };
    let per = crate::tuning::piece_work(PARALLEL_MIN_WORK);
    let parts = sidecar.split_plan(&plan, &e.passages, per);
    out.extend(parts.into_iter().map(|plan| Part::Search {
        e,
        sidecar,
        plan,
        fetched,
    }));
}

pub(super) fn vector_channel(
    view: &View,
    s1: &Stage1,
    (space, vector): (&str, &[f32]),
    cfg: &RetrievalConfig,
    pre: &Prefetched,
    lists_probed: &mut u64,
) -> Result<Channel> {
    let code = query_code(view, space, vector)?;
    let candidates = usize::try_from(cfg.candidates).unwrap_or(usize::MAX);
    let options = search_options(cfg);
    let carriers = view.commit.carrier_vectors(space);
    let mut parts = Vec::new();
    let mut units = 0u64;
    for e in s1.segs.iter().filter(|e| !e.passages.is_empty()) {
        let sidecar = view
            .commit
            .segments
            .get(e.seg)
            .and_then(|seg| seg.vector_loaded(space));
        let vectors = carriers.and_then(|c| c.get(e.seg));
        if sidecar.is_none() && vectors.is_none() {
            continue;
        }
        units = units.saturating_add(e.passages.len());
        if let Some(sidecar) = sidecar {
            let planned = pre.vector(space, e.seg).map(|p| (&p.plan, &p.fetched));
            let replan = || sidecar.plan(&code, &e.passages, candidates, options);
            search_parts(e, sidecar, planned, replan, &mut parts);
        }
        if let Some(vectors) = vectors {
            units = units.saturating_add(u64::try_from(vectors.point_count()).unwrap_or(u64::MAX));
            parts.push(Part::Carriers { e, vectors });
        }
    }
    let scored = map_ordered(&parts, units, |part| score_part(view, &code, part));
    let scored = scored.into_iter().collect::<Result<Vec<_>>>()?;
    let mut hits = Vec::with_capacity(scored.iter().map(|(h, _)| h.len()).sum());
    for (h, probed) in scored {
        *lists_probed = lists_probed.saturating_add(probed);
        hits.extend(h);
    }
    top_hits(&mut hits, candidates);
    Ok(Channel {
        name: format!("vector:{space}"),
        weight: view.pack().definition().rerank.vector_weight,
        hits,
        version_rank: BTreeMap::new(),
    })
}

/// The hits of one part, with the IVF lists it probed.
fn score_part(view: &View, code: &[i8], part: &Part<'_>) -> Result<(Vec<PassageHit>, u64)> {
    let hit = |si: usize, passage: PassageOrd, score: i32, what: &str| {
        let (vid, vord, seqrank) = passage_ids(view, si, passage.get())
            .ok_or_else(|| NormaError::corrupt(format!("{what} outside the rows sidecar")))?;
        Ok(PassageHit {
            seg: si,
            pord: passage.get(),
            vid,
            vord,
            seqrank,
            score: i128::from(score),
        })
    };
    match part {
        Part::Unplanned(err) => Err(err.clone()),
        Part::Search {
            e,
            sidecar,
            plan,
            fetched,
        } => {
            let si = e.seg;
            let ids = |p: PassageOrd| {
                passage_ids(view, si, p.get())
                    .map_or((VersionId::MAX, u32::MAX), |(vid, _, r)| (vid, r))
            };
            let res = sidecar.search_planned(plan, code, &e.passages, fetched, ids)?;
            let hits = res
                .hits
                .iter()
                .map(|h| hit(si, h.passage, h.score, "vector hit"))
                .collect::<Result<Vec<_>>>()?;
            Ok((hits, res.lists_probed))
        }
        Part::Carriers { e, vectors } => {
            let hits = vectors
                .hits(code, &e.passages)
                .into_iter()
                .map(|(passage, score)| hit(e.seg, passage, score, "carrier vector hit"))
                .collect::<Result<Vec<_>>>()?;
            Ok((hits, 0))
        }
    }
}
