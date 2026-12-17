use std::collections::BTreeMap;

use normadb_types::{NormaError, PassageOrd, Result, VersionId};

use crate::stage1::{SegmentEligibility, Stage1};
use crate::types::RetrievalConfig;
use crate::view::View;

use super::{
    map_ordered, passage_ids, query_code, search_options, top_hits, Channel, PassageHit,
    Prefetched, NOTHING,
};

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
    let work: Vec<&SegmentEligibility> = s1
        .segs
        .iter()
        .filter(|e| !e.passages.is_empty())
        .filter(|e| {
            view.commit
                .segments
                .get(e.seg)
                .is_some_and(|seg| seg.vector_loaded(space).is_some())
                || carriers.and_then(|c| c.get(e.seg)).is_some()
        })
        .collect();
    let units: u64 = work
        .iter()
        .map(|e| {
            let base = e.passages.len();
            let extra = carriers
                .and_then(|c| c.get(e.seg))
                .map_or(0, |cv| u64::try_from(cv.point_count()).unwrap_or(u64::MAX));
            base.saturating_add(extra)
        })
        .sum();
    let per_segment = map_ordered(&work, units, |e| -> Result<(Vec<PassageHit>, u64)> {
        let si = e.seg;
        let mut hits = Vec::new();
        let mut probed = 0u64;
        if let Some(vs) = view
            .commit
            .segments
            .get(si)
            .and_then(|seg| seg.vector_loaded(space))
        {
            let ids = |p: PassageOrd| {
                passage_ids(view, si, p.get())
                    .map_or((VersionId::MAX, u32::MAX), |(vid, _, r)| (vid, r))
            };
            let res = match pre.vector(space, si) {
                Some(p) => vs.search_planned(&p.plan, &code, &e.passages, &p.fetched, ids)?,
                None => {
                    vs.search_with_stats(&code, &e.passages, candidates, options, &NOTHING, ids)?
                }
            };
            probed = res.lists_probed;
            for h in res.hits {
                let (vid, vord, seqrank) = passage_ids(view, si, h.passage.get())
                    .ok_or_else(|| NormaError::corrupt("vector hit outside the rows sidecar"))?;
                hits.push(PassageHit {
                    seg: si,
                    pord: h.passage.get(),
                    vid,
                    vord,
                    seqrank,
                    score: i128::from(h.score),
                });
            }
        }
        if let Some(cv) = carriers.and_then(|c| c.get(si)) {
            for (passage, score) in cv.hits(&code, &e.passages) {
                let (vid, vord, seqrank) =
                    passage_ids(view, si, passage.get()).ok_or_else(|| {
                        NormaError::corrupt("carrier vector hit outside the rows sidecar")
                    })?;
                hits.push(PassageHit {
                    seg: si,
                    pord: passage.get(),
                    vid,
                    vord,
                    seqrank,
                    score: i128::from(score),
                });
            }
        }
        Ok((hits, probed))
    });
    let per_segment = per_segment.into_iter().collect::<Result<Vec<_>>>()?;
    let mut hits = Vec::with_capacity(per_segment.iter().map(|(h, _)| h.len()).sum());
    for (h, probed) in per_segment {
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
