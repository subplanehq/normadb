//! Stage 3: authority reranking and variant collapse (spec 06 §5).

use std::collections::BTreeMap;

use normadb_arith::rrf::rrf_channel_score;
use normadb_types::{NodeId, NormaError, Result, VersionId, DAY_MIN};

use crate::stage2::Stage2;
use crate::types::RetrievalConfig;
use crate::view::{VRef, VState, View};

/// Channel name to `(rank, best passage score)`.
type ChannelRanks = BTreeMap<String, (u32, i64)>;

/// A scored candidate version.
#[derive(Clone, Debug)]
pub(crate) struct Candidate {
    pub vref: VRef,
    pub state: VState,
    /// The node after redirect resolution.
    pub survivor: NodeId,
    pub rrf: i64,
    pub base: i64,
    pub final_score: i64,
    /// Channel name to `(rank, best passage score)`.
    pub channels: BTreeMap<String, (u32, i64)>,
    /// Whether the node has traversable negative treatment.
    pub negative: bool,
}

fn ck(v: Option<i64>) -> Result<i64> {
    v.ok_or_else(|| NormaError::arithmetic("rerank score overflow"))
}

/// Scores every candidate and returns them sorted by
/// `(base desc, version_id asc)`.
pub(crate) async fn score(view: &View, s2: &Stage2) -> Result<Vec<Candidate>> {
    let rr = &view.pack().definition().rerank;
    let mut acc: BTreeMap<VersionId, (i64, ChannelRanks)> = BTreeMap::new();
    for c in &s2.channels {
        for (&vid, &(rank, score)) in &c.version_rank {
            let add = rrf_channel_score(c.weight, rr.rrf_k, rank)?;
            let e = acc.entry(vid).or_default();
            e.0 = ck(e.0.checked_add(add))?;
            let score = i64::try_from(score).unwrap_or(i64::MAX);
            e.1.insert(c.name.clone(), (rank, score));
        }
    }
    let mut penalties = Vec::with_capacity(rr.flag.len());
    for f in &rr.flag {
        if let Some(m) = view.pack().flag_mask(&f.flag) {
            penalties.push((m, f.penalty));
        }
    }
    let mut ranked = Vec::with_capacity(acc.len());
    for (vid, (rrf, channels)) in acc {
        let vref = *s2
            .location
            .get(&vid)
            .ok_or_else(|| NormaError::corrupt("ranked version without a location"))?;
        let Some(state) = view.vstate(vref.seg, vref.vord) else {
            continue;
        };
        let node = view
            .commit
            .segments
            .get(vref.seg)
            .and_then(|seg| seg.rows.node_id(vref.vord))
            .ok_or_else(|| NormaError::corrupt("candidate version without a node"))?;
        ranked.push((vref, state, view.redirects.resolve(node), rrf, channels));
    }
    let survivors: Vec<NodeId> = ranked.iter().map(|r| r.2).collect();
    let infos = view.node_infos(&survivors).await?;
    let mut out = Vec::with_capacity(ranked.len());
    for (vref, state, survivor, rrf, channels) in ranked {
        let info = infos
            .get(&survivor)
            .and_then(Option::as_ref)
            .ok_or_else(|| NormaError::corrupt(format!("node {survivor} has no row")))?;
        let mut base = ck(rrf.checked_add(rr.authority_bonus(info.authority)))?;
        if state.valid_from != DAY_MIN {
            let age = i64::from(view.ctx.as_of.0) - i64::from(state.valid_from.0);
            base = ck(base.checked_add(rr.recency_bonus(age)))?;
        }
        for &(m, p) in &penalties {
            if state.flags & m != 0 {
                base = ck(base.checked_sub(p))?;
            }
        }
        out.push(Candidate {
            vref,
            state,
            survivor,
            rrf,
            base,
            final_score: base,
            channels,
            negative: false,
        });
    }
    out.sort_unstable_by(|a, b| b.base.cmp(&a.base).then(a.vref.vid.cmp(&b.vref.vid)));
    Ok(out)
}

/// The rerank window size.
pub(crate) fn window_len(cfg: &RetrievalConfig, n: usize) -> usize {
    let c = usize::try_from(cfg.candidates).unwrap_or(usize::MAX);
    let k = usize::try_from(cfg.top_k).unwrap_or(usize::MAX);
    n.min(c.min(k.saturating_mul(4)))
}

/// Applies the negative penalty (given per-candidate negative flags) and
/// re-sorts the window by `(final desc, version_id asc)`.
pub(crate) fn apply_negative(view: &View, window: &mut [Candidate]) -> Result<()> {
    let penalty = view.pack().definition().rerank.negative.penalty;
    for c in window.iter_mut() {
        c.final_score = if c.negative {
            ck(c.base.checked_sub(penalty))?
        } else {
            c.base
        };
    }
    window.sort_unstable_by(|a, b| {
        b.final_score
            .cmp(&a.final_score)
            .then(a.vref.vid.cmp(&b.vref.vid))
    });
    Ok(())
}

/// A seed and the variants collapsed into it.
#[derive(Clone, Debug)]
pub(crate) struct Seed {
    pub cand: Candidate,
    pub variants: Vec<Candidate>,
}

/// Collapses variants (if asked) and keeps the first `top_k` seeds.
pub(crate) fn seeds(window: Vec<Candidate>, cfg: &RetrievalConfig) -> Vec<Seed> {
    let k = usize::try_from(cfg.top_k).unwrap_or(usize::MAX);
    if !cfg.collapse_variants {
        return window
            .into_iter()
            .take(k)
            .map(|cand| Seed {
                cand,
                variants: Vec::new(),
            })
            .collect();
    }
    let mut out: Vec<Seed> = Vec::with_capacity(window.len().min(k));
    let mut by_node: BTreeMap<NodeId, usize> = BTreeMap::new();
    for c in window {
        match by_node.get(&c.survivor).and_then(|&i| out.get_mut(i)) {
            Some(seed) => seed.variants.push(c),
            None => {
                by_node.insert(c.survivor, out.len());
                out.push(Seed {
                    cand: c,
                    variants: Vec::new(),
                });
            }
        }
    }
    out.truncate(k);
    out
}
