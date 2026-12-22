//! Stage 1: eligibility (spec 06 §3).
//!
//! For each live segment, the set `G` of eligible versions:
//!
//! ```text
//! fixed   = (kind ∩ scope ∩ variant ∩ facet ∩ node) − void
//! state   = (inforce(D, A) ∩ life ∩ tier ∩ acl) − flagged, then the patch
//! G       = fixed ∩ state
//! ```
//!
//! `G` is the only gate: later stages read no version outside it.

pub(crate) mod cache;

use std::collections::BTreeSet;
use std::sync::Arc;

use normadb_pack::model::FacetTarget;
use normadb_sidecar::bitmaps::{key_facet, key_kind, key_scope, key_variant};
use normadb_types::{NodeId, NormaError, Result, VersionOrd};
use rayon::prelude::*;
use roaring::RoaringBitmap;

use self::cache::{Eligibility, EligibilityCache, ReadKey};
use crate::state::LoadedSegment;
use crate::types::QueryFilter;
use crate::view::{Mode, View};

/// Fewest versions (over all segments) for which indexed eligibility is
/// evaluated in parallel.
const PARALLEL_MIN_VERSIONS_INDEX: u64 = 65_536;
/// Fewest versions for which reconstructed eligibility (one state lookup
/// per version) is evaluated in parallel.
const PARALLEL_MIN_VERSIONS_RECONSTRUCTED: u64 = 4_096;

/// The eligible versions and passages of one segment.
#[derive(Clone, Debug, Default)]
pub(crate) struct SegmentEligibility {
    pub seg: usize,
    pub passages: Arc<RoaringBitmap>,
}

/// The result of stage 1.
#[derive(Clone, Debug, Default)]
pub(crate) struct Stage1 {
    pub segs: Vec<SegmentEligibility>,
    pub pruned: u64,
    pub eligible_versions: u64,
    pub eligible_passages: u64,
    /// `omitted.undated_versions`: versions excluded only because their
    /// `asserted_at` is unknown under a bounded cutoff.
    pub undated_versions: u64,
}

impl Stage1 {
    /// The eligibility of segment `seg`, if it was not pruned.
    ///
    /// `segs` is in manifest (ascending segment index) order, so this is a
    /// binary search rather than a scan (`perf-iter-over-index`): stage 2
    /// calls it once per `(term, segment)` pair.
    pub(crate) fn of(&self, seg: usize) -> Option<&SegmentEligibility> {
        self.segs
            .binary_search_by_key(&seg, |s| s.seg)
            .ok()
            .and_then(|i| self.segs.get(i))
    }
}

/// The bit mask of the excluded flags; unknown names are `invalid_request`.
pub(crate) fn exclude_mask(view: &View, filter: &QueryFilter) -> Result<u32> {
    let mut mask = 0u32;
    for f in &filter.exclude_flags {
        mask |= view
            .pack()
            .flag_mask(f)
            .ok_or_else(|| NormaError::invalid_request(format!("unknown flag {f:?}")))?;
    }
    Ok(mask)
}

/// The nodes a filter depends on.
#[derive(Debug, Default)]
pub(crate) struct FilterNodes {
    /// The nodes `filter.nodes` names: each URI's survivor and every node
    /// redirected to it. `None` when the filter names none.
    pub named: Option<BTreeSet<NodeId>>,
    /// When the filter reads a node facet, the nodes erased whole or
    /// without their attributes, which bitmaps index until maintenance
    /// rewrites them.
    pub erased: BTreeSet<NodeId>,
}

impl FilterNodes {
    pub(crate) async fn load(view: &View, filter: &QueryFilter) -> Result<Self> {
        let erased = if filters_facet_of(view, filter, FacetTarget::Node) {
            let removals = view.commit.removals().await?;
            removals.nodes().keys().copied().collect()
        } else {
            BTreeSet::new()
        };
        Ok(Self {
            named: named_nodes(view, filter).await?,
            erased,
        })
    }
}

/// Whether the filter names values of a facet of `target`.
fn filters_facet_of(view: &View, filter: &QueryFilter, target: FacetTarget) -> bool {
    filter.facets.iter().any(|(name, values)| {
        !values.is_empty()
            && view
                .pack()
                .facet_by_name(name)
                .is_some_and(|f| f.on == target)
    })
}

async fn named_nodes(view: &View, filter: &QueryFilter) -> Result<Option<BTreeSet<NodeId>>> {
    if filter.nodes.is_empty() {
        return Ok(None);
    }
    let mut set = BTreeSet::new();
    for uri in &filter.nodes {
        if let Some(n) = view.resolve_uri(uri).await? {
            set.extend(view.redirects.members_iter(view.redirects.resolve(n)));
        }
    }
    Ok(Some(set))
}

/// Checks the filter's names against the pack.
pub(crate) fn validate_filter(view: &View, filter: &QueryFilter) -> Result<()> {
    for k in &filter.kinds {
        if view.pack().node_kind_by_name(k).is_none() {
            return Err(NormaError::invalid_request(format!(
                "unknown node kind {k:?}"
            )));
        }
    }
    for f in filter.facets.keys() {
        if view.pack().facet_by_name(f).is_none() {
            return Err(NormaError::invalid_request(format!("unknown facet {f:?}")));
        }
    }
    for s in &filter.scope {
        if !s.is_empty() {
            normadb_types::validate_scope(s)?;
        }
    }
    if let Some(what) = filter.first_endpoint() {
        return Err(NormaError::invalid_request(format!(
            "{what} applies to edge scans only"
        )));
    }
    exclude_mask(view, filter).map(|_| ())
}

/// The union of the bitmaps named by `keys` (missing keys are empty).
///
/// Generic over the key type so borrowed keys (`&str` straight from the
/// sidecar's key list) need no `String` allocation (`own-borrow-over-clone`).
fn union_keys<K: AsRef<str>>(
    seg: &LoadedSegment,
    keys: impl IntoIterator<Item = K>,
) -> Result<RoaringBitmap> {
    let mut out = RoaringBitmap::new();
    for k in keys {
        if let Some(bm) = seg.bitmaps.decoded(k.as_ref())? {
            out |= bm;
        }
    }
    Ok(out)
}

fn all_versions(seg: &LoadedSegment) -> Result<RoaringBitmap> {
    let v = u32::try_from(seg.rows.version_count())
        .map_err(|_| NormaError::corrupt("version count exceeds u32"))?;
    let mut b = RoaringBitmap::new();
    b.insert_range(0..v);
    Ok(b)
}

/// Whether segment pruning skips `seg` (zone map and top-level scopes).
pub(crate) fn pruned(view: &View, seg: &LoadedSegment, filter: &QueryFilter) -> bool {
    if pruned_any_day(view, seg, filter) {
        return true;
    }
    if seg.patch.is_empty() && matches!(view.mode, Mode::Index) {
        let zone = &seg.entry.zone;
        match (zone.min_valid_from, zone.max_valid_to) {
            (Some(lo), Some(hi)) => {
                if lo > view.ctx.as_of || hi <= view.ctx.as_of {
                    return true;
                }
            }
            _ => return true,
        }
    }
    false
}

/// The pruning tests that do not depend on `as_of`: top-level scopes and
/// the assertion cutoff.
pub(crate) fn pruned_any_day(view: &View, seg: &LoadedSegment, filter: &QueryFilter) -> bool {
    let zone = &seg.entry.zone;
    if !filter.scope.is_empty() && !filter.scope.iter().any(std::string::String::is_empty) {
        let any = filter.scope.iter().any(|s| {
            let top = s.split('/').next().unwrap_or("");
            zone.scopes.iter().any(|z| z == top)
        });
        if !any {
            return true;
        }
    }
    matches!(view.mode, Mode::Index)
        && !zone.may_match_cutoff(view.ctx.assertion_cutoff, !seg.patch.is_empty())
}

/// The versions of `nodes` in `seg`.
fn versions_of(seg: &LoadedSegment, nodes: &BTreeSet<NodeId>) -> RoaringBitmap {
    nodes
        .iter()
        .filter(|&&n| seg.rows.may_contain_node(n))
        .flat_map(|&n| seg.rows.find_node_versions(n))
        .map(VersionOrd::get)
        .collect()
}

pub(crate) fn fixed_set(
    view: &View,
    si: usize,
    seg: &LoadedSegment,
    filter: &QueryFilter,
    nodes: &FilterNodes,
) -> Result<RoaringBitmap> {
    let mut fixed = all_versions(seg)?;
    if !filter.kinds.is_empty() {
        fixed &= union_keys(seg, filter.kinds.iter().map(|k| key_kind(k)))?;
    }
    if !filter.scope.is_empty() {
        fixed &= union_keys(seg, filter.scope.iter().map(|s| key_scope(s)))?;
    }
    if !filter.variants.is_empty() {
        let mut v = union_keys(
            seg,
            filter
                .variants
                .iter()
                .filter(|x| !x.is_empty())
                .map(|x| key_variant(x)),
        )?;
        if filter.variants.iter().any(String::is_empty) {
            let named = union_keys(
                seg,
                seg.bitmaps.keys().filter(|k| k.starts_with("variant/")),
            )?;
            v |= all_versions(seg)? - named;
        }
        fixed &= v;
    }
    for (facet, values) in &filter.facets {
        if values.is_empty() {
            continue;
        }
        fixed &= union_keys(seg, values.iter().map(|v| key_facet(facet, v)))?;
    }
    fixed -= versions_of(seg, &nodes.erased);
    if filters_facet_of(view, filter, FacetTarget::Version) {
        fixed = view.with_content(si, &fixed).into_owned();
    }
    if let Some(named) = &nodes.named {
        fixed &= versions_of(seg, named);
    }
    Ok(fixed)
}

/// The unpatched index candidates within `fixed`:
/// `fixed ∩ life ∩ tier ∩ acl − flagged − patch.vord`.
pub(crate) fn state_candidates(
    view: &View,
    seg: &LoadedSegment,
    fixed: &RoaringBitmap,
    mask: u32,
) -> Result<RoaringBitmap> {
    let ctx = &view.ctx;
    let mut cand = fixed.clone();
    let mut life = RoaringBitmap::new();
    for l in &ctx.lifecycle {
        if let Some(bm) = seg.state_bitmaps.lifecycle.get(usize::from(l.as_u8())) {
            life |= bm;
        }
    }
    cand &= life;
    if ctx.min_tier.is_some() {
        let mut tiers = RoaringBitmap::new();
        for (_, rank, bm) in &seg.state_bitmaps.tiers {
            if *rank >= ctx.min_tier_rank {
                tiers |= bm;
            }
        }
        cand &= tiers;
    }
    seg.state_bitmaps
        .restrict_to_acl(&view.satisfied, &mut cand);
    if mask != 0 {
        for (bit, bm) in &seg.state_bitmaps.flags {
            if mask & (1u32 << bit) != 0 {
                cand -= bm;
            }
        }
    }
    cand -= &seg.patch.vords;
    Ok(cand)
}

/// The eligible versions of a segment within `fixed`, and the number of
/// versions excluded only because their `asserted_at` is unknown under a
/// bounded cutoff (spec 06 §3, *Undated count*).
pub(crate) fn eligible_set(
    view: &View,
    si: usize,
    seg: &LoadedSegment,
    fixed: &RoaringBitmap,
    mask: u32,
) -> Result<(RoaringBitmap, u64)> {
    let ctx = &view.ctx;
    let cutoff = ctx.assertion_cutoff;
    match view.mode {
        Mode::Reconstructed(_) => {
            let mut out = RoaringBitmap::new();
            let mut undated = 0u64;
            for v in fixed {
                let passes = |s: &crate::view::VState| {
                    !s.gone
                        && !s.void
                        && ctx.time_ok(s.valid_from, s.valid_to)
                        && ctx.lifecycle_ok(s.lifecycle)
                        && ctx.tier_ok(s.tier_rank)
                        && view.satisfied.contains(s.acl)
                        && s.flags & mask == 0
                };
                let Some(s) = view.vstate_where(si, VersionOrd::new(v), passes) else {
                    continue;
                };
                if cutoff.is_some() && s.asserted_at.is_unknown() {
                    undated += 1;
                } else if view.eligible(&s) {
                    out.insert(v);
                }
            }
            Ok((out, undated))
        }
        Mode::Index => {
            let cand = state_candidates(view, seg, fixed, mask)?;
            let ifs = seg
                .temporal
                .in_force_detailed(ctx.as_of, cutoff, Some(&cand))?;
            let mut state = ifs.in_force;
            let mut undated = ifs.undated.len();
            for ov in seg.patch.overrides.values() {
                let o = &ov.state;
                let ord = ov.ord.get();
                let passes = !o.gone
                    && !seg.state_bitmaps.void.contains(ord)
                    && fixed.contains(ord)
                    && ctx.lifecycle_ok(o.lifecycle)
                    && ctx.tier_ok(o.tier)
                    && view.satisfied.contains(o.acl_set_id)
                    && o.flags & mask == 0
                    && ctx.time_ok(o.valid_from, o.valid_to);
                if !passes {
                    continue;
                }
                if cutoff.is_some() && o.asserted_at.is_unknown() {
                    undated += 1;
                } else if ov.is_in_force(ctx.as_of, cutoff) {
                    state.insert(ord);
                }
            }
            Ok((state, undated))
        }
    }
}

/// The eligibility of one unpruned segment.
fn segment_eligibility(
    view: &View,
    si: usize,
    seg: &LoadedSegment,
    filter: &QueryFilter,
    nodes: &FilterNodes,
    mask: u32,
) -> Result<Eligibility> {
    let mut fixed = fixed_set(view, si, seg, filter, nodes)?;
    fixed -= &seg.state_bitmaps.void;
    let (g, undated) = if fixed.is_empty() {
        (fixed, 0)
    } else {
        eligible_set(view, si, seg, &fixed, mask)?
    };
    let passages = passages_of(&view.with_content(si, &g), |v| {
        seg.rows.passage_range(VersionOrd::new(v))
    });
    Ok(Eligibility {
        passages: Arc::new(passages),
        versions: g.len(),
        undated,
    })
}

/// The union of the passage ranges of `versions`, inserted one contiguous
/// run at a time.
fn passages_of(
    versions: &RoaringBitmap,
    range_of: impl Fn(u32) -> std::ops::Range<u32>,
) -> RoaringBitmap {
    let mut passages = RoaringBitmap::new();
    let mut run = 0u32..0u32;
    for v in versions {
        let r = range_of(v);
        if r.start == run.end {
            run.end = run.end.max(r.end);
            continue;
        }
        if run.start < run.end {
            passages.insert_range(run);
        }
        run = r;
    }
    if run.start < run.end {
        passages.insert_range(run);
    }
    passages
}

/// Runs stage 1. `nodes` are the nodes `filter` depends on. The
/// eligibility of each unpruned segment comes from `cache` when the same
/// segment was evaluated under the same read before.
///
/// Segments are evaluated in parallel when there are several; the result
/// keeps manifest segment order.
pub(crate) fn run(
    view: &View,
    filter: &QueryFilter,
    nodes: &FilterNodes,
    cache: &EligibilityCache,
) -> Result<Stage1> {
    let mask = exclude_mask(view, filter)?;
    let read = ReadKey::of(view, filter, nodes, mask);
    let segments = &view.commit.segments;
    let eval = |(si, seg): (usize, &Arc<LoadedSegment>)| -> Result<Option<(usize, Eligibility)>> {
        if pruned(view, seg, filter) {
            return Ok(None);
        }
        cache
            .get_or_compute(read, seg, || {
                segment_eligibility(view, si, seg, filter, nodes, mask)
            })
            .map(|e| Some((si, e)))
    };
    let versions: u64 = segments.iter().map(|s| s.rows.version_count() as u64).sum();
    let threshold = match view.mode {
        Mode::Index => PARALLEL_MIN_VERSIONS_INDEX,
        Mode::Reconstructed(_) => PARALLEL_MIN_VERSIONS_RECONSTRUCTED,
    };
    let results: Vec<Result<Option<(usize, Eligibility)>>> =
        if crate::tuning::parallel(segments.len(), versions >= threshold) {
            segments.par_iter().enumerate().map(eval).collect()
        } else {
            segments.iter().enumerate().map(eval).collect()
        };
    let mut out = Stage1::default();
    for r in results {
        match r? {
            None => out.pruned += 1,
            Some((seg, e)) => {
                out.eligible_versions += e.versions;
                out.undated_versions += e.undated;
                out.eligible_passages += e.passages.len();
                out.segs.push(SegmentEligibility {
                    seg,
                    passages: e.passages,
                });
            }
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn passage_runs_match_per_version_insertion() {
        let bounds: Vec<u32> = vec![0, 2, 2, 5, 9, 9, 9, 10, 14, 20, 21];
        let range_of = |v: u32| {
            let i = v as usize;
            match (bounds.get(i), bounds.get(i + 1)) {
                (Some(&a), Some(&b)) => a..b,
                _ => 0..0,
            }
        };
        for mask in 0u32..(1 << 12) {
            let versions: RoaringBitmap = (0u32..12).filter(|v| mask & (1 << v) != 0).collect();
            let mut expected = RoaringBitmap::new();
            for v in &versions {
                let r = range_of(v);
                if r.start < r.end {
                    expected.insert_range(r);
                }
            }
            assert_eq!(passages_of(&versions, range_of), expected, "mask {mask:#b}");
        }
    }
}
