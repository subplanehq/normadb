use std::ops::RangeInclusive;

use bytes::Bytes;
use normadb_arith::vector::{bytes_as_i8, dot_i8, dot_i8_bytes, MAX_DIM};
use normadb_types::{PassageOrd, Result, VersionId};
use roaring::RoaringBitmap;

use crate::le::{check_sorted, corrupt, expect_len, invalid, rd_u32, to_u64, u32_at, ux};

use super::reader::VectorSearchResult;
use super::types::{
    VectorHit, VectorMetric, VectorSearchOptions, VectorSpaceParams, NO_SLOT,
    SQ8_CODE_NEVER_WRITTEN,
};

/// The resident part of a vector sidecar: every section but `codes`,
/// validated. Shared by [`VectorSidecar`](crate::vector::VectorSidecar) (whole file) and
/// [`LazyVectorSidecar`](crate::vector::LazyVectorSidecar) (`codes` range-read), so both plan and score a
/// search with the same code.
#[derive(Clone, Debug)]
pub(super) struct VectorHead {
    pub(super) space: VectorSpaceParams,
    pub(super) n: usize,
    pub(super) k: usize,
    pub(super) p: usize,
    pub(super) pord: Bytes,
    pub(super) slot: Bytes,
    pub(super) cent: Bytes,
    pub(super) loff: Bytes,
}

/// Which slots a search scores.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum SearchPlan {
    /// Nothing (no candidates requested, or no vectors).
    Empty,
    /// Every eligible passage with a vector in this passage range.
    Exact(RangeInclusive<u32>),
    /// The eligible slots of these IVF lists, in probe order.
    Lists(Vec<usize>),
}

/// How one search of one [`LazyVectorSidecar`](crate::vector::LazyVectorSidecar) scores (spec 04 §8.3): an
/// exact scan of the eligible slots, or the eligible slots of the best
/// `nprobe` IVF lists, with the number of candidates to keep.
///
/// Made once by [`LazyVectorSidecar::plan`](crate::vector::LazyVectorSidecar::plan) from resident sections only, it
/// fixes both the file ranges a caller fetches
/// ([`LazyVectorSidecar::plan_fetch_ranges`](crate::vector::LazyVectorSidecar::plan_fetch_ranges)) and the slots the search
/// scores ([`LazyVectorSidecar::search_planned`](crate::vector::LazyVectorSidecar::search_planned)): the two can never
/// disagree, and the centroid scoring is not repeated. A plan belongs to
/// the sidecar, query code and eligible set it was made for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VectorSearchPlan {
    pub(super) slots: SearchPlan,
    pub(super) candidate_count: usize,
}

impl VectorSearchPlan {
    /// IVF lists the search probes: 0 for a flat sidecar or an exact scan.
    #[must_use]
    #[inline]
    pub fn lists_probed(&self) -> u64 {
        match &self.slots {
            SearchPlan::Lists(l) => to_u64(l.len()),
            SearchPlan::Empty | SearchPlan::Exact(_) => 0,
        }
    }
}

impl VectorHead {
    /// Validates every section but `codes`, of which only the length (and,
    /// when given, the bytes) is checked.
    pub(super) fn validate(
        meta: &[u8],
        pord: Bytes,
        codes_len: usize,
        codes: Option<&[u8]>,
        slot: Bytes,
        cent: Bytes,
        loff: Bytes,
    ) -> Result<Self> {
        if meta.len() != 32 || meta[17..].iter().any(|&b| b != 0) {
            return Err(corrupt("bad vector meta"));
        }
        let dim = rd_u32(meta, 0);
        let (n, k) = (ux(rd_u32(meta, 4)), ux(rd_u32(meta, 8)));
        let clip = f32::from_bits(rd_u32(meta, 12));
        let metric = VectorMetric::from_code(meta[16])?;
        let d = ux(dim);
        if d == 0 || d > MAX_DIM {
            return Err(corrupt("vector dim out of range"));
        }
        if !(clip.is_finite() && clip > 0.0) {
            return Err(corrupt("vector clip is not a finite positive number"));
        }
        expect_len(&pord, 4, n, "pord")?;
        if n.checked_mul(d) != Some(codes_len) {
            return Err(corrupt(format!(
                "section `codes` has {codes_len} bytes; expected {n} × {d}"
            )));
        }
        let p = crate::le::element_count(&slot, 4, "slot")?;
        expect_len(&cent, d, k, "cent")?;
        if codes.is_some_and(|c| c.contains(&SQ8_CODE_NEVER_WRITTEN))
            || cent.contains(&SQ8_CODE_NEVER_WRITTEN)
        {
            return Err(corrupt("vector code -128 is outside the SQ8 range"));
        }
        expect_len(&loff, 4, if k == 0 { 0 } else { k + 1 }, "loff")?;
        if k > 0 {
            check_sorted(k + 1, false, |i| u32_at(&loff, i), "loff")?;
            if u32_at(&loff, 0) != 0 || ux(u32_at(&loff, k)) != n {
                return Err(corrupt("loff does not cover the slots"));
            }
            for j in 0..k {
                let (a, b) = (ux(u32_at(&loff, j)), ux(u32_at(&loff, j + 1)));
                check_sorted(b - a, true, |i| u32_at(&pord, a + i), "pord")?;
            }
        } else {
            check_sorted(n, true, |i| u32_at(&pord, i), "pord")?;
        }
        let mut with_vec = 0usize;
        for i in 0..p {
            let s = u32_at(&slot, i);
            if s != NO_SLOT {
                if ux(s) >= n || ux(u32_at(&pord, ux(s))) != i {
                    return Err(corrupt("slot and pord disagree"));
                }
                with_vec += 1;
            }
        }
        if with_vec != n {
            return Err(corrupt("slot does not map every vector"));
        }
        Ok(Self {
            space: VectorSpaceParams { dim, clip, metric },
            n,
            k,
            p,
            pord,
            slot,
            cent,
            loff,
        })
    }

    #[inline]
    fn dim(&self) -> usize {
        ux(self.space.dim)
    }

    /// The byte range of a slot's code within `codes`.
    #[inline]
    pub(super) fn code_range(&self, slot: usize) -> std::ops::Range<usize> {
        let d = self.dim();
        let a = slot.saturating_mul(d);
        a..a.saturating_add(d)
    }

    pub(super) fn slot_of(&self, p: PassageOrd) -> Option<usize> {
        let i = p.index();
        if i >= self.p {
            return None;
        }
        let s = u32_at(&self.slot, i);
        (s != NO_SLOT).then(|| ux(s))
    }

    pub(super) fn passage_at(&self, slot: usize) -> Option<PassageOrd> {
        (slot < self.n).then(|| PassageOrd::new(u32_at(&self.pord, slot)))
    }

    pub(super) fn list_slots(&self, j: usize) -> std::ops::Range<usize> {
        if j >= self.k {
            return 0..0;
        }
        ux(u32_at(&self.loff, j))..ux(u32_at(&self.loff, j + 1))
    }

    pub(super) fn check_query(&self, query_code: &[i8]) -> Result<()> {
        if query_code.len() != self.dim() {
            return Err(invalid("query code length does not match the space"));
        }
        Ok(())
    }

    /// Decides how a search scores (spec 04 §8.3): exactly when flat, when
    /// asked, or when at most `exact_threshold` eligible passages have a
    /// vector; else over the best `nprobe` lists. Reads resident sections
    /// only.
    pub(super) fn plan(
        &self,
        query_code: &[i8],
        eligible: &RoaringBitmap,
        candidate_count: usize,
        options: VectorSearchOptions,
    ) -> SearchPlan {
        if candidate_count == 0 || self.n == 0 {
            return SearchPlan::Empty;
        }
        let exact = self.k == 0
            || options.exact_mode
            || eligible.len() <= to_u64(options.exact_threshold)
            || self
                .eligible_slots(eligible)
                .nth(options.exact_threshold)
                .is_none();
        if exact {
            return SearchPlan::Exact(0..=u32::MAX);
        }
        let d = self.dim();
        let nprobe = options
            .nprobe
            .unwrap_or_else(|| (self.k / 16).clamp(8, 256))
            .clamp(1, self.k);
        let mut lists: Vec<(i32, usize)> = self
            .cent
            .chunks_exact(d)
            .enumerate()
            .map(|(j, c)| (dot_i8(query_code, bytes_as_i8(c)), j))
            .collect();
        top_k_sorted(&mut lists, nprobe, |a, b| b.0.cmp(&a.0).then(a.1.cmp(&b.1)));
        SearchPlan::Lists(lists.into_iter().map(|(_, j)| j).collect())
    }

    fn eligible_slots<'a>(
        &'a self,
        eligible: &'a RoaringBitmap,
    ) -> impl Iterator<Item = usize> + 'a {
        self.eligible_slots_in(eligible, 0..=u32::MAX)
    }

    fn eligible_slots_in<'a>(
        &'a self,
        eligible: &'a RoaringBitmap,
        passages: RangeInclusive<u32>,
    ) -> impl Iterator<Item = usize> + 'a {
        eligible
            .range(passages)
            .take_while(|&p| ux(p) < self.p)
            .filter_map(|p| self.slot_of(PassageOrd::new(p)))
    }

    /// Cuts `plan` into consecutive parts that score about
    /// `slots_per_part` slots each (at least one), in scoring order: an
    /// exact scan by passage range, an IVF probe by runs of lists. Scoring
    /// the parts in turn scores exactly the slots of `plan`, in the same
    /// order. The cut depends only on the plan and `eligible`.
    pub(super) fn split(
        &self,
        plan: &SearchPlan,
        eligible: &RoaringBitmap,
        slots_per_part: u64,
    ) -> Vec<SearchPlan> {
        let per = slots_per_part.max(1);
        match plan {
            SearchPlan::Empty => vec![SearchPlan::Empty],
            SearchPlan::Exact(passages) => {
                let (start, end) = (*passages.start(), *passages.end());
                let first = start.checked_sub(1).map_or(0, |p| eligible.rank(p));
                let last = end.min(u32::try_from(self.p).unwrap_or(u32::MAX).saturating_sub(1));
                let n = if self.p == 0 || last < start {
                    0
                } else {
                    eligible.rank(last) - first
                };
                let parts = n.div_ceil(per).max(1);
                let mut out = Vec::new();
                let mut from = start;
                for i in 1..parts {
                    let at = u32::try_from(first + i * n / parts).ok();
                    if let Some(cut) = at.and_then(|r| eligible.select(r)) {
                        out.push(SearchPlan::Exact(from..=cut - 1));
                        from = cut;
                    }
                }
                out.push(SearchPlan::Exact(from..=end));
                out
            }
            SearchPlan::Lists(lists) => {
                let mut out = Vec::new();
                let mut run = Vec::new();
                let mut slots = 0u64;
                for &j in lists {
                    run.push(j);
                    slots = slots.saturating_add(to_u64(self.list_slots(j).len()));
                    if slots >= per {
                        out.push(SearchPlan::Lists(std::mem::take(&mut run)));
                        slots = 0;
                    }
                }
                if !run.is_empty() || out.is_empty() {
                    out.push(SearchPlan::Lists(run));
                }
                out
            }
        }
    }

    /// Calls `f` on every slot `plan` scores, in scoring order.
    pub(super) fn for_each_slot(
        &self,
        plan: &SearchPlan,
        eligible: &RoaringBitmap,
        mut f: impl FnMut(usize) -> Result<()>,
    ) -> Result<()> {
        match plan {
            SearchPlan::Empty => {}
            SearchPlan::Exact(passages) => {
                for s in self.eligible_slots_in(eligible, passages.clone()) {
                    f(s)?;
                }
            }
            SearchPlan::Lists(lists) => {
                for &j in lists {
                    for s in self.list_slots(j) {
                        if eligible.contains(u32_at(&self.pord, s)) {
                            f(s)?;
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// Scores the slots of `plan`, reading each code through `code`, and
    /// keeps the best `candidate_count` (see [`VectorSidecar::search`](crate::vector::VectorSidecar::search)).
    pub(super) fn search<'c>(
        &self,
        plan: &SearchPlan,
        query_code: &[i8],
        eligible: &RoaringBitmap,
        candidate_count: usize,
        passage_ids: impl Fn(PassageOrd) -> (VersionId, u32),
        code: impl Fn(usize) -> Result<&'c [u8]>,
    ) -> Result<VectorSearchResult> {
        let mut res = VectorSearchResult {
            hits: Vec::new(),
            lists_probed: match plan {
                SearchPlan::Lists(l) => to_u64(l.len()),
                SearchPlan::Empty | SearchPlan::Exact(_) => 0,
            },
        };
        let mut best = BestScores::new(candidate_count);
        self.for_each_slot(plan, eligible, |slot| {
            best.offer(dot_i8_bytes(query_code, code(slot)?), slot);
            Ok(())
        })?;
        res.hits = best
            .contenders()
            .map(|(score, slot)| {
                let passage = PassageOrd::new(u32_at(&self.pord, slot));
                let (version_id, seq) = passage_ids(passage);
                VectorHit {
                    passage,
                    version_id,
                    seq,
                    score,
                }
            })
            .collect();
        top_k_sorted(&mut res.hits, candidate_count, hit_order);
        Ok(res)
    }
}

/// The scored slots that can still be among the best `k` in [`hit_order`]:
/// every slot scoring at least the `k`-th best score seen so far. Ties at
/// that score are all kept, since only the ids resolved for them break
/// the tie, so ids are resolved for the contenders alone.
struct BestScores {
    k: usize,
    kept: Vec<(i32, usize)>,
    floor: i32,
    compact_at: usize,
}

impl BestScores {
    fn new(k: usize) -> Self {
        let k = k.max(1);
        Self {
            k,
            kept: Vec::new(),
            floor: i32::MIN,
            compact_at: k.saturating_mul(2).max(64),
        }
    }

    #[inline]
    fn offer(&mut self, score: i32, slot: usize) {
        if score >= self.floor {
            self.kept.push((score, slot));
            if self.kept.len() >= self.compact_at {
                self.compact();
            }
        }
    }

    fn compact(&mut self) {
        if self.kept.len() > self.k {
            let k = self.k;
            self.kept
                .select_nth_unstable_by(k - 1, |a, b| b.0.cmp(&a.0));
            self.floor = self.kept[k - 1].0;
            let floor = self.floor;
            self.kept.retain(|&(score, _)| score >= floor);
        }
        self.compact_at = self.compact_at.max(self.kept.len().saturating_mul(2));
    }

    fn contenders(mut self) -> impl Iterator<Item = (i32, usize)> {
        self.compact();
        self.kept.into_iter()
    }
}

/// The result order of a search: `(score desc, version_id asc, seq asc,
/// passage asc)`.
#[inline]
pub(super) fn hit_order(a: &VectorHit, b: &VectorHit) -> std::cmp::Ordering {
    b.score
        .cmp(&a.score)
        .then(a.version_id.cmp(&b.version_id))
        .then(a.seq.cmp(&b.seq))
        .then(a.passage.cmp(&b.passage))
}

/// Keeps the `k` smallest elements of `v` under `cmp`, sorted. For a total
/// order this equals `v.sort_unstable_by(cmp); v.truncate(k)`, in
/// `O(n + k log k)` instead of `O(n log n)`.
pub(super) fn top_k_sorted<T>(
    v: &mut Vec<T>,
    k: usize,
    mut cmp: impl FnMut(&T, &T) -> std::cmp::Ordering,
) {
    if k == 0 {
        v.clear();
        return;
    }
    if v.len() > k {
        v.select_nth_unstable_by(k - 1, &mut cmp);
        v.truncate(k);
    }
    v.sort_unstable_by(cmp);
}
