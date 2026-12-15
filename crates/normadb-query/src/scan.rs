use std::cmp::Reverse;
use std::collections::{BTreeSet, BinaryHeap};
use std::sync::Arc;

use futures::{StreamExt, TryStreamExt};
use normadb_canonical::VersionRow;
use normadb_types::jcs::{jcs_sha256, to_jcs_bytes};
use normadb_types::{
    effective_intervals, Day, Identity, NodeId, NormaError, Result, Sha256, ShadowRecord, Tx,
    VersionId, VersionOrd, DAY_MAX, DAY_MIN,
};
use rayon::prelude::*;
use roaring::RoaringBitmap;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::engine::{encode_token, QueryEngine, PACK_FORMAT};
use crate::stage1;
use crate::state::LoadedSegment;
use crate::types::{
    day_or_null, BudgetReport, EffectiveInterval, QueryFilter, ReplayInfo, ReplayToken, ScanMode,
    ScanOrder, ScanRequest, ScanResponse, ScanRow, ScanText, ScanVersionOut,
    DEFAULT_SCAN_MAX_BYTES, DEFAULT_SCAN_PAGE, DEFAULT_SCAN_TEXT_BYTES, MAX_SCAN_PAGE,
    MAX_SCAN_TEXT_BYTES,
};
use crate::util::{b64url, b64url_decode};
use crate::view::{Mode, VRef, VState, View};

const SCAN_TEXT_CONCURRENCY: usize = 16;
const ROW_CHUNK: usize = 64;
const PARALLEL_MIN_VERSIONS_INDEX: u64 = 65_536;
const PARALLEL_MIN_VERSIONS_RECONSTRUCTED: u64 = 4_096;
const FOREIGN_CURSOR: &str = "the cursor does not belong to this scan";

#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct ScanKey {
    valid_from: Day,
    node: NodeId,
    version: VersionId,
}

#[derive(Copy, Clone, Debug)]
struct Entry {
    key: ScanKey,
    seg: usize,
    vord: VersionOrd,
}

#[derive(Copy, Clone, Debug)]
struct Limits {
    limit: u32,
    text: Option<u32>,
    max_bytes: u32,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ScanCursor {
    tx: Tx,
    as_of: i32,
    manifest_sha256: Sha256,
    request_sha256: Sha256,
    labels_sha256: Sha256,
    valid_from: i32,
    node_id: NodeId,
    version_id: VersionId,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ItemCursor {
    tx: Tx,
    as_of: i32,
    manifest_sha256: Sha256,
    request_sha256: Sha256,
    labels_sha256: Sha256,
    id: u64,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum AnyCursor {
    Version(ScanCursor),
    Item(ItemCursor),
}

impl AnyCursor {
    const fn binding(&self) -> (Tx, i32, Sha256, Sha256, Sha256) {
        match self {
            Self::Version(c) => (
                c.tx,
                c.as_of,
                c.manifest_sha256,
                c.request_sha256,
                c.labels_sha256,
            ),
            Self::Item(c) => (
                c.tx,
                c.as_of,
                c.manifest_sha256,
                c.request_sha256,
                c.labels_sha256,
            ),
        }
    }
}

/// The day bounds of a scan request: the timeline window (`[DAY_MIN,
/// DAY_MAX)` in force) and the `valid_from` range as a half-open
/// interval.
#[derive(Copy, Clone, Debug)]
pub(crate) struct DayBounds {
    pub from: Day,
    pub to: Day,
    pub vf_lo: Option<Day>,
    pub vf_hi: Option<Day>,
}

impl DayBounds {
    pub(crate) fn of(req: &ScanRequest) -> Self {
        let window = req.window.unwrap_or_default();
        let (from, to) = if req.mode == ScanMode::Timeline {
            (window.from.unwrap_or(DAY_MIN), window.to.unwrap_or(DAY_MAX))
        } else {
            (DAY_MIN, DAY_MAX)
        };
        let range = req.valid_from.unwrap_or_default();
        Self {
            from,
            to,
            vf_lo: range
                .gte
                .or_else(|| range.gt.map(|d| Day(d.0.saturating_add(1)))),
            vf_hi: range
                .lt
                .or_else(|| range.lte.map(|d| Day(d.0.saturating_add(1)))),
        }
    }

    pub(crate) fn vf_in_range(&self, d: Day) -> bool {
        self.vf_lo.is_none_or(|l| d >= l) && self.vf_hi.is_none_or(|h| d < h)
    }
}

struct Plan<'a> {
    mode: ScanMode,
    desc: bool,
    include_superseded: bool,
    count: bool,
    from: Day,
    to: Day,
    window_bounded: bool,
    vf_lo: Option<Day>,
    vf_hi: Option<Day>,
    phys_hi: Option<Day>,
    filter: &'a QueryFilter,
    nodes: Option<BTreeSet<NodeId>>,
    mask: u32,
}

struct SegPlan {
    si: usize,
    physical: RoaringBitmap,
    check: bool,
    listed: Vec<Entry>,
    count: u64,
}

enum Stream<'a> {
    Physical {
        seg: &'a LoadedSegment,
        si: usize,
        iter: roaring::bitmap::IntoIter,
        check: bool,
    },
    Listed(std::vec::IntoIter<Entry>),
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
enum HeapKey {
    Asc(Reverse<ScanKey>),
    Desc(ScanKey),
}

struct Merger<'a> {
    streams: Vec<Stream<'a>>,
    heads: Vec<Option<Entry>>,
    heap: BinaryHeap<(HeapKey, Reverse<usize>)>,
}

#[inline]
fn overlaps(a_from: Day, a_to: Day, b_from: Day, b_to: Day) -> bool {
    a_from.max(b_from) < a_to.min(b_to)
}

#[cold]
#[inline(never)]
fn foreign_cursor() -> NormaError {
    NormaError::invalid_request(FOREIGN_CURSOR)
}

fn ord_count(seg: &LoadedSegment) -> Result<u32> {
    u32::try_from(seg.rows.version_count().min(seg.temporal.version_count()))
        .map_err(|_| NormaError::corrupt("version count exceeds u32"))
}

fn partition_ords(n: u32, mut pred: impl FnMut(u32) -> Result<bool>) -> Result<u32> {
    let (mut lo, mut hi) = (0u32, n);
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if pred(mid)? {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    Ok(lo)
}

fn validity(seg: &LoadedSegment, ord: u32) -> Result<(Day, Day)> {
    seg.temporal
        .validity(VersionOrd::new(ord))
        .ok_or_else(|| NormaError::corrupt(format!("version ordinal {ord} has no validity")))
}

fn key_with(seg: &LoadedSegment, vord: VersionOrd, valid_from: Day) -> Result<ScanKey> {
    let node = seg.rows.node_id(vord).ok_or_else(|| {
        NormaError::corrupt(format!("version ordinal {} has no node", vord.get()))
    })?;
    let version = seg.rows.version_id(vord).ok_or_else(|| {
        NormaError::corrupt(format!("version ordinal {} has no version id", vord.get()))
    })?;
    Ok(ScanKey {
        valid_from,
        node,
        version,
    })
}

fn physical_key(seg: &LoadedSegment, ord: u32) -> Result<ScanKey> {
    let (vf, _) = validity(seg, ord)?;
    key_with(seg, VersionOrd::new(ord), vf)
}

fn position_physical(
    seg: &LoadedSegment,
    bm: &mut RoaringBitmap,
    after: &ScanKey,
    desc: bool,
) -> Result<()> {
    let n = ord_count(seg)?;
    if desc {
        let p = partition_ords(n, |o| Ok(physical_key(seg, o)? < *after))?;
        bm.remove_range(p..);
    } else {
        let p = partition_ords(n, |o| Ok(physical_key(seg, o)? <= *after))?;
        bm.remove_range(..p);
    }
    Ok(())
}

fn position_listed(listed: &mut Vec<Entry>, after: &ScanKey, desc: bool) {
    if desc {
        let p = listed.partition_point(|e| e.key < *after);
        listed.truncate(p);
    } else {
        let p = listed.partition_point(|e| e.key <= *after);
        listed.drain(..p);
    }
}

impl<'a> Plan<'a> {
    async fn new(view: &View, req: &'a ScanRequest) -> Result<Self> {
        let nodes = if req.filter.nodes.is_empty() {
            None
        } else {
            let mut set = BTreeSet::new();
            for uri in &req.filter.nodes {
                if let Some(n) = view.resolve_uri(uri).await? {
                    set.extend(view.redirects.members(view.redirects.resolve(n)));
                }
            }
            Some(set)
        };
        let mask = stage1::exclude_mask(view, &req.filter)?;
        let window = req.window.unwrap_or_default();
        let timeline = req.mode == ScanMode::Timeline;
        let DayBounds {
            from,
            to,
            vf_lo,
            vf_hi,
        } = DayBounds::of(req);
        let mut phys_hi = vf_hi;
        if timeline {
            if let Some(t) = window.to {
                phys_hi = Some(phys_hi.map_or(t, |h| h.min(t)));
            }
        }
        Ok(Self {
            mode: req.mode,
            desc: req.order == ScanOrder::ValidFromDesc,
            include_superseded: req.include_superseded,
            count: req.count,
            from,
            to,
            window_bounded: timeline && (window.from.is_some() || window.to.is_some()),
            vf_lo,
            vf_hi,
            phys_hi,
            filter: &req.filter,
            nodes,
            mask,
        })
    }

    fn vf_in_range(&self, d: Day) -> bool {
        DayBounds {
            from: self.from,
            to: self.to,
            vf_lo: self.vf_lo,
            vf_hi: self.vf_hi,
        }
        .vf_in_range(d)
    }

    fn effective_in_window(
        &self,
        valid_from: Day,
        valid_to: Day,
        asserted_at: normadb_types::Assertion,
        shadows: &[ShadowRecord],
        cutoff: Option<Day>,
    ) -> bool {
        effective_intervals(valid_from, valid_to, asserted_at, shadows, cutoff)
            .into_iter()
            .any(|(f, t)| overlaps(f, t, self.from, self.to))
    }

    fn scalar_ok(&self, view: &View, s: &VState) -> bool {
        let ctx = &view.ctx;
        let temporal = match self.mode {
            ScanMode::InForce => ctx.time_ok(s.valid_from, s.valid_to),
            ScanMode::Timeline => overlaps(s.valid_from, s.valid_to, self.from, self.to),
        };
        !s.gone
            && !s.void
            && temporal
            && s.asserted_at.passes_cutoff(ctx.assertion_cutoff)
            && ctx.lifecycle_ok(s.lifecycle)
            && ctx.tier_ok(s.tier_rank)
            && view.satisfied.contains(s.acl)
            && s.flags & self.mask == 0
            && self.vf_in_range(s.valid_from)
    }

    fn temporal_ok(&self, view: &View, s: &VState) -> bool {
        match self.mode {
            ScanMode::InForce => {
                view.ctx
                    .effective(s.valid_from, s.valid_to, s.asserted_at, &s.shadows)
            }
            ScanMode::Timeline => {
                self.include_superseded
                    || self.effective_in_window(
                        s.valid_from,
                        s.valid_to,
                        s.asserted_at,
                        &s.shadows,
                        view.ctx.assertion_cutoff,
                    )
            }
        }
    }

    fn listed_entry(
        &self,
        view: &View,
        si: usize,
        seg: &LoadedSegment,
        ord: u32,
    ) -> Result<Option<Entry>> {
        let vord = VersionOrd::new(ord);
        let Some(s) = view.vstate_where(si, vord, |s| self.scalar_ok(view, s)) else {
            return Ok(None);
        };
        if !self.temporal_ok(view, &s) {
            return Ok(None);
        }
        Ok(Some(Entry {
            key: key_with(seg, vord, s.valid_from)?,
            seg: si,
            vord,
        }))
    }

    fn physical_ok(&self, seg: &LoadedSegment, ord: u32, cutoff: Option<Day>) -> Result<bool> {
        let (vf, vt) = validity(seg, ord)?;
        if !overlaps(vf, vt, self.from, self.to) {
            return Ok(false);
        }
        let asserted = seg.temporal.asserted_at(ord);
        if !asserted.passes_cutoff(cutoff) {
            return Ok(false);
        }
        if self.include_superseded {
            return Ok(true);
        }
        if cutoff.is_none() && seg.temporal.frag().binary_search(&ord).is_err() {
            return Ok(overlaps(
                vf,
                seg.temporal.effective_to(ord),
                self.from,
                self.to,
            ));
        }
        let shadows = seg.temporal.shadows(ord);
        Ok(self.effective_in_window(vf, vt, asserted, &shadows, cutoff))
    }

    fn window_pruned(&self, view: &View, seg: &LoadedSegment) -> bool {
        if !self.window_bounded || !seg.patch.is_empty() || !matches!(view.mode, Mode::Index) {
            return false;
        }
        let zone = &seg.entry.zone;
        match (zone.min_valid_from, zone.max_valid_to) {
            (Some(lo), Some(hi)) => lo >= self.to || hi <= self.from,
            _ => true,
        }
    }

    fn restrict_physical(&self, seg: &LoadedSegment, bm: &mut RoaringBitmap) -> Result<()> {
        if self.vf_lo.is_none() && self.phys_hi.is_none() {
            return Ok(());
        }
        let n = ord_count(seg)?;
        if let Some(lo) = self.vf_lo {
            let p = partition_ords(n, |o| Ok(validity(seg, o)?.0 < lo))?;
            bm.remove_range(..p);
        }
        if let Some(hi) = self.phys_hi {
            let p = partition_ords(n, |o| Ok(validity(seg, o)?.0 < hi))?;
            bm.remove_range(p..);
        }
        Ok(())
    }

    fn plan_segment(&self, view: &View, si: usize, seg: &LoadedSegment) -> Result<Option<SegPlan>> {
        let pruned = match self.mode {
            ScanMode::InForce => stage1::pruned(view, seg, self.filter),
            ScanMode::Timeline => {
                stage1::pruned_any_day(view, seg, self.filter) || self.window_pruned(view, seg)
            }
        };
        if pruned {
            return Ok(None);
        }
        let mut fixed = stage1::fixed_set(seg, self.filter, self.nodes.as_ref())?;
        fixed -= &seg.state_bitmaps.void;
        if fixed.is_empty() {
            return Ok(None);
        }
        let cutoff = view.ctx.assertion_cutoff;
        let mut out = SegPlan {
            si,
            physical: RoaringBitmap::new(),
            check: false,
            listed: Vec::new(),
            count: 0,
        };
        match &view.mode {
            Mode::Reconstructed(_) => {
                for ord in &fixed {
                    if let Some(e) = self.listed_entry(view, si, seg, ord)? {
                        out.listed.push(e);
                    }
                }
            }
            Mode::Index => {
                let mut cand = stage1::state_candidates(view, seg, &fixed, self.mask)?;
                self.restrict_physical(seg, &mut cand)?;
                match self.mode {
                    ScanMode::InForce => {
                        let mut g = seg
                            .temporal
                            .in_force_detailed(view.ctx.as_of, cutoff, Some(&cand))?
                            .in_force;
                        g &= &cand;
                        out.physical = g;
                    }
                    ScanMode::Timeline => {
                        if cutoff.is_some() {
                            cand -= seg.temporal.undated();
                        } else if !self.include_superseded {
                            cand -= seg.fully_shadowed();
                        }
                        out.check = self.window_bounded || cutoff.is_some();
                        out.physical = cand;
                    }
                }
                for &ord in seg.patch.overrides.keys() {
                    if !fixed.contains(ord) {
                        continue;
                    }
                    if let Some(e) = self.listed_entry(view, si, seg, ord)? {
                        out.listed.push(e);
                    }
                }
            }
        }
        out.listed.sort_unstable_by_key(|e| e.key);
        if self.count {
            let physical = if out.check {
                let mut c = 0u64;
                for ord in &out.physical {
                    if self.physical_ok(seg, ord, cutoff)? {
                        c += 1;
                    }
                }
                c
            } else {
                out.physical.len()
            };
            out.count = physical + out.listed.len() as u64;
        }
        Ok(Some(out))
    }

    fn plan_segments(&self, view: &View) -> Result<Vec<SegPlan>> {
        let segments = &view.commit.segments;
        let eval =
            |(si, seg): (usize, &Arc<LoadedSegment>)| self.plan_segment(view, si, seg.as_ref());
        let versions: u64 = segments.iter().map(|s| s.rows.version_count() as u64).sum();
        let threshold = match view.mode {
            Mode::Index => PARALLEL_MIN_VERSIONS_INDEX,
            Mode::Reconstructed(_) => PARALLEL_MIN_VERSIONS_RECONSTRUCTED,
        };
        let results: Vec<Result<Option<SegPlan>>> =
            if crate::tuning::parallel(segments.len(), versions >= threshold) {
                segments.par_iter().enumerate().map(eval).collect()
            } else {
                segments.iter().enumerate().map(eval).collect()
            };
        let mut out = Vec::with_capacity(results.len());
        for r in results {
            if let Some(p) = r? {
                out.push(p);
            }
        }
        Ok(out)
    }

    fn page(
        &self,
        view: &View,
        segs: Vec<SegPlan>,
        after: Option<&ScanKey>,
        limit: usize,
    ) -> Result<(Vec<Entry>, bool)> {
        let cutoff = view.ctx.assertion_cutoff;
        let mut streams = Vec::with_capacity(segs.len().saturating_mul(2));
        for sp in segs {
            let SegPlan {
                si,
                mut physical,
                check,
                mut listed,
                ..
            } = sp;
            let seg = view
                .commit
                .segments
                .get(si)
                .ok_or_else(|| NormaError::corrupt(format!("segment {si} vanished")))?;
            if let Some(a) = after {
                if !physical.is_empty() {
                    position_physical(seg, &mut physical, a, self.desc)?;
                }
                position_listed(&mut listed, a, self.desc);
            }
            if !physical.is_empty() {
                streams.push(Stream::Physical {
                    seg: seg.as_ref(),
                    si,
                    iter: physical.into_iter(),
                    check,
                });
            }
            if !listed.is_empty() {
                streams.push(Stream::Listed(listed.into_iter()));
            }
        }
        let mut merger = Merger::new(self, streams, cutoff)?;
        let mut out = Vec::with_capacity(limit.min(1_024));
        while out.len() < limit {
            match merger.next(self, cutoff)? {
                Some(e) => out.push(e),
                None => return Ok((out, false)),
            }
        }
        let more = merger.next(self, cutoff)?.is_some();
        Ok((out, more))
    }

    fn version_out(&self, view: &View, s: &VState, row: &VersionRow) -> ScanVersionOut {
        let cutoff = view.ctx.assertion_cutoff;
        let eff = effective_intervals(s.valid_from, s.valid_to, s.asserted_at, &s.shadows, cutoff);
        let superseded = self.mode == ScanMode::Timeline
            && !eff.iter().any(|&(f, t)| overlaps(f, t, self.from, self.to));
        ScanVersionOut {
            version_id: row.version_id,
            node_id: row.node_id,
            variant: row.variant.clone(),
            title: row.title.clone(),
            valid_from: s.valid_from,
            valid_to: s.valid_to,
            asserted_at: s.asserted_at,
            effective: eff
                .into_iter()
                .map(|(f, t)| EffectiveInterval {
                    from: day_or_null(f),
                    to: day_or_null(t),
                })
                .collect(),
            superseded,
            lifecycle: s.lifecycle,
            tier: s.tier.clone(),
            flags: view.flag_names(s.flags),
            text_sha256: row.text_sha256,
            source: row.source.clone(),
        }
    }
}

impl Stream<'_> {
    fn next(&mut self, plan: &Plan<'_>, cutoff: Option<Day>) -> Result<Option<Entry>> {
        match self {
            Self::Physical {
                seg,
                si,
                iter,
                check,
            } => loop {
                let next = if plan.desc {
                    iter.next_back()
                } else {
                    iter.next()
                };
                let Some(ord) = next else {
                    return Ok(None);
                };
                if *check && !plan.physical_ok(seg, ord, cutoff)? {
                    continue;
                }
                return Ok(Some(Entry {
                    key: physical_key(seg, ord)?,
                    seg: *si,
                    vord: VersionOrd::new(ord),
                }));
            },
            Self::Listed(it) => Ok(if plan.desc { it.next_back() } else { it.next() }),
        }
    }
}

impl HeapKey {
    const fn of(key: ScanKey, desc: bool) -> Self {
        if desc {
            Self::Desc(key)
        } else {
            Self::Asc(Reverse(key))
        }
    }
}

impl<'a> Merger<'a> {
    fn new(plan: &Plan<'_>, mut streams: Vec<Stream<'a>>, cutoff: Option<Day>) -> Result<Self> {
        let mut heads = Vec::with_capacity(streams.len());
        let mut heap = BinaryHeap::with_capacity(streams.len());
        for (i, s) in streams.iter_mut().enumerate() {
            let head = s.next(plan, cutoff)?;
            if let Some(e) = head {
                heap.push((HeapKey::of(e.key, plan.desc), Reverse(i)));
            }
            heads.push(head);
        }
        Ok(Self {
            streams,
            heads,
            heap,
        })
    }

    fn next(&mut self, plan: &Plan<'_>, cutoff: Option<Day>) -> Result<Option<Entry>> {
        let Some((_, Reverse(i))) = self.heap.pop() else {
            return Ok(None);
        };
        let e = self
            .heads
            .get_mut(i)
            .and_then(Option::take)
            .ok_or_else(|| NormaError::corrupt("scan merge lost a stream head"))?;
        let stream = self
            .streams
            .get_mut(i)
            .ok_or_else(|| NormaError::corrupt("scan merge lost a stream"))?;
        if let Some(n) = stream.next(plan, cutoff)? {
            let in_order = if plan.desc {
                n.key < e.key
            } else {
                n.key > e.key
            };
            if !in_order {
                return Err(NormaError::corrupt(
                    "segment versions are not in (valid_from, node_id, version_id) order",
                ));
            }
            self.heap.push((HeapKey::of(n.key, plan.desc), Reverse(i)));
            if let Some(h) = self.heads.get_mut(i) {
                *h = Some(n);
            }
        }
        Ok(Some(e))
    }
}

fn validate(req: &ScanRequest) -> Result<Limits> {
    let limit = req.page.limit.unwrap_or(DEFAULT_SCAN_PAGE);
    if limit == 0 || limit > MAX_SCAN_PAGE {
        return Err(NormaError::invalid_request(format!(
            "page.limit must be 1 to {MAX_SCAN_PAGE}"
        )));
    }
    if req.mode == ScanMode::InForce {
        if req.include_superseded {
            return Err(NormaError::invalid_request(
                "include_superseded needs mode timeline",
            ));
        }
        if req.window.is_some() {
            return Err(NormaError::invalid_request("window needs mode timeline"));
        }
    }
    let sentinel = |d: Option<Day>| d.is_some_and(Day::is_sentinel);
    if let Some(w) = req.window {
        if sentinel(w.from) || sentinel(w.to) {
            return Err(NormaError::invalid_request("window days must be real days"));
        }
        if let (Some(f), Some(t)) = (w.from, w.to) {
            if f >= t {
                return Err(NormaError::invalid_request(
                    "window.from must be before window.to",
                ));
            }
        }
    }
    if let Some(r) = req.valid_from {
        if sentinel(r.gte) || sentinel(r.gt) || sentinel(r.lte) || sentinel(r.lt) {
            return Err(NormaError::invalid_request(
                "valid_from bounds must be real days",
            ));
        }
        if r.gte.is_some() && r.gt.is_some() {
            return Err(NormaError::invalid_request(
                "valid_from takes gte or gt, not both",
            ));
        }
        if r.lte.is_some() && r.lt.is_some() {
            return Err(NormaError::invalid_request(
                "valid_from takes lte or lt, not both",
            ));
        }
    }
    let text = match req.text {
        None => None,
        Some(t) => {
            let m = t.max_bytes_per_row.unwrap_or(DEFAULT_SCAN_TEXT_BYTES);
            if m == 0 || m > MAX_SCAN_TEXT_BYTES {
                return Err(NormaError::invalid_request(format!(
                    "text.max_bytes_per_row must be 1 to {MAX_SCAN_TEXT_BYTES}"
                )));
            }
            Some(m)
        }
    };
    let max_bytes = req.budget.max_bytes.unwrap_or(DEFAULT_SCAN_MAX_BYTES);
    if max_bytes == 0 {
        return Err(NormaError::invalid_request(
            "budget.max_bytes must be at least 1",
        ));
    }
    Ok(Limits {
        limit,
        text,
        max_bytes,
    })
}

fn iso(d: Day) -> Value {
    d.to_iso_string().map_or(Value::Null, Value::String)
}

fn scan_request_sha256(req: &ScanRequest, view: &View, limits: &Limits) -> Result<Sha256> {
    let ctx = &view.ctx;
    let mut v = json!({
        "tx": ctx.tx.get(),
        "as_of": iso(ctx.as_of),
        "assertion_cutoff": ctx.assertion_cutoff.map_or(Value::Null, iso),
        "lifecycle": ctx.lifecycle_list(),
        "min_tier": ctx.min_tier,
        "overlay": req.overlay,
        "mode": req.mode,
        "window": req.window,
        "valid_from": req.valid_from,
        "include_superseded": req.include_superseded,
        "order": req.order,
        "filter": req.filter,
        "page": { "limit": limits.limit },
        "count": req.count,
        "text": limits.text.map(|m| json!({ "max_bytes_per_row": m })),
        "budget": { "max_bytes": limits.max_bytes },
    });
    if !req.target.is_versions() {
        if let Value::Object(m) = &mut v {
            m.insert("target".to_owned(), json!(req.target));
        }
    }
    jcs_sha256(&v)
}

fn scan_result_sha256(resp: &ScanResponse) -> Result<Sha256> {
    let mut v = serde_json::to_value(resp)
        .map_err(|e| NormaError::corrupt(format!("serialising the scan response: {e}")))?;
    if let Value::Object(m) = &mut v {
        m.remove("result_sha256");
    }
    jcs_sha256(&v)
}

fn decode_cursor(s: &str) -> Result<AnyCursor> {
    let bytes = b64url_decode(s, "cursor")?;
    serde_json::from_slice(&bytes).map_err(|_| foreign_cursor())
}

/// The commit a scan cursor is bound to.
///
/// # Errors
///
/// `invalid_request` when `cursor` is not a scan cursor.
pub fn scan_cursor_tx(cursor: &str) -> Result<Tx> {
    decode_cursor(cursor).map(|c| c.binding().0)
}

fn encode_cursor<C: Serialize>(c: &C) -> Result<String> {
    Ok(b64url(&to_jcs_bytes(c)?))
}

async fn build_rows(
    view: &View,
    plan: &Plan<'_>,
    entries: &[Entry],
    limits: Limits,
) -> Result<(Vec<ScanRow>, u64)> {
    let mut rows = Vec::with_capacity(entries.len());
    let mut used = 0u64;
    let max = u64::from(limits.max_bytes);
    for chunk in entries.chunks(ROW_CHUNK) {
        let mut states = Vec::with_capacity(chunk.len());
        let mut refs = Vec::with_capacity(chunk.len());
        for e in chunk {
            let s = view.vstate(e.seg, e.vord).ok_or_else(|| {
                NormaError::corrupt(format!("scanned version {} has no state", e.key.version))
            })?;
            refs.push(VRef {
                seg: e.seg,
                vord: e.vord,
                vid: e.key.version,
            });
            states.push(s);
        }
        let vrows = view.version_rows(&refs).await?;
        let texts: Vec<Option<ScanText>> = match limits.text {
            None => vec![None; chunk.len()],
            Some(m) => {
                let mut reads = Vec::with_capacity(chunk.len());
                for (r, row) in refs.iter().zip(&vrows) {
                    let (seg, vord, len) = (r.seg, r.vord, row.text_len);
                    reads.push(async move {
                        let (text, truncated) = view.commit.read_prefix(seg, vord, len, m).await?;
                        Ok::<_, NormaError>(Some(ScanText { text, truncated }))
                    });
                }
                futures::stream::iter(reads)
                    .buffered(SCAN_TEXT_CONCURRENCY)
                    .try_collect()
                    .await?
            }
        };
        for ((s, row), text) in states.iter().zip(&vrows).zip(texts) {
            let node = view.node_out(view.redirects.resolve(row.node_id)).await?;
            let out = ScanRow {
                node,
                version: plan.version_out(view, s, row),
                text,
            };
            let size = to_jcs_bytes(&out)?.len() as u64;
            if !rows.is_empty() && used.saturating_add(size) > max {
                return Ok((rows, used));
            }
            used = used.saturating_add(size);
            rows.push(out);
        }
    }
    Ok((rows, used))
}

impl QueryEngine {
    /// Returns every version matching a typed request, ordered by
    /// `(valid_from, node_id, version_id)` and paged by a keyset cursor
    /// (spec 06 §10.1).
    ///
    /// # Errors
    ///
    /// As [`QueryEngine::query`] for the read context; `invalid_request`
    /// for a malformed request or a cursor that belongs to another scan;
    /// `corrupt` or store errors when rows or texts cannot be read.
    pub async fn scan(&self, identity: &Identity, req: &ScanRequest) -> Result<ScanResponse> {
        let limits = validate(req)?;
        if !req.target.is_versions() {
            crate::scan_items::validate(req)?;
        }
        let cursor = req.page.cursor.as_deref().map(decode_cursor).transpose()?;
        let mut params = req.read_params();
        if let Some(c) = &cursor {
            let (tx, as_of, ..) = c.binding();
            if params.tx.is_none() && params.as_of_tx_time.is_none() {
                params.tx = Some(tx);
            }
            if params.as_of.is_none() {
                params.as_of = Some(Day(as_of).to_iso_string().ok_or_else(foreign_cursor)?);
            }
        }
        let opened = self.open(identity, &params, None, false).await?;
        let view = &opened.view;
        if req.target.is_versions() {
            stage1::validate_filter(view, &req.filter)?;
        }
        let context = Self::context(view);
        let request_sha256 = scan_request_sha256(req, view, &limits)?;
        if let Some(c) = &cursor {
            let (tx, as_of, manifest_sha256, cursor_request, labels_sha256) = c.binding();
            if tx != context.tx
                || as_of != context.as_of.0
                || manifest_sha256 != context.manifest_sha256
                || cursor_request != request_sha256
                || labels_sha256 != context.labels_sha256
            {
                return Err(foreign_cursor());
            }
        }
        let token = ReplayToken {
            db_id: context.db_id,
            tx: context.tx,
            manifest_sha256: context.manifest_sha256,
            request_sha256,
            labels_sha256: context.labels_sha256,
        };
        let replay = ReplayInfo {
            level: opened.level,
            token: encode_token(&token)?,
        };
        let limit = usize::try_from(limits.limit).unwrap_or(usize::MAX);
        if !req.target.is_versions() {
            let after = match cursor {
                None => None,
                Some(AnyCursor::Item(c)) => Some(c.id),
                Some(AnyCursor::Version(_)) => return Err(foreign_cursor()),
            };
            let page = Box::pin(crate::scan_items::run(
                view,
                req,
                after,
                limit,
                u64::from(limits.max_bytes),
            ))
            .await?;
            let next_cursor = match page.ids.last() {
                Some(&id) if page.more => Some(encode_cursor(&ItemCursor {
                    tx: context.tx,
                    as_of: context.as_of.0,
                    manifest_sha256: context.manifest_sha256,
                    request_sha256,
                    labels_sha256: context.labels_sha256,
                    id,
                })?),
                _ => None,
            };
            let mut resp = ScanResponse {
                normadb: PACK_FORMAT.to_owned(),
                context,
                request_sha256,
                replay,
                mode: req.mode,
                order: req.order,
                target: req.target,
                rows: Vec::new(),
                edges: page.edges,
                mentions: page.mentions,
                total_count: page.total,
                next_cursor,
                budget: BudgetReport {
                    max_bytes: limits.max_bytes,
                    used_bytes: u32::try_from(page.used).unwrap_or(u32::MAX),
                },
                result_sha256: Sha256::digest(b""),
            };
            resp.result_sha256 = scan_result_sha256(&resp)?;
            return Ok(resp);
        }
        let after = match cursor {
            None => None,
            Some(AnyCursor::Version(c)) => Some(ScanKey {
                valid_from: Day(c.valid_from),
                node: c.node_id,
                version: c.version_id,
            }),
            Some(AnyCursor::Item(_)) => return Err(foreign_cursor()),
        };
        let plan = Plan::new(view, req).await?;
        let segs = plan.plan_segments(view)?;
        let total_count = plan
            .count
            .then(|| segs.iter().map(|s| s.count).sum::<u64>());
        let (entries, more) = plan.page(view, segs, after.as_ref(), limit)?;
        let (rows, used) = Box::pin(build_rows(view, &plan, &entries, limits)).await?;
        let next_cursor = match rows.len().checked_sub(1).and_then(|i| entries.get(i)) {
            Some(last) if more || rows.len() < entries.len() => Some(encode_cursor(&ScanCursor {
                tx: context.tx,
                as_of: context.as_of.0,
                manifest_sha256: context.manifest_sha256,
                request_sha256,
                labels_sha256: context.labels_sha256,
                valid_from: last.key.valid_from.0,
                node_id: last.key.node,
                version_id: last.key.version,
            })?),
            _ => None,
        };
        let mut resp = ScanResponse {
            normadb: PACK_FORMAT.to_owned(),
            context,
            request_sha256,
            replay,
            mode: req.mode,
            order: req.order,
            target: req.target,
            rows,
            edges: None,
            mentions: None,
            total_count,
            next_cursor,
            budget: BudgetReport {
                max_bytes: limits.max_bytes,
                used_bytes: u32::try_from(used).unwrap_or(u32::MAX),
            },
            result_sha256: Sha256::digest(b""),
        };
        resp.result_sha256 = scan_result_sha256(&resp)?;
        Ok(resp)
    }
}
