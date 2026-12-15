use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use futures::{StreamExt, TryStreamExt};
use normadb_build::DatabaseSnapshot;
use normadb_canonical::{EdgeRow, MentionRow};
use normadb_types::jcs::to_jcs_bytes;
use normadb_types::{
    Day, EdgeId, MentionId, NodeId, NormaError, Result, TargetType, VersionId, DAY_MAX,
};
use serde::Serialize;

use crate::scan::DayBounds;
use crate::stage1;
use crate::state::{EdgeHead, MentionHead};
use crate::types::{
    EdgeStateOut, MentionStateOut, NodeOut, ScanEdgeOut, ScanEdgeRow, ScanMentionOut,
    ScanMentionRow, ScanMode, ScanOrder, ScanRequest, ScanTarget,
};
use crate::view::{Mode, View};

const ROW_CONCURRENCY: usize = 16;

#[cold]
#[inline(never)]
fn not_for_target(what: &str) -> NormaError {
    NormaError::invalid_request(format!("{what} applies to target versions only"))
}

#[cold]
#[inline(never)]
fn not_for_mentions(what: &str) -> NormaError {
    NormaError::invalid_request(format!(
        "mentions have no {what} applies to versions and edges"
    ))
}

/// Rejects the members of a scan request that have no meaning for an
/// edge or mention scan.
pub(crate) fn validate(req: &ScanRequest) -> Result<()> {
    let f = &req.filter;
    let version_only = [
        (req.include_superseded, "include_superseded"),
        (req.text.is_some(), "text"),
        (
            req.order != ScanOrder::ValidFromAsc,
            "order valid_from_desc",
        ),
        (!f.scope.is_empty(), "filter.scope"),
        (!f.variants.is_empty(), "filter.variants"),
        (!f.facets.is_empty(), "filter.facets"),
        (!f.nodes.is_empty(), "filter.nodes"),
    ];
    if let Some((_, what)) = version_only.iter().find(|(set, _)| *set) {
        return Err(not_for_target(what));
    }
    if req.target == ScanTarget::Mentions {
        if req.mode == ScanMode::Timeline {
            return Err(not_for_mentions("valid time; mode timeline"));
        }
        if req.valid_from.is_some() {
            return Err(not_for_mentions("valid time; valid_from"));
        }
        if !f.exclude_flags.is_empty() {
            return Err(not_for_mentions("flags; filter.exclude_flags"));
        }
    }
    Ok(())
}

/// One page of an edge or mention scan.
pub(crate) struct ItemPage {
    pub edges: Option<Vec<ScanEdgeRow>>,
    pub mentions: Option<Vec<ScanMentionRow>>,
    pub last: Option<u64>,
    pub more: bool,
    pub total: Option<u64>,
    pub used: u64,
}

struct Filter {
    timeline: bool,
    bounds: DayBounds,
    count: bool,
    kinds: Option<BTreeSet<u16>>,
    mask: u32,
}

#[inline]
fn overlaps(a_from: Day, a_to: Day, b_from: Day, b_to: Day) -> bool {
    a_from.max(b_from) < a_to.min(b_to)
}

impl Filter {
    fn new(view: &View, req: &ScanRequest) -> Result<Self> {
        let pack = view.pack();
        let kinds = if req.filter.kinds.is_empty() {
            None
        } else {
            let mut ids = BTreeSet::new();
            for k in &req.filter.kinds {
                let id = if req.target == ScanTarget::Edges {
                    pack.edge_kind_by_name(k).map(|d| d.id)
                } else {
                    pack.node_kind_index(k).and_then(|i| u16::try_from(i).ok())
                };
                let id = id.ok_or_else(|| {
                    let what = if req.target == ScanTarget::Edges {
                        "edge"
                    } else {
                        "node"
                    };
                    NormaError::invalid_request(format!("unknown {what} kind {k:?}"))
                })?;
                ids.insert(id);
            }
            Some(ids)
        };
        Ok(Self {
            timeline: req.mode == ScanMode::Timeline,
            bounds: DayBounds::of(req),
            count: req.count,
            kinds,
            mask: stage1::exclude_mask(view, &req.filter)?,
        })
    }

    fn kind_ok(&self, kind: Option<u16>) -> bool {
        self.kinds
            .as_ref()
            .is_none_or(|ks| kind.is_some_and(|k| ks.contains(&k)))
    }

    fn edge_ok(&self, view: &View, e: &EdgeHead) -> bool {
        let ctx = &view.ctx;
        let temporal = if self.timeline {
            let cutoff = ctx.assertion_cutoff;
            let end = match (cutoff, e.end_asserted_at.as_day()) {
                (Some(a), Some(ea)) if ea > a => DAY_MAX,
                _ => e.valid_to,
            };
            e.asserted_at.passes_cutoff(cutoff)
                && overlaps(e.valid_from, end, self.bounds.from, self.bounds.to)
        } else {
            ctx.edge_covers(e.valid_from, e.valid_to, e.asserted_at, e.end_asserted_at)
        };
        temporal
            && ctx.lifecycle_ok(e.lifecycle)
            && ctx.tier_ok(e.tier)
            && e.flags & self.mask == 0
            && self.bounds.vf_in_range(e.valid_from)
            && self.kind_ok(Some(e.kind))
            && view.satisfied.contains(e.acl)
    }

    fn mention_ok(
        &self,
        view: &View,
        m: &MentionHead,
        anchors: &mut HashMap<VersionId, bool>,
    ) -> bool {
        view.ctx.lifecycle_ok(m.lifecycle)
            && self.kind_ok(m.kind)
            && *anchors
                .entry(m.version)
                .or_insert_with(|| anchor_visible(view, m.version))
    }
}

fn anchor_visible(view: &View, vid: VersionId) -> bool {
    view.find_version(vid)
        .and_then(|r| view.vstate(r.seg, r.vord))
        .is_some_and(|s| !s.gone && view.satisfied.contains(s.acl))
}

/// The matches of a scan: the first `keep` past the cursor and, with
/// `count`, the number of every match.
struct Hits<T> {
    keep: usize,
    count: bool,
    total: u64,
    out: Vec<T>,
}

impl<T> Hits<T> {
    fn new(f: &Filter, keep: usize) -> Self {
        Self {
            keep,
            count: f.count,
            total: 0,
            out: Vec::with_capacity(keep.min(1_024)),
        }
    }

    #[inline]
    fn done(&self) -> bool {
        !self.count && self.out.len() >= self.keep
    }

    #[inline]
    fn add(&mut self, past_cursor: bool, item: impl FnOnce() -> T) {
        self.total += 1;
        if past_cursor && self.out.len() < self.keep {
            self.out.push(item());
        }
    }

    fn total(&self) -> Option<u64> {
        self.count.then_some(self.total)
    }
}

/// Runs an edge or mention scan: every matching item after `after` (an
/// `edge_id` or `mention_id`), in ID order, up to `limit` rows and
/// `max_bytes` of row JSON.
pub(crate) async fn run(
    view: &View,
    req: &ScanRequest,
    after: Option<u64>,
    limit: usize,
    max_bytes: u64,
) -> Result<ItemPage> {
    let f = Filter::new(view, req)?;
    let keep = limit.saturating_add(1);
    if req.target == ScanTarget::Mentions {
        let hits = mention_hits(view, &f, after.and_then(MentionId::new), keep).await?;
        let total = hits.total();
        let found = hits.out.len();
        let (rows, used) = Box::pin(mention_rows(view, hits.out, limit, max_bytes)).await?;
        return Ok(ItemPage {
            last: rows.last().map(|r| r.mention.mention_id.get()),
            more: found > rows.len(),
            edges: None,
            mentions: Some(rows),
            total,
            used,
        });
    }
    let after = after.and_then(EdgeId::new);
    let hits = match view.snapshot() {
        Some(_) => snapshot_edges(view, &f, after, keep)?,
        None => index_edges(view, &f, after, keep).await?,
    };
    let total = hits.total();
    let found = hits.out.len();
    let (rows, used) = Box::pin(edge_rows(view, &hits.out, limit, max_bytes)).await?;
    Ok(ItemPage {
        last: rows.last().map(|r| r.edge.edge_id.get()),
        more: found > rows.len(),
        edges: Some(rows),
        mentions: None,
        total,
        used,
    })
}

async fn index_edges(
    view: &View,
    f: &Filter,
    after: Option<EdgeId>,
    keep: usize,
) -> Result<Hits<EdgeHead>> {
    let tables = view.commit.edge_heads().await?;
    let mut total = 0u64;
    let mut merged: Vec<(EdgeId, Reverse<usize>, EdgeHead)> = Vec::new();
    for (si, (heads, seg)) in tables.iter().zip(&view.commit.segments).enumerate() {
        let tombs = &seg.patch.tombstones;
        let from = match after {
            Some(a) if !f.count => heads.partition_point(|h| h.id <= a),
            _ => 0,
        };
        let mut hits = Hits::new(f, keep);
        for h in heads.get(from..).unwrap_or_default() {
            if hits.done() {
                break;
            }
            if tombs.contains(h.ord) || !f.edge_ok(view, h) {
                continue;
            }
            hits.add(after.is_none_or(|a| h.id > a), || *h);
        }
        total += hits.total;
        merged.extend(hits.out.into_iter().map(|h| (h.id, Reverse(si), h)));
    }
    merged.sort_unstable_by_key(|&(id, si, _)| (id, si));
    merged.dedup_by_key(|m| m.0);
    merged.truncate(keep);
    Ok(Hits {
        keep,
        count: f.count,
        total,
        out: merged.into_iter().map(|(_, _, h)| h).collect(),
    })
}

fn snapshot_gone(snap: &DatabaseSnapshot, t: TargetType, id: u64, first: Option<&str>) -> bool {
    snap.is_erased(t, id) || first.is_some_and(|b| snap.is_withdrawn(b))
}

fn snapshot_edges(
    view: &View,
    f: &Filter,
    after: Option<EdgeId>,
    keep: usize,
) -> Result<Hits<EdgeHead>> {
    let snap = view
        .snapshot()
        .ok_or_else(|| NormaError::corrupt("a reconstructed scan has no snapshot"))?;
    let pack = view.pack();
    let mut hits = Hits::new(f, keep);
    for (id, entry) in snap.edges() {
        if hits.done() {
            break;
        }
        let (Some(row), Some(st)) = (entry.row(), entry.state()) else {
            continue;
        };
        let first = entry.states.first().map(|s| s.row.batch_id.as_str());
        if snapshot_gone(snap, TargetType::Edge, id.get(), first) {
            continue;
        }
        let Some(kind) = pack.edge_kind_by_name(&row.kind) else {
            continue;
        };
        let head = EdgeHead {
            id,
            ord: 0,
            valid_from: st.valid_from,
            valid_to: st.valid_to,
            asserted_at: st.asserted_at,
            end_asserted_at: st.end_asserted_at,
            acl: st.acl_set_id.get(),
            flags: st.flags.bits(),
            kind: kind.id,
            lifecycle: st.lifecycle,
            tier: pack.tier_by_name(&st.tier).unwrap_or(0),
        };
        if f.edge_ok(view, &head) {
            hits.add(after.is_none_or(|a| id > a), || head);
        }
    }
    Ok(hits)
}

enum MentionLoc {
    Stored { seg: usize, pos: u64 },
    Row(Box<MentionRow>),
}

async fn mention_hits(
    view: &View,
    f: &Filter,
    after: Option<MentionId>,
    keep: usize,
) -> Result<Hits<(MentionHead, MentionLoc)>> {
    let mut anchors = HashMap::new();
    let mut hits = Hits::new(f, keep);
    let past = |id: MentionId| after.is_none_or(|a| id > a);
    if let Some(snap) = view.snapshot() {
        let pack = view.pack();
        for (id, entry) in snap.mentions() {
            if hits.done() {
                break;
            }
            let (Some(row), Some(st)) = (entry.row(), entry.state()) else {
                continue;
            };
            let first = entry.states.first().map(|s| s.row.batch_id.as_str());
            if snapshot_gone(snap, TargetType::Mention, id.get(), first) {
                continue;
            }
            let head = MentionHead {
                id,
                version: row.span.version_id,
                kind: row
                    .expected_kind
                    .as_deref()
                    .and_then(|k| pack.node_kind_index(k))
                    .and_then(|i| u16::try_from(i).ok()),
                node: st.node_id,
                lifecycle: st.lifecycle,
                confidence: st.confidence,
            };
            if f.mention_ok(view, &head, &mut anchors) {
                hits.add(past(id), || (head, MentionLoc::Row(Box::new(row.clone()))));
            }
        }
        return Ok(hits);
    }
    let catalog = view.commit.mention_catalog().await?;
    let from = match after {
        Some(a) if !f.count => catalog.partition_point(|m| m.head.id <= a),
        _ => 0,
    };
    for m in catalog.get(from..).unwrap_or_default() {
        if hits.done() {
            break;
        }
        if f.mention_ok(view, &m.head, &mut anchors) {
            hits.add(past(m.head.id), || {
                (
                    m.head,
                    MentionLoc::Stored {
                        seg: m.seg,
                        pos: m.pos,
                    },
                )
            });
        }
    }
    Ok(hits)
}

/// Appends `row` when it fits `max_bytes` of row JSON with the rows
/// before it (the first row always fits); `false` when it does not.
fn admit<T: Serialize>(out: &mut Vec<T>, used: &mut u64, max_bytes: u64, row: T) -> Result<bool> {
    let size = to_jcs_bytes(&row)?.len() as u64;
    if !out.is_empty() && used.saturating_add(size) > max_bytes {
        return Ok(false);
    }
    *used = used.saturating_add(size);
    out.push(row);
    Ok(true)
}

async fn node_out_of(view: &View, node: Option<NodeId>) -> Result<Option<NodeOut>> {
    let Some(n) = node else {
        return Ok(None);
    };
    let survivor = view.redirects.resolve(n);
    if view.node_info(survivor).await?.is_none() {
        return Ok(None);
    }
    view.node_out(survivor).await.map(Some)
}

async fn mention_target(view: &View, m: MentionId) -> Result<Option<NodeId>> {
    match &view.mode {
        Mode::Reconstructed(snap) => Ok(snap.mention_target(m)),
        Mode::Index => Ok(view
            .commit
            .mention_index()
            .await?
            .and_then(|idx| idx.gate(m))
            .filter(|g| !g.gone)
            .and_then(|g| g.node)),
    }
}

fn edge_state_out(view: &View, s: &EdgeHead) -> EdgeStateOut {
    EdgeStateOut {
        valid_from: s.valid_from,
        valid_to: s.valid_to,
        asserted_at: s.asserted_at,
        end_asserted_at: s.end_asserted_at,
        lifecycle: s.lifecycle,
        tier: view.pack().tier_by_rank(s.tier).map(|t| t.name.clone()),
        flags: view.flag_names(s.flags),
    }
}

async fn edge_row_of(view: &View, eid: EdgeId) -> Result<Arc<EdgeRow>> {
    view.edge_row(eid)
        .await?
        .ok_or_else(|| NormaError::corrupt(format!("scanned edge {eid} has no row")))
}

async fn edge_rows(
    view: &View,
    heads: &[EdgeHead],
    limit: usize,
    max_bytes: u64,
) -> Result<(Vec<ScanEdgeRow>, u64)> {
    let heads = heads.get(..limit.min(heads.len())).unwrap_or_default();
    let reads: Vec<_> = heads.iter().map(|h| edge_row_of(view, h.id)).collect();
    let rows: Vec<Arc<EdgeRow>> = futures::stream::iter(reads)
        .buffered(ROW_CONCURRENCY)
        .try_collect()
        .await?;
    let mut out = Vec::with_capacity(heads.len());
    let mut used = 0u64;
    for (h, row) in heads.iter().zip(rows) {
        let dst_node = match (row.dst_node, row.dst_mention) {
            (Some(n), _) => Some(n),
            (None, Some(m)) => mention_target(view, m).await?,
            (None, None) => None,
        };
        let src = view.node_out(view.redirects.resolve(row.src_node)).await?;
        let dst = node_out_of(view, dst_node).await?;
        let r = ScanEdgeRow {
            edge: ScanEdgeOut {
                edge_id: row.edge_id,
                kind: row.kind.clone(),
                src_node: row.src_node,
                dst_node: row.dst_node,
                dst_mention: row.dst_mention,
                severity: row.severity,
                evidence: row.evidence,
                target_span: row.target_span,
                attrs: row.attrs.clone(),
                source: row.source.clone(),
                created_tx: row.created_tx,
                state: edge_state_out(view, h),
            },
            src,
            dst,
        };
        if !admit(&mut out, &mut used, max_bytes, r)? {
            break;
        }
    }
    Ok((out, used))
}

async fn mention_rows(
    view: &View,
    mut items: Vec<(MentionHead, MentionLoc)>,
    limit: usize,
    max_bytes: u64,
) -> Result<(Vec<ScanMentionRow>, u64)> {
    items.truncate(limit);
    let mut wanted: BTreeMap<usize, Vec<u64>> = BTreeMap::new();
    for (_, loc) in &items {
        if let MentionLoc::Stored { seg, pos } = *loc {
            wanted.entry(seg).or_default().push(pos);
        }
    }
    let mut stored: HashMap<(usize, u64), MentionRow> = HashMap::with_capacity(items.len());
    for (seg, mut positions) in wanted {
        positions.sort_unstable();
        positions.dedup();
        let rows: Vec<MentionRow> = view.commit.take_rows(seg, "mentions", &positions).await?;
        stored.extend(positions.into_iter().map(|p| (seg, p)).zip(rows));
    }
    let mut out = Vec::with_capacity(items.len());
    let mut used = 0u64;
    for (head, loc) in items {
        let row = match loc {
            MentionLoc::Row(r) => *r,
            MentionLoc::Stored { seg, pos } => stored.remove(&(seg, pos)).ok_or_else(|| {
                NormaError::corrupt(format!("scanned mention {} has no row", head.id))
            })?,
        };
        let node = node_out_of(view, head.node).await?;
        let r = ScanMentionRow {
            mention: ScanMentionOut {
                mention_id: row.mention_id,
                span: row.span,
                surface: row.surface,
                expected_kind: row.expected_kind,
                source: row.source,
                created_tx: row.created_tx,
                state: MentionStateOut {
                    node_id: head.node,
                    lifecycle: head.lifecycle,
                    confidence: head.confidence,
                },
            },
            node,
        };
        if !admit(&mut out, &mut used, max_bytes, r)? {
            break;
        }
    }
    Ok((out, used))
}
