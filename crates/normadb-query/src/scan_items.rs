use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use futures::{StreamExt, TryStreamExt};
use normadb_canonical::{EdgeRow, MentionRow};
use normadb_pack::model::Direction;
use normadb_sidecar::{FetchedRanges, GraphEntry};
use normadb_types::jcs::to_jcs_bytes;
use normadb_types::{
    Assertion, Day, EdgeId, EdgeOrd, Lifecycle, MentionId, NodeId, NormaError, Result, TargetType,
    VersionId, DAY_MAX,
};

use crate::scan::DayBounds;
use crate::stage1;
use crate::types::{
    EdgeStateOut, MentionStateOut, NodeOut, ScanEdgeOut, ScanEdgeRow, ScanMentionOut,
    ScanMentionRow, ScanMode, ScanOrder, ScanRequest, ScanTarget,
};
use crate::view::{Mode, View};

const EDGE_CHUNK: usize = 65_536;
const ROW_CONCURRENCY: usize = 16;

type EdgeHits = (Vec<(EdgeId, EdgeState)>, Option<u64>);

#[cold]
#[inline(never)]
fn not_for_target(what: &str) -> NormaError {
    NormaError::invalid_request(format!("{what} applies to target versions only"))
}

/// Rejects the members of a scan request that have no meaning for an
/// edge or mention scan.
pub(crate) fn validate(req: &ScanRequest) -> Result<()> {
    if req.include_superseded {
        return Err(not_for_target("include_superseded"));
    }
    if req.text.is_some() {
        return Err(not_for_target("text"));
    }
    if req.order != ScanOrder::ValidFromAsc {
        return Err(not_for_target("order valid_from_desc"));
    }
    let f = &req.filter;
    if !f.scope.is_empty() {
        return Err(not_for_target("filter.scope"));
    }
    if !f.variants.is_empty() {
        return Err(not_for_target("filter.variants"));
    }
    if !f.facets.is_empty() {
        return Err(not_for_target("filter.facets"));
    }
    if !f.nodes.is_empty() {
        return Err(not_for_target("filter.nodes"));
    }
    if req.target == ScanTarget::Mentions {
        if req.mode == ScanMode::Timeline {
            return Err(NormaError::invalid_request(
                "mentions have no valid time; mode timeline applies to versions and edges",
            ));
        }
        if req.valid_from.is_some() {
            return Err(NormaError::invalid_request(
                "mentions have no valid time; valid_from applies to versions and edges",
            ));
        }
        if !f.exclude_flags.is_empty() {
            return Err(NormaError::invalid_request(
                "mentions have no flags; filter.exclude_flags applies to versions and edges",
            ));
        }
    }
    Ok(())
}

/// One page of an edge or mention scan.
pub(crate) struct ItemPage {
    pub edges: Option<Vec<ScanEdgeRow>>,
    pub mentions: Option<Vec<ScanMentionRow>>,
    pub ids: Vec<u64>,
    pub more: bool,
    pub total: Option<u64>,
    pub used: u64,
}

#[derive(Copy, Clone, Debug)]
struct EdgeState {
    kind: u16,
    valid_from: Day,
    valid_to: Day,
    asserted_at: Assertion,
    end_asserted_at: Assertion,
    acl: u32,
    flags: u32,
    lifecycle: Lifecycle,
    tier: u8,
}

impl EdgeState {
    fn of_entry(e: &GraphEntry) -> Self {
        Self {
            kind: e.kind,
            valid_from: e.valid_from,
            valid_to: e.valid_to,
            asserted_at: e.asserted_at,
            end_asserted_at: e.end_asserted_at,
            acl: e.acl_set_id,
            flags: e.flags,
            lifecycle: e.lifecycle_state(),
            tier: e.tier,
        }
    }
}

struct MentionItem {
    id: MentionId,
    version: VersionId,
    expected_kind: Option<String>,
    node: Option<NodeId>,
    lifecycle: Lifecycle,
    confidence: u16,
    row: MentionLoc,
}

enum MentionLoc {
    Stored { seg: usize, pos: u64 },
    Row(Box<MentionRow>),
}

struct Filter {
    timeline: bool,
    bounds: DayBounds,
    count: bool,
    edge_kinds: Option<BTreeSet<u16>>,
    mention_kinds: Option<BTreeSet<String>>,
    mask: u32,
}

#[inline]
fn overlaps(a_from: Day, a_to: Day, b_from: Day, b_to: Day) -> bool {
    a_from.max(b_from) < a_to.min(b_to)
}

impl Filter {
    fn new(view: &View, req: &ScanRequest) -> Result<Self> {
        let pack = view.pack();
        let (edge_kinds, mention_kinds) = if req.filter.kinds.is_empty() {
            (None, None)
        } else if req.target == ScanTarget::Edges {
            let mut ids = BTreeSet::new();
            for k in &req.filter.kinds {
                let def = pack.edge_kind_by_name(k).ok_or_else(|| {
                    NormaError::invalid_request(format!("unknown edge kind {k:?}"))
                })?;
                ids.insert(def.id);
            }
            (Some(ids), None)
        } else {
            for k in &req.filter.kinds {
                if pack.node_kind_by_name(k).is_none() {
                    return Err(NormaError::invalid_request(format!(
                        "unknown node kind {k:?}"
                    )));
                }
            }
            (None, Some(req.filter.kinds.iter().cloned().collect()))
        };
        Ok(Self {
            timeline: req.mode == ScanMode::Timeline,
            bounds: DayBounds::of(req),
            count: req.count,
            edge_kinds,
            mention_kinds,
            mask: stage1::exclude_mask(view, &req.filter)?,
        })
    }

    fn edge_ok(&self, view: &View, e: &EdgeState) -> bool {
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
            && view.satisfied.contains(e.acl)
            && e.flags & self.mask == 0
            && self.bounds.vf_in_range(e.valid_from)
            && self.edge_kinds.as_ref().is_none_or(|k| k.contains(&e.kind))
    }

    fn mention_ok(
        &self,
        view: &View,
        m: &MentionItem,
        anchors: &mut HashMap<VersionId, bool>,
    ) -> bool {
        view.ctx.lifecycle_ok(m.lifecycle)
            && self.mention_kinds.as_ref().is_none_or(|ks| {
                m.expected_kind
                    .as_ref()
                    .is_some_and(|k| ks.contains(k.as_str()))
            })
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
    match req.target {
        ScanTarget::Mentions => {
            let (items, total) = mention_items(view, &f, after, keep).await?;
            let found = items.len();
            let (rows, used) = Box::pin(mention_rows(view, items, limit, max_bytes)).await?;
            let more = found > rows.len();
            let ids = rows.iter().map(|r| r.mention.mention_id.get()).collect();
            Ok(ItemPage {
                edges: None,
                mentions: Some(rows),
                ids,
                more,
                total,
                used,
            })
        }
        ScanTarget::Edges | ScanTarget::Versions => {
            let after = after.and_then(EdgeId::new);
            let (items, total) = match view.snapshot() {
                Some(_) => snapshot_edges(view, &f, after, keep)?,
                None => index_edges(view, &f, after, keep).await?,
            };
            let found = items.len();
            let (rows, used) = Box::pin(edge_rows(view, items, limit, max_bytes)).await?;
            let more = found > rows.len();
            let ids = rows.iter().map(|r| r.edge.edge_id.get()).collect();
            Ok(ItemPage {
                edges: Some(rows),
                mentions: None,
                ids,
                more,
                total,
                used,
            })
        }
    }
}

async fn index_edges(
    view: &View,
    f: &Filter,
    after: Option<EdgeId>,
    keep: usize,
) -> Result<EdgeHits> {
    view.commit.ensure_graph(Direction::Out).await?;
    let mut total = 0u64;
    let mut out: Vec<(EdgeId, Reverse<usize>, EdgeState)> = Vec::new();
    for (si, s) in view.commit.segments.iter().enumerate() {
        let g = s
            .graph_loaded(Direction::Out)
            .ok_or_else(|| NormaError::corrupt("graph sidecar not loaded"))?;
        let n = g.entry_count();
        if n == 0 {
            continue;
        }
        let bound = match after {
            None => 0,
            Some(a) => {
                let plan = s.rows.edge_ord_pages([a]);
                let pages = view.commit.eid_pages(si, &plan, &view.fetch_limit).await?;
                u32::try_from(s.rows.edge_ord_bound(a, &pages)?).unwrap_or(u32::MAX)
            }
        };
        let mut kept: BTreeMap<u32, EdgeState> = BTreeMap::new();
        let mut start = 0usize;
        while start < n {
            let end = start.saturating_add(EDGE_CHUNK).min(n);
            let fetched = match g.entries_fetch_range(start..end)? {
                None => FetchedRanges::new(),
                Some(r) => {
                    view.commit
                        .fetch_ranges(si, "graph.out", vec![r], &view.fetch_limit)
                        .await?
                }
            };
            for e in g.entries(start..end, &fetched)? {
                if s.patch.tombstones.contains(e.edge_ord) {
                    continue;
                }
                let st = EdgeState::of_entry(&e);
                if !f.edge_ok(view, &st) {
                    continue;
                }
                total += 1;
                if e.edge_ord >= bound {
                    kept.insert(e.edge_ord, st);
                    if kept.len() > keep {
                        kept.pop_last();
                    }
                }
            }
            start = end;
        }
        if kept.is_empty() {
            continue;
        }
        let plan = s.rows.edge_id_pages(kept.keys().map(|&o| EdgeOrd::new(o)));
        let pages = view.commit.eid_pages(si, &plan, &view.fetch_limit).await?;
        for (o, st) in kept {
            let eid = s.rows.edge_id(EdgeOrd::new(o), &pages)?.ok_or_else(|| {
                NormaError::corrupt(format!("graph entry with unknown EdgeOrd {o}"))
            })?;
            out.push((eid, Reverse(si), st));
        }
    }
    out.sort_unstable_by_key(|&(eid, si, _)| (eid, si));
    out.dedup_by_key(|x| x.0);
    out.truncate(keep);
    Ok((
        out.into_iter().map(|(eid, _, st)| (eid, st)).collect(),
        f.count.then_some(total),
    ))
}

fn snapshot_edges(view: &View, f: &Filter, after: Option<EdgeId>, keep: usize) -> Result<EdgeHits> {
    let snap = view
        .snapshot()
        .ok_or_else(|| NormaError::corrupt("a reconstructed scan has no snapshot"))?;
    let pack = view.pack();
    let mut total = 0u64;
    let mut out = Vec::with_capacity(keep.min(1_024));
    for (eid, entry) in snap.edges() {
        if !f.count && out.len() >= keep {
            break;
        }
        let (Some(row), Some(st)) = (entry.row(), entry.state()) else {
            continue;
        };
        let gone = snap.is_erased(TargetType::Edge, eid.get())
            || entry
                .states
                .first()
                .is_some_and(|s| snap.is_withdrawn(&s.row.batch_id));
        if gone {
            continue;
        }
        let Some(kind) = pack.edge_kind_by_name(&row.kind) else {
            continue;
        };
        let state = EdgeState {
            kind: kind.id,
            valid_from: st.valid_from,
            valid_to: st.valid_to,
            asserted_at: st.asserted_at,
            end_asserted_at: st.end_asserted_at,
            acl: st.acl_set_id.get(),
            flags: st.flags.bits(),
            lifecycle: st.lifecycle,
            tier: pack.tier_by_name(&st.tier).unwrap_or(0),
        };
        if !f.edge_ok(view, &state) {
            continue;
        }
        total += 1;
        if after.is_none_or(|a| eid > a) && out.len() < keep {
            out.push((eid, state));
        }
    }
    Ok((out, f.count.then_some(total)))
}

async fn mention_items(
    view: &View,
    f: &Filter,
    after: Option<u64>,
    keep: usize,
) -> Result<(Vec<MentionItem>, Option<u64>)> {
    let mut anchors = HashMap::new();
    let mut total = 0u64;
    let mut out = Vec::with_capacity(keep.min(1_024));
    let past = |id: MentionId| after.is_none_or(|a| id.get() > a);
    if let Some(snap) = view.snapshot() {
        for (id, entry) in snap.mentions() {
            if !f.count && out.len() >= keep {
                break;
            }
            let (Some(row), Some(st)) = (entry.row(), entry.state()) else {
                continue;
            };
            let gone = snap.is_erased(TargetType::Mention, id.get())
                || entry
                    .states
                    .first()
                    .is_some_and(|s| snap.is_withdrawn(&s.row.batch_id));
            if gone {
                continue;
            }
            let item = MentionItem {
                id,
                version: row.span.version_id,
                expected_kind: row.expected_kind.clone(),
                node: st.node_id,
                lifecycle: st.lifecycle,
                confidence: st.confidence,
                row: MentionLoc::Row(Box::new(row.clone())),
            };
            if !f.mention_ok(view, &item, &mut anchors) {
                continue;
            }
            total += 1;
            if past(id) && out.len() < keep {
                out.push(item);
            }
        }
        return Ok((out, f.count.then_some(total)));
    }
    let catalog = view.commit.mention_catalog().await?;
    let start = match after {
        Some(a) if !f.count => catalog.mentions.partition_point(|m| m.id.get() <= a),
        _ => 0,
    };
    for m in catalog.mentions.get(start..).unwrap_or_default() {
        if !f.count && out.len() >= keep {
            break;
        }
        let item = MentionItem {
            id: m.id,
            version: m.version,
            expected_kind: m.expected_kind.clone(),
            node: m.node,
            lifecycle: m.lifecycle,
            confidence: m.confidence,
            row: MentionLoc::Stored {
                seg: m.seg,
                pos: m.pos,
            },
        };
        if !f.mention_ok(view, &item, &mut anchors) {
            continue;
        }
        total += 1;
        if past(m.id) && out.len() < keep {
            out.push(item);
        }
    }
    Ok((out, f.count.then_some(total)))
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

fn edge_state_out(view: &View, s: &EdgeState) -> EdgeStateOut {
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
    items: Vec<(EdgeId, EdgeState)>,
    limit: usize,
    max_bytes: u64,
) -> Result<(Vec<ScanEdgeRow>, u64)> {
    let items: Vec<(EdgeId, EdgeState)> = items.into_iter().take(limit).collect();
    let reads: Vec<_> = items.iter().map(|(e, _)| edge_row_of(view, *e)).collect();
    let rows: Vec<Arc<EdgeRow>> = futures::stream::iter(reads)
        .buffered(ROW_CONCURRENCY)
        .try_collect()
        .await?;
    let mut out = Vec::with_capacity(items.len());
    let mut used = 0u64;
    for ((_, st), row) in items.iter().zip(rows) {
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
                state: edge_state_out(view, st),
            },
            src,
            dst,
        };
        let size = to_jcs_bytes(&r)?.len() as u64;
        if !out.is_empty() && used.saturating_add(size) > max_bytes {
            break;
        }
        used = used.saturating_add(size);
        out.push(r);
    }
    Ok((out, used))
}

async fn mention_rows(
    view: &View,
    items: Vec<MentionItem>,
    limit: usize,
    max_bytes: u64,
) -> Result<(Vec<ScanMentionRow>, u64)> {
    let items: Vec<MentionItem> = items.into_iter().take(limit).collect();
    let mut wanted: BTreeMap<usize, Vec<u64>> = BTreeMap::new();
    for it in &items {
        if let MentionLoc::Stored { seg, pos } = it.row {
            wanted.entry(seg).or_default().push(pos);
        }
    }
    let mut stored: HashMap<(usize, u64), MentionRow> = HashMap::new();
    for (seg, mut positions) in wanted {
        positions.sort_unstable();
        positions.dedup();
        let rows: Vec<MentionRow> = view.commit.take_rows(seg, "mentions", &positions).await?;
        for (pos, row) in positions.into_iter().zip(rows) {
            stored.insert((seg, pos), row);
        }
    }
    let mut out = Vec::with_capacity(items.len());
    let mut used = 0u64;
    for it in items {
        let row = match it.row {
            MentionLoc::Row(r) => *r,
            MentionLoc::Stored { seg, pos } => stored.remove(&(seg, pos)).ok_or_else(|| {
                NormaError::corrupt(format!("scanned mention {} has no row", it.id))
            })?,
        };
        let node = node_out_of(view, it.node).await?;
        let r = ScanMentionRow {
            mention: ScanMentionOut {
                mention_id: row.mention_id,
                span: row.span,
                surface: row.surface,
                expected_kind: row.expected_kind,
                source: row.source,
                created_tx: row.created_tx,
                state: MentionStateOut {
                    node_id: it.node,
                    lifecycle: it.lifecycle,
                    confidence: it.confidence,
                },
            },
            node,
        };
        let size = to_jcs_bytes(&r)?.len() as u64;
        if !out.is_empty() && used.saturating_add(size) > max_bytes {
            break;
        }
        used = used.saturating_add(size);
        out.push(r);
    }
    Ok((out, used))
}
