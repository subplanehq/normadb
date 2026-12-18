use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use futures::{StreamExt, TryStreamExt};
use normadb_canonical::{EdgeRow, MentionRow};
use normadb_pack::model::Direction;
use normadb_types::jcs::to_jcs_bytes;
use normadb_types::{
    Day, EdgeId, MentionId, NodeId, NormaError, Result, Span, TargetType, VersionId, DAY_MAX,
};
use normadb_write::build::DatabaseSnapshot;
use serde::Serialize;

use crate::scan::DayBounds;
use crate::stage1;
use crate::state::{CatalogMention, EdgeHead, MentionHead, MentionIndex};
use crate::types::{
    EdgeStateOut, MentionStateOut, NodeOut, ScanEdgeOut, ScanEdgeRow, ScanMentionOut,
    ScanMentionRow, ScanMode, ScanOrder, ScanRequest, ScanTarget,
};
use crate::view::{Mode, VState, View};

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
    if let Some(what) = req.projection.first_requested() {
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
        if f.src_uri.is_some() || f.dst_uri.is_some() {
            return Err(not_for_mentions(
                "endpoints; filter.src_uri or filter.dst_uri",
            ));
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

struct Endpoint {
    survivor: Option<NodeId>,
    members: BTreeSet<NodeId>,
}

impl Endpoint {
    async fn resolve(view: &View, uri: Option<&str>) -> Result<Option<Self>> {
        let Some(uri) = uri else {
            return Ok(None);
        };
        let Some(n) = view.resolve_uri(uri).await? else {
            return Ok(Some(Self {
                survivor: None,
                members: BTreeSet::new(),
            }));
        };
        let survivor = view.redirects.resolve(n);
        let members = view.redirects.members_iter(survivor).collect();
        Ok(Some(Self {
            survivor: Some(survivor),
            members,
        }))
    }

    fn matches(&self, node: NodeId) -> bool {
        self.members.contains(&node)
    }
}

struct Filter {
    timeline: bool,
    bounds: DayBounds,
    count: bool,
    kinds: Option<BTreeSet<u16>>,
    src: Option<Endpoint>,
    dst: Option<Endpoint>,
    mask: u32,
}

#[inline]
fn overlaps(a_from: Day, a_to: Day, b_from: Day, b_to: Day) -> bool {
    a_from.max(b_from) < a_to.min(b_to)
}

impl Filter {
    async fn new(view: &View, req: &ScanRequest) -> Result<Self> {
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
        let src = Endpoint::resolve(view, req.filter.src_uri.as_deref()).await?;
        let dst = Endpoint::resolve(view, req.filter.dst_uri.as_deref()).await?;
        Ok(Self {
            timeline: req.mode == ScanMode::Timeline,
            bounds: DayBounds::of(req),
            count: req.count,
            kinds,
            src,
            dst,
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
        anchors: &mut BTreeMap<VersionId, bool>,
    ) -> bool {
        view.ctx.lifecycle_ok(m.lifecycle)
            && self.kind_ok(m.kind)
            && *anchors
                .entry(m.version)
                .or_insert_with(|| anchor_visible(view, m.version))
    }
}

/// Whether the caller may read both ends of an edge (G-ACL): a scan lists
/// an edge only when its caller's labels withhold neither endpoint node nor
/// the version anchoring its target mention, so rows and counts never
/// reveal that a hidden node or mention exists. A node is withheld when it
/// has a [`known`] version and the labels satisfy the ACL of none.
struct Ends<'v> {
    view: &'v View,
    mentions: Option<&'v MentionIndex>,
    catalog: &'v [CatalogMention],
    nodes: BTreeMap<NodeId, bool>,
    versions: BTreeMap<VersionId, bool>,
}

impl<'v> Ends<'v> {
    async fn new(view: &'v View) -> Result<Self> {
        let mentions = match view.mode {
            Mode::Index => view.commit.mention_index().await?,
            Mode::Reconstructed(_) => None,
        };
        let catalog = match mentions {
            Some(idx) if idx.has_edge_mentions() => view.commit.mention_catalog().await?,
            _ => &[],
        };
        Ok(Self {
            view,
            mentions,
            catalog,
            nodes: BTreeMap::new(),
            versions: BTreeMap::new(),
        })
    }

    fn readable(&mut self, h: &EdgeHead) -> bool {
        [h.src, h.dst]
            .into_iter()
            .flatten()
            .all(|n| !self.node_withheld(n))
            && self
                .mention_anchor(h.id)
                .is_none_or(|v| !self.version_withheld(v))
    }

    fn mention_anchor(&self, edge: EdgeId) -> Option<VersionId> {
        match &self.view.mode {
            Mode::Reconstructed(snap) => {
                let m = snap.edge(edge)?.row()?.dst_mention?;
                Some(snap.mention(m)?.row()?.span.version_id)
            }
            Mode::Index => {
                let m = self.mentions?.edge_mention(edge)?;
                let i = self.catalog.binary_search_by_key(&m, |c| c.head.id).ok()?;
                self.catalog.get(i).map(|c| c.head.version)
            }
        }
    }

    fn node_withheld(&mut self, n: NodeId) -> bool {
        let view = self.view;
        let survivor = view.redirects.resolve(n);
        *self.nodes.entry(survivor).or_insert_with(|| {
            let mut live = false;
            for v in view.survivor_versions(survivor) {
                if let Some(s) = view.vstate_where(v.seg, v.vord, |s| known(view, s)) {
                    if view.satisfied.contains(s.acl) {
                        return false;
                    }
                    live = true;
                }
            }
            live
        })
    }

    fn version_withheld(&mut self, vid: VersionId) -> bool {
        let view = self.view;
        *self.versions.entry(vid).or_insert_with(|| {
            view.find_version(vid)
                .and_then(|v| view.vstate_where(v.seg, v.vord, |s| known(view, s)))
                .is_some_and(|s| !view.satisfied.contains(s.acl))
        })
    }
}

/// A version the read context knows of: not gone, and asserted at or
/// before the cutoff (a later one does not exist in the truncated
/// database the cutoff stands for).
fn known(view: &View, s: &VState) -> bool {
    !s.gone && s.asserted_at.passes_cutoff(view.ctx.assertion_cutoff)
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
    let f = Filter::new(view, req).await?;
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
    let mut ends = Ends::new(view).await?;
    let hits = match view.snapshot() {
        Some(_) => snapshot_edges(view, &f, &mut ends, after, keep)?,
        None => index_edges(view, &f, &mut ends, after, keep).await?,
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

async fn heads_for_node(
    view: &View,
    survivor: NodeId,
    dir: Direction,
    kinds: Option<&BTreeSet<u16>>,
) -> Result<BTreeMap<EdgeId, EdgeHead>> {
    let mut cursor = view.adjacency(survivor, dir, kinds).await?;
    let mut out = BTreeMap::new();
    while let Some((id, e)) = cursor.next_entry() {
        out.insert(id, EdgeHead::of_entry(id, &e, survivor, dir));
    }
    Ok(out)
}

async fn adjacency_heads(view: &View, f: &Filter) -> Result<Vec<(EdgeId, EdgeHead)>> {
    let src_survivor = f.src.as_ref().and_then(|e| e.survivor);
    let dst_survivor = f.dst.as_ref().and_then(|e| e.survivor);
    if (f.src.is_some() && src_survivor.is_none()) || (f.dst.is_some() && dst_survivor.is_none()) {
        return Ok(Vec::new());
    }
    match (src_survivor, dst_survivor) {
        (Some(s), Some(d)) => {
            let src = heads_for_node(view, s, Direction::Out, f.kinds.as_ref()).await?;
            let dst = heads_for_node(view, d, Direction::In, f.kinds.as_ref()).await?;
            Ok(src
                .into_iter()
                .filter(|(id, _)| dst.contains_key(id))
                .collect())
        }
        (Some(s), None) => Ok(heads_for_node(view, s, Direction::Out, f.kinds.as_ref())
            .await?
            .into_iter()
            .collect()),
        (None, Some(d)) => Ok(heads_for_node(view, d, Direction::In, f.kinds.as_ref())
            .await?
            .into_iter()
            .collect()),
        (None, None) => Ok(Vec::new()),
    }
}

async fn index_edges(
    view: &View,
    f: &Filter,
    ends: &mut Ends<'_>,
    after: Option<EdgeId>,
    keep: usize,
) -> Result<Hits<EdgeHead>> {
    if f.src.is_some() || f.dst.is_some() {
        let heads = adjacency_heads(view, f).await?;
        let mut hits = Hits::new(f, keep);
        for (id, h) in &heads {
            if hits.done() {
                break;
            }
            if !f.edge_ok(view, h) || !ends.readable(h) {
                continue;
            }
            hits.add(after.is_none_or(|a| *id > a), || *h);
        }
        return Ok(hits);
    }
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
            if tombs.contains(h.ord) || !f.edge_ok(view, h) || !ends.readable(h) {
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
    ends: &mut Ends<'_>,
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
        if let Some(ep) = &f.src {
            if !ep.matches(row.src_node) {
                continue;
            }
        }
        let dst = row
            .dst_node
            .or_else(|| row.dst_mention.and_then(|m| snap.mention_target(m)));
        if let Some(ep) = &f.dst {
            if !dst.is_some_and(|n| ep.matches(n)) {
                continue;
            }
        }
        let Some(kind) = pack.edge_kind_by_name(&row.kind) else {
            continue;
        };
        let head = EdgeHead {
            id,
            ord: 0,
            src: Some(row.src_node),
            dst,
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
        if f.edge_ok(view, &head) && ends.readable(&head) {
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
    let mut anchors = BTreeMap::new();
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

fn readable_span(view: &View, s: &Span) -> bool {
    view.find_version(s.version_id)
        .and_then(|v| view.visible_any_time_vstate(v))
        .is_some()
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
                evidence: row.evidence.filter(|s| readable_span(view, s)),
                target_span: row.target_span.filter(|s| readable_span(view, s)),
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
    let mut stored: BTreeMap<(usize, u64), MentionRow> = BTreeMap::new();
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
