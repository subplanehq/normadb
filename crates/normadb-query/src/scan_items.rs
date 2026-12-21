use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::sync::Arc;

use futures::{StreamExt, TryStreamExt};
use normadb_canonical::{EdgeRow, MentionRow};
use normadb_types::jcs::to_jcs_bytes;
use normadb_types::{EdgeId, MentionId, NodeId, NormaError, Result, Span, TargetType, VersionId};
use normadb_write::build::{blank_mention, blank_source, DatabaseSnapshot};
use serde::Serialize;

use crate::state::{CatalogMention, EdgeHead, MentionHead, MentionIndex};
use crate::types::{
    AttrSelection, EdgeStateOut, MentionStateOut, NodeOut, ScanEdgeOut, ScanEdgeRow,
    ScanMentionOut, ScanMentionRow, ScanRequest, ScanTarget, VersionProjection,
};
use crate::view::{Mode, VState, View};

mod filter;

pub(crate) use filter::validate;
use filter::{EndMatches, Filter};

const ROW_CONCURRENCY: usize = 16;

/// The most edges one page of an edge scan examines when it walks every
/// edge in ID order for an unexpanded prefix endpoint, unless it counts
/// them all: the page then ends early, with a cursor at the last edge
/// examined.
const PREFIX_WALK_EDGES: usize = 4_096;

/// One page of an edge or mention scan.
pub(crate) struct ItemPage {
    pub edges: Option<Vec<ScanEdgeRow>>,
    pub mentions: Option<Vec<ScanMentionRow>>,
    pub last: Option<u64>,
    pub more: bool,
    pub total: Option<u64>,
    pub used: u64,
}

/// The nodes and versions the caller's labels withhold (G-ACL), decided
/// once each. A version is withheld when it is [`known`] and the labels do
/// not satisfy its ACL; a node when it has a known version and the labels
/// satisfy the ACL of none.
struct Withheld<'v> {
    view: &'v View,
    nodes: BTreeMap<NodeId, bool>,
    versions: BTreeMap<VersionId, bool>,
}

impl<'v> Withheld<'v> {
    fn new(view: &'v View) -> Self {
        Self {
            view,
            nodes: BTreeMap::new(),
            versions: BTreeMap::new(),
        }
    }

    fn node(&mut self, n: NodeId) -> bool {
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

    fn version(&mut self, vid: VersionId) -> bool {
        let view = self.view;
        *self.versions.entry(vid).or_insert_with(|| {
            view.find_version(vid)
                .and_then(|v| view.vstate_where(v.seg, v.vord, |s| known(view, s)))
                .is_some_and(|s| !view.satisfied.contains(s.acl))
        })
    }
}

/// Whether the caller may read both ends of an edge (G-ACL): a scan lists
/// an edge only when its caller's labels withhold neither endpoint node nor
/// the version anchoring its target mention, so rows and counts never
/// reveal that a hidden node or mention exists.
struct Ends<'v> {
    view: &'v View,
    mentions: Option<&'v MentionIndex>,
    catalog: &'v [CatalogMention],
    withheld: Withheld<'v>,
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
            withheld: Withheld::new(view),
        })
    }

    fn readable(&mut self, h: &EdgeHead) -> bool {
        [h.src, h.dst]
            .into_iter()
            .flatten()
            .all(|n| !self.withheld.node(n))
            && self
                .mention_anchor(h.id)
                .is_none_or(|v| !self.withheld.version(v))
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
    /// The last item examined when the walk stopped at its work bound
    /// with items left to examine.
    stopped: Option<u64>,
}

impl<T> Hits<T> {
    fn new(f: &Filter, keep: usize) -> Self {
        Self {
            keep,
            count: f.count,
            total: 0,
            out: Vec::with_capacity(keep.min(1_024)),
            stopped: None,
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
        Some(_) => snapshot_edges(view, &f, &mut ends, after, keep).await?,
        None => index_edges(view, &f, &mut ends, after, keep).await?,
    };
    let total = hits.total();
    let found = hits.out.len();
    let stopped = hits.stopped;
    let (rows, used) = Box::pin(edge_rows(
        view,
        &hits.out,
        &req.projection,
        limit,
        max_bytes,
    ))
    .await?;
    let (last, more) = match stopped {
        Some(at) if found == rows.len() => (Some(at), true),
        _ => (
            rows.last().map(|r| r.edge.edge_id.get()),
            found > rows.len(),
        ),
    };
    Ok(ItemPage {
        last,
        more,
        edges: Some(rows),
        mentions: None,
        total,
        used,
    })
}

async fn index_edges(
    view: &View,
    f: &Filter,
    ends: &mut Ends<'_>,
    after: Option<EdgeId>,
    keep: usize,
) -> Result<Hits<EdgeHead>> {
    let mut seen = EndMatches::default();
    if let Some(heads) = f.member_heads(view).await? {
        let mut hits = Hits::new(f, keep);
        for (id, h) in &heads {
            if hits.done() {
                break;
            }
            if !f.edge_ok(view, h)
                || !ends.readable(h)
                || !f.prefixes_match(view, h, &mut seen).await?
            {
                continue;
            }
            hits.add(after.is_none_or(|a| *id > a), || *h);
        }
        return Ok(hits);
    }
    if f.has_endpoints() {
        return prefix_walk(view, f, ends, &mut seen, after, keep).await;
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
        stopped: None,
    })
}

/// The edges matching an endpoint filter whose every filtered end is an
/// unexpanded prefix: every live edge in ID order (the newest segment's
/// copy of an edge first), each end tested against its prefix, until the
/// page is full or, unless counting, [`PREFIX_WALK_EDGES`] edges were
/// examined. The work is bounded by the page, never by the URIs under the
/// prefix.
async fn prefix_walk(
    view: &View,
    f: &Filter,
    ends: &mut Ends<'_>,
    seen: &mut EndMatches,
    after: Option<EdgeId>,
    keep: usize,
) -> Result<Hits<EdgeHead>> {
    let tables = view.commit.edge_heads().await?;
    let segs = &view.commit.segments;
    let mut pos: Vec<usize> = tables
        .iter()
        .map(|heads| match after {
            Some(a) if !f.count => heads.partition_point(|h| h.id <= a),
            _ => 0,
        })
        .collect();
    let mut hits = Hits::new(f, keep);
    let mut examined = 0usize;
    let mut last: Option<EdgeId> = None;
    while !hits.done() {
        let next = tables
            .iter()
            .zip(&pos)
            .filter_map(|(heads, &p)| heads.get(p).map(|h| h.id))
            .min();
        let Some(id) = next else {
            break;
        };
        if !f.count && examined >= PREFIX_WALK_EDGES {
            hits.stopped = last.map(EdgeId::get);
            break;
        }
        examined += 1;
        let mut taken = false;
        for ((heads, seg), p) in tables.iter().zip(segs).zip(pos.iter_mut()).rev() {
            let Some(h) = heads.get(*p).filter(|h| h.id == id) else {
                continue;
            };
            *p += 1;
            if taken
                || seg.patch.tombstones.contains(h.ord)
                || !f.edge_ok(view, h)
                || !ends.readable(h)
            {
                continue;
            }
            taken = true;
            if f.ends_match(view, h, seen).await? {
                hits.add(after.is_none_or(|a| id > a), || *h);
            }
        }
        last = Some(id);
    }
    Ok(hits)
}

fn snapshot_gone(snap: &DatabaseSnapshot, t: TargetType, id: u64, first: Option<&str>) -> bool {
    snap.is_erased(t, id) || first.is_some_and(|b| snap.is_withdrawn(b))
}

async fn snapshot_edges(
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
    let mut seen = EndMatches::default();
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
        let dst = row
            .dst_node
            .or_else(|| row.dst_mention.and_then(|m| snap.mention_target(m)));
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
        if f.edge_ok(view, &head)
            && ends.readable(&head)
            && f.ends_match(view, &head, &mut seen).await?
        {
            hits.add(after.is_none_or(|a| id > a), || head);
        }
    }
    Ok(hits)
}

enum MentionLoc {
    Stored { seg: usize, pos: u64 },
    Row(Box<MentionRow>),
}

/// The mentions a scan lists: those `f` accepts whose version the caller
/// may read and whose resolved node, if any, is not [`Withheld`].
async fn mention_hits(
    view: &View,
    f: &Filter,
    after: Option<MentionId>,
    keep: usize,
) -> Result<Hits<(MentionHead, MentionLoc)>> {
    let mut anchors = BTreeMap::new();
    let mut withheld = Withheld::new(view);
    let mut listed = |m: &MentionHead| {
        f.mention_ok(view, m)
            && *anchors
                .entry(m.version)
                .or_insert_with(|| anchor_visible(view, m.version))
            && m.node.is_none_or(|n| !withheld.node(n))
    };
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
            if listed(&head) {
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
        if listed(&m.head) {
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

fn readable_span(view: &View, s: &Span) -> bool {
    view.find_version(s.version_id)
        .and_then(|v| view.visible_any_time_vstate(v))
        .is_some()
}

async fn edge_rows(
    view: &View,
    heads: &[EdgeHead],
    projection: &VersionProjection,
    limit: usize,
    max_bytes: u64,
) -> Result<(Vec<ScanEdgeRow>, u64)> {
    let heads = heads.get(..limit.min(heads.len())).unwrap_or_default();
    let reads: Vec<_> = heads.iter().map(|h| view.edge_row(h.id)).collect();
    let rows: Vec<Arc<EdgeRow>> = futures::stream::iter(reads)
        .buffered(ROW_CONCURRENCY)
        .try_collect()
        .await?;
    let mut details = view.edge_details_batch(&rows, projection).await?;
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
                attrs: match projection.include_attrs {
                    AttrSelection::Keys(_) => projection
                        .include_attrs
                        .select(&row.attrs)
                        .unwrap_or_default(),
                    AttrSelection::None | AttrSelection::All => row.attrs.clone(),
                },
                source: row.source.clone(),
                created_tx: row.created_tx,
                state: edge_state_out(view, h),
                details: details.remove(&row.edge_id).unwrap_or_default(),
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
        let rows: Vec<Arc<MentionRow>> = view.commit.take_rows(seg, "mentions", &positions).await?;
        stored.extend(
            positions
                .into_iter()
                .map(|p| (seg, p))
                .zip(rows.into_iter().map(Arc::unwrap_or_clone)),
        );
    }
    let mut out = Vec::with_capacity(items.len());
    let mut used = 0u64;
    for (head, loc) in items {
        let mut row = match loc {
            MentionLoc::Row(r) => *r,
            MentionLoc::Stored { seg, pos } => stored.remove(&(seg, pos)).ok_or_else(|| {
                NormaError::corrupt(format!("scanned mention {} has no row", head.id))
            })?,
        };
        let id = row.mention_id.get();
        if view.hides(TargetType::Mention, id) {
            blank_mention(&mut row);
            if view.removed.erased(TargetType::Mention, id) {
                blank_source(&mut row.source);
            }
        }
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
