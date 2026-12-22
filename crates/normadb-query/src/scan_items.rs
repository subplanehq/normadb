use std::borrow::Cow;
use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::sync::Arc;

use futures::{StreamExt, TryStreamExt};
use normadb_canonical::{EdgeRow, MentionRow};
use normadb_types::{EdgeId, MentionId, NodeId, NormaError, Result, Span, TargetType, VersionId};
use normadb_write::build::{blank_mention, blank_source, DatabaseSnapshot};

use crate::state::{CatalogMention, EdgeHead, MentionHead, MentionIndex};
use crate::types::{
    AttrSelection, MentionStateOut, NodeOut, ScanEdgeOut, ScanEdgeRow, ScanMentionOut,
    ScanMentionRow, ScanRequest, ScanTarget, VersionProjection,
};
use crate::util::{off_worker, PageBudget};
use crate::view::{Mode, VState, View};

mod filter;

pub(crate) use filter::validate;
use filter::{EndMatches, Filter};

const ROW_CONCURRENCY: usize = 16;

/// Edges whose ends' nodes are read together to test an unexpanded prefix.
const PREFIX_EDGE_CHUNK: usize = 1_024;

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
    pub used: u32,
}

/// The nodes and versions the caller's labels withhold (G-ACL), decided
/// once each. A version is withheld when it is [`known`] and the labels do
/// not satisfy its ACL; a node when it has a known version and the labels
/// satisfy the ACL of none.
#[derive(Default)]
struct Withheld {
    nodes: BTreeMap<NodeId, bool>,
    versions: BTreeMap<VersionId, bool>,
}

impl Withheld {
    fn node(&mut self, view: &View, n: NodeId) -> bool {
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

    fn version(&mut self, view: &View, vid: VersionId) -> bool {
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
#[derive(Default)]
struct Ends {
    /// The mentions edges target, on the index path when there are any.
    mentions: Option<(Arc<MentionIndex>, Arc<[CatalogMention]>)>,
    withheld: Withheld,
}

impl Ends {
    async fn load(view: &View) -> Result<Self> {
        let index = match view.mode {
            Mode::Index => view.commit.mention_index().await?,
            Mode::Reconstructed(_) => None,
        };
        let mentions = match index {
            Some(i) => Some((
                Arc::clone(i),
                Arc::clone(view.commit.mention_catalog().await?),
            )),
            None => None,
        };
        Ok(Self {
            mentions,
            withheld: Withheld::default(),
        })
    }

    fn readable(&mut self, view: &View, h: &EdgeHead) -> bool {
        [h.src, h.dst]
            .into_iter()
            .flatten()
            .all(|n| !self.withheld.node(view, n))
            && self.target_mention_readable(view, h.id)
    }

    /// Whether the labels withhold nothing about the mention `edge`
    /// targets. One that is gone at the commit names no version; one erased
    /// later may have been in a hidden version, which its dropped row can
    /// no longer tell, so it is withheld from everyone.
    fn target_mention_readable(&mut self, view: &View, edge: EdgeId) -> bool {
        let anchor = if let Some(snap) = view.snapshot() {
            let target = snap.edge(edge).and_then(|e| e.row()?.dst_mention);
            let Some(m) = target.filter(|m| !mention_gone(snap, *m)) else {
                return true;
            };
            let Some(row) = mention_row(view, snap, m) else {
                return false;
            };
            Some(row.span.version_id)
        } else {
            self.catalog_anchor(edge)
        };
        anchor.is_none_or(|v| !self.withheld.version(view, v))
    }

    fn catalog_anchor(&self, edge: EdgeId) -> Option<VersionId> {
        let (index, catalog) = self.mentions.as_ref()?;
        let m = index.edge_mention(edge)?;
        let i = catalog.binary_search_by_key(&m, |c| c.head.id).ok()?;
        catalog.get(i).map(|c| c.head.version)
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

/// Runs `walk`, the CPU work of a scan, off the async workers.
async fn walk<T: Send + 'static>(
    view: &Arc<View>,
    f: &Arc<Filter>,
    walk: impl FnOnce(&View, &Filter) -> Result<T> + Send + 'static,
) -> Result<T> {
    let (view, f) = (Arc::clone(view), Arc::clone(f));
    off_worker("edge or mention scan", move || walk(&view, &f)).await
}

/// Runs an edge or mention scan: every matching item after `after` (an
/// `edge_id` or `mention_id`), in ID order, up to `limit` rows and
/// `max_bytes` of row JSON.
pub(crate) async fn run(
    view: &Arc<View>,
    req: &ScanRequest,
    after: Option<u64>,
    limit: usize,
    max_bytes: u32,
) -> Result<ItemPage> {
    let f = Arc::new(Filter::new(view, req).await?);
    let keep = limit.saturating_add(1);
    if req.target == ScanTarget::Mentions {
        let after = after.and_then(MentionId::new);
        let hits = if view.snapshot().is_some() {
            walk(view, &f, move |view, f| {
                snapshot_mentions(view, f, after, keep)
            })
            .await?
        } else {
            let catalog = Arc::clone(view.commit.mention_catalog().await?);
            walk(view, &f, move |view, f| {
                Ok(catalog_mentions(view, f, &catalog, after, keep))
            })
            .await?
        };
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
    let mut ends = Ends::load(view).await?;
    let hits = if view.snapshot().is_some() {
        walk(view, &f, move |view, f| {
            snapshot_edges(view, f, &mut ends, after, keep)
        })
        .await?
    } else {
        index_edges(view, &f, ends, after, keep).await?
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
    view: &Arc<View>,
    f: &Arc<Filter>,
    mut ends: Ends,
    after: Option<EdgeId>,
    keep: usize,
) -> Result<Hits<EdgeHead>> {
    let mut seen = EndMatches::default();
    let mut hits = Hits::new(f, keep);
    if let Some(heads) = f.member_heads(view).await? {
        let listed = walk(view, f, move |view, f| {
            let heads = heads.into_iter().map(|(_, h)| h);
            Ok(heads
                .filter(|h| f.edge_ok(view, h) && ends.readable(view, h))
                .collect())
        })
        .await?;
        add_prefixed(view, f, listed, after, &mut seen, &mut hits).await?;
        return Ok(hits);
    }
    let tables = view.commit.edge_heads().await?;
    if !f.has_endpoints() {
        return walk(view, f, move |view, f| {
            Ok(all_edges(view, f, &tables, &mut ends, after, keep))
        })
        .await;
    }
    let mut edges = PrefixWalk::new(tables, ends, after.filter(|_| !f.count));
    loop {
        let (back, listed, last) = walk(view, f, move |view, f| {
            let (listed, last) = edges.step(view, f);
            Ok((edges, listed, last))
        })
        .await?;
        edges = back;
        add_prefixed(view, f, listed, after, &mut seen, &mut hits).await?;
        if hits.done() || edges.ended() {
            return Ok(hits);
        }
        if !f.count {
            hits.stopped = last.map(EdgeId::get);
            return Ok(hits);
        }
    }
}

/// Adds the edges of `listed` whose ends match the unexpanded prefixes,
/// until `hits` has enough.
async fn add_prefixed(
    view: &View,
    f: &Filter,
    listed: Vec<EdgeHead>,
    after: Option<EdgeId>,
    seen: &mut EndMatches,
    hits: &mut Hits<EdgeHead>,
) -> Result<()> {
    for chunk in listed.chunks(PREFIX_EDGE_CHUNK) {
        if hits.done() {
            break;
        }
        view.node_infos(&f.prefix_nodes(view, chunk)).await?;
        for h in chunk {
            if hits.done() {
                break;
            }
            if f.prefixes_match(view, h, seen).await? {
                hits.add(after.is_none_or(|a| h.id > a), || *h);
            }
        }
    }
    Ok(())
}

/// The edges matching a filter without endpoints, from the edge tables of
/// every segment.
fn all_edges(
    view: &View,
    f: &Filter,
    tables: &[Arc<[EdgeHead]>],
    ends: &mut Ends,
    after: Option<EdgeId>,
    keep: usize,
) -> Hits<EdgeHead> {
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
            if tombs.contains(h.ord) || !f.edge_ok(view, h) || !ends.readable(view, h) {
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
    Hits {
        keep,
        count: f.count,
        total,
        out: merged.into_iter().map(|(_, _, h)| h).collect(),
        stopped: None,
    }
}

/// The edges to test against an endpoint filter whose every filtered end
/// is an unexpanded prefix: every live edge in ID order (the newest
/// segment's copy of an edge first), [`PREFIX_WALK_EDGES`] at a time. A
/// page that does not count takes one step, so its work is bounded by the
/// page, never by the URIs under the prefix.
struct PrefixWalk {
    tables: Vec<Arc<[EdgeHead]>>,
    pos: Vec<usize>,
    ends: Ends,
}

impl PrefixWalk {
    fn new(tables: Vec<Arc<[EdgeHead]>>, ends: Ends, after: Option<EdgeId>) -> Self {
        let pos = tables
            .iter()
            .map(|heads| after.map_or(0, |a| heads.partition_point(|h| h.id <= a)))
            .collect();
        Self { tables, pos, ends }
    }

    /// Whether every edge was examined.
    fn ended(&self) -> bool {
        self.next().is_none()
    }

    fn next(&self) -> Option<EdgeId> {
        self.tables
            .iter()
            .zip(&self.pos)
            .filter_map(|(heads, &p)| heads.get(p).map(|h| h.id))
            .min()
    }

    /// Examines the next edges: those the filter and the labels let
    /// through, and the last examined.
    fn step(&mut self, view: &View, f: &Filter) -> (Vec<EdgeHead>, Option<EdgeId>) {
        let mut listed = Vec::new();
        let mut last = None;
        for _ in 0..PREFIX_WALK_EDGES {
            let Some(id) = self.next() else {
                break;
            };
            last = Some(id);
            let mut taken = false;
            let segs = &view.commit.segments;
            let copies = self.tables.iter().zip(segs).zip(self.pos.iter_mut());
            for ((heads, seg), p) in copies.rev() {
                let Some(h) = heads.get(*p).filter(|h| h.id == id) else {
                    continue;
                };
                *p += 1;
                if !taken
                    && !seg.patch.tombstones.contains(h.ord)
                    && f.edge_ok(view, h)
                    && self.ends.readable(view, h)
                {
                    taken = true;
                    listed.push(*h);
                }
            }
        }
        (listed, last)
    }
}

fn snapshot_gone(snap: &DatabaseSnapshot, t: TargetType, id: u64, first: Option<&str>) -> bool {
    snap.is_erased(t, id) || first.is_some_and(|b| snap.is_withdrawn(b))
}

fn mention_gone(snap: &DatabaseSnapshot, m: MentionId) -> bool {
    let first = snap
        .mention(m)
        .and_then(|e| e.states.first())
        .map(|s| s.row.batch_id.as_str());
    snapshot_gone(snap, TargetType::Mention, m.get(), first)
}

/// A mention's row as reads at an older commit see it, which is what
/// compaction leaves of it: no row once the mention is erased, and a row
/// without its text once its batch is purged or the version holding it is
/// purged or erased.
fn mention_row<'a>(
    view: &View,
    snap: &'a DatabaseSnapshot,
    m: MentionId,
) -> Option<Cow<'a, MentionRow>> {
    if view.removed.erased(TargetType::Mention, m.get()) {
        return None;
    }
    let row = snap.mention(m)?.row()?;
    let version = row.span.version_id.get();
    if !view.hides(TargetType::Mention, m.get()) && !view.hides(TargetType::Version, version) {
        return Some(Cow::Borrowed(row));
    }
    let mut row = row.clone();
    blank_mention(&mut row);
    if view.removed.erased(TargetType::Version, version) {
        blank_source(&mut row.source);
    }
    Some(Cow::Owned(row))
}

fn snapshot_edges(
    view: &View,
    f: &Filter,
    ends: &mut Ends,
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
        if f.members_match(&head) && f.edge_ok(view, &head) && ends.readable(view, &head) {
            hits.add(after.is_none_or(|a| id > a), || head);
        }
    }
    Ok(hits)
}

enum MentionLoc {
    Stored { seg: usize, pos: u64 },
    Row(Box<MentionRow>),
}

/// Whether the caller may read a mention (G-ACL): the version holding it
/// is [`anchor_visible`] and its resolved node, if any, is not
/// [`Withheld`].
#[derive(Default)]
struct Mentions {
    anchors: BTreeMap<VersionId, bool>,
    withheld: Withheld,
}

impl Mentions {
    fn readable(&mut self, view: &View, m: &MentionHead) -> bool {
        *self
            .anchors
            .entry(m.version)
            .or_insert_with(|| anchor_visible(view, m.version))
            && m.node.is_none_or(|n| !self.withheld.node(view, n))
    }
}

fn catalog_mentions(
    view: &View,
    f: &Filter,
    catalog: &[CatalogMention],
    after: Option<MentionId>,
    keep: usize,
) -> Hits<(MentionHead, MentionLoc)> {
    let mut mentions = Mentions::default();
    let mut hits = Hits::new(f, keep);
    let from = match after {
        Some(a) if !f.count => catalog.partition_point(|m| m.head.id <= a),
        _ => 0,
    };
    for m in catalog.get(from..).unwrap_or_default() {
        if hits.done() {
            break;
        }
        if f.mention_ok(view, &m.head) && mentions.readable(view, &m.head) {
            hits.add(after.is_none_or(|a| m.head.id > a), || {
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
    hits
}

fn snapshot_mentions(
    view: &View,
    f: &Filter,
    after: Option<MentionId>,
    keep: usize,
) -> Result<Hits<(MentionHead, MentionLoc)>> {
    let snap = view
        .snapshot()
        .ok_or_else(|| NormaError::corrupt("a reconstructed scan has no snapshot"))?;
    let pack = view.pack();
    let mut mentions = Mentions::default();
    let mut hits = Hits::new(f, keep);
    for (id, entry) in snap.mentions() {
        if hits.done() {
            break;
        }
        if mention_gone(snap, id) {
            continue;
        }
        let (Some(row), Some(st)) = (mention_row(view, snap, id), entry.state()) else {
            continue;
        };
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
        if f.mention_ok(view, &head) && mentions.readable(view, &head) {
            hits.add(after.is_none_or(|a| id > a), || {
                (head, MentionLoc::Row(Box::new(row.into_owned())))
            });
        }
    }
    Ok(hits)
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
    max_bytes: u32,
) -> Result<(Vec<ScanEdgeRow>, u32)> {
    let heads = heads.get(..limit.min(heads.len())).unwrap_or_default();
    let reads: Vec<_> = heads.iter().map(|h| view.edge_row(h.id)).collect();
    let rows: Vec<Arc<EdgeRow>> = futures::stream::iter(reads)
        .buffered(ROW_CONCURRENCY)
        .try_collect()
        .await?;
    let mut details = view.edge_details_batch(&rows, projection).await?;
    let mut dst_nodes = Vec::with_capacity(rows.len());
    for row in &rows {
        dst_nodes.push(match (row.dst_node, row.dst_mention) {
            (Some(n), _) => Some(n),
            (None, Some(m)) => view.mention_target(m).await?,
            (None, None) => None,
        });
    }
    let ends: Vec<NodeId> = rows
        .iter()
        .map(|r| r.src_node)
        .chain(dst_nodes.iter().copied().flatten())
        .map(|n| view.redirects.resolve(n))
        .collect();
    view.node_infos(&ends).await?;
    let mut out = Vec::with_capacity(heads.len());
    let mut budget = PageBudget::new(max_bytes);
    for ((h, row), dst_node) in heads.iter().zip(rows).zip(dst_nodes) {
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
                state: view.edge_state_out(h),
                details: details.remove(&row.edge_id).unwrap_or_default(),
            },
            src,
            dst,
        };
        if !budget.admit(&r)? {
            break;
        }
        out.push(r);
    }
    Ok((out, budget.used()))
}

async fn mention_rows(
    view: &View,
    mut items: Vec<(MentionHead, MentionLoc)>,
    limit: usize,
    max_bytes: u32,
) -> Result<(Vec<ScanMentionRow>, u32)> {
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
        let rows: Vec<Arc<MentionRow>> = view.commit.take_rows(seg, &positions).await?;
        stored.extend(
            positions
                .into_iter()
                .map(|p| (seg, p))
                .zip(rows.into_iter().map(Arc::unwrap_or_clone)),
        );
    }
    let nodes: Vec<NodeId> = items
        .iter()
        .filter_map(|(head, _)| head.node.map(|n| view.redirects.resolve(n)))
        .collect();
    view.node_infos(&nodes).await?;
    let mut out = Vec::with_capacity(items.len());
    let mut budget = PageBudget::new(max_bytes);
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
        if !budget.admit(&r)? {
            break;
        }
        out.push(r);
    }
    Ok((out, budget.used()))
}
