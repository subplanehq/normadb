//! Adjacency reads: merged, priority-ordered graph slices of a node and
//! the nodes redirected to it.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, VecDeque};
use std::ops::Range;

use futures::{StreamExt, TryStreamExt};
use normadb_pack::model::Direction;
use normadb_pack::{GraphPriorityInput, GraphPriorityKey};
use normadb_sidecar::{FetchedRanges, GraphEntry, LazyGraphSidecar, PageSet};
use normadb_types::{EdgeId, EdgeOrd, ErrorCode, NodeId, NormaError, Result, TargetType};

use super::{Mode, View, GRAPH_FETCH_CONCURRENCY, NO_PAGES, NO_RANGES, RECONSTRUCTION_MAX_ENTRIES};
use crate::state::EdgeHead;

impl View {
    /// A merged adjacency cursor over `survivor` and every node redirected
    /// to it, for edge kinds `kinds` (all when `None`), in
    /// `(priority, edge_id)` order, skipping tombstoned entries.
    ///
    /// Reads the graph sidecars of the direction (and the mention index)
    /// on first use.
    pub(crate) async fn adjacency(
        &self,
        survivor: NodeId,
        dir: Direction,
        kinds: Option<&BTreeSet<u16>>,
    ) -> Result<AdjCursor> {
        if let Mode::Reconstructed(snap) = &self.mode {
            let members: BTreeSet<NodeId> = self.redirects.members_iter(survivor).collect();
            let mut examined = 0usize;
            let mut v = Vec::new();
            for (eid, entry) in snap.edges() {
                let Some(row) = entry.row() else {
                    continue;
                };
                let Some(st) = entry.state() else {
                    continue;
                };
                if snap.is_erased(TargetType::Edge, eid.get())
                    || entry
                        .states
                        .first()
                        .is_some_and(|f| snap.is_withdrawn(&f.row.batch_id))
                {
                    continue;
                }
                let dst = row
                    .dst_node
                    .or_else(|| row.dst_mention.and_then(|m| snap.mention_target(m)));
                let (near, far) = match dir {
                    Direction::Out => (Some(row.src_node), dst),
                    Direction::In => (dst, Some(row.src_node)),
                };
                let Some(near) = near else {
                    continue;
                };
                if !members.contains(&near) {
                    continue;
                }
                if self.entry_limit {
                    examined += 1;
                    if examined > RECONSTRUCTION_MAX_ENTRIES {
                        return Err(NormaError::new(
                            ErrorCode::ReconstructionLimit,
                            format!(
                                "node {survivor} has more than {RECONSTRUCTION_MAX_ENTRIES} \
                                 graph entries; a reconstructed read stops there"
                            ),
                        ));
                    }
                }
                let Some(kind_def) = self.pack().edge_kind_by_name(&row.kind) else {
                    continue;
                };
                if kinds.is_some_and(|ks| !ks.contains(&kind_def.id)) {
                    continue;
                }
                let authority = far
                    .and_then(|id| snap.node(id))
                    .and_then(|ne| self.pack().node_kind_by_name(&ne.row.kind))
                    .map_or(0, |nk| nk.authority);
                let tier = self.pack().tier_by_name(&st.tier).unwrap_or(0);
                let ge = GraphEntry {
                    neighbour: far.map_or(0, NodeId::get),
                    edge_ord: 0,
                    valid_from: st.valid_from,
                    valid_to: st.valid_to,
                    asserted_at: st.asserted_at,
                    end_asserted_at: st.end_asserted_at,
                    acl_set_id: st.acl_set_id.get(),
                    flags: st.flags.bits(),
                    kind: kind_def.id,
                    authority,
                    severity: row.severity,
                    lifecycle: st.lifecycle.as_u8(),
                    tier,
                };
                let input = ge.priority_input();
                v.push((self.pack().graph_priority_key(&input), eid, ge));
            }
            v.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)));
            let source = AdjSource {
                buf: v.into(),
                last: None,
            };
            return AdjCursor::new(dir, Vec::new(), Vec::new(), vec![source])
                .start(self)
                .await;
        }
        let members = self.redirects.members(survivor);
        let kinds = kinds_list(kinds);
        let slices = self
            .slices(&members, dir, &kinds, || format!("node {survivor}"))
            .await?;
        let sources = slices.iter().map(|_| AdjSource::default()).collect();
        AdjCursor::new(dir, kinds, slices, sources)
            .start(self)
            .await
    }

    /// The heads of the edges at any of `members` along `dir`, for edge
    /// kinds `kinds` (all when `None`), from the graph sidecars of every
    /// segment in one batched read, keyed by edge ID; each head's near end
    /// is its member's survivor. Index mode only.
    pub(crate) async fn adjacency_heads(
        &self,
        members: &BTreeSet<NodeId>,
        dir: Direction,
        kinds: Option<&BTreeSet<u16>>,
    ) -> Result<BTreeMap<EdgeId, EdgeHead>> {
        let members: Vec<NodeId> = members.iter().copied().collect();
        let kinds = kinds_list(kinds);
        let mut slices = self
            .slices(&members, dir, &kinds, || {
                "the nodes of an endpoint filter".to_owned()
            })
            .await?;
        let all: Vec<usize> = (0..slices.len()).collect();
        let read = self
            .read_slices(dir, &kinds, &mut slices, &all, usize::MAX)
            .await?;
        let mut out = BTreeMap::new();
        for (slice, entries) in slices.iter().zip(read) {
            let near = self.redirects.resolve(slice.member);
            for (id, e) in entries {
                out.insert(id, EdgeHead::of_entry(id, &e, near, dir));
            }
        }
        Ok(out)
    }

    /// The non-empty graph slices of `members` along `dir` for edge kinds
    /// `kinds` (all when empty), segment by segment, nothing read yet.
    /// `subject` names the nodes when the reconstruction entry limit, which
    /// counts every entry of the members' slices, stops the read.
    async fn slices(
        &self,
        members: &[NodeId],
        dir: Direction,
        kinds: &[u16],
        subject: impl Fn() -> String,
    ) -> Result<Vec<Slice>> {
        self.commit.ensure_graph(dir).await?;
        self.commit.mention_index().await?;
        let mut out = Vec::new();
        let mut examined = 0usize;
        for (seg, s) in self.commit.segments.iter().enumerate() {
            let g = s
                .graph_loaded(dir)
                .ok_or_else(|| NormaError::corrupt("graph sidecar not loaded"))?;
            for &member in members {
                if !g.may_contain_node(member) {
                    continue;
                }
                if self.entry_limit {
                    examined += g.node_len(member);
                    if examined > RECONSTRUCTION_MAX_ENTRIES {
                        return Err(NormaError::new(
                            ErrorCode::ReconstructionLimit,
                            format!(
                                "{} has more than {RECONSTRUCTION_MAX_ENTRIES} \
                                 graph entries; a reconstructed read stops there",
                                subject()
                            ),
                        ));
                    }
                }
                let len = g.node_run_len(member, kinds);
                if len > 0 {
                    out.push(Slice {
                        seg,
                        member,
                        read: 0,
                        len,
                    });
                }
            }
        }
        Ok(out)
    }

    /// Reads the next `want` positions of each slice `which` names, every
    /// segment at once: one range read of the `ents` windows per segment,
    /// then one read of the edge-ID pages they need per segment. Returns,
    /// per slice in `which`, its untombstoned entries of those positions
    /// in slice order with their edge IDs.
    async fn read_slices(
        &self,
        dir: Direction,
        kinds: &[u16],
        slices: &mut [Slice],
        which: &[usize],
        want: usize,
    ) -> Result<Vec<Vec<(EdgeId, GraphEntry)>>> {
        let name = match dir {
            Direction::Out => "graph.out",
            Direction::In => "graph.in",
        };
        let mut windows = Vec::with_capacity(which.len());
        let mut plan: BTreeMap<usize, Vec<Range<u64>>> = BTreeMap::new();
        for &i in which {
            let s = slices
                .get_mut(i)
                .ok_or_else(|| NormaError::corrupt("adjacency slice out of range"))?;
            let window = s.read..s.read.saturating_add(want).min(s.len);
            s.read = window.end;
            let g = self.graph(s.seg, dir)?;
            plan.entry(s.seg).or_default().extend(g.node_fetch_ranges(
                s.member,
                kinds,
                window.clone(),
            )?);
            windows.push((s.seg, s.member, window));
        }
        let (commit, limit) = (&self.commit, &self.fetch_limit);
        let reads = plan
            .into_iter()
            .filter(|(_, ranges)| !ranges.is_empty())
            .map(|(si, ranges)| async move {
                let f = commit.fetch_ranges(si, name, ranges, limit).await?;
                Ok::<_, NormaError>((si, f))
            });
        let fetched: BTreeMap<usize, FetchedRanges> = futures::stream::iter(reads)
            .buffer_unordered(GRAPH_FETCH_CONCURRENCY)
            .try_collect()
            .await?;
        let mut decoded = Vec::with_capacity(windows.len());
        for (si, member, window) in windows {
            let s = self
                .commit
                .segments
                .get(si)
                .ok_or_else(|| NormaError::corrupt("segment index out of range"))?;
            let f = fetched.get(&si).unwrap_or(&NO_RANGES);
            let mut v = self
                .graph(si, dir)?
                .node_entries(member, kinds, window, f)?;
            v.retain(|e| !s.patch.tombstones.contains(e.edge_ord));
            decoded.push((si, v));
        }
        let pages = self.adjacency_eid_pages(&decoded).await?;
        let mut out = Vec::with_capacity(decoded.len());
        for (si, entries) in decoded {
            let s = self
                .commit
                .segments
                .get(si)
                .ok_or_else(|| NormaError::corrupt("segment index out of range"))?;
            let pages = pages.get(&si).unwrap_or(&NO_PAGES);
            let mut v = Vec::with_capacity(entries.len());
            for e in entries {
                let eid = s.rows.edge_id(e.edge_ord(), pages)?.ok_or_else(|| {
                    NormaError::corrupt(format!("graph entry with unknown EdgeOrd {}", e.edge_ord))
                })?;
                v.push((eid, e));
            }
            out.push(v);
        }
        Ok(out)
    }

    fn graph(&self, seg: usize, dir: Direction) -> Result<&LazyGraphSidecar> {
        self.commit
            .segments
            .get(seg)
            .and_then(|s| s.graph_loaded(dir))
            .ok_or_else(|| NormaError::corrupt("graph sidecar not loaded"))
    }

    async fn adjacency_eid_pages(
        &self,
        decoded: &[(usize, Vec<GraphEntry>)],
    ) -> Result<BTreeMap<usize, PageSet>> {
        let mut ords: BTreeMap<usize, Vec<EdgeOrd>> = BTreeMap::new();
        for (si, entries) in decoded {
            if !entries.is_empty()
                && self
                    .commit
                    .segments
                    .get(*si)
                    .is_some_and(|s| s.rows.is_paged())
            {
                ords.entry(*si)
                    .or_default()
                    .extend(entries.iter().map(GraphEntry::edge_ord));
            }
        }
        let (commit, limit) = (&self.commit, &self.fetch_limit);
        let mut reads = Vec::with_capacity(ords.len());
        for (si, list) in ords {
            let plan = commit
                .segments
                .get(si)
                .ok_or_else(|| NormaError::corrupt("segment index out of range"))?
                .rows
                .edge_id_pages(list);
            reads.push(async move {
                let pages = commit.eid_pages(si, &plan, limit).await?;
                Ok::<_, NormaError>((si, pages))
            });
        }
        Ok(futures::future::try_join_all(reads)
            .await?
            .into_iter()
            .collect())
    }

    /// The priority input of an entry: the sidecar's in index mode; in
    /// reconstructed (and overlay) mode, the edge's state at the requested
    /// commit (lifecycle, tier, `valid_from`, `asserted_at`), so the order
    /// follows the state the read sees.
    fn priority_input(&self, eid: EdgeId, e: &GraphEntry) -> GraphPriorityInput {
        let mut input = e.priority_input();
        if let Mode::Reconstructed(snap) = &self.mode {
            if let Some(st) = snap.edge(eid).and_then(|x| x.state()) {
                input.lifecycle = st.lifecycle;
                input.tier_rank = self.pack().tier_by_name(&st.tier).unwrap_or(0);
                input.valid_from = st.valid_from;
                input.asserted_at = st.asserted_at;
            }
        }
        input
    }
}

/// Entries a source reads first; each later read of a cursor doubles, up
/// to [`MAX_BATCH`].
const FIRST_BATCH: usize = 64;

/// Most entries one read of a source takes.
const MAX_BATCH: usize = 8_192;

/// The edge kinds of a read as the sidecars take them (all when empty).
fn kinds_list(kinds: Option<&BTreeSet<u16>>) -> Vec<u16> {
    kinds
        .map(|k| k.iter().copied().collect())
        .unwrap_or_default()
}

/// One member's graph slice in one segment, read a window of positions at
/// a time.
#[derive(Debug)]
struct Slice {
    seg: usize,
    member: NodeId,
    /// Positions read so far.
    read: usize,
    /// Positions in all (see `LazyGraphSidecar::node_run_len`).
    len: usize,
}

/// The read, not yet merged entries of one source, in
/// `(pack priority tuple, edge_id)` order, and the last entry it read.
#[derive(Debug, Default)]
struct AdjSource {
    buf: VecDeque<(GraphPriorityKey, EdgeId, GraphEntry)>,
    last: Option<(GraphPriorityKey, EdgeId)>,
}

/// A k-way merge of adjacency slices in `(pack priority tuple, edge_id)`
/// order (spec 09 §3).
///
/// An index-mode slice is stored in that order, so each source is read a
/// window at a time, as the merge reaches its end: a caller that takes the
/// first entries reads about that many per slice, whatever the node's
/// degree. A reconstructed read has one source, built and sorted whole.
pub(crate) struct AdjCursor {
    dir: Direction,
    kinds: Vec<u16>,
    /// The slices of the first sources; any further source is read whole.
    slices: Vec<Slice>,
    sources: Vec<AdjSource>,
    batch: usize,
    heap: BinaryHeap<Reverse<(GraphPriorityKey, EdgeId, usize)>>,
    yielded: BTreeSet<EdgeId>,
}

impl AdjCursor {
    fn new(dir: Direction, kinds: Vec<u16>, slices: Vec<Slice>, sources: Vec<AdjSource>) -> Self {
        Self {
            dir,
            kinds,
            slices,
            sources,
            batch: FIRST_BATCH,
            heap: BinaryHeap::new(),
            yielded: BTreeSet::new(),
        }
    }

    /// Reads the first window of every slice and queues every source's
    /// head.
    async fn start(mut self, view: &View) -> Result<Self> {
        let all: Vec<usize> = (0..self.sources.len()).collect();
        self.refill(view, &all).await?;
        for i in all {
            self.push_head(i);
        }
        Ok(self)
    }

    /// The next entry, with its edge ID.
    ///
    /// An edge re-indexed in a later segment (an overlay's) is returned
    /// once, at its first position.
    ///
    /// # Errors
    ///
    /// When a slice cannot be read, or is not stored in priority order.
    pub(crate) async fn next_entry(&mut self, view: &View) -> Result<Option<(EdgeId, GraphEntry)>> {
        loop {
            let Some(Reverse((_, eid, i))) = self.heap.pop() else {
                return Ok(None);
            };
            let Some((_, _, entry)) = self.sources.get_mut(i).and_then(|s| s.buf.pop_front())
            else {
                continue;
            };
            if self.sources.get(i).is_some_and(|s| s.buf.is_empty()) {
                self.refill(view, &[i]).await?;
            }
            self.push_head(i);
            if self.yielded.insert(eid) {
                return Ok(Some((eid, entry)));
            }
        }
    }

    fn push_head(&mut self, i: usize) {
        if let Some((k, e, _)) = self.sources.get(i).and_then(|s| s.buf.front()) {
            self.heap.push(Reverse((k.clone(), *e, i)));
        }
    }

    /// Reads windows of the slices of sources `which` until each has an
    /// entry or is read to its end.
    async fn refill(&mut self, view: &View, which: &[usize]) -> Result<()> {
        let unread = |c: &Self, i: usize| {
            c.sources.get(i).is_some_and(|s| s.buf.is_empty())
                && c.slices.get(i).is_some_and(|s| s.read < s.len)
        };
        let mut todo: Vec<usize> = which.iter().copied().filter(|&i| unread(self, i)).collect();
        while !todo.is_empty() {
            let read = view
                .read_slices(self.dir, &self.kinds, &mut self.slices, &todo, self.batch)
                .await?;
            self.batch = self.batch.saturating_mul(2).min(MAX_BATCH);
            for (&i, entries) in todo.iter().zip(read) {
                let src = self
                    .sources
                    .get_mut(i)
                    .ok_or_else(|| NormaError::corrupt("adjacency source out of range"))?;
                for (eid, e) in entries {
                    let key = view
                        .pack()
                        .graph_priority_key(&view.priority_input(eid, &e));
                    if src
                        .last
                        .as_ref()
                        .is_some_and(|(k, id)| (k, id) >= (&key, &eid))
                    {
                        return Err(NormaError::corrupt(
                            "graph slice is not stored in priority order",
                        ));
                    }
                    src.last = Some((key.clone(), eid));
                    src.buf.push_back((key, eid, e));
                }
            }
            todo.retain(|&i| unread(self, i));
        }
        Ok(())
    }
}
