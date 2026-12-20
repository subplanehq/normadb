//! Adjacency reads: merged, priority-ordered graph slices of a node and
//! the nodes redirected to it.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap};
use std::ops::Range;

use futures::{StreamExt, TryStreamExt};
use normadb_pack::model::Direction;
use normadb_pack::{GraphPriorityInput, GraphPriorityKey};
use normadb_sidecar::{FetchedRanges, GraphEntry, PageSet};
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
            let sources = if v.is_empty() {
                Vec::new()
            } else {
                v.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)));
                vec![(0, v)]
            };
            return Ok(AdjCursor::new(sources));
        }
        let members = self.redirects.members(survivor);
        let decoded = self
            .index_adjacency(&members, dir, kinds, || format!("node {survivor}"))
            .await?;
        let mut sources = Vec::with_capacity(decoded.len());
        for (si, _, entries) in decoded {
            let mut v = Vec::with_capacity(entries.len());
            for (eid, e) in entries {
                let input = self.priority_input(eid, &e);
                v.push((self.pack().graph_priority_key(&input), eid, e));
            }
            v.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)));
            sources.push((si, v));
        }
        Ok(AdjCursor::new(sources))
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
        let decoded = self
            .index_adjacency(&members, dir, kinds, || {
                "the nodes of an endpoint filter".to_owned()
            })
            .await?;
        let mut out = BTreeMap::new();
        for (_, member, entries) in decoded {
            let near = self.redirects.resolve(member);
            for (id, e) in entries {
                out.insert(id, EdgeHead::of_entry(id, &e, near, dir));
            }
        }
        Ok(out)
    }

    /// The untombstoned graph entries of `members` along `dir`, for edge
    /// kinds `kinds` (all when `None`), with their edge IDs, grouped by
    /// segment and member. `subject` names the nodes when the
    /// reconstruction entry limit stops the read.
    async fn index_adjacency(
        &self,
        members: &[NodeId],
        dir: Direction,
        kinds: Option<&BTreeSet<u16>>,
        subject: impl Fn() -> String,
    ) -> Result<Vec<(usize, NodeId, Vec<(EdgeId, GraphEntry)>)>> {
        self.commit.ensure_graph(dir).await?;
        self.commit.mention_index().await?;
        let kind_list: Vec<u16> = kinds
            .map(|k| k.iter().copied().collect())
            .unwrap_or_default();
        let fetched = self.fetch_adjacency(dir, members, &kind_list).await?;
        let mut decoded: Vec<(usize, NodeId, Vec<GraphEntry>)> = Vec::new();
        let mut examined = 0usize;
        for (si, s) in self.commit.segments.iter().enumerate() {
            let g = s
                .graph_loaded(dir)
                .ok_or_else(|| NormaError::corrupt("graph sidecar not loaded"))?;
            let fetched = fetched.get(&si).unwrap_or(&NO_RANGES);
            for &n in members {
                if !g.may_contain_node(n) {
                    continue;
                }
                let len = g.node_len(n);
                if self.entry_limit {
                    examined += len;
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
                let mut v = Vec::with_capacity(len);
                for e in g.node_entries(n, &kind_list, fetched)? {
                    if !s.patch.tombstones.contains(e.edge_ord) {
                        v.push(e);
                    }
                }
                if !v.is_empty() {
                    decoded.push((si, n, v));
                }
            }
        }
        let pages = self.adjacency_eid_pages(&decoded).await?;
        let mut out = Vec::with_capacity(decoded.len());
        for (si, n, entries) in decoded {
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
            out.push((si, n, v));
        }
        Ok(out)
    }

    async fn adjacency_eid_pages(
        &self,
        decoded: &[(usize, NodeId, Vec<GraphEntry>)],
    ) -> Result<BTreeMap<usize, PageSet>> {
        let mut ords: BTreeMap<usize, Vec<EdgeOrd>> = BTreeMap::new();
        for (si, _, entries) in decoded {
            if self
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

    /// Range-reads, per segment, the `ents` slices [`View::adjacency`]
    /// decodes for `members` in direction `dir` (only the runs of `kinds`
    /// when a node has a skip table), every segment at once. Planning stops
    /// where the reconstruction entry limit would, so a read the limit ends
    /// fetches no more than it decodes.
    async fn fetch_adjacency(
        &self,
        dir: Direction,
        members: &[NodeId],
        kinds: &[u16],
    ) -> Result<BTreeMap<usize, FetchedRanges>> {
        let name = match dir {
            Direction::Out => "graph.out",
            Direction::In => "graph.in",
        };
        let mut plan: Vec<(usize, Vec<Range<u64>>)> = Vec::new();
        let mut examined = 0usize;
        'plan: for (si, s) in self.commit.segments.iter().enumerate() {
            let Some(g) = s.graph_loaded(dir) else {
                continue;
            };
            let mut ranges = Vec::new();
            for &n in members {
                if !g.may_contain_node(n) {
                    continue;
                }
                if self.entry_limit {
                    examined += g.node_len(n);
                    if examined > RECONSTRUCTION_MAX_ENTRIES {
                        if !ranges.is_empty() {
                            plan.push((si, ranges));
                        }
                        break 'plan;
                    }
                }
                ranges.extend(g.node_fetch_ranges(n, kinds)?);
            }
            if !ranges.is_empty() {
                plan.push((si, ranges));
            }
        }
        let commit = &self.commit;
        let limit = &self.fetch_limit;
        let mut reads = Vec::with_capacity(plan.len());
        for (si, ranges) in plan {
            reads.push(async move {
                let f = commit.fetch_ranges(si, name, ranges, limit).await?;
                Ok::<_, NormaError>((si, f))
            });
        }
        futures::stream::iter(reads)
            .buffer_unordered(GRAPH_FETCH_CONCURRENCY)
            .try_collect()
            .await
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

/// The sorted entries of one adjacency slice.
type AdjSource = (usize, Vec<(GraphPriorityKey, EdgeId, GraphEntry)>);

/// An owned k-way merge of adjacency slices in
/// `(pack priority tuple, edge_id)` order (spec 09 §3).
pub(crate) struct AdjCursor {
    sources: Vec<AdjSource>,
    pos: Vec<usize>,
    heap: BinaryHeap<Reverse<(GraphPriorityKey, EdgeId, usize)>>,
    yielded: BTreeSet<EdgeId>,
}

impl AdjCursor {
    fn new(sources: Vec<AdjSource>) -> Self {
        let mut heap = BinaryHeap::new();
        for (i, (_, v)) in sources.iter().enumerate() {
            if let Some((k, e, _)) = v.first() {
                heap.push(Reverse((k.clone(), *e, i)));
            }
        }
        Self {
            pos: vec![0; sources.len()],
            sources,
            heap,
            yielded: BTreeSet::new(),
        }
    }

    /// The next entry, with its edge ID.
    ///
    /// An edge re-indexed in a later segment (an overlay's) is returned
    /// once, at its first position.
    pub(crate) fn next_entry(&mut self) -> Option<(EdgeId, GraphEntry)> {
        loop {
            let Reverse((_, eid, i)) = self.heap.pop()?;
            let (Some((_, v)), Some(pos)) = (self.sources.get(i), self.pos.get_mut(i)) else {
                continue;
            };
            let Some(&(_, _, entry)) = v.get(*pos) else {
                continue;
            };
            *pos += 1;
            if let Some((k, e, _)) = v.get(*pos) {
                self.heap.push(Reverse((k.clone(), *e, i)));
            }
            if self.yielded.insert(eid) {
                return Some((eid, entry));
            }
        }
    }
}
