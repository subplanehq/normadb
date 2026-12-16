//! The graph sidecars (spec 04 §6, kind 4): `graph.out` (edges by source
//! node) and `graph.in` (edges by target node).
//!
//! | Section | Content |
//! |---|---|
//! | `nodes` | `u32[M]`: sorted node IDs that have adjacency in this file |
//! | `offs` | `u64[M+1]`: entry offsets (in entries) |
//! | `ents` | entries, 40 bytes each |
//! | `skip` | run tables for high-degree nodes |
//! | `nfilt` | Bloom filter over `nodes` |
//! | `ment` | `graph.out` only: `(mention_id: u64, EdgeOrd: u32)[]` sorted |
//!
//! Entries of a node are sorted by the pack's priority tuple, then by
//! `edge_ord` ascending, so the controlling entries of any node are a prefix
//! of its slice. [`GraphMerge`] merges slices of several segments in
//! `(priority, edge_id)` order, skipping tombstoned entries, bounded by the
//! number of entries requested.

use std::cmp::{Ordering, Reverse};
use std::collections::{BTreeMap, BinaryHeap};
use std::ops::Range;

use bytes::Bytes;
use normadb_arith::bloom::BloomFilter;
use normadb_pack::{DomainPack, GraphPriorityInput, GraphPriorityKey};
use normadb_types::{
    edge_covers, Assertion, Day, EdgeId, EdgeOrd, Lifecycle, MentionId, NodeId, Result,
};
use roaring::RoaringBitmap;

use crate::container::{ContainerParams, NrmxReader, NrmxWriter, SidecarKind};
use crate::lazy::{FetchedRanges, NrmxSections, Section};
use crate::le::{
    check_sorted, corrupt, element_count, expect_len, invalid, partition_point, rd_i32, rd_u16,
    rd_u32, rd_u64, to_u32, to_u64, u32_at, u32s, u64_at, u64_to_usize, u64s, ux,
};
use crate::rows::RowsSidecar;

/// Size of a graph entry (spec 04 §6).
pub const ENTRY_LEN: usize = 40;
/// Alias of [`ENTRY_LEN`].
pub const ENTRY_SIZE: usize = ENTRY_LEN;
/// Minimum slice length for a skip table.
pub const SKIP_MIN_ENTRIES: usize = 1024;
/// Maximum number of runs in a skip table.
pub const SKIP_MAX_RUNS: usize = 256;
/// Size of one encoded skip run.
const SKIP_RUN_LEN: usize = 12;

/// Which of the two graph files.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub enum GraphDirection {
    /// `graph.out`: edges by source node.
    Out,
    /// `graph.in`: edges by target node.
    In,
}

/// One indexed edge, with the state it is indexed at.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct GraphEdgeInput {
    /// The permanent edge ID.
    pub edge_id: EdgeId,
    /// The source node.
    pub src: NodeId,
    /// The target node; `None` when the target is an unresolved mention.
    pub dst: Option<NodeId>,
    /// The mention, when the target is given as a mention.
    pub mention_id: Option<MentionId>,
    /// Start of validity.
    pub valid_from: Day,
    /// End of validity.
    pub valid_to: Day,
    /// The edge's assertion day ([`Assertion::UNKNOWN`] when unknown).
    pub asserted_at: Assertion,
    /// The assertion day of the edge's end ([`Assertion::UNKNOWN`] when the
    /// end has none).
    pub end_asserted_at: Assertion,
    /// ACL set.
    pub acl_set_id: u32,
    /// Flags.
    pub flags: u32,
    /// Edge kind `id`.
    pub kind: u16,
    /// Severity.
    pub severity: u8,
    /// Lifecycle state.
    pub lifecycle: Lifecycle,
    /// Tier rank (0 if none).
    pub tier_rank: u8,
    /// Authority level of the source node's kind.
    pub src_authority: u16,
    /// Authority level of the target node's kind (ignored when unresolved).
    pub dst_authority: u16,
}

/// A decoded 40-byte graph entry (spec 04 §6):
///
/// ```text
/// 0   4   neighbour        4   4   edge_ord
/// 8   4   valid_from       12  4   valid_to
/// 16  4   asserted_at      20  4   end_asserted_at   (i32::MIN if unknown)
/// 24  4   acl_set_id       28  4   flags
/// 32  2   kind             34  2   authority
/// 36  1   severity         37  1   lifecycle
/// 38  1   tier             39  1   reserved (0)
/// ```
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct GraphEntry {
    /// `NodeId` of the other endpoint, 0 if unresolved.
    pub neighbour: u32,
    /// The edge's `EdgeOrd`.
    pub edge_ord: u32,
    /// Start of validity.
    pub valid_from: Day,
    /// End of validity.
    pub valid_to: Day,
    /// The edge's assertion day.
    pub asserted_at: Assertion,
    /// The assertion day of the edge's end, if any.
    pub end_asserted_at: Assertion,
    /// ACL set.
    pub acl_set_id: u32,
    /// Flags.
    pub flags: u32,
    /// Edge kind `id`.
    pub kind: u16,
    /// Authority level of the neighbour's node kind (0 if unresolved).
    pub authority: u16,
    /// Severity.
    pub severity: u8,
    /// Lifecycle code.
    pub lifecycle: u8,
    /// Tier rank.
    pub tier: u8,
}

impl GraphEntry {
    /// Encodes the entry.
    #[must_use]
    #[inline]
    pub fn encode(&self) -> [u8; ENTRY_LEN] {
        let mut b = [0u8; ENTRY_LEN];
        b[0..4].copy_from_slice(&self.neighbour.to_le_bytes());
        b[4..8].copy_from_slice(&self.edge_ord.to_le_bytes());
        b[8..12].copy_from_slice(&self.valid_from.0.to_le_bytes());
        b[12..16].copy_from_slice(&self.valid_to.0.to_le_bytes());
        b[16..20].copy_from_slice(&self.asserted_at.raw().to_le_bytes());
        b[20..24].copy_from_slice(&self.end_asserted_at.raw().to_le_bytes());
        b[24..28].copy_from_slice(&self.acl_set_id.to_le_bytes());
        b[28..32].copy_from_slice(&self.flags.to_le_bytes());
        b[32..34].copy_from_slice(&self.kind.to_le_bytes());
        b[34..36].copy_from_slice(&self.authority.to_le_bytes());
        b[36] = self.severity;
        b[37] = self.lifecycle;
        b[38] = self.tier;
        b
    }

    /// Decodes the 40 bytes at the start of `b`.
    ///
    /// # Panics
    ///
    /// Panics if `b` is shorter than [`ENTRY_LEN`]; use
    /// [`Self::decode_array`] or [`Self::try_decode`] to avoid the check.
    #[must_use]
    #[inline]
    #[track_caller]
    pub fn decode(b: &[u8]) -> Self {
        match b.first_chunk::<ENTRY_LEN>() {
            Some(a) => Self::decode_array(a),
            None => entry_too_short(b.len()),
        }
    }

    /// Decodes the 40 bytes at the start of `b`, or `None` when `b` is
    /// shorter than [`ENTRY_LEN`].
    #[must_use]
    #[inline]
    pub fn try_decode(b: &[u8]) -> Option<Self> {
        b.first_chunk::<ENTRY_LEN>().map(Self::decode_array)
    }

    /// Decodes one encoded entry. The fixed-size array lets every field
    /// read compile without a bounds check.
    #[must_use]
    #[inline]
    pub fn decode_array(a: &[u8; ENTRY_LEN]) -> Self {
        let b: &[u8] = a;
        Self {
            neighbour: rd_u32(b, 0),
            edge_ord: rd_u32(b, 4),
            valid_from: Day(rd_i32(b, 8)),
            valid_to: Day(rd_i32(b, 12)),
            asserted_at: Assertion::from_raw(rd_i32(b, 16)),
            end_asserted_at: Assertion::from_raw(rd_i32(b, 20)),
            acl_set_id: rd_u32(b, 24),
            flags: rd_u32(b, 28),
            kind: rd_u16(b, 32),
            authority: rd_u16(b, 34),
            severity: a[36],
            lifecycle: a[37],
            tier: a[38],
        }
    }

    /// Whether the edge covers `(day, cutoff)` (spec 01 §5.8):
    /// [`normadb_types::edge_covers`] over the entry's fields.
    #[must_use]
    #[inline]
    pub fn covers(&self, day: Day, cutoff: Option<Day>) -> bool {
        edge_covers(
            self.valid_from,
            self.valid_to,
            self.asserted_at,
            self.end_asserted_at,
            day,
            cutoff,
        )
    }

    /// The neighbour, `None` if unresolved.
    #[must_use]
    #[inline]
    pub fn neighbour_id(&self) -> Option<NodeId> {
        NodeId::new(self.neighbour)
    }

    /// The edge ordinal.
    #[must_use]
    #[inline]
    pub fn edge_ord(&self) -> EdgeOrd {
        EdgeOrd::new(self.edge_ord)
    }

    /// The lifecycle state (validated when the sidecar is opened).
    #[must_use]
    #[inline]
    pub fn lifecycle_state(&self) -> Lifecycle {
        Lifecycle::from_u8(self.lifecycle).unwrap_or(Lifecycle::Proposed)
    }

    /// The fields the priority tuple reads.
    #[must_use]
    #[inline]
    pub fn priority_input(&self) -> GraphPriorityInput {
        GraphPriorityInput {
            kind_id: self.kind,
            lifecycle: self.lifecycle_state(),
            tier_rank: self.tier,
            severity: self.severity,
            authority: self.authority,
            valid_from: self.valid_from,
            asserted_at: self.asserted_at,
        }
    }
}

/// The out-of-bounds arm of [`GraphEntry::decode`]: a caller bug.
#[cold]
#[inline(never)]
#[track_caller]
#[expect(
    clippy::panic,
    reason = "caller bug: the documented `# Panics` arm of `GraphEntry::decode`"
)]
fn entry_too_short(len: usize) -> ! {
    panic!("GraphEntry::decode needs {ENTRY_LEN} bytes, got {len}")
}

/// A `chunks_exact(ENTRY_LEN)` chunk as a fixed-size array.
#[inline]
fn entry_array(c: &[u8]) -> &[u8; ENTRY_LEN] {
    c.first_chunk().unwrap_or(&[0; ENTRY_LEN])
}

fn entry_for(e: &GraphEdgeInput, edge_ord: u32, dir: GraphDirection) -> GraphEntry {
    let (neighbour, authority) = match dir {
        GraphDirection::Out => match e.dst {
            Some(d) => (d.get(), e.dst_authority),
            None => (0, 0),
        },
        GraphDirection::In => (e.src.get(), e.src_authority),
    };
    GraphEntry {
        neighbour,
        edge_ord,
        valid_from: e.valid_from,
        valid_to: e.valid_to,
        asserted_at: e.asserted_at,
        end_asserted_at: e.end_asserted_at,
        acl_set_id: e.acl_set_id,
        flags: e.flags,
        kind: e.kind,
        authority,
        severity: e.severity,
        lifecycle: e.lifecycle.as_u8(),
        tier: e.tier_rank,
    }
}

/// The two files of a segment's graph index.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GraphFiles {
    /// `graph.out.nrmx`.
    pub out: Vec<u8>,
    /// `graph.in.nrmx`.
    pub inbound: Vec<u8>,
}

/// Builds both graph files from the edges the segment indexes (any order).
///
/// # Errors
///
/// As [`build_graph_direction`].
pub fn build_graph(
    pack: &DomainPack,
    params: ContainerParams,
    edges: &[GraphEdgeInput],
) -> Result<GraphFiles> {
    Ok(GraphFiles {
        out: build_graph_direction(pack, params, edges, GraphDirection::Out)?,
        inbound: build_graph_direction(pack, params, edges, GraphDirection::In)?,
    })
}

/// Builds one graph file.
///
/// # Errors
///
/// `invalid_request` when an `edge_id` repeats, an edge has neither a target node nor a mention, an assertion day is `DAY_MAX`, or a count exceeds `u32`.
pub fn build_graph_direction(
    pack: &DomainPack,
    params: ContainerParams,
    edges: &[GraphEdgeInput],
    dir: GraphDirection,
) -> Result<Vec<u8>> {
    let mut order: Vec<usize> = (0..edges.len()).collect();
    order.sort_unstable_by_key(|&i| edges[i].edge_id);
    if order
        .windows(2)
        .any(|w| edges[w[0]].edge_id == edges[w[1]].edge_id)
    {
        return Err(invalid("duplicate edge_id in graph input"));
    }
    to_u32(edges.len(), "edge count")?;

    let mut by_node: BTreeMap<u32, Vec<GraphEntry>> = BTreeMap::new();
    let mut ment: Vec<(u64, u32)> = Vec::new();
    for (ord, &i) in order.iter().enumerate() {
        let e = &edges[i];
        if e.dst.is_none() && e.mention_id.is_none() {
            return Err(invalid("an edge without a target node must have a mention"));
        }
        if !e.asserted_at.is_valid() || !e.end_asserted_at.is_valid() {
            return Err(invalid("edge assertion day is DAY_MAX"));
        }
        let ord = to_u32(ord, "edge ordinal")?;
        let node = match dir {
            GraphDirection::Out => Some(e.src.get()),
            GraphDirection::In => e.dst.map(NodeId::get),
        };
        if let Some(node) = node {
            by_node
                .entry(node)
                .or_default()
                .push(entry_for(e, ord, dir));
        }
        if dir == GraphDirection::Out {
            if let Some(m) = e.mention_id {
                ment.push((m.get(), ord));
            }
        }
    }
    ment.sort_unstable();

    let mut nodes = Vec::with_capacity(by_node.len());
    let mut offs = Vec::with_capacity(by_node.len() + 1);
    let mut ents = Vec::with_capacity(edges.len() * ENTRY_LEN);
    let mut skip = Vec::new();
    let mut nfilt = BloomFilter::with_capacity(to_u64(by_node.len()))?;
    let mut count = 0u64;
    for (node_index, (node, mut list)) in by_node.into_iter().enumerate() {
        list.sort_by(|a, b| {
            pack.compare_graph_entries(
                &a.priority_input(),
                a.edge_ord,
                &b.priority_input(),
                b.edge_ord,
            )
        });
        nodes.push(node);
        offs.push(count);
        nfilt.insert_u32(node);
        if list.len() >= SKIP_MIN_ENTRIES {
            let runs = runs_of(&list);
            if runs.len() <= SKIP_MAX_RUNS {
                skip.extend_from_slice(&to_u32(node_index, "node index")?.to_le_bytes());
                skip.extend_from_slice(&to_u32(runs.len(), "run count")?.to_le_bytes());
                for r in &runs {
                    skip.extend_from_slice(&r.kind.to_le_bytes());
                    skip.push(r.lifecycle);
                    skip.push(0);
                    skip.extend_from_slice(&r.first.to_le_bytes());
                    skip.extend_from_slice(&r.count.to_le_bytes());
                }
            }
        }
        for e in &list {
            ents.extend_from_slice(&e.encode());
        }
        count += to_u64(list.len());
    }
    offs.push(count);

    let mut ment_bytes = Vec::with_capacity(ment.len() * 12);
    for (m, o) in &ment {
        ment_bytes.extend_from_slice(&m.to_le_bytes());
        ment_bytes.extend_from_slice(&o.to_le_bytes());
    }

    let mut w = NrmxWriter::new(SidecarKind::Graph, params);
    w.section("nodes", u32s(&nodes))?;
    w.section("offs", u64s(&offs))?;
    w.section("ents", ents)?;
    w.section("skip", skip)?;
    w.section("nfilt", nfilt.into_bytes())?;
    w.section("ment", ment_bytes)?;
    w.finish()
}

/// A maximal run of equal `(kind, lifecycle)` in a slice.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct SkipRun {
    /// Edge kind `id`.
    pub kind: u16,
    /// Lifecycle code.
    pub lifecycle: u8,
    /// First entry of the run, relative to the slice.
    pub first: u32,
    /// Number of entries.
    pub count: u32,
}

fn runs_of(list: &[GraphEntry]) -> Vec<SkipRun> {
    let mut runs: Vec<SkipRun> = Vec::new();
    for (i, e) in list.iter().enumerate() {
        match runs.last_mut() {
            Some(r) if r.kind == e.kind && r.lifecycle == e.lifecycle => r.count += 1,
            _ => runs.push(SkipRun {
                kind: e.kind,
                lifecycle: e.lifecycle,
                first: u32::try_from(i).unwrap_or(u32::MAX),
                count: 1,
            }),
        }
    }
    runs
}

/// A node's adjacency slice in one file, read in place.
#[derive(Copy, Clone, Debug, Default)]
pub struct GraphSlice<'a> {
    bytes: &'a [u8],
}

impl<'a> GraphSlice<'a> {
    /// The number of entries.
    #[must_use]
    #[inline]
    pub fn len(&self) -> usize {
        self.bytes.len() / ENTRY_LEN
    }

    /// True if empty.
    #[must_use]
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }

    /// Entry `i`.
    #[must_use]
    #[inline]
    pub fn get(&self, i: usize) -> Option<GraphEntry> {
        GraphEntry::try_decode(self.bytes.get(i.checked_mul(ENTRY_LEN)?..)?)
    }

    /// The entries `range` of the slice.
    #[must_use]
    #[inline]
    pub fn sub(&self, start: usize, end: usize) -> Self {
        let end = end.min(self.len());
        let start = start.min(end);
        GraphSlice {
            bytes: self
                .bytes
                .get(start * ENTRY_LEN..end * ENTRY_LEN)
                .unwrap_or_default(),
        }
    }

    /// The raw bytes.
    #[must_use]
    #[inline]
    pub fn as_bytes(&self) -> &'a [u8] {
        self.bytes
    }

    /// Iterates over the entries in slice order.
    #[inline]
    #[must_use]
    pub fn iter(&self) -> impl ExactSizeIterator<Item = GraphEntry> + 'a {
        self.bytes
            .chunks_exact(ENTRY_LEN)
            .map(|c| GraphEntry::decode_array(entry_array(c)))
    }
}

fn entry_bytes(range: Range<usize>) -> Result<Range<usize>> {
    match (
        range.start.checked_mul(ENTRY_LEN),
        range.end.checked_mul(ENTRY_LEN),
    ) {
        (Some(a), Some(b)) if a <= b => Ok(a..b),
        _ => Err(corrupt("graph entry range out of bounds")),
    }
}

/// Checks every encoded entry of `ents` (a whole number of entries): the
/// reserved byte, the lifecycle code and the assertion days.
fn check_entries(ents: &[u8]) -> Result<()> {
    for c in ents.chunks_exact(ENTRY_LEN) {
        if c[39] != 0 || c[37] > 3 {
            return Err(corrupt("graph entry with a bad lifecycle or reserved byte"));
        }
        if rd_i32(c, 16) == i32::MAX || rd_i32(c, 20) == i32::MAX {
            return Err(corrupt("graph entry with a DAY_MAX assertion day"));
        }
    }
    Ok(())
}

/// The resident part of a graph file: every section but `ents`, validated.
/// Shared by [`GraphSidecar`] (whole file) and [`LazyGraphSidecar`] (`ents`
/// range-read).
#[derive(Clone, Debug)]
struct GraphIndex {
    m: usize,
    /// Entries in `ents`.
    n: usize,
    nodes: Bytes,
    offs: Bytes,
    skip: Bytes,
    /// `(node_index, byte offset of its runs in skip, run_count)`.
    skip_index: Vec<(u32, usize, u32)>,
    nfilt: BloomFilter,
    ment: Bytes,
}

impl GraphIndex {
    /// Validates every section but `ents`, of which only the length (and,
    /// when given, every entry) is checked.
    fn validate(
        nodes: Bytes,
        offs: Bytes,
        ents_len: usize,
        ents: Option<&[u8]>,
        skip: Bytes,
        nfilt: &[u8],
        ment: Bytes,
    ) -> Result<Self> {
        let m = element_count(&nodes, 4, "nodes")?;
        check_sorted(m, true, |i| u32_at(&nodes, i), "nodes")?;
        if m > 0 && u32_at(&nodes, 0) == 0 {
            return Err(corrupt("node ID 0 in graph nodes"));
        }
        expect_len(&offs, 8, m + 1, "offs")?;
        check_sorted(m + 1, false, |i| u64_at(&offs, i), "offs")?;
        if !ents_len.is_multiple_of(ENTRY_LEN) {
            return Err(corrupt(format!(
                "section `ents` has {ents_len} bytes, not a multiple of {ENTRY_LEN}"
            )));
        }
        let n = ents_len / ENTRY_LEN;
        if u64_at(&offs, 0) != 0 || u64_to_usize(u64_at(&offs, m))? != n {
            return Err(corrupt("graph offsets do not cover the entries"));
        }
        if let Some(ents) = ents {
            check_entries(ents)?;
        }
        let mut skip_index = Vec::new();
        let mut pos = 0usize;
        while pos < skip.len() {
            if pos + 8 > skip.len() {
                return Err(corrupt("skip table truncated"));
            }
            let node_index = rd_u32(&skip, pos);
            let runs = rd_u32(&skip, pos + 4);
            let body = pos + 8;
            let end = ux(runs)
                .checked_mul(SKIP_RUN_LEN)
                .and_then(|l| l.checked_add(body))
                .unwrap_or(usize::MAX);
            if end > skip.len() || ux(node_index) >= m {
                return Err(corrupt("skip table record out of bounds"));
            }
            if skip_index
                .last()
                .is_some_and(|l: &(u32, usize, u32)| l.0 >= node_index)
            {
                return Err(corrupt("skip table records are not sorted"));
            }
            skip_index.push((node_index, body, runs));
            pos = end;
        }
        let nfilt = BloomFilter::from_bytes(nfilt)?;
        let k = element_count(&ment, 12, "ment")?;
        check_sorted(
            k,
            false,
            |i| (rd_u64(&ment, i * 12), rd_u32(&ment, i * 12 + 8)),
            "ment",
        )?;
        Ok(Self {
            m,
            n,
            nodes,
            offs,
            skip,
            skip_index,
            nfilt,
            ment,
        })
    }

    #[inline]
    fn node_at(&self, node_index: usize) -> Option<NodeId> {
        (node_index < self.m)
            .then(|| NodeId::new(u32_at(&self.nodes, node_index)))
            .flatten()
    }

    #[inline]
    fn may_contain_node(&self, nid: NodeId) -> bool {
        self.nfilt.may_contain_u32(nid.get())
    }

    fn node_index(&self, nid: NodeId) -> Option<usize> {
        if !self.may_contain_node(nid) {
            return None;
        }
        let k = nid.get();
        let i = partition_point(self.m, |i| u32_at(&self.nodes, i) < k);
        (i < self.m && u32_at(&self.nodes, i) == k).then_some(i)
    }

    /// The node's slice as a byte range of `ents`. Offsets were validated
    /// against the entry count on open; a logic error yields an empty range.
    #[inline]
    fn slice_range(&self, node_index: usize) -> std::ops::Range<usize> {
        let a = usize::try_from(u64_at(&self.offs, node_index)).unwrap_or(0);
        let b = usize::try_from(u64_at(&self.offs, node_index + 1)).unwrap_or(0);
        match (a.checked_mul(ENTRY_LEN), b.checked_mul(ENTRY_LEN)) {
            (Some(a), Some(b)) if a <= b => a..b,
            _ => 0..0,
        }
    }

    /// The skip runs of the node at `node_index`, read in place.
    fn skip_runs_at(
        &self,
        node_index: usize,
    ) -> Option<impl ExactSizeIterator<Item = SkipRun> + '_> {
        let ni = u32::try_from(node_index).ok()?;
        let k = self.skip_index.binary_search_by_key(&ni, |x| x.0).ok()?;
        let &(_, body, runs) = self.skip_index.get(k)?;
        let table = self
            .skip
            .get(body..body.checked_add(ux(runs).checked_mul(SKIP_RUN_LEN)?)?)?;
        Some(table.chunks_exact(SKIP_RUN_LEN).map(|c| SkipRun {
            kind: rd_u16(c, 0),
            lifecycle: c[2],
            first: rd_u32(c, 4),
            count: rd_u32(c, 8),
        }))
    }

    /// The byte ranges of `ents` holding the node's entries that pass the
    /// kind and lifecycle filters (empty lists admit everything), in slice
    /// order, and whether each entry must still be filtered. With a skip
    /// table, the ranges are the matching runs (already filtered); without
    /// one, the whole slice.
    fn filtered_ranges(
        &self,
        node_index: usize,
        kinds: &[u16],
        lifecycles: &[Lifecycle],
    ) -> (Vec<std::ops::Range<usize>>, bool) {
        let slice = self.slice_range(node_index);
        let kind_ok = |k: u16| kinds.is_empty() || kinds.contains(&k);
        let life_ok = |l: u8| lifecycles.is_empty() || lifecycles.iter().any(|x| x.as_u8() == l);
        if let Some(runs) = self.skip_runs_at(node_index) {
            let len = slice.len() / ENTRY_LEN;
            let ranges = runs
                .filter(|r| kind_ok(r.kind) && life_ok(r.lifecycle))
                .map(|r| {
                    let first = ux(r.first);
                    let end = first.saturating_add(ux(r.count)).min(len);
                    let start = first.min(end);
                    slice.start + start * ENTRY_LEN..slice.start + end * ENTRY_LEN
                })
                .collect();
            return (ranges, false);
        }
        (vec![slice], true)
    }

    fn mention_edges(&self, mention: MentionId) -> Vec<EdgeOrd> {
        let n = self.ment.len() / 12;
        let k = mention.get();
        let lo = partition_point(n, |i| rd_u64(&self.ment, i * 12) < k);
        self.ment
            .get(lo * 12..)
            .unwrap_or_default()
            .chunks_exact(12)
            .take_while(|c| rd_u64(c, 0) == k)
            .map(|c| EdgeOrd::new(rd_u32(c, 8)))
            .collect()
    }
}

/// A validated graph file.
#[derive(Clone, Debug)]
pub struct GraphSidecar {
    idx: GraphIndex,
    ents: Bytes,
}

impl GraphSidecar {
    /// Opens and validates a whole file.
    ///
    /// # Errors
    ///
    /// `corrupt` when `bytes` is not a valid container of this kind or any section fails validation.
    pub fn open(bytes: impl Into<Bytes>) -> Result<Self> {
        Self::from_reader(&NrmxReader::open(bytes)?)
    }

    /// Validates the sections of an opened container.
    ///
    /// # Errors
    ///
    /// `corrupt` when the container is of another kind or any section fails validation.
    pub fn from_reader(reader: &NrmxReader) -> Result<Self> {
        reader.expect_kind(SidecarKind::Graph)?;
        let ents = reader.section("ents")?;
        let idx = GraphIndex::validate(
            reader.section("nodes")?,
            reader.section("offs")?,
            ents.len(),
            Some(&ents),
            reader.section("skip")?,
            &reader.section("nfilt")?,
            reader.section("ment")?,
        )?;
        Ok(Self { idx, ents })
    }

    /// `M`: the number of nodes with adjacency.
    #[must_use]
    #[inline]
    pub fn node_count(&self) -> usize {
        self.idx.m
    }

    /// The total number of entries.
    #[must_use]
    #[inline]
    pub fn entry_count(&self) -> usize {
        self.idx.n
    }

    /// The node at a node index.
    #[must_use]
    #[inline]
    pub fn node_at(&self, node_index: usize) -> Option<NodeId> {
        self.idx.node_at(node_index)
    }

    /// False if the node certainly has no adjacency in this file.
    #[must_use]
    #[inline]
    pub fn may_contain_node(&self, nid: NodeId) -> bool {
        self.idx.may_contain_node(nid)
    }

    /// The index of a node in `nodes`.
    #[must_use]
    pub fn node_index(&self, nid: NodeId) -> Option<usize> {
        self.idx.node_index(nid)
    }

    #[inline]
    fn slice_at(&self, node_index: usize) -> GraphSlice<'_> {
        GraphSlice {
            bytes: self
                .ents
                .get(self.idx.slice_range(node_index))
                .unwrap_or_default(),
        }
    }

    /// The node's slice, in priority order (empty if the node is absent).
    #[must_use]
    #[inline]
    pub fn node_entries(&self, nid: NodeId) -> GraphSlice<'_> {
        self.node_index(nid)
            .map(|i| self.slice_at(i))
            .unwrap_or_default()
    }

    /// The skip runs of a node, if it has a skip table.
    #[inline]
    #[must_use]
    pub fn skip_runs(&self, nid: NodeId) -> Option<Vec<SkipRun>> {
        self.idx
            .skip_runs_at(self.node_index(nid)?)
            .map(Iterator::collect)
    }

    /// The node's entries whose kind is in `kinds` and lifecycle is in
    /// `lifecycles`, in slice order. An empty filter list admits everything.
    /// Uses the skip table when the node has one.
    pub fn node_entries_filtered(
        &self,
        nid: NodeId,
        kinds: &[u16],
        lifecycles: &[Lifecycle],
    ) -> Vec<GraphEntry> {
        let Some(ni) = self.node_index(nid) else {
            return Vec::new();
        };
        let (ranges, filter) = self.idx.filtered_ranges(ni, kinds, lifecycles);
        let mut out = Vec::new();
        for r in ranges {
            let slice = GraphSlice {
                bytes: self.ents.get(r).unwrap_or_default(),
            };
            push_filtered(&mut out, slice, filter, kinds, lifecycles);
        }
        out
    }

    /// The `EdgeOrd`s of edges whose target is the mention (`graph.out`).
    #[must_use]
    pub fn mention_edges(&self, mention: MentionId) -> Vec<EdgeOrd> {
        self.idx.mention_edges(mention)
    }
}

/// Appends the entries of `slice` to `out`, keeping only those that pass
/// the filters when `filter` is set.
fn push_filtered(
    out: &mut Vec<GraphEntry>,
    slice: GraphSlice<'_>,
    filter: bool,
    kinds: &[u16],
    lifecycles: &[Lifecycle],
) {
    if filter {
        let kind_ok = |k: u16| kinds.is_empty() || kinds.contains(&k);
        let life_ok = |l: u8| lifecycles.is_empty() || lifecycles.iter().any(|x| x.as_u8() == l);
        out.extend(
            slice
                .iter()
                .filter(|e| kind_ok(e.kind) && life_ok(e.lifecycle)),
        );
    } else {
        out.extend(slice.iter());
    }
}

/// A graph file whose `ents` section may stay in the file
/// ([`crate::lazy`]): `nodes`, `offs`, `skip`, `nfilt` and `ment` are
/// resident, and reading a node range-reads only its slice of `ents` (or,
/// filtered by kind with a skip table, only the matching runs).
///
/// A read is two calls: [`Self::node_fetch_ranges`] names the file ranges,
/// then [`Self::node_entries`] decodes them. The entries are exactly those
/// of [`GraphSidecar::node_entries`] (unfiltered) or
/// [`GraphSidecar::node_entries_filtered`].
///
/// Opening validates the resident sections fully, but of a remote `ents`
/// only its length: a malformed entry (a non-zero reserved byte, say) is
/// detected when a read decodes it, and entries no read reaches are never
/// examined. That is safe, as every byte a caller fetches has already been
/// checked against the file's manifest SHA-256 (through per-block
/// digests), so an entry that is never read cannot affect any result.
#[derive(Clone, Debug)]
pub struct LazyGraphSidecar {
    idx: GraphIndex,
    ents: Section,
}

impl LazyGraphSidecar {
    /// A reader over a partially resident container. Every section but
    /// `ents` must be resident; `ents` may be.
    ///
    /// # Errors
    ///
    /// `corrupt` when the container is of another kind, a needed section
    /// is not resident, or any section fails validation.
    pub fn from_sections(s: &NrmxSections) -> Result<Self> {
        s.expect_kind(SidecarKind::Graph)?;
        let ents = s.section("ents")?;
        let resident_ents = match &ents {
            Section::Resident(b) => Some(&b[..]),
            Section::Remote { .. } => None,
        };
        let idx = GraphIndex::validate(
            s.resident("nodes")?,
            s.resident("offs")?,
            ents.len(),
            resident_ents,
            s.resident("skip")?,
            &s.resident("nfilt")?,
            s.resident("ment")?,
        )?;
        Ok(Self { idx, ents })
    }

    /// Opens and validates a whole file, every section resident.
    ///
    /// # Errors
    ///
    /// As [`GraphSidecar::open`].
    pub fn open(bytes: impl Into<Bytes>) -> Result<Self> {
        Self::from_sections(&NrmxSections::open(bytes)?)
    }

    /// `M`: the number of nodes with adjacency.
    #[must_use]
    #[inline]
    pub fn node_count(&self) -> usize {
        self.idx.m
    }

    /// The total number of entries.
    #[must_use]
    #[inline]
    pub fn entry_count(&self) -> usize {
        self.idx.n
    }

    /// False if the node certainly has no adjacency in this file.
    #[must_use]
    #[inline]
    pub fn may_contain_node(&self, nid: NodeId) -> bool {
        self.idx.may_contain_node(nid)
    }

    /// The number of entries in the node's slice (0 if it is absent).
    #[must_use]
    pub fn node_len(&self, nid: NodeId) -> usize {
        self.idx
            .node_index(nid)
            .map_or(0, |i| self.idx.slice_range(i).len() / ENTRY_LEN)
    }

    /// The raw `ment` section: `(mention_id: u64, EdgeOrd: u32)` records,
    /// sorted (`graph.out` only; validated on open).
    #[must_use]
    #[inline]
    pub fn mention_records(&self) -> &Bytes {
        &self.idx.ment
    }

    /// The `EdgeOrd`s of edges whose target is the mention (`graph.out`).
    #[must_use]
    pub fn mention_edges(&self, mention: MentionId) -> Vec<EdgeOrd> {
        self.idx.mention_edges(mention)
    }

    /// The bytes held in memory.
    #[must_use]
    pub fn resident_bytes(&self) -> u64 {
        let i = &self.idx;
        [&i.nodes, &i.offs, &i.skip, &i.ment]
            .iter()
            .map(|b| to_u64(b.len()))
            .sum::<u64>()
            + to_u64(i.nfilt.as_bytes().len())
            + self.ents.resident_len()
    }

    /// The file range holding entries `range` of `ents` (positions over
    /// every node's slice in turn); `None` when `ents` is resident.
    ///
    /// # Errors
    ///
    /// `corrupt` when `range` lies outside `ents`.
    pub fn entries_fetch_range(&self, range: Range<usize>) -> Result<Option<Range<u64>>> {
        self.ents.fetch_range(entry_bytes(range)?)
    }

    /// Entries `range` of `ents`, in file order. A remote `ents` is read
    /// from `fetched` (the range of [`Self::entries_fetch_range`]).
    ///
    /// # Errors
    ///
    /// `corrupt` when `range` lies outside `ents`, was not fetched, or holds
    /// an invalid entry.
    pub fn entries(&self, range: Range<usize>, fetched: &FetchedRanges) -> Result<Vec<GraphEntry>> {
        let bytes = self.ents.get(entry_bytes(range)?, fetched)?;
        if matches!(self.ents, Section::Remote { .. }) {
            check_entries(bytes)?;
        }
        Ok(GraphSlice { bytes }.iter().collect())
    }

    /// The file ranges [`Self::node_entries`] reads for the same arguments.
    /// Empty when `ents` is resident or the node is absent.
    ///
    /// # Errors
    ///
    /// `corrupt` when the node's slice lies outside `ents`.
    pub fn node_fetch_ranges(
        &self,
        nid: NodeId,
        kinds: &[u16],
    ) -> Result<Vec<std::ops::Range<u64>>> {
        let Some(ni) = self.idx.node_index(nid) else {
            return Ok(Vec::new());
        };
        let mut out = Vec::new();
        for r in self.node_ranges(ni, kinds) {
            if let Some(fr) = self.ents.fetch_range(r)? {
                out.push(fr);
            }
        }
        Ok(out)
    }

    /// The byte ranges of `ents` to read: the whole slice unfiltered, the
    /// matching runs (or the whole slice) filtered.
    fn node_ranges(&self, ni: usize, kinds: &[u16]) -> Vec<std::ops::Range<usize>> {
        if kinds.is_empty() {
            vec![self.idx.slice_range(ni)]
        } else {
            self.idx.filtered_ranges(ni, kinds, &[]).0
        }
    }

    /// The node's entries in slice order: every entry when `kinds` is
    /// empty (as [`GraphSidecar::node_entries`]), else those of a kind in
    /// `kinds` (as [`GraphSidecar::node_entries_filtered`] with no
    /// lifecycle filter). A remote `ents` is read from `fetched` (the
    /// ranges of [`Self::node_fetch_ranges`], verified by the caller).
    ///
    /// # Errors
    ///
    /// `corrupt` when a needed range was not fetched, or a fetched entry is
    /// invalid.
    pub fn node_entries(
        &self,
        nid: NodeId,
        kinds: &[u16],
        fetched: &FetchedRanges,
    ) -> Result<Vec<GraphEntry>> {
        let Some(ni) = self.idx.node_index(nid) else {
            return Ok(Vec::new());
        };
        let (ranges, filter) = if kinds.is_empty() {
            (vec![self.idx.slice_range(ni)], false)
        } else {
            self.idx.filtered_ranges(ni, kinds, &[])
        };
        let mut out = Vec::new();
        for r in ranges {
            let bytes = self.ents.get(r, fetched)?;
            if matches!(self.ents, Section::Remote { .. }) {
                check_entries(bytes)?;
            }
            push_filtered(&mut out, GraphSlice { bytes }, filter, kinds, &[]);
        }
        Ok(out)
    }
}

/// Maps an `EdgeOrd` of one segment to its permanent `edge_id`.
pub trait EdgeIdLookup {
    /// The `edge_id` of an ordinal, if it exists.
    fn edge_id_of(&self, ord: EdgeOrd) -> Option<EdgeId>;
}

impl EdgeIdLookup for RowsSidecar {
    fn edge_id_of(&self, ord: EdgeOrd) -> Option<EdgeId> {
        self.edge_id(ord)
    }
}

impl EdgeIdLookup for [EdgeId] {
    fn edge_id_of(&self, ord: EdgeOrd) -> Option<EdgeId> {
        self.get(ord.index()).copied()
    }
}

impl EdgeIdLookup for Vec<EdgeId> {
    fn edge_id_of(&self, ord: EdgeOrd) -> Option<EdgeId> {
        self.get(ord.index()).copied()
    }
}

/// One segment's contribution to a cross-segment read.
#[derive(Copy, Clone)]
pub struct MergeSource<'a> {
    /// The node's slice in this segment.
    pub slice: GraphSlice<'a>,
    /// The segment's `EdgeOrd → edge_id` map (its rows sidecar).
    pub edge_ids: &'a dyn EdgeIdLookup,
    /// The segment's tombstoned `EdgeOrd`s (from its live state patch).
    pub tombstones: Option<&'a RoaringBitmap>,
}

impl std::fmt::Debug for MergeSource<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MergeSource")
            .field("slice", &self.slice)
            .field("tombstones", &self.tombstones.map(RoaringBitmap::len))
            .finish_non_exhaustive()
    }
}

/// An entry produced by [`GraphMerge`].
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct MergedEntry {
    /// Index of the source (segment) in the input.
    pub source: usize,
    /// The permanent edge ID.
    pub edge_id: EdgeId,
    /// The entry.
    pub entry: GraphEntry,
}

#[derive(PartialEq, Eq)]
struct Head {
    key: GraphPriorityKey,
    edge_id: EdgeId,
    source: usize,
}

impl Ord for Head {
    fn cmp(&self, o: &Self) -> Ordering {
        self.key
            .cmp(&o.key)
            .then(self.edge_id.cmp(&o.edge_id))
            .then(self.source.cmp(&o.source))
    }
}

impl PartialOrd for Head {
    fn partial_cmp(&self, o: &Self) -> Option<Ordering> {
        Some(self.cmp(o))
    }
}

/// A bounded k-way merge of one node's slices across segments, in
/// `(pack priority tuple, edge_id ascending)` order (spec 09 §3), skipping
/// tombstoned entries.
///
/// Each slice is already in that order: within a segment `EdgeOrd` is the
/// rank by `edge_id`. The merge holds one head per segment and stops after
/// `limit` entries, so its work is `O((limit + skipped) × log segments)`,
/// independent of the node's degree. Equal `(priority, edge_id)` pairs from
/// different segments are returned in source order.
pub struct GraphMerge<'a> {
    pack: &'a DomainPack,
    sources: Vec<MergeSource<'a>>,
    pos: Vec<usize>,
    heap: BinaryHeap<Reverse<Head>>,
    remaining: usize,
}

impl std::fmt::Debug for GraphMerge<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GraphMerge")
            .field("sources", &self.sources)
            .field("pos", &self.pos)
            .field("heads", &self.heap.len())
            .field("remaining", &self.remaining)
            .finish_non_exhaustive()
    }
}

impl<'a> GraphMerge<'a> {
    /// Starts a merge returning at most `limit` entries.
    ///
    /// # Errors
    ///
    /// `corrupt` when a slice holds an `EdgeOrd` its lookup does not know.
    pub fn new(pack: &'a DomainPack, sources: Vec<MergeSource<'a>>, limit: usize) -> Result<Self> {
        let mut m = GraphMerge {
            pack,
            pos: vec![0; sources.len()],
            heap: BinaryHeap::with_capacity(sources.len()),
            sources,
            remaining: limit,
        };
        if limit > 0 {
            for s in 0..m.sources.len() {
                m.push_head(s)?;
            }
        }
        Ok(m)
    }

    /// Advances source `s` past tombstones and pushes its next entry.
    fn push_head(&mut self, s: usize) -> Result<()> {
        let src = self.sources[s];
        while let Some(e) = src.slice.get(self.pos[s]) {
            if src.tombstones.is_some_and(|t| t.contains(e.edge_ord)) {
                self.pos[s] += 1;
                continue;
            }
            let edge_id = src.edge_ids.edge_id_of(e.edge_ord()).ok_or_else(|| {
                corrupt(format!("graph entry with unknown EdgeOrd {}", e.edge_ord))
            })?;
            self.heap.push(Reverse(Head {
                key: self.pack.graph_priority_key(&e.priority_input()),
                edge_id,
                source: s,
            }));
            return Ok(());
        }
        Ok(())
    }

    fn next_entry(&mut self) -> Result<Option<MergedEntry>> {
        if self.remaining == 0 {
            return Ok(None);
        }
        let Some(Reverse(head)) = self.heap.pop() else {
            return Ok(None);
        };
        let s = head.source;
        let entry = self.sources[s]
            .slice
            .get(self.pos[s])
            .ok_or_else(|| corrupt("merge head past the end of its slice"))?;
        self.pos[s] += 1;
        self.remaining -= 1;
        if self.remaining > 0 {
            self.push_head(s)?;
        }
        Ok(Some(MergedEntry {
            source: s,
            edge_id: head.edge_id,
            entry,
        }))
    }
}

impl Iterator for GraphMerge<'_> {
    type Item = Result<MergedEntry>;

    fn next(&mut self) -> Option<Self::Item> {
        self.next_entry().transpose()
    }
}

/// Collects the first `limit` merged entries of a node across segments.
///
/// # Errors
///
/// `corrupt` when a slice holds an `EdgeOrd` its lookup does not know.
pub fn merge_graph_slices<'a>(
    pack: &'a DomainPack,
    sources: Vec<MergeSource<'a>>,
    limit: usize,
) -> Result<Vec<MergedEntry>> {
    GraphMerge::new(pack, sources, limit)?.collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use normadb_arith::hash::sha256;

    fn pack() -> DomainPack {
        DomainPack::parse(include_str!("../../../packs/legal.pack.toml")).unwrap()
    }

    fn nid(x: u32) -> NodeId {
        NodeId::new(x).unwrap()
    }

    fn edge(id: u64, src: u32, dst: u32, kind: u16, l: Lifecycle, sev: u8) -> GraphEdgeInput {
        GraphEdgeInput {
            edge_id: EdgeId::new(id).unwrap(),
            src: nid(src),
            dst: NodeId::new(dst),
            mention_id: None,
            valid_from: Day(100 + (id % 7) as i32),
            valid_to: normadb_types::DAY_MAX,
            asserted_at: Assertion::known(Day(500 + (id % 5) as i32)),
            end_asserted_at: Assertion::UNKNOWN,
            acl_set_id: 1,
            flags: 0,
            kind,
            severity: sev,
            lifecycle: l,
            tier_rank: 0,
            src_authority: 10,
            dst_authority: 80,
        }
    }

    fn sample() -> Vec<GraphEdgeInput> {
        const CITES: u16 = 16;
        const OVERRULES_NEGATIVE: u16 = 12;
        const QUESTIONS: u16 = 13;
        let mut v = vec![
            edge(10, 1, 2, CITES, Lifecycle::Verified, 0),
            edge(11, 1, 3, OVERRULES_NEGATIVE, Lifecycle::Verified, 200),
            edge(12, 1, 4, OVERRULES_NEGATIVE, Lifecycle::Proposed, 255),
            edge(13, 2, 1, QUESTIONS, Lifecycle::Verified, 10),
            edge(14, 1, 3, OVERRULES_NEGATIVE, Lifecycle::Verified, 250),
        ];
        v.push(GraphEdgeInput {
            dst: None,
            mention_id: MentionId::new(77),
            ..edge(15, 1, 0, 16, Lifecycle::Verified, 0)
        });
        v.push(GraphEdgeInput {
            mention_id: MentionId::new(77),
            ..edge(16, 3, 2, 16, Lifecycle::Verified, 0)
        });
        v
    }

    #[test]
    fn entry_layout() {
        let e = GraphEntry {
            neighbour: 0x0102_0304,
            edge_ord: 5,
            valid_from: Day(-1),
            valid_to: Day(i32::MAX),
            asserted_at: Assertion::known(Day(0x0A0B)),
            end_asserted_at: Assertion::UNKNOWN,
            acl_set_id: 9,
            flags: 3,
            kind: 12,
            authority: 80,
            severity: 255,
            lifecycle: 1,
            tier: 2,
        };
        let b = e.encode();
        assert_eq!(b.len(), 40);
        assert_eq!(&b[0..4], &[4, 3, 2, 1]);
        assert_eq!(&b[4..8], &[5, 0, 0, 0]);
        assert_eq!(&b[8..12], &[0xFF; 4]);
        assert_eq!(&b[12..16], &[0xFF, 0xFF, 0xFF, 0x7F]);
        assert_eq!(&b[16..20], &[0x0B, 0x0A, 0, 0]);
        assert_eq!(&b[20..24], &[0, 0, 0, 0x80]);
        assert_eq!(&b[24..28], &[9, 0, 0, 0]);
        assert_eq!(&b[28..32], &[3, 0, 0, 0]);
        assert_eq!(&b[32..34], &[12, 0]);
        assert_eq!(&b[34..36], &[80, 0]);
        assert_eq!(&b[36..40], &[255, 1, 2, 0]);
        assert_eq!(GraphEntry::decode(&b), e);
        assert!(e.covers(Day(0), None));
        assert!(e.covers(Day(0), Some(Day(0x0A0B))));
        assert!(!e.covers(Day(0), Some(Day(0x0A0A))));
        assert!(!e.covers(Day(-2), None));
        let ended = GraphEntry {
            valid_to: Day(10),
            end_asserted_at: Assertion::known(Day(0x0B00)),
            ..e
        };
        assert!(!ended.covers(Day(10), None));
        assert!(!ended.covers(Day(10), Some(Day(0x0B00))));
        assert!(ended.covers(Day(10), Some(Day(0x0AFF))));
    }

    fn pack_with_priority(priority: &str) -> DomainPack {
        let src = include_str!("../../../packs/legal.pack.toml").replace(
            "priority = [\"verified_first\", \"negative_first\", \"severity_desc\",\n            \"authority_desc\", \"valid_from_desc\"]",
            &format!("priority = [{priority}]"),
        );
        assert!(src.contains(priority), "priority line not found");
        DomainPack::parse(&src).unwrap()
    }

    #[test]
    fn asserted_at_priority_nulls_last() {
        let days = [Some(30), None, Some(10), Some(20), None];
        let edges: Vec<GraphEdgeInput> = days
            .iter()
            .enumerate()
            .map(|(i, d)| GraphEdgeInput {
                asserted_at: Assertion::from_option(d.map(Day)),
                ..edge(100 + i as u64, 1, 2 + i as u32, 16, Lifecycle::Verified, 0)
            })
            .collect();
        for (prio, want) in [
            ("\"asserted_at_asc\"", vec![2u32, 3, 0, 1, 4]),
            ("\"asserted_at_desc\"", vec![0u32, 3, 2, 1, 4]),
        ] {
            let p = pack_with_priority(prio);
            let files = build_graph(&p, ContainerParams::default(), &edges).unwrap();
            let out = GraphSidecar::open(files.out.clone()).unwrap();
            let s: Vec<GraphEntry> = out.node_entries(nid(1)).iter().collect();
            assert_eq!(
                s.iter().map(|e| e.edge_ord).collect::<Vec<_>>(),
                want,
                "{prio}"
            );
            for e in &s {
                assert_eq!(e.asserted_at, edges[e.edge_ord as usize].asserted_at);
            }
            let ids: Vec<EdgeId> = edges.iter().map(|e| e.edge_id).collect();
            let merged = merge_graph_slices(
                &p,
                vec![MergeSource {
                    slice: out.node_entries(nid(1)),
                    edge_ids: &ids,
                    tombstones: None,
                }],
                usize::MAX,
            )
            .unwrap();
            assert_eq!(
                merged.iter().map(|m| m.entry.edge_ord).collect::<Vec<_>>(),
                want
            );
            let mut rev = edges.clone();
            rev.reverse();
            let again = build_graph(&p, ContainerParams::default(), &rev).unwrap();
            assert_eq!(sha256(&files.out), sha256(&again.out));
            assert_eq!(sha256(&files.inbound), sha256(&again.inbound));
        }
    }

    #[test]
    fn rejects_day_max_assertion() {
        let p = pack();
        let mut e = edge(1, 1, 2, 16, Lifecycle::Verified, 0);
        e.asserted_at = Assertion::from_raw(i32::MAX);
        assert!(build_graph(&p, ContainerParams::default(), &[e]).is_err());
        e.asserted_at = Assertion::UNKNOWN;
        e.end_asserted_at = Assertion::from_raw(i32::MAX);
        assert!(build_graph(&p, ContainerParams::default(), &[e]).is_err());
    }

    #[test]
    fn slices_are_in_priority_order() {
        let p = pack();
        let files = build_graph(&p, ContainerParams::default(), &sample()).unwrap();
        let out = GraphSidecar::open(files.out).unwrap();
        let s: Vec<GraphEntry> = out.node_entries(nid(1)).iter().collect();
        let ords: Vec<u32> = s.iter().map(|e| e.edge_ord).collect();
        assert_eq!(ords, vec![4, 1, 0, 5, 2]);
        let unresolved = s.iter().find(|e| e.edge_ord == 5).unwrap();
        assert_eq!(unresolved.neighbour, 0);
        assert_eq!(unresolved.authority, 0);
        assert_eq!(s[0].authority, 80);
        assert_eq!(
            out.mention_edges(MentionId::new(77).unwrap()),
            vec![EdgeOrd::new(5), EdgeOrd::new(6)]
        );
        assert!(out.mention_edges(MentionId::new(78).unwrap()).is_empty());
        assert!(out.node_entries(nid(99)).is_empty());

        let inb = GraphSidecar::open(files.inbound).unwrap();
        let s2: Vec<GraphEntry> = inb.node_entries(nid(2)).iter().collect();
        assert_eq!(s2.len(), 2);
        assert!(s2.iter().all(|e| e.authority == 10));
        assert_eq!(inb.entry_count(), 6);
        assert!(inb.mention_edges(MentionId::new(77).unwrap()).is_empty());
        let f = inb.node_entries_filtered(nid(3), &[12], &[Lifecycle::Verified]);
        assert_eq!(f.iter().map(|e| e.edge_ord).collect::<Vec<_>>(), vec![4, 1]);
    }

    #[test]
    fn deterministic_rebuild_from_shuffled_input() {
        let p = pack();
        let a = build_graph(&p, ContainerParams::default(), &sample()).unwrap();
        let mut s = sample();
        s.reverse();
        s.swap(0, 3);
        let b = build_graph(&p, ContainerParams::default(), &s).unwrap();
        assert_eq!(sha256(&a.out), sha256(&b.out));
        assert_eq!(sha256(&a.inbound), sha256(&b.inbound));
    }

    /// A lazy graph read (`ents` range-read) returns exactly the
    /// whole-file entries, unfiltered and filtered by kind (with and without
    /// a skip table), reads only the node's slice (or matching runs), and
    /// rejects a missing or invalid fetched entry as `corrupt`.
    #[test]
    fn lazy_entries_equal_whole_file_entries() {
        use crate::lazy::testing::{assert_unfetched, fetch, lazy_sections};
        let p = pack();
        let mut edges = sample();
        let kinds = [16u16, 12, 13, 1];
        for i in 0..2400u64 {
            let k = kinds[(i % 4) as usize];
            let mut e = edge(1000 + i, 7, 2 + (i % 50) as u32, k, Lifecycle::Verified, 0);
            e.dst_authority = k;
            edges.push(e);
        }
        let files = build_graph(&p, ContainerParams::default(), &edges).unwrap();
        let mut skip_checked = 0;
        for f in [files.out, files.inbound] {
            let whole = GraphSidecar::open(f.clone()).unwrap();
            let lazy = LazyGraphSidecar::from_sections(&lazy_sections(&f)).unwrap();
            let resident = LazyGraphSidecar::open(f.clone()).unwrap();
            assert_eq!(lazy.entry_count(), whole.entry_count());
            assert!(lazy.resident_bytes() < to_u64(f.len()));
            for n in 0..60u32 {
                let Some(n) = NodeId::new(n) else { continue };
                for ks in [&[][..], &[12][..], &[16, 13][..], &[99][..]] {
                    let want: Vec<GraphEntry> = if ks.is_empty() {
                        whole.node_entries(n).iter().collect()
                    } else {
                        whole.node_entries_filtered(n, ks, &[])
                    };
                    assert_eq!(lazy.node_len(n), whole.node_entries(n).len());
                    let ranges = lazy.node_fetch_ranges(n, ks).unwrap();
                    let bytes: u64 = ranges.iter().map(|r| r.end - r.start).sum();
                    assert!(bytes <= to_u64(whole.node_entries(n).len() * ENTRY_LEN));
                    let fetched = fetch(&f, ranges);
                    assert_eq!(lazy.node_entries(n, ks, &fetched).unwrap(), want);
                    assert!(resident.node_fetch_ranges(n, ks).unwrap().is_empty());
                    assert_eq!(
                        resident.node_entries(n, ks, &FetchedRanges::new()).unwrap(),
                        want
                    );
                    if !want.is_empty() {
                        assert_unfetched(|| lazy.node_entries(n, ks, &FetchedRanges::new()));
                        let pieces: Vec<_> = fetched
                            .pieces()
                            .map(|(s, b)| {
                                let mut b = b.to_vec();
                                b[39] = 1;
                                (s..s + to_u64(b.len()), Bytes::from(b))
                            })
                            .collect();
                        let bad = FetchedRanges::from_pieces(pieces).unwrap();
                        let err = lazy.node_entries(n, ks, &bad).unwrap_err();
                        assert_eq!(err.code(), normadb_types::ErrorCode::Corrupt);
                    }
                }
            }
            if let Some(runs) = whole.skip_runs(nid(7)) {
                assert!(!runs.is_empty());
                let all: u64 = lazy
                    .node_fetch_ranges(nid(7), &[])
                    .unwrap()
                    .iter()
                    .map(|r| r.end - r.start)
                    .sum();
                let one: u64 = lazy
                    .node_fetch_ranges(nid(7), &[12])
                    .unwrap()
                    .iter()
                    .map(|r| r.end - r.start)
                    .sum();
                assert_eq!(one * 4, all);
                skip_checked += 1;
            }
            assert_eq!(
                lazy.mention_edges(MentionId::new(77).unwrap()),
                whole.mention_edges(MentionId::new(77).unwrap())
            );
        }
        assert_eq!(skip_checked, 1, "node 7 of graph.out has a skip table");
    }

    #[test]
    fn skip_table() {
        let p = pack();
        let kinds = [16u16, 12, 13, 1];
        let lifes = [Lifecycle::Verified, Lifecycle::Proposed];
        let mut edges = Vec::new();
        for i in 0..2000u64 {
            let k = kinds[(i % 4) as usize];
            let l = lifes[((i / 4) % 2) as usize];
            let sev = match k {
                12 => 200,
                13 => 100,
                _ => 0,
            };
            let mut e = edge(1000 + i, 1, 2 + (i % 50) as u32, k, l, sev);
            e.dst_authority = k;
            edges.push(e);
        }
        for i in 0..1100u64 {
            let mut e = edge(
                10_000 + i,
                5,
                6,
                if i % 2 == 0 { 16 } else { 1 },
                Lifecycle::Proposed,
                0,
            );
            e.dst_authority = u16::try_from(i).unwrap();
            edges.push(e);
        }
        let files = build_graph(&p, ContainerParams::default(), &edges).unwrap();
        let g = GraphSidecar::open(files.out).unwrap();
        let runs = g.skip_runs(nid(1)).expect("node 1 has a skip table");
        assert_eq!(runs.len(), 8);
        assert_eq!(runs.iter().map(|r| r.count).sum::<u32>(), 2000);
        let slice = g.node_entries(nid(1));
        for r in &runs {
            for i in r.first..r.first + r.count {
                let e = slice.get(i as usize).unwrap();
                assert_eq!((e.kind, e.lifecycle), (r.kind, r.lifecycle));
            }
        }
        assert!(runs
            .windows(2)
            .all(|w| (w[0].kind, w[0].lifecycle) != (w[1].kind, w[1].lifecycle)));
        assert!(g.skip_runs(nid(5)).is_none());
        for node in [1u32, 5] {
            for (ks, ls) in [
                (vec![12u16], vec![Lifecycle::Verified]),
                (vec![16, 1], vec![]),
                (vec![], vec![Lifecycle::Proposed]),
                (vec![99], vec![]),
            ] {
                let got = g.node_entries_filtered(nid(node), &ks, &ls);
                let want: Vec<GraphEntry> = g
                    .node_entries(nid(node))
                    .iter()
                    .filter(|e| ks.is_empty() || ks.contains(&e.kind))
                    .filter(|e| ls.is_empty() || ls.iter().any(|l| l.as_u8() == e.lifecycle))
                    .collect();
                assert_eq!(got, want);
            }
        }
    }

    #[test]
    fn bounded_cross_segment_merge() {
        let p = pack();
        let mk = |range: std::ops::RangeInclusive<u64>| -> Vec<GraphEdgeInput> {
            range
                .map(|i| {
                    let kind = if i % 3 == 0 { 12 } else { 16 };
                    let l = if i % 5 == 0 {
                        Lifecycle::Proposed
                    } else {
                        Lifecycle::Verified
                    };
                    edge(i, 1, 2 + (i % 4) as u32, kind, l, (i % 4) as u8 * 60)
                })
                .collect()
        };
        let segs = [mk(1..=40), mk(41..=80), mk(81..=90)];
        let files: Vec<GraphSidecar> = segs
            .iter()
            .map(|s| {
                GraphSidecar::open(build_graph(&p, ContainerParams::default(), s).unwrap().out)
                    .unwrap()
            })
            .collect();
        let ids: Vec<Vec<EdgeId>> = segs
            .iter()
            .map(|s| {
                let mut v: Vec<EdgeId> = s.iter().map(|e| e.edge_id).collect();
                v.sort_unstable();
                v
            })
            .collect();
        let tomb: RoaringBitmap = [0u32, 5].into_iter().collect();
        let sources = |limit_tomb: bool| -> Vec<MergeSource<'_>> {
            (0..3)
                .map(|i| MergeSource {
                    slice: files[i].node_entries(nid(1)),
                    edge_ids: &ids[i],
                    tombstones: if i == 1 && limit_tomb {
                        Some(&tomb)
                    } else {
                        None
                    },
                })
                .collect()
        };
        let all: Vec<&GraphEdgeInput> = segs.iter().flatten().collect();
        let mut want: Vec<(GraphPriorityKey, EdgeId)> = all
            .iter()
            .filter(|e| ![41u64, 46].contains(&e.edge_id.get()))
            .map(|e| {
                let ge = entry_for(e, 0, GraphDirection::Out);
                (p.graph_priority_key(&ge.priority_input()), e.edge_id)
            })
            .collect();
        want.sort();
        let got = merge_graph_slices(&p, sources(true), usize::MAX).unwrap();
        assert_eq!(
            got.iter().map(|m| m.edge_id).collect::<Vec<_>>(),
            want.iter().map(|w| w.1).collect::<Vec<_>>()
        );
        for limit in [0usize, 1, 7, 30] {
            let pre = merge_graph_slices(&p, sources(true), limit).unwrap();
            assert_eq!(pre.len(), limit);
            assert_eq!(&got[..limit], &pre[..]);
        }
        let mut it = GraphMerge::new(&p, sources(false), 3).unwrap();
        assert!(it.heap.len() <= 3);
        assert_eq!(it.by_ref().count(), 3);
        assert!(it.next().is_none());
    }

    #[test]
    fn array_decoders_agree_with_slice_decoder() {
        let e = GraphEntry {
            neighbour: 7,
            edge_ord: 0xDEAD_BEEF,
            valid_from: Day(-5),
            valid_to: Day(9_999),
            asserted_at: Assertion::from_raw(12),
            end_asserted_at: Assertion::UNKNOWN,
            acl_set_id: 3,
            flags: 0x8000_0001,
            kind: 0xABCD,
            authority: 77,
            severity: 2,
            lifecycle: 3,
            tier: 9,
        };
        let enc = e.encode();
        assert_eq!(GraphEntry::decode(&enc), e);
        assert_eq!(GraphEntry::decode_array(&enc), e);
        assert_eq!(GraphEntry::try_decode(&enc), Some(e));
        let mut long = enc.to_vec();
        long.extend_from_slice(&[0xFF; 5]);
        assert_eq!(GraphEntry::decode(&long), e);
        assert_eq!(GraphEntry::try_decode(&enc[..39]), None);
        let mut two = enc.to_vec();
        two.extend_from_slice(&enc);
        let s = GraphSlice { bytes: &two };
        assert_eq!(s.iter().collect::<Vec<_>>(), vec![e, e]);
        assert_eq!(s.get(1), Some(e));
        assert_eq!(s.get(2), None);
        assert_eq!(s.get(usize::MAX), None);
        assert_eq!(s.sub(1, 99).len(), 1);
    }

    #[test]
    #[should_panic(expected = "GraphEntry::decode needs 40 bytes")]
    fn short_slice_decode_panics_with_context() {
        let _ = GraphEntry::decode(&[0u8; 12]);
    }
}
