use std::ops::Range;

use bytes::Bytes;
use normadb_types::{EdgeOrd, Lifecycle, MentionId, NodeId, Result};

use crate::container::{NrmxReader, SidecarKind};
use crate::lazy::{FetchedRanges, NrmxSections, Section};
use crate::le::to_u64;

use super::index::GraphIndex;
use super::slice::{check_entries, entry_bytes, GraphSlice};
use super::types::{GraphEntry, ENTRY_LEN};
use crate::SkipRun;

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

    /// Each node with adjacency and the positions of its entries in
    /// `ents`, in file order.
    pub fn node_slices(&self) -> impl Iterator<Item = (NodeId, Range<usize>)> + '_ {
        (0..self.idx.m).filter_map(|i| {
            let r = self.idx.slice_range(i);
            self.idx
                .node_at(i)
                .map(|n| (n, r.start / ENTRY_LEN..r.end / ENTRY_LEN))
        })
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

    /// The number of entry positions a read of the node covers: its whole
    /// slice when `kinds` is empty, else the runs [`Self::node_entries`]
    /// reads for `kinds` (the whole slice when the node has no skip table).
    /// Positions are counted before kind filtering; 0 when the node is
    /// absent.
    #[must_use]
    pub fn node_run_len(&self, nid: NodeId, kinds: &[u16]) -> usize {
        self.idx.node_index(nid).map_or(0, |ni| {
            self.node_ranges(ni, kinds)
                .0
                .iter()
                .map(Range::len)
                .sum::<usize>()
                / ENTRY_LEN
        })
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
        window: Range<usize>,
    ) -> Result<Vec<std::ops::Range<u64>>> {
        let Some(ni) = self.idx.node_index(nid) else {
            return Ok(Vec::new());
        };
        let mut out = Vec::new();
        for r in self.window_ranges(ni, kinds, window).0 {
            if let Some(fr) = self.ents.fetch_range(r)? {
                out.push(fr);
            }
        }
        Ok(out)
    }

    /// The byte ranges of `ents` a read covers, whole slice unfiltered, the
    /// matching runs (or the whole slice) filtered, and whether their
    /// entries must still be filtered by kind.
    fn node_ranges(&self, ni: usize, kinds: &[u16]) -> (Vec<std::ops::Range<usize>>, bool) {
        if kinds.is_empty() {
            (vec![self.idx.slice_range(ni)], false)
        } else {
            self.idx.filtered_ranges(ni, kinds, &[])
        }
    }

    /// [`Self::node_ranges`] cut to the entry positions `window`.
    fn window_ranges(
        &self,
        ni: usize,
        kinds: &[u16],
        window: Range<usize>,
    ) -> (Vec<std::ops::Range<usize>>, bool) {
        let (ranges, filter) = self.node_ranges(ni, kinds);
        let (mut skip, mut take) = (window.start, window.len());
        let mut out = Vec::new();
        for r in ranges {
            if take == 0 {
                break;
            }
            let n = r.len() / ENTRY_LEN;
            if skip >= n {
                skip -= n;
                continue;
            }
            let k = take.min(n - skip);
            let a = r.start + skip * ENTRY_LEN;
            out.push(a..a + k * ENTRY_LEN);
            take -= k;
            skip = 0;
        }
        (out, filter)
    }

    /// The node's entries at positions `window` of its read (see
    /// [`Self::node_run_len`]), in slice order: every entry when `kinds` is
    /// empty (as [`GraphSidecar::node_entries`]), else those of a kind in
    /// `kinds` (as [`GraphSidecar::node_entries_filtered`] with no
    /// lifecycle filter). A slice is stored in priority order, so any
    /// window holds a run of that order. A remote `ents` is read from
    /// `fetched` (the ranges of [`Self::node_fetch_ranges`], verified by
    /// the caller).
    ///
    /// # Errors
    ///
    /// `corrupt` when a needed range was not fetched, or a fetched entry is
    /// invalid.
    pub fn node_entries(
        &self,
        nid: NodeId,
        kinds: &[u16],
        window: Range<usize>,
        fetched: &FetchedRanges,
    ) -> Result<Vec<GraphEntry>> {
        let Some(ni) = self.idx.node_index(nid) else {
            return Ok(Vec::new());
        };
        let (ranges, filter) = self.window_ranges(ni, kinds, window);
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
