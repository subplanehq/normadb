use bytes::Bytes;
use normadb_arith::bloom::BloomFilter;
use normadb_types::{EdgeOrd, Lifecycle, MentionId, NodeId, Result};

use crate::le::{
    check_sorted, corrupt, element_count, expect_len, partition_point, rd_u16, rd_u32, rd_u64,
    u32_at, u64_at, u64_to_usize, ux,
};

use super::slice::check_entries;
use super::types::{ENTRY_LEN, SKIP_RUN_LEN};
use crate::SkipRun;

/// The resident part of a graph file: every section but `ents`, validated.
/// Shared by [`GraphSidecar`](crate::graph::GraphSidecar) (whole file) and [`LazyGraphSidecar`](crate::graph::LazyGraphSidecar) (`ents`
/// range-read).
#[derive(Clone, Debug)]
pub(super) struct GraphIndex {
    pub(super) m: usize,
    /// Entries in `ents`.
    pub(super) n: usize,
    pub(super) nodes: Bytes,
    pub(super) offs: Bytes,
    pub(super) skip: Bytes,
    /// `(node_index, byte offset of its runs in skip, run_count)`.
    pub(super) skip_index: Vec<(u32, usize, u32)>,
    pub(super) nfilt: BloomFilter,
    pub(super) ment: Bytes,
}

impl GraphIndex {
    /// Validates every section but `ents`, of which only the length (and,
    /// when given, every entry) is checked.
    pub(super) fn validate(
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
    pub(super) fn node_at(&self, node_index: usize) -> Option<NodeId> {
        (node_index < self.m)
            .then(|| NodeId::new(u32_at(&self.nodes, node_index)))
            .flatten()
    }

    #[inline]
    pub(super) fn may_contain_node(&self, nid: NodeId) -> bool {
        self.nfilt.may_contain_u32(nid.get())
    }

    pub(super) fn node_index(&self, nid: NodeId) -> Option<usize> {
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
    pub(super) fn slice_range(&self, node_index: usize) -> std::ops::Range<usize> {
        let a = usize::try_from(u64_at(&self.offs, node_index)).unwrap_or(0);
        let b = usize::try_from(u64_at(&self.offs, node_index + 1)).unwrap_or(0);
        match (a.checked_mul(ENTRY_LEN), b.checked_mul(ENTRY_LEN)) {
            (Some(a), Some(b)) if a <= b => a..b,
            _ => 0..0,
        }
    }

    /// The skip runs of the node at `node_index`, read in place.
    pub(super) fn skip_runs_at(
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
    pub(super) fn filtered_ranges(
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

    pub(super) fn mention_edges(&self, mention: MentionId) -> Vec<EdgeOrd> {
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
