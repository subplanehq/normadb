//! The hints sidecar (spec 04 §7, kind 5): time-safe pruning summaries for
//! negative treatment.
//!
//! | Section | Content |
//! |---|---|
//! | `hnode` | `u32[H]`: sorted node IDs with an indexed incoming negative edge |
//! | `hday` | `i32[H]`: earliest `valid_from` among those edges |
//! | `hmask` | `u64[H]`: OR of `1 << category` of those edges |
//! | `hast` | `i32[H]`: earliest known `asserted_at` of those edges; `i32::MAX` when all are undated |
//!
//! Hints are conservative: they consider edges in every lifecycle state. A
//! reader takes the minimum `hday` and `hast` of a node across segments; a
//! node has no negative treatment when `D < hday`, or when the cutoff is
//! bounded and `A < hast`. An undated-only node stores `i32::MAX`, so it
//! never lowers the cross-segment minimum.

use std::collections::BTreeMap;

use bytes::Bytes;
use normadb_pack::DomainPack;
use normadb_types::{Assertion, Day, NodeId, Result};

use crate::container::{ContainerParams, NrmxReader, NrmxWriter, SidecarKind};
use crate::graph::GraphEdgeInput;
use crate::le::{
    check_sorted, corrupt, element_count, expect_len, i32_at, i32s_from, invalid, partition_point,
    rd_i32, u32_at, u32s_from, u64_at, u64s_from,
};
#[cfg(test)]
use crate::le::{i32s, u32s, u64s};

/// The `hast` value of a node whose negative incoming edges are all undated.
pub const HAST_UNDATED: i32 = i32::MAX;

/// The hint of one node in one segment.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct HintEntry {
    /// The earliest `valid_from` among the node's incoming negative edges.
    pub hday: Day,
    /// Raw `hast`: the earliest known `asserted_at` among those edges, or
    /// [`HAST_UNDATED`] (`i32::MAX`) when all are undated. Take the minimum
    /// across segments on this raw value.
    pub hast: i32,
    /// The OR of `1 << category` of those edges.
    pub hmask: u64,
}

impl HintEntry {
    /// The earliest known `asserted_at`, `None` when every edge is undated.
    #[must_use]
    #[inline]
    pub fn earliest_asserted(&self) -> Option<Day> {
        (self.hast != HAST_UNDATED).then_some(Day(self.hast))
    }

    /// Whether the hint proves the node has no negative treatment at
    /// `(day, cutoff)` in this segment: `day < hday`, or the cutoff is
    /// bounded and earlier than `hast` (always for an undated-only node).
    #[must_use]
    #[inline]
    pub fn excludes(&self, day: Day, cutoff: Option<Day>) -> bool {
        day < self.hday || cutoff.is_some_and(|a| a.0 < self.hast)
    }
}

/// Accumulates hints for one segment.
#[derive(Clone, Debug, Default)]
pub struct HintsBuilder {
    /// `(hday, hast, hmask)` by node.
    by_node: BTreeMap<u32, (i32, i32, u64)>,
}

impl HintsBuilder {
    /// An empty builder.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Records an indexed incoming negative edge of `target`.
    ///
    /// # Errors
    ///
    /// `invalid_request` when `category > 63` or `asserted_at` is `DAY_MAX`.
    pub fn add(
        &mut self,
        target: NodeId,
        valid_from: Day,
        asserted_at: Assertion,
        category: u8,
    ) -> Result<()> {
        if category > 63 {
            return Err(invalid(format!("negative category {category} exceeds 63")));
        }
        if !asserted_at.is_valid() {
            return Err(invalid("edge asserted_at is DAY_MAX"));
        }
        let bit = 1u64 << category;
        let e = self
            .by_node
            .entry(target.get())
            .or_insert((valid_from.0, HAST_UNDATED, 0));
        e.0 = e.0.min(valid_from.0);
        if let Some(d) = asserted_at.as_day() {
            e.1 = e.1.min(d.0);
        }
        e.2 |= bit;
        Ok(())
    }

    /// Records every resolved edge of a negative kind among the segment's
    /// indexed edges.
    ///
    /// # Errors
    ///
    /// As [`Self::add`].
    pub fn add_edges(&mut self, pack: &DomainPack, edges: &[GraphEdgeInput]) -> Result<()> {
        for e in edges {
            let (Some(dst), Some(kind)) = (e.dst, pack.edge_kind_by_id(e.kind)) else {
                continue;
            };
            if kind.negative {
                self.add(dst, e.valid_from, e.asserted_at, kind.category.unwrap_or(0))?;
            }
        }
        Ok(())
    }

    /// Writes the sidecar.
    ///
    /// # Errors
    ///
    /// Fails only when the container cannot be written ([`NrmxWriter::finish`]).
    pub fn build(&self, params: ContainerParams) -> Result<Vec<u8>> {
        let by = &self.by_node;
        let mut w = NrmxWriter::new(SidecarKind::Hints, params);
        w.section("hnode", u32s_from(by.keys().copied()))?;
        w.section("hday", i32s_from(by.values().map(|v| v.0)))?;
        w.section("hmask", u64s_from(by.values().map(|v| v.2)))?;
        w.section("hast", i32s_from(by.values().map(|v| v.1)))?;
        w.finish()
    }
}

/// Builds the hints sidecar from the segment's indexed edges.
///
/// # Errors
///
/// As [`HintsBuilder::add`].
pub fn build_hints(
    pack: &DomainPack,
    params: ContainerParams,
    edges: &[GraphEdgeInput],
) -> Result<Vec<u8>> {
    let mut b = HintsBuilder::new();
    b.add_edges(pack, edges)?;
    b.build(params)
}

/// A validated hints sidecar.
#[derive(Clone, Debug)]
pub struct HintsSidecar {
    h: usize,
    hnode: Bytes,
    hday: Bytes,
    hmask: Bytes,
    hast: Bytes,
}

impl HintsSidecar {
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
        reader.expect_kind(SidecarKind::Hints)?;
        let hnode = reader.section("hnode")?;
        let h = element_count(&hnode, 4, "hnode")?;
        check_sorted(h, true, |i| u32_at(&hnode, i), "hnode")?;
        let hday = reader.section("hday")?;
        expect_len(&hday, 4, h, "hday")?;
        let hmask = reader.section("hmask")?;
        expect_len(&hmask, 8, h, "hmask")?;
        let hast = reader.section("hast")?;
        expect_len(&hast, 4, h, "hast")?;
        if hast.chunks_exact(4).any(|c| rd_i32(c, 0) == i32::MIN) {
            return Err(corrupt("hast holds the unknown sentinel"));
        }
        Ok(Self {
            h,
            hnode,
            hday,
            hmask,
            hast,
        })
    }

    /// The number of hinted nodes.
    #[must_use]
    #[inline]
    pub fn len(&self) -> usize {
        self.h
    }

    /// True if no node is hinted.
    #[must_use]
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.h == 0
    }

    /// The hint of a node's incoming negative edges in this segment.
    #[must_use]
    #[inline]
    pub fn lookup(&self, node: NodeId) -> Option<HintEntry> {
        let k = node.get();
        let i = partition_point(self.h, |i| u32_at(&self.hnode, i) < k);
        (i < self.h && u32_at(&self.hnode, i) == k).then(|| self.entry_at(i))
    }

    /// The hint at index `i` of `hnode`.
    fn entry_at(&self, i: usize) -> HintEntry {
        HintEntry {
            hday: Day(i32_at(&self.hday, i)),
            hast: i32_at(&self.hast, i),
            hmask: u64_at(&self.hmask, i),
        }
    }

    /// Every `(node, hint)`, in node order.
    pub fn iter(&self) -> impl ExactSizeIterator<Item = (u32, HintEntry)> + '_ {
        (0..self.h).map(|i| (u32_at(&self.hnode, i), self.entry_at(i)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use normadb_arith::hash::sha256;
    use normadb_types::{EdgeId, Lifecycle, DAY_MAX};

    fn edge(id: u64, dst: u32, kind: u16, from: i32) -> GraphEdgeInput {
        edge_at(id, dst, kind, from, Assertion::known(Day(1000 + id as i32)))
    }

    fn edge_at(id: u64, dst: u32, kind: u16, from: i32, at: Assertion) -> GraphEdgeInput {
        GraphEdgeInput {
            edge_id: EdgeId::new(id).unwrap(),
            src: NodeId::new(1).unwrap(),
            dst: NodeId::new(dst),
            mention_id: if dst == 0 {
                normadb_types::MentionId::new(5)
            } else {
                None
            },
            valid_from: Day(from),
            valid_to: DAY_MAX,
            asserted_at: at,
            end_asserted_at: Assertion::UNKNOWN,
            acl_set_id: 1,
            flags: 0,
            kind,
            severity: 0,
            lifecycle: Lifecycle::Rejected,
            tier_rank: 0,
            src_authority: 0,
            dst_authority: 0,
        }
    }

    #[test]
    fn hints_from_edges() {
        let pack = DomainPack::parse(include_str!("../../../packs/legal.pack.toml")).unwrap();
        const REPEALS_CATEGORY_0: u16 = 3;
        const OVERRULES_CATEGORY_1: u16 = 12;
        const QUESTIONS_CATEGORY_2: u16 = 13;
        const CITES_POSITIVE: u16 = 16;
        const UNRESOLVED_NOT_IN_GRAPH_IN: u32 = 0;
        let edges = vec![
            edge(1, 9, OVERRULES_CATEGORY_1, 500),
            edge(2, 9, QUESTIONS_CATEGORY_2, 300),
            edge(3, 9, CITES_POSITIVE, 100),
            edge(4, 4, REPEALS_CATEGORY_0, 700),
            edge(5, UNRESOLVED_NOT_IN_GRAPH_IN, OVERRULES_CATEGORY_1, 1),
        ];
        let f = build_hints(&pack, ContainerParams::default(), &edges).unwrap();
        let h = HintsSidecar::open(f.clone()).unwrap();
        assert_eq!(h.len(), 2);
        let h9 = h.lookup(NodeId::new(9).unwrap()).unwrap();
        assert_eq!((h9.hday, h9.hmask, h9.hast), (Day(300), 0b110, 1001));
        let h4 = h.lookup(NodeId::new(4).unwrap()).unwrap();
        assert_eq!((h4.hday, h4.hmask, h4.hast), (Day(700), 0b1, 1004));
        assert_eq!(h4.earliest_asserted(), Some(Day(1004)));
        assert_eq!(h.lookup(NodeId::new(1).unwrap()), None);
        let mut rev = edges;
        rev.reverse();
        let g = build_hints(&pack, ContainerParams::default(), &rev).unwrap();
        assert_eq!(sha256(&f), sha256(&g));
    }

    #[test]
    fn hast_with_undated_edges() {
        let pack = DomainPack::parse(include_str!("../../../packs/legal.pack.toml")).unwrap();
        let u = Assertion::UNKNOWN;
        let edges = vec![
            edge_at(1, 9, 12, 500, u),
            edge_at(2, 9, 13, 300, u),
            edge_at(3, 4, 12, 10, u),
            edge_at(4, 4, 3, 700, Assertion::known(Day(50))),
            edge_at(5, 6, 16, 1, Assertion::known(Day(1))),
        ];
        let f = build_hints(&pack, ContainerParams::default(), &edges).unwrap();
        let r = NrmxReader::open(f.clone()).unwrap();
        let hast = r.section("hast").unwrap();
        assert_eq!(
            &hast[..],
            &[50i32.to_le_bytes(), i32::MAX.to_le_bytes()].concat()[..]
        );
        let h = HintsSidecar::open(f).unwrap();
        let h9 = h.lookup(NodeId::new(9).unwrap()).unwrap();
        assert_eq!(h9.hast, HAST_UNDATED);
        assert_eq!(h9.earliest_asserted(), None);
        assert_eq!(h9.hday, Day(300));
        assert!(h9.excludes(Day(400), Some(Day(i32::MAX - 1))));
        assert!(!h9.excludes(Day(400), None));
        assert!(h9.excludes(Day(299), None));
        let h4 = h.lookup(NodeId::new(4).unwrap()).unwrap();
        assert_eq!((h4.hday, h4.hast), (Day(10), 50));
        assert!(h4.excludes(Day(20), Some(Day(49))));
        assert!(!h4.excludes(Day(20), Some(Day(50))));
        assert!(h.lookup(NodeId::new(6).unwrap()).is_none());
        assert_eq!(h.iter().map(|x| x.0).collect::<Vec<_>>(), vec![4, 9]);
        assert_eq!(h9.hast.min(50), 50);
    }

    #[test]
    fn rejects_bad_input() {
        let mut b = HintsBuilder::new();
        let n = NodeId::new(1).unwrap();
        assert!(b.add(n, Day(0), Assertion::UNKNOWN, 64).is_err());
        assert!(b.add(n, Day(0), Assertion::from_raw(i32::MAX), 1).is_err());
        let mut w = NrmxWriter::new(SidecarKind::Hints, ContainerParams::default());
        w.section("hnode", u32s(&[1])).unwrap();
        w.section("hday", i32s(&[0])).unwrap();
        w.section("hmask", u64s(&[1])).unwrap();
        w.section("hast", i32s(&[i32::MIN])).unwrap();
        assert!(HintsSidecar::open(w.finish().unwrap()).is_err());
    }
}
