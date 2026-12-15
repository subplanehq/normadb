//! The rows sidecar (spec 04 §3, kind 1): maps between permanent IDs and
//! segment ordinals.
//!
//! | Section | Content |
//! |---|---|
//! | `vid` | `u64[V]`: `version_id` by `VersionOrd` |
//! | `vnode` | `u32[V]`: `node_id` by `VersionOrd` |
//! | `vpass` | `u32[V+1]`: first `PassageOrd` of each version |
//! | `vblock` | `u32[V+1]`: first `BlockOrd` of each version |
//! | `vidk`, `vido` | `u64[V]` sorted `version_id`, and `u32[V]` its `VersionOrd` |
//! | `nvk`, `nvo` | `u32[V]` sorted `(node_id, VersionOrd)`, and `u32[V]` the `VersionOrd` |
//! | `nfilt` | Bloom filter over the distinct `node_id`s in `vnode` |
//! | `eid` | `u64[E]`: `edge_id` by `EdgeOrd` |
//! | `eck` | `u64[]`: sorted `edge_id`s of the canonical `edges` rows |
//! | `redir` | `(node_id: u32, redirect_to: u32, tx: u64)[]` sorted by `node_id` |

use std::collections::btree_map::{BTreeMap, Entry};
use std::ops::Range;

use bytes::Bytes;
use normadb_arith::bloom::BloomFilter;
use normadb_types::{EdgeId, EdgeOrd, NodeId, Result, Tx, VersionId, VersionOrd};

use crate::container::{ContainerParams, NrmxReader, NrmxWriter, SidecarKind};
use crate::lazy::{FetchedRanges, NrmxSections};
use crate::le::{
    check_sorted, corrupt, element_count, element_count_len, expect_len, invalid, partition_point,
    rd_u32, rd_u64, to_u32, to_u64, u32_at, u32s, u32s_from, u64_at, u64s, u64s_from, ux,
};
use crate::paged::{
    fixed_starts, open_resident, PagePlan, PageSet, PagedBuild, PagedOpen, PagedStream, PagedU64,
    SortedU64Check, U64_PAGE_ENTRIES,
};

/// One version of the segment, in `VersionOrd` order.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct RowsVersion {
    /// The permanent version ID.
    pub version_id: VersionId,
    /// The node the version belongs to.
    pub node_id: NodeId,
    /// Number of passages of the version (consecutive `PassageOrd`s).
    pub passage_count: u32,
    /// Number of blocks of the version (consecutive `BlockOrd`s).
    pub block_count: u32,
}

/// A redirect row (spec 01): `redirect_to = None` clears a redirect (stored
/// as 0).
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct RedirectRow {
    /// The redirected node.
    pub node_id: NodeId,
    /// The target, or `None` for a cleared redirect (split).
    pub redirect_to: Option<NodeId>,
    /// The commit that wrote the row.
    pub tx: Tx,
}

/// The logical input of the rows sidecar.
#[derive(Clone, Debug, Default)]
pub struct RowsInput {
    /// Every version, in `VersionOrd` order (segment sort order).
    pub versions: Vec<RowsVersion>,
    /// The `edge_id`s of the edges the segment indexes (any order; `EdgeOrd`
    /// is the rank by `edge_id`).
    pub indexed_edges: Vec<EdgeId>,
    /// The `edge_id`s of the segment's canonical `edges` rows, in row order,
    /// which is ascending `edge_id`.
    pub canonical_edges: Vec<EdgeId>,
    /// Redirect rows of this segment (any order); the latest per node, by
    /// `tx`, is kept.
    pub redirects: Vec<RedirectRow>,
}

/// Builds the rows sidecar.
///
/// # Errors
///
/// `invalid_request` when a `version_id` or indexed `edge_id` repeats, the canonical edges are not strictly ascending, a passage or block count overflows `u32`, or two redirect rows of one node in one tx disagree.
pub fn build_rows(params: ContainerParams, input: &RowsInput) -> Result<Vec<u8>> {
    let v = input.versions.len();
    to_u32(v, "version count")?;
    let vid: Vec<u64> = input.versions.iter().map(|x| x.version_id.get()).collect();
    let vnode: Vec<u32> = input.versions.iter().map(|x| x.node_id.get()).collect();
    let mut vpass = Vec::with_capacity(v + 1);
    let mut vblock = Vec::with_capacity(v + 1);
    let (mut p, mut b) = (0u32, 0u32);
    for x in &input.versions {
        vpass.push(p);
        vblock.push(b);
        p = p
            .checked_add(x.passage_count)
            .ok_or_else(|| invalid("passage count exceeds u32"))?;
        b = b
            .checked_add(x.block_count)
            .ok_or_else(|| invalid("block count exceeds u32"))?;
    }
    vpass.push(p);
    vblock.push(b);

    let mut by_vid: Vec<(u64, u32)> = vid.iter().zip(0u32..).map(|(&id, i)| (id, i)).collect();
    by_vid.sort_unstable();
    if by_vid.windows(2).any(|w| w[0].0 == w[1].0) {
        return Err(invalid("duplicate version_id"));
    }
    let mut by_node: Vec<(u32, u32)> = vnode.iter().zip(0u32..).map(|(&n, i)| (n, i)).collect();
    by_node.sort_unstable();

    let distinct = || {
        let mut last = None;
        by_node.iter().map(|x| x.0).filter(move |&n| {
            let fresh = last != Some(n);
            last = Some(n);
            fresh
        })
    };
    let mut nfilt = BloomFilter::with_capacity(to_u64(distinct().count()))?;
    for n in distinct() {
        nfilt.insert_u32(n);
    }

    let mut eid: Vec<u64> = input.indexed_edges.iter().map(|e| e.get()).collect();
    eid.sort_unstable();
    if eid.windows(2).any(|w| w[0] == w[1]) {
        return Err(invalid("duplicate indexed edge_id"));
    }
    to_u32(eid.len(), "edge count")?;
    if input.canonical_edges.windows(2).any(|w| w[0] >= w[1]) {
        return Err(invalid(
            "canonical edge rows must be in strictly ascending edge_id order",
        ));
    }

    let mut latest: BTreeMap<u32, (u64, u32)> = BTreeMap::new();
    for r in &input.redirects {
        let to = r.redirect_to.map_or(0, NodeId::get);
        let tx = r.tx.get();
        match latest.entry(r.node_id.get()) {
            Entry::Vacant(e) => {
                e.insert((tx, to));
            }
            Entry::Occupied(mut e) => {
                let (tx0, to0) = *e.get();
                if tx > tx0 {
                    e.insert((tx, to));
                } else if tx == tx0 && to != to0 {
                    return Err(invalid(
                        "two different redirect rows for one node in one tx",
                    ));
                }
            }
        }
    }
    let mut redir = Vec::with_capacity(latest.len() * 16);
    for (node, (tx, to)) in &latest {
        redir.extend_from_slice(&node.to_le_bytes());
        redir.extend_from_slice(&to.to_le_bytes());
        redir.extend_from_slice(&tx.to_le_bytes());
    }

    let mut w = NrmxWriter::new(SidecarKind::Rows, params);
    w.section("vid", u64s(&vid))?;
    w.section("vnode", u32s(&vnode))?;
    w.section("vpass", u32s(&vpass))?;
    w.section("vblock", u32s(&vblock))?;
    w.section("vidk", u64s_from(by_vid.iter().map(|x| x.0)))?;
    w.section("vido", u32s_from(by_vid.iter().map(|x| x.1)))?;
    w.section("nvk", u32s_from(by_node.iter().map(|x| x.0)))?;
    w.section("nvo", u32s_from(by_node.iter().map(|x| x.1)))?;
    w.section("nfilt", nfilt.into_bytes())?;
    w.section("eid", u64s(&eid))?;
    w.section(
        "eck",
        u64s_from(input.canonical_edges.iter().map(|e| e.get())),
    )?;
    w.section("redir", redir)?;
    w.finish()
}

/// A redirect read back from the sidecar.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct Redirect {
    /// The redirected node.
    pub node_id: NodeId,
    /// The target; `None` means the redirect was cleared.
    pub redirect_to: Option<NodeId>,
    /// The commit that wrote it.
    pub tx: Tx,
}

#[derive(Clone, Debug)]
struct RowsCore {
    v: usize,
    vid: Bytes,
    vnode: Bytes,
    vpass: Bytes,
    vblock: Bytes,
    vidk: Bytes,
    vido: Bytes,
    nvk: Bytes,
    nvo: Bytes,
    nfilt: BloomFilter,
    redir: Bytes,
}

impl RowsCore {
    fn validate(s: impl Fn(&str) -> Result<Bytes>) -> Result<Self> {
        let vid = s("vid")?;
        let v = element_count(&vid, 8, "vid")?;
        let (vnode, vpass, vblock) = (s("vnode")?, s("vpass")?, s("vblock")?);
        let (vidk, vido, nvk, nvo) = (s("vidk")?, s("vido")?, s("nvk")?, s("nvo")?);
        expect_len(&vnode, 4, v, "vnode")?;
        expect_len(&vpass, 4, v + 1, "vpass")?;
        expect_len(&vblock, 4, v + 1, "vblock")?;
        expect_len(&vidk, 8, v, "vidk")?;
        expect_len(&vido, 4, v, "vido")?;
        expect_len(&nvk, 4, v, "nvk")?;
        expect_len(&nvo, 4, v, "nvo")?;
        if u32_at(&vpass, 0) != 0 || u32_at(&vblock, 0) != 0 {
            return Err(corrupt("vpass and vblock must start at 0"));
        }
        check_sorted(v + 1, false, |i| u32_at(&vpass, i), "vpass")?;
        check_sorted(v + 1, false, |i| u32_at(&vblock, i), "vblock")?;
        check_sorted(v, true, |i| u64_at(&vidk, i), "vidk")?;
        check_sorted(v, true, |i| (u32_at(&nvk, i), u32_at(&nvo, i)), "nvk")?;
        for i in 0..v {
            if ux(u32_at(&vido, i)) >= v || ux(u32_at(&nvo, i)) >= v {
                return Err(corrupt("version ordinal out of range"));
            }
        }
        let nfilt = BloomFilter::from_bytes(&s("nfilt")?)?;
        let redir = s("redir")?;
        let r = element_count(&redir, 16, "redir")?;
        check_sorted(r, true, |i| rd_u32(&redir, i * 16), "redir")?;
        Ok(Self {
            v,
            vid,
            vnode,
            vpass,
            vblock,
            vidk,
            vido,
            nvk,
            nvo,
            nfilt,
            redir,
        })
    }

    fn resident_bytes(&self) -> u64 {
        [
            &self.vid,
            &self.vnode,
            &self.vpass,
            &self.vblock,
            &self.vidk,
            &self.vido,
            &self.nvk,
            &self.nvo,
            &self.redir,
        ]
        .iter()
        .map(|b| to_u64(b.len()))
        .sum::<u64>()
        .saturating_add(to_u64(self.nfilt.as_bytes().len()))
    }

    #[inline]
    fn version_id(&self, vord: VersionOrd) -> Option<VersionId> {
        (vord.index() < self.v)
            .then(|| VersionId::new(u64_at(&self.vid, vord.index())))
            .flatten()
    }

    #[inline]
    fn node_id(&self, vord: VersionOrd) -> Option<NodeId> {
        (vord.index() < self.v)
            .then(|| NodeId::new(u32_at(&self.vnode, vord.index())))
            .flatten()
    }

    fn passage_range(&self, vord: VersionOrd) -> Range<u32> {
        let i = vord.index();
        if i >= self.v {
            return 0..0;
        }
        u32_at(&self.vpass, i)..u32_at(&self.vpass, i + 1)
    }

    fn block_range(&self, vord: VersionOrd) -> Range<u32> {
        let i = vord.index();
        if i >= self.v {
            return 0..0;
        }
        u32_at(&self.vblock, i)..u32_at(&self.vblock, i + 1)
    }

    fn version_of_passage(&self, pord: u32) -> Option<VersionOrd> {
        if self.v == 0 || pord >= u32_at(&self.vpass, self.v) {
            return None;
        }
        let i = partition_point(self.v + 1, |i| u32_at(&self.vpass, i) <= pord);
        Some(VersionOrd::new(to_u32(i - 1, "ordinal").ok()?))
    }

    #[inline]
    fn find_version_ord(&self, vid: VersionId) -> Option<VersionOrd> {
        let k = vid.get();
        let i = partition_point(self.v, |i| u64_at(&self.vidk, i) < k);
        (i < self.v && u64_at(&self.vidk, i) == k).then(|| VersionOrd::new(u32_at(&self.vido, i)))
    }

    #[inline]
    fn may_contain_node(&self, nid: NodeId) -> bool {
        self.nfilt.may_contain_u32(nid.get())
    }

    fn find_node_versions(&self, nid: NodeId) -> Vec<VersionOrd> {
        if !self.may_contain_node(nid) {
            return Vec::new();
        }
        let k = nid.get();
        let lo = partition_point(self.v, |i| u32_at(&self.nvk, i) < k);
        let hi = lo + partition_point(self.v - lo, |i| u32_at(&self.nvk, lo + i) <= k);
        self.nvo
            .get(lo * 4..hi * 4)
            .unwrap_or_default()
            .chunks_exact(4)
            .map(|c| VersionOrd::new(u32_at(c, 0)))
            .collect()
    }

    fn redirects(&self) -> Vec<Redirect> {
        let n = self.redir.len() / 16;
        let mut out = Vec::with_capacity(n);
        out.extend((0..n).filter_map(|i| self.redirect_at(i)));
        out
    }

    fn find_redirect(&self, nid: NodeId) -> Option<Redirect> {
        let n = self.redir.len() / 16;
        let k = nid.get();
        let i = partition_point(n, |i| rd_u32(&self.redir, i * 16) < k);
        (i < n && rd_u32(&self.redir, i * 16) == k)
            .then(|| self.redirect_at(i))
            .flatten()
    }

    #[inline]
    fn redirect_at(&self, i: usize) -> Option<Redirect> {
        let rec: &[u8] = self.redir.get(i.checked_mul(16)?..)?.first_chunk::<16>()?;
        Some(Redirect {
            node_id: NodeId::new(rd_u32(rec, 0))?,
            redirect_to: NodeId::new(rd_u32(rec, 4)),
            tx: Tx::new(rd_u64(rec, 8))?,
        })
    }
}

/// A validated rows sidecar.
#[derive(Clone, Debug)]
pub struct RowsSidecar {
    reader: NrmxReader,
    core: RowsCore,
    eid: Bytes,
    eck: Bytes,
}

impl RowsSidecar {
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
        reader.expect_kind(SidecarKind::Rows)?;
        let core = RowsCore::validate(|n| reader.section(n))?;
        let eid = reader.section("eid")?;
        let e = element_count(&eid, 8, "eid")?;
        check_sorted(e, true, |i| u64_at(&eid, i), "eid")?;
        let eck = reader.section("eck")?;
        let c = element_count(&eck, 8, "eck")?;
        check_sorted(c, true, |i| u64_at(&eck, i), "eck")?;
        Ok(Self {
            reader: reader.clone(),
            core,
            eid,
            eck,
        })
    }

    /// The underlying container.
    #[must_use]
    #[inline]
    pub fn container(&self) -> &NrmxReader {
        &self.reader
    }

    /// `V`: the number of versions.
    #[must_use]
    #[inline]
    pub fn version_count(&self) -> usize {
        self.core.v
    }

    /// `E`: the number of indexed edges.
    #[must_use]
    #[inline]
    pub fn edge_count(&self) -> usize {
        self.eid.len() / 8
    }

    /// The `version_id` of a version.
    #[must_use]
    #[inline]
    pub fn version_id(&self, vord: VersionOrd) -> Option<VersionId> {
        self.core.version_id(vord)
    }

    /// The `node_id` of a version.
    #[must_use]
    #[inline]
    pub fn node_id(&self, vord: VersionOrd) -> Option<NodeId> {
        self.core.node_id(vord)
    }

    /// The `PassageOrd`s of a version (empty past the end).
    #[must_use]
    pub fn passage_range(&self, vord: VersionOrd) -> Range<u32> {
        self.core.passage_range(vord)
    }

    /// The `BlockOrd`s of a version (empty past the end).
    #[must_use]
    pub fn block_range(&self, vord: VersionOrd) -> Range<u32> {
        self.core.block_range(vord)
    }

    /// The version that holds a passage: the last version whose first
    /// passage is at most `pord`.
    #[must_use]
    pub fn version_of_passage(&self, pord: u32) -> Option<VersionOrd> {
        self.core.version_of_passage(pord)
    }

    /// The ordinal of a version, by binary search over `vidk`.
    #[must_use]
    #[inline]
    pub fn find_version_ord(&self, vid: VersionId) -> Option<VersionOrd> {
        self.core.find_version_ord(vid)
    }

    /// True unless the node certainly has no version in this segment.
    #[must_use]
    #[inline]
    pub fn may_contain_node(&self, nid: NodeId) -> bool {
        self.core.may_contain_node(nid)
    }

    /// The versions of a node, ascending; checks `nfilt` first.
    #[must_use]
    pub fn find_node_versions(&self, nid: NodeId) -> Vec<VersionOrd> {
        self.core.find_node_versions(nid)
    }

    /// The `edge_id` of an indexed edge.
    #[must_use]
    #[inline]
    pub fn edge_id(&self, eord: EdgeOrd) -> Option<EdgeId> {
        (eord.index() < self.edge_count())
            .then(|| EdgeId::new(u64_at(&self.eid, eord.index())))
            .flatten()
    }

    /// The `EdgeOrd` of an indexed edge.
    #[must_use]
    pub fn find_edge_ord(&self, eid: EdgeId) -> Option<EdgeOrd> {
        let (k, n) = (eid.get(), self.edge_count());
        let i = partition_point(n, |i| u64_at(&self.eid, i) < k);
        (i < n && u64_at(&self.eid, i) == k)
            .then_some(i)
            .and_then(|i| u32::try_from(i).ok())
            .map(EdgeOrd::new)
    }

    /// The row of the segment's canonical `edges` file that holds `eid`.
    #[must_use]
    pub fn find_canonical_edge_row(&self, eid: EdgeId) -> Option<u32> {
        let (k, n) = (eid.get(), self.eck.len() / 8);
        let i = partition_point(n, |i| u64_at(&self.eck, i) < k);
        (i < n && u64_at(&self.eck, i) == k)
            .then_some(i)
            .and_then(|i| u32::try_from(i).ok())
    }

    /// The number of canonical `edges` rows.
    #[must_use]
    #[inline]
    pub fn canonical_edge_count(&self) -> usize {
        self.eck.len() / 8
    }

    /// Every redirect, sorted by node.
    #[inline]
    #[must_use]
    pub fn redirects(&self) -> Vec<Redirect> {
        self.core.redirects()
    }

    /// The latest redirect of a node in this segment.
    #[must_use]
    pub fn find_redirect(&self, nid: NodeId) -> Option<Redirect> {
        self.core.find_redirect(nid)
    }
}

/// A rows sidecar whose per-edge sections `eid` and `eck` may stay in the
/// file and be read by pages ([`crate::paged`]); every per-version section
/// is resident. Edge lookups are three steps: plan the pages, fetch their
/// ranges, load them into a [`PageSet`].
#[derive(Clone, Debug)]
pub struct LazyRowsSidecar {
    core: RowsCore,
    eid: PagedU64,
    eck: PagedU64,
}

/// [`LazyRowsSidecar`] being opened: `eid` and `eck` are streamed once.
#[derive(Debug)]
pub struct LazyRowsOpener {
    core: RowsCore,
    stream: PagedStream,
    checks: [SortedU64Check; 2],
}

impl PagedOpen for LazyRowsOpener {
    type Reader = LazyRowsSidecar;

    fn stream_ranges(&self, max_chunk: u64) -> Vec<Range<u64>> {
        self.stream.stream_ranges(max_chunk)
    }

    fn feed(&mut self, range: Range<u64>, bytes: &[u8]) -> Result<()> {
        let Self { stream, checks, .. } = self;
        stream.feed(range, bytes, |b, _, page| match checks.get_mut(b) {
            Some(c) => c.check(page),
            None => Err(corrupt("no such paged section")),
        })
    }

    fn finish(self) -> Result<LazyRowsSidecar> {
        let mut paged = self.stream.finish()?.into_iter();
        let [eid_check, eck_check] = self.checks;
        let (Some(eid), Some(eck)) = (paged.next(), paged.next()) else {
            return Err(corrupt("rows sidecar without eid or eck"));
        };
        Ok(LazyRowsSidecar {
            core: self.core,
            eid: eid_check.finish(eid)?,
            eck: eck_check.finish(eck)?,
        })
    }
}

impl LazyRowsSidecar {
    /// Starts opening a partially resident container: every section but
    /// `eid` and `eck` must be resident and is validated here; resident
    /// `eid` and `eck` are validated here too, remote ones as they are
    /// streamed.
    ///
    /// # Errors
    ///
    /// `corrupt` when the container is of another kind, a needed section is
    /// not resident, or any resident section fails validation.
    pub fn opener(s: &NrmxSections) -> Result<LazyRowsOpener> {
        s.expect_kind(SidecarKind::Rows)?;
        let core = RowsCore::validate(|n| s.resident(n))?;
        let mut stream = PagedStream::default();
        let mut checks = [SortedU64Check::new("eid", 0), SortedU64Check::new("eck", 0)];
        for (i, name) in ["eid", "eck"].into_iter().enumerate() {
            let len = PagedBuild::section_len(s, name)?;
            let count = element_count_len(len, 8, name)?;
            let check = checks
                .get_mut(i)
                .ok_or_else(|| corrupt("no such paged section"))?;
            *check = SortedU64Check::new(name, count);
            let b = stream.push(PagedBuild::new(
                s,
                name,
                fixed_starts(len, U64_PAGE_ENTRIES * 8),
            )?);
            stream
                .build_mut(b)?
                .feed_resident(|_, page| check.check(page))?;
        }
        Ok(LazyRowsOpener {
            core,
            stream,
            checks,
        })
    }

    /// Opens and validates a whole file, every section resident.
    ///
    /// # Errors
    ///
    /// As [`RowsSidecar::open`].
    pub fn open(bytes: impl Into<Bytes>) -> Result<Self> {
        open_resident(Self::opener(&NrmxSections::open(bytes)?)?)
    }

    /// Whether `eid` or `eck` stays in the file.
    #[must_use]
    #[inline]
    pub fn is_paged(&self) -> bool {
        !self.eid.is_resident() || !self.eck.is_resident()
    }

    /// The bytes held in memory: the resident sections and the page fences.
    #[must_use]
    pub fn resident_bytes(&self) -> u64 {
        self.core
            .resident_bytes()
            .saturating_add(self.eid.resident_bytes())
            .saturating_add(self.eck.resident_bytes())
    }

    /// `V`: the number of versions.
    #[must_use]
    #[inline]
    pub fn version_count(&self) -> usize {
        self.core.v
    }

    /// `E`: the number of indexed edges.
    #[must_use]
    #[inline]
    pub fn edge_count(&self) -> usize {
        self.eid.count()
    }

    /// The number of canonical `edges` rows.
    #[must_use]
    #[inline]
    pub fn canonical_edge_count(&self) -> usize {
        self.eck.count()
    }

    /// As [`RowsSidecar::version_id`].
    #[must_use]
    #[inline]
    pub fn version_id(&self, vord: VersionOrd) -> Option<VersionId> {
        self.core.version_id(vord)
    }

    /// As [`RowsSidecar::node_id`].
    #[must_use]
    #[inline]
    pub fn node_id(&self, vord: VersionOrd) -> Option<NodeId> {
        self.core.node_id(vord)
    }

    /// As [`RowsSidecar::passage_range`].
    #[must_use]
    pub fn passage_range(&self, vord: VersionOrd) -> Range<u32> {
        self.core.passage_range(vord)
    }

    /// As [`RowsSidecar::block_range`].
    #[must_use]
    pub fn block_range(&self, vord: VersionOrd) -> Range<u32> {
        self.core.block_range(vord)
    }

    /// As [`RowsSidecar::version_of_passage`].
    #[must_use]
    pub fn version_of_passage(&self, pord: u32) -> Option<VersionOrd> {
        self.core.version_of_passage(pord)
    }

    /// As [`RowsSidecar::find_version_ord`].
    #[must_use]
    #[inline]
    pub fn find_version_ord(&self, vid: VersionId) -> Option<VersionOrd> {
        self.core.find_version_ord(vid)
    }

    /// As [`RowsSidecar::may_contain_node`].
    #[must_use]
    #[inline]
    pub fn may_contain_node(&self, nid: NodeId) -> bool {
        self.core.may_contain_node(nid)
    }

    /// As [`RowsSidecar::find_node_versions`].
    #[must_use]
    pub fn find_node_versions(&self, nid: NodeId) -> Vec<VersionOrd> {
        self.core.find_node_versions(nid)
    }

    /// As [`RowsSidecar::redirects`].
    #[must_use]
    pub fn redirects(&self) -> Vec<Redirect> {
        self.core.redirects()
    }

    /// As [`RowsSidecar::find_redirect`].
    #[must_use]
    pub fn find_redirect(&self, nid: NodeId) -> Option<Redirect> {
        self.core.find_redirect(nid)
    }

    /// The `eid` pages holding the `edge_id`s of `ords`; ordinals past `E`
    /// need none.
    #[must_use]
    pub fn edge_id_pages(&self, ords: impl IntoIterator<Item = EdgeOrd>) -> PagePlan {
        let mut plan = PagePlan::new();
        for o in ords {
            self.eid.plan_index(&mut plan, o.index());
        }
        plan
    }

    /// The `eid` pages where `edge_id`s may be found (see
    /// [`Self::find_edge_ord`]).
    #[must_use]
    pub fn edge_ord_pages(&self, eids: impl IntoIterator<Item = EdgeId>) -> PagePlan {
        let mut plan = PagePlan::new();
        for e in eids {
            self.eid.plan_key(&mut plan, e.get());
        }
        plan
    }

    /// The `eck` pages where `edge_id`s may be found (see
    /// [`Self::find_canonical_edge_row`]).
    #[must_use]
    pub fn canonical_edge_pages(&self, eids: impl IntoIterator<Item = EdgeId>) -> PagePlan {
        let mut plan = PagePlan::new();
        for e in eids {
            self.eck.plan_key(&mut plan, e.get());
        }
        plan
    }

    /// The file ranges of planned `eid` pages; empty when `eid` is resident.
    ///
    /// # Errors
    ///
    /// `corrupt` when a planned page does not exist.
    pub fn eid_fetch_ranges(&self, plan: &PagePlan) -> Result<Vec<Range<u64>>> {
        self.eid.fetch_ranges(plan)
    }

    /// The file ranges of planned `eck` pages; empty when `eck` is resident.
    ///
    /// # Errors
    ///
    /// `corrupt` when a planned page does not exist.
    pub fn eck_fetch_ranges(&self, plan: &PagePlan) -> Result<Vec<Range<u64>>> {
        self.eck.fetch_ranges(plan)
    }

    /// The planned `eid` pages, from `fetched`, each checked against its
    /// CRC32C.
    ///
    /// # Errors
    ///
    /// `corrupt` when a page was not fetched or fails its CRC32C.
    pub fn load_eid_pages(&self, plan: &PagePlan, fetched: &FetchedRanges) -> Result<PageSet> {
        self.eid.load(plan, fetched)
    }

    /// The planned `eck` pages, from `fetched`, each checked against its
    /// CRC32C.
    ///
    /// # Errors
    ///
    /// `corrupt` when a page was not fetched or fails its CRC32C.
    pub fn load_eck_pages(&self, plan: &PagePlan, fetched: &FetchedRanges) -> Result<PageSet> {
        self.eck.load(plan, fetched)
    }

    /// The `edge_id` of an indexed edge, from loaded `eid` pages.
    ///
    /// # Errors
    ///
    /// `corrupt` when the page was not loaded.
    pub fn edge_id(&self, eord: EdgeOrd, pages: &PageSet) -> Result<Option<EdgeId>> {
        Ok(self.eid.get(eord.index(), pages)?.and_then(EdgeId::new))
    }

    /// The `EdgeOrd` of an indexed edge, from loaded `eid` pages.
    ///
    /// # Errors
    ///
    /// `corrupt` when the page was not loaded.
    pub fn find_edge_ord(&self, eid: EdgeId, pages: &PageSet) -> Result<Option<EdgeOrd>> {
        Ok(self
            .eid
            .find(eid.get(), pages)?
            .and_then(|i| u32::try_from(i).ok())
            .map(EdgeOrd::new))
    }

    /// The number of indexed edges whose `edge_id` is at most `eid`, from
    /// the loaded `eid` pages of [`Self::edge_ord_pages`].
    ///
    /// # Errors
    ///
    /// `corrupt` when the page was not loaded.
    pub fn edge_ord_bound(&self, eid: EdgeId, pages: &PageSet) -> Result<usize> {
        self.eid.count_le(eid.get(), pages)
    }

    /// The row of the canonical `edges` file that holds `eid`, from loaded
    /// `eck` pages.
    ///
    /// # Errors
    ///
    /// `corrupt` when the page was not loaded.
    pub fn find_canonical_edge_row(&self, eid: EdgeId, pages: &PageSet) -> Result<Option<u32>> {
        Ok(self
            .eck
            .find(eid.get(), pages)?
            .and_then(|i| u32::try_from(i).ok()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use normadb_arith::hash::sha256;

    fn vid(x: u64) -> VersionId {
        VersionId::new(x).unwrap()
    }
    fn nid(x: u32) -> NodeId {
        NodeId::new(x).unwrap()
    }
    fn eid(x: u64) -> EdgeId {
        EdgeId::new(x).unwrap()
    }

    fn input() -> RowsInput {
        RowsInput {
            versions: vec![
                RowsVersion {
                    version_id: vid(50),
                    node_id: nid(7),
                    passage_count: 2,
                    block_count: 1,
                },
                RowsVersion {
                    version_id: vid(10),
                    node_id: nid(3),
                    passage_count: 0,
                    block_count: 2,
                },
                RowsVersion {
                    version_id: vid(30),
                    node_id: nid(7),
                    passage_count: 3,
                    block_count: 1,
                },
                RowsVersion {
                    version_id: vid(20),
                    node_id: nid(9),
                    passage_count: 1,
                    block_count: 0,
                },
            ],
            indexed_edges: vec![eid(900), eid(100), eid(500)],
            canonical_edges: vec![eid(100), eid(400), eid(500)],
            redirects: vec![
                RedirectRow {
                    node_id: nid(4),
                    redirect_to: Some(nid(5)),
                    tx: Tx::new(2).unwrap(),
                },
                RedirectRow {
                    node_id: nid(4),
                    redirect_to: None,
                    tx: Tx::new(8).unwrap(),
                },
                RedirectRow {
                    node_id: nid(2),
                    redirect_to: Some(nid(9)),
                    tx: Tx::new(3).unwrap(),
                },
            ],
        }
    }

    #[test]
    fn round_trip() {
        let f = build_rows(ContainerParams::default(), &input()).unwrap();
        let r = RowsSidecar::open(f).unwrap();
        assert_eq!(r.version_count(), 4);
        assert_eq!(r.version_id(VersionOrd::new(2)), Some(vid(30)));
        assert_eq!(r.version_id(VersionOrd::new(4)), None);
        assert_eq!(r.node_id(VersionOrd::new(3)), Some(nid(9)));
        assert_eq!(r.passage_range(VersionOrd::new(0)), 0..2);
        assert_eq!(r.passage_range(VersionOrd::new(1)), 2..2);
        assert_eq!(r.passage_range(VersionOrd::new(2)), 2..5);
        assert_eq!(r.block_range(VersionOrd::new(1)), 1..3);
        assert_eq!(r.version_of_passage(4), Some(VersionOrd::new(2)));
        assert_eq!(r.version_of_passage(5), Some(VersionOrd::new(3)));
        assert_eq!(r.version_of_passage(6), None);
        for (i, v) in [50u64, 10, 30, 20].into_iter().enumerate() {
            assert_eq!(r.find_version_ord(vid(v)), Some(VersionOrd::new(i as u32)));
        }
        assert_eq!(r.find_version_ord(vid(11)), None);
        assert_eq!(
            r.find_node_versions(nid(7)),
            vec![VersionOrd::new(0), VersionOrd::new(2)]
        );
        assert_eq!(r.find_node_versions(nid(3)), vec![VersionOrd::new(1)]);
        assert!(r.find_node_versions(nid(1000)).is_empty());
        assert_eq!(r.edge_id(EdgeOrd::new(0)), Some(eid(100)));
        assert_eq!(r.edge_id(EdgeOrd::new(2)), Some(eid(900)));
        assert_eq!(r.find_edge_ord(eid(500)), Some(EdgeOrd::new(1)));
        assert_eq!(r.find_canonical_edge_row(eid(400)), Some(1));
        assert_eq!(r.find_canonical_edge_row(eid(900)), None);
        let red = r.redirects();
        assert_eq!(red.len(), 2);
        assert_eq!(red[0].node_id, nid(2));
        assert_eq!(red[1].redirect_to, None);
        assert_eq!(red[1].tx.get(), 8);
        assert_eq!(r.find_redirect(nid(2)).unwrap().redirect_to, Some(nid(9)));
        assert!(r.find_redirect(nid(3)).is_none());
    }

    #[test]
    fn deterministic_rebuild() {
        let a = build_rows(ContainerParams::default(), &input()).unwrap();
        let mut shuffled = input();
        shuffled.indexed_edges.reverse();
        shuffled.redirects.reverse();
        let b = build_rows(ContainerParams::default(), &shuffled).unwrap();
        assert_eq!(sha256(&a), sha256(&b));
    }

    #[test]
    fn rejects_bad_input() {
        let mut i = input();
        i.versions[1].version_id = vid(50);
        assert!(build_rows(ContainerParams::default(), &i).is_err());
        let mut i = input();
        i.canonical_edges.reverse();
        assert!(build_rows(ContainerParams::default(), &i).is_err());
    }

    #[test]
    fn empty_segment() {
        let f = build_rows(ContainerParams::default(), &RowsInput::default()).unwrap();
        let r = RowsSidecar::open(f).unwrap();
        assert_eq!(r.version_count(), 0);
        assert!(r.find_node_versions(nid(1)).is_empty());
        assert_eq!(r.version_of_passage(0), None);
    }

    fn many_edges() -> (Vec<u8>, Vec<u64>, Vec<u64>) {
        let indexed: Vec<u64> = (0..(2 * U64_PAGE_ENTRIES + 123) as u64)
            .map(|i| 10 + i * 3)
            .collect();
        let canonical: Vec<u64> = (0..(3 * U64_PAGE_ENTRIES + 5) as u64)
            .map(|i| 7 + i * 5)
            .collect();
        let mut i = input();
        i.indexed_edges = indexed.iter().rev().map(|&e| eid(e)).collect();
        i.canonical_edges = canonical.iter().map(|&e| eid(e)).collect();
        (
            build_rows(ContainerParams::default(), &i).unwrap(),
            indexed,
            canonical,
        )
    }

    fn paged(f: &[u8], chunk: u64) -> LazyRowsSidecar {
        use crate::lazy::testing::{paged_lazy_sections, stream_open};
        stream_open(
            f,
            LazyRowsSidecar::opener(&paged_lazy_sections(f)).unwrap(),
            chunk,
        )
        .unwrap()
    }

    fn eid_pages(r: &LazyRowsSidecar, f: &[u8], ords: &[u32]) -> PageSet {
        let plan = r.edge_id_pages(ords.iter().map(|&o| EdgeOrd::new(o)));
        let fetched = crate::lazy::testing::fetch(f, r.eid_fetch_ranges(&plan).unwrap());
        r.load_eid_pages(&plan, &fetched).unwrap()
    }

    fn eck_pages(r: &LazyRowsSidecar, f: &[u8], ids: &[u64]) -> PageSet {
        let plan = r.canonical_edge_pages(ids.iter().map(|&e| eid(e)));
        let fetched = crate::lazy::testing::fetch(f, r.eck_fetch_ranges(&plan).unwrap());
        r.load_eck_pages(&plan, &fetched).unwrap()
    }

    #[test]
    fn paged_rows_match_the_whole_file() {
        let (f, indexed, canonical) = many_edges();
        let whole = RowsSidecar::open(f.clone()).unwrap();
        let resident = LazyRowsSidecar::open(f.clone()).unwrap();
        assert!(!resident.is_paged());
        for chunk in [1, 40_000, u64::MAX] {
            let r = paged(&f, chunk);
            assert!(r.is_paged());
            assert_eq!(r.edge_count(), whole.edge_count());
            assert_eq!(r.canonical_edge_count(), whole.canonical_edge_count());
            assert_eq!(r.version_count(), whole.version_count());
            assert_eq!(r.redirects(), whole.redirects());
            for v in 0..5u32 {
                let o = VersionOrd::new(v);
                assert_eq!(r.version_id(o), whole.version_id(o));
                assert_eq!(r.node_id(o), whole.node_id(o));
                assert_eq!(r.passage_range(o), whole.passage_range(o));
                assert_eq!(r.block_range(o), whole.block_range(o));
            }
            let e = indexed.len() as u32;
            let ords: Vec<u32> = (0..e + 3).collect();
            let pages = eid_pages(&r, &f, &ords);
            assert_eq!(pages.len(), 3);
            for &o in &ords {
                let o = EdgeOrd::new(o);
                assert_eq!(r.edge_id(o, &pages).unwrap(), whole.edge_id(o));
                assert_eq!(
                    resident.edge_id(o, &PageSet::new()).unwrap(),
                    whole.edge_id(o)
                );
            }
            let probes: Vec<u64> = indexed
                .iter()
                .flat_map(|&x| [x - 1, x, x + 1])
                .chain([1, 2, u64::MAX])
                .collect();
            let plan = r.edge_ord_pages(probes.iter().map(|&x| eid(x)));
            let fetched = crate::lazy::testing::fetch(&f, r.eid_fetch_ranges(&plan).unwrap());
            let pages = r.load_eid_pages(&plan, &fetched).unwrap();
            for &x in &probes {
                assert_eq!(
                    r.find_edge_ord(eid(x), &pages).unwrap(),
                    whole.find_edge_ord(eid(x))
                );
            }
            let probes: Vec<u64> = canonical
                .iter()
                .flat_map(|&x| [x - 1, x, x + 1])
                .chain([1, 2, u64::MAX])
                .collect();
            let pages = eck_pages(&r, &f, &probes);
            assert_eq!(pages.len(), 4);
            for &x in &probes {
                assert_eq!(
                    r.find_canonical_edge_row(eid(x), &pages).unwrap(),
                    whole.find_canonical_edge_row(eid(x)),
                    "{x}"
                );
                assert_eq!(
                    resident
                        .find_canonical_edge_row(eid(x), &PageSet::new())
                        .unwrap(),
                    whole.find_canonical_edge_row(eid(x))
                );
            }
            let section_bytes = 8 * (indexed.len() + canonical.len()) as u64;
            let fences = r.resident_bytes() - r.core.resident_bytes();
            assert!(fences * 100 < section_bytes, "{fences} vs {section_bytes}");
            assert!(r.resident_bytes() + section_bytes - fences <= resident.resident_bytes());
        }
    }

    #[test]
    fn paged_rows_plan_only_the_pages_they_need() {
        let (f, indexed, _) = many_edges();
        let r = paged(&f, u64::MAX);
        let last = indexed.len() as u32 - 1;
        let pages = eid_pages(&r, &f, &[0, last]);
        assert_eq!(pages.len(), 2);
        assert_eq!(r.edge_id(EdgeOrd::new(0), &pages).unwrap(), Some(eid(10)));
        let missing = r.edge_id(EdgeOrd::new(U64_PAGE_ENTRIES as u32), &pages);
        assert_eq!(
            missing.unwrap_err().code(),
            normadb_types::ErrorCode::Corrupt
        );
        assert!(r
            .edge_id_pages([EdgeOrd::new(last + 1), EdgeOrd::new(u32::MAX)])
            .is_empty());
        assert!(r.canonical_edge_pages([eid(1), eid(u64::MAX)]).is_empty());
        let eck = eck_pages(&r, &f, &[7]);
        let wrong = r.edge_id(EdgeOrd::new(0), &eck).unwrap_err();
        assert!(
            wrong.to_string().contains("internal planning error"),
            "{wrong}"
        );
    }

    #[test]
    fn damaged_rows_pages_are_corrupt() {
        let (f, _, _) = many_edges();
        let r = paged(&f, u64::MAX);
        let plan = r.edge_id_pages([EdgeOrd::new(5)]);
        let ranges = r.eid_fetch_ranges(&plan).unwrap();
        let range = ranges[0].clone();
        let mut b = f[range.start as usize..range.end as usize].to_vec();
        b[17] ^= 0x40;
        let bad = FetchedRanges::from_pieces(vec![(range, Bytes::from(b))]).unwrap();
        let err = r.load_eid_pages(&plan, &bad).unwrap_err();
        assert_eq!(err.code(), normadb_types::ErrorCode::Corrupt);
        let err = r.load_eid_pages(&plan, &FetchedRanges::new()).unwrap_err();
        assert_eq!(err.code(), normadb_types::ErrorCode::Corrupt);

        let layout = crate::container::NrmxLayout::parse(&f).unwrap();
        for (section, at) in [("eid", 8 * 9000 + 3), ("eck", 8 * 5000 + 7)] {
            let mut g = f.clone();
            g[layout.section_range(section).unwrap().start as usize + at] ^= 0x01;
            let sections = crate::lazy::testing::paged_lazy_sections(&g);
            let err = crate::lazy::testing::stream_open(
                &g,
                LazyRowsSidecar::opener(&sections).unwrap(),
                40_000,
            )
            .unwrap_err();
            assert_eq!(err.code(), normadb_types::ErrorCode::Corrupt, "{section}");
        }
        let sections = crate::lazy::testing::paged_lazy_sections(&f);
        let mut opener = LazyRowsSidecar::opener(&sections).unwrap();
        let ranges = opener.stream_ranges(40_000);
        let r0 = ranges[0].clone();
        let err = opener
            .feed(
                r0.start + 8..r0.end,
                &f[r0.start as usize + 8..r0.end as usize],
            )
            .unwrap_err();
        assert_eq!(err.code(), normadb_types::ErrorCode::InvalidRequest);
        assert!(LazyRowsSidecar::opener(&sections)
            .unwrap()
            .finish()
            .is_err());
        assert!(crate::paged::open_resident(LazyRowsSidecar::opener(&sections).unwrap()).is_err());
    }

    #[test]
    fn empty_paged_rows() {
        let f = build_rows(ContainerParams::default(), &RowsInput::default()).unwrap();
        let r = paged(&f, 1);
        assert_eq!(r.edge_count(), 0);
        assert!(r.edge_id_pages([EdgeOrd::new(0)]).is_empty());
        assert_eq!(r.edge_id(EdgeOrd::new(0), &PageSet::new()).unwrap(), None);
        assert_eq!(
            r.find_canonical_edge_row(eid(1), &PageSet::new()).unwrap(),
            None
        );
    }
}
