//! The delta patch (spec 04 §12, kind 10): the state deltas one WAL entry
//! makes to items of older segments, keyed by permanent IDs, stored as
//! `wal/<wal_id>.patch.nrmx`.
//!
//! | Section | Content |
//! |---|---|
//! | `meta` | `tx: u64`, `wal_id: u64`, 16 reserved zero bytes |
//! | `vseg` | `u64[N]`: segment of each overridden version |
//! | `vid` | `u64[N]`: `VersionId` of each overridden version |
//! | `vstate` | `N` records of 24 bytes, the layout of the state patch (§11) |
//! | `soff` | `u64[N+1]`: record index of each override's first shadow record in `srec` |
//! | `srec` | 12-byte shadow records `(from, to, a)`, sorted by `from` within an override |
//! | `eseg` | `u64[M]`: segment of each tombstoned edge |
//! | `eid` | `u64[M]`: `EdgeId` of each tombstoned edge |
//!
//! Overrides are strictly ascending by `(segment_id, version_id)` and
//! tombstones by `(segment_id, edge_id)`; every ID is non-zero. The header's
//! `segment_id` is the `wal_id`. `srec[soff[i] .. soff[i+1])` is the complete
//! current shadow list of override `i`, empty when it has none.

use std::collections::BTreeSet;

use bytes::Bytes;
use normadb_types::{EdgeId, Result, SegmentId, Sha256, ShadowRecord, Tx, VersionId};

use crate::container::{ContainerParams, NrmxReader, NrmxWriter, SidecarKind};
use crate::le::{corrupt, element_count, expect_len, invalid, rd_u64, to_u64, u64_at};
use crate::patch::{fixed_record, VersionStateOverride, VSTATE_LEN};
use crate::shadow::{
    check_input, check_offsets, check_shadow_list, offset_at, push_record, records,
};

/// Size of the `meta` section.
pub const DELTA_META_LEN: usize = 32;

/// One overridden version of an older segment: its current state and its
/// complete current shadow list.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct DeltaVersionOverride {
    /// The segment holding the version.
    pub segment_id: SegmentId,
    /// The overridden version.
    pub version_id: VersionId,
    /// Its current state.
    pub state: VersionStateOverride,
    /// Its complete current shadow records (spec 04 §4.1), sorted by
    /// `from`; empty when it has none.
    pub shadows: Vec<ShadowRecord>,
}

impl DeltaVersionOverride {
    /// The sort key `(segment_id, version_id)`.
    #[must_use]
    #[inline]
    pub fn key(&self) -> (SegmentId, VersionId) {
        (self.segment_id, self.version_id)
    }
}

/// An edge of an older segment that is no longer current.
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DeltaEdgeTombstone {
    /// The segment holding the edge.
    pub segment_id: SegmentId,
    /// The tombstoned edge.
    pub edge_id: EdgeId,
}

/// The content of a delta patch, as the committer derives it.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct DeltaPatchInput {
    /// The commit of the WAL entry.
    pub tx: Tx,
    /// The WAL entry.
    pub wal_id: SegmentId,
    /// The overridden versions, in any order.
    pub version_overrides: Vec<DeltaVersionOverride>,
    /// The tombstoned edges, in any order.
    pub edge_tombstones: Vec<DeltaEdgeTombstone>,
}

/// Builds a delta patch. Overrides and tombstones may be in any order; the
/// same input always gives the same bytes. Every shadow list must be in
/// canonical form (sorted, disjoint, inside the override's valid interval,
/// `a` known and after its known `asserted_at`; none when `asserted_at` is
/// unknown).
///
/// # Errors
///
/// `invalid_request` when `params.segment_id` is not `input.wal_id`, a
/// `(segment_id, version_id)` or `(segment_id, edge_id)` repeats, an
/// `asserted_at` is `DAY_MAX`, or a shadow list is not canonical.
pub fn build_delta_patch(params: ContainerParams, input: &DeltaPatchInput) -> Result<Vec<u8>> {
    if params.segment_id != input.wal_id.get() {
        return Err(invalid(
            "delta patch container segment_id must be its wal_id",
        ));
    }
    let mut overrides: Vec<&DeltaVersionOverride> = input.version_overrides.iter().collect();
    overrides.sort_unstable_by_key(|o| o.key());
    if overrides.windows(2).any(|w| w[0].key() == w[1].key()) {
        return Err(invalid("duplicate (segment_id, version_id) in delta patch"));
    }
    let mut tombstones = input.edge_tombstones.clone();
    tombstones.sort_unstable();
    if tombstones.windows(2).any(|w| w[0] == w[1]) {
        return Err(invalid("duplicate (segment_id, edge_id) in delta patch"));
    }

    let mut meta = vec![0u8; DELTA_META_LEN];
    meta[0..8].copy_from_slice(&input.tx.get().to_le_bytes());
    meta[8..16].copy_from_slice(&input.wal_id.get().to_le_bytes());
    let n = overrides.len();
    let mut vseg = Vec::with_capacity(n * 8);
    let mut vid = Vec::with_capacity(n * 8);
    let mut vstate = Vec::with_capacity(n * VSTATE_LEN);
    let mut soff = Vec::with_capacity((n + 1) * 8);
    let mut srec = Vec::new();
    let mut total = 0usize;
    soff.extend_from_slice(&0u64.to_le_bytes());
    for o in overrides {
        let st = &o.state;
        if !st.asserted_at.is_valid() {
            return Err(invalid("override asserted_at is DAY_MAX"));
        }
        check_input(st.valid_from, st.valid_to, st.asserted_at, &o.shadows)?;
        vseg.extend_from_slice(&o.segment_id.get().to_le_bytes());
        vid.extend_from_slice(&o.version_id.get().to_le_bytes());
        vstate.extend_from_slice(&st.encode());
        for r in &o.shadows {
            push_record(&mut srec, r);
        }
        total += o.shadows.len();
        soff.extend_from_slice(&to_u64(total).to_le_bytes());
    }
    let m = tombstones.len();
    let mut eseg = Vec::with_capacity(m * 8);
    let mut eid = Vec::with_capacity(m * 8);
    for t in &tombstones {
        eseg.extend_from_slice(&t.segment_id.get().to_le_bytes());
        eid.extend_from_slice(&t.edge_id.get().to_le_bytes());
    }

    let mut w = NrmxWriter::new(SidecarKind::DeltaPatch, params);
    w.section("meta", meta)?;
    w.section("vseg", vseg)?;
    w.section("vid", vid)?;
    w.section("vstate", vstate)?;
    w.section("soff", soff)?;
    w.section("srec", srec)?;
    w.section("eseg", eseg)?;
    w.section("eid", eid)?;
    w.finish()
}

/// A validated delta patch, fully decoded (delta patches are small).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeltaPatchSidecar {
    tx: Tx,
    wal_id: SegmentId,
    overrides: Vec<DeltaVersionOverride>,
    tombstones: Vec<DeltaEdgeTombstone>,
}

fn segment_at(b: &[u8], i: usize, what: &str) -> Result<SegmentId> {
    SegmentId::new(u64_at(b, i)).ok_or_else(|| corrupt(format!("{what}: segment_id is 0")))
}

impl DeltaPatchSidecar {
    /// Opens and validates a whole file built for the pack `expected_pack`.
    ///
    /// # Errors
    ///
    /// `corrupt` when `bytes` is not a valid delta patch container (header,
    /// section table, CRC32C, padding), its pack hash is not
    /// `expected_pack`, its `meta` is malformed or its reserved bytes are not
    /// zero, its `wal_id` differs from the header's `segment_id`, an ID is 0,
    /// the keys are not strictly ascending, or a shadow list is not
    /// canonical.
    pub fn parse(bytes: Bytes, expected_pack: Sha256) -> Result<Self> {
        let reader = NrmxReader::open_kind(bytes, SidecarKind::DeltaPatch)?;
        if reader.header().params.pack_sha256 != expected_pack.0 {
            return Err(corrupt("delta patch was built for another pack"));
        }
        Self::from_reader(&reader)
    }

    fn from_reader(reader: &NrmxReader) -> Result<Self> {
        let meta = reader.section("meta")?;
        if meta.len() != DELTA_META_LEN || meta[16..].iter().any(|&b| b != 0) {
            return Err(corrupt("bad delta patch meta"));
        }
        let tx = Tx::new(rd_u64(&meta, 0)).ok_or_else(|| corrupt("delta patch tx is 0"))?;
        let wal_id =
            SegmentId::new(rd_u64(&meta, 8)).ok_or_else(|| corrupt("delta patch wal_id is 0"))?;
        if reader.header().params.segment_id != wal_id.get() {
            return Err(corrupt(
                "delta patch wal_id differs from the header segment_id",
            ));
        }

        let vseg = reader.section("vseg")?;
        let n = element_count(&vseg, 8, "vseg")?;
        let vid = reader.section("vid")?;
        expect_len(&vid, 8, n, "vid")?;
        let vstate = reader.section("vstate")?;
        expect_len(&vstate, VSTATE_LEN, n, "vstate")?;
        let soff = reader.section("soff")?;
        let srec = reader.section("srec")?;
        check_offsets(&soff, n, &srec, false)?;
        let mut overrides: Vec<DeltaVersionOverride> = Vec::with_capacity(n);
        for (i, c) in vstate.chunks_exact(VSTATE_LEN).enumerate() {
            let segment_id = segment_at(&vseg, i, "vseg")?;
            let version_id =
                VersionId::new(u64_at(&vid, i)).ok_or_else(|| corrupt("vid: version_id is 0"))?;
            let state = VersionStateOverride::decode(fixed_record(c))?;
            let shadows = records(&srec, offset_at(&soff, i), offset_at(&soff, i + 1));
            check_shadow_list(
                state.valid_from,
                state.valid_to,
                state.asserted_at,
                &shadows,
            )
            .map_err(corrupt)?;
            let o = DeltaVersionOverride {
                segment_id,
                version_id,
                state,
                shadows,
            };
            if overrides.last().is_some_and(|p| p.key() >= o.key()) {
                return Err(corrupt(format!(
                    "overrides are not strictly ascending at position {i}"
                )));
            }
            overrides.push(o);
        }

        let eseg = reader.section("eseg")?;
        let m = element_count(&eseg, 8, "eseg")?;
        let eid = reader.section("eid")?;
        expect_len(&eid, 8, m, "eid")?;
        let mut tombstones: Vec<DeltaEdgeTombstone> = Vec::with_capacity(m);
        for i in 0..m {
            let t = DeltaEdgeTombstone {
                segment_id: segment_at(&eseg, i, "eseg")?,
                edge_id: EdgeId::new(u64_at(&eid, i))
                    .ok_or_else(|| corrupt("eid: edge_id is 0"))?,
            };
            if tombstones.last().is_some_and(|p| *p >= t) {
                return Err(corrupt(format!(
                    "tombstones are not strictly ascending at position {i}"
                )));
            }
            tombstones.push(t);
        }
        Ok(Self {
            tx,
            wal_id,
            overrides,
            tombstones,
        })
    }

    /// The commit of the WAL entry.
    #[must_use]
    #[inline]
    pub fn tx(&self) -> Tx {
        self.tx
    }

    /// The WAL entry.
    #[must_use]
    #[inline]
    pub fn wal_id(&self) -> SegmentId {
        self.wal_id
    }

    /// True when the patch overrides no version and tombstones no edge.
    #[must_use]
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.overrides.is_empty() && self.tombstones.is_empty()
    }

    /// Every override, ascending by `(segment_id, version_id)`.
    #[must_use]
    #[inline]
    pub fn version_overrides(&self) -> &[DeltaVersionOverride] {
        &self.overrides
    }

    /// Every tombstone, ascending by `(segment_id, edge_id)`.
    #[must_use]
    #[inline]
    pub fn edge_tombstones(&self) -> &[DeltaEdgeTombstone] {
        &self.tombstones
    }

    /// Every segment with an override or a tombstone.
    #[must_use]
    pub fn touched_segments(&self) -> BTreeSet<SegmentId> {
        self.overrides
            .iter()
            .map(|o| o.segment_id)
            .chain(self.tombstones.iter().map(|t| t.segment_id))
            .collect()
    }

    /// The overrides of versions of `segment`, ascending by `version_id`.
    #[must_use]
    pub fn overrides_for_segment(&self, segment: SegmentId) -> &[DeltaVersionOverride] {
        let lo = self.overrides.partition_point(|o| o.segment_id < segment);
        let hi = self.overrides.partition_point(|o| o.segment_id <= segment);
        self.overrides.get(lo..hi).unwrap_or_default()
    }

    /// The tombstones of edges of `segment`, ascending by `edge_id`.
    #[must_use]
    pub fn tombstones_for_segment(&self, segment: SegmentId) -> &[DeltaEdgeTombstone] {
        let lo = self.tombstones.partition_point(|t| t.segment_id < segment);
        let hi = self.tombstones.partition_point(|t| t.segment_id <= segment);
        self.tombstones.get(lo..hi).unwrap_or_default()
    }

    /// The override of `version` in `segment`, if any.
    #[must_use]
    pub fn get(&self, segment: SegmentId, version: VersionId) -> Option<&DeltaVersionOverride> {
        self.overrides
            .binary_search_by_key(&(segment, version), DeltaVersionOverride::key)
            .ok()
            .and_then(|i| self.overrides.get(i))
    }

    /// True when `edge` of `segment` is tombstoned.
    #[must_use]
    pub fn is_edge_tombstoned(&self, segment: SegmentId, edge: EdgeId) -> bool {
        self.tombstones
            .binary_search(&DeltaEdgeTombstone {
                segment_id: segment,
                edge_id: edge,
            })
            .is_ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::container::NrmxLayout;
    use crate::patch::{build_patch, PatchOverride};
    use normadb_arith::hash::sha256;
    use normadb_types::{Assertion, Day, Lifecycle, VersionOrd};
    use roaring::RoaringBitmap;

    const PACK: [u8; 32] = [0x5A; 32];

    fn seg(n: u64) -> SegmentId {
        SegmentId::new(n).unwrap()
    }

    fn params(wal: u64) -> ContainerParams {
        ContainerParams {
            layout_epoch: 2,
            segment_id: wal,
            pack_sha256: PACK,
        }
    }

    fn st(from: i32, l: Lifecycle, gone: bool) -> VersionStateOverride {
        VersionStateOverride {
            valid_from: Day(from),
            valid_to: Day(from + 10),
            asserted_at: Assertion::known(Day(from)),
            acl_set_id: 3,
            flags: 1,
            lifecycle: l,
            tier: 2,
            gone,
        }
    }

    fn rec(from: i32, to: i32, a: i32) -> ShadowRecord {
        ShadowRecord {
            from: Day(from),
            to: Day(to),
            a: Day(a),
        }
    }

    fn ov(
        s: u64,
        v: u64,
        state: VersionStateOverride,
        shadows: Vec<ShadowRecord>,
    ) -> DeltaVersionOverride {
        DeltaVersionOverride {
            segment_id: seg(s),
            version_id: VersionId::new(v).unwrap(),
            state,
            shadows,
        }
    }

    fn tomb(s: u64, e: u64) -> DeltaEdgeTombstone {
        DeltaEdgeTombstone {
            segment_id: seg(s),
            edge_id: EdgeId::new(e).unwrap(),
        }
    }

    fn sample() -> DeltaPatchInput {
        DeltaPatchInput {
            tx: Tx::new(77).unwrap(),
            wal_id: seg(0x90),
            version_overrides: vec![
                ov(0x20, 5, st(5, Lifecycle::Retracted, false), vec![]),
                ov(
                    0x10,
                    9,
                    st(1, Lifecycle::Verified, true),
                    vec![rec(3, 5, 7)],
                ),
                ov(
                    0x10,
                    2,
                    st(20, Lifecycle::Verified, false),
                    vec![rec(21, 23, 30), rec(25, 30, 31)],
                ),
                ov(0x30, u64::MAX, st(0, Lifecycle::Proposed, false), vec![]),
            ],
            edge_tombstones: vec![
                tomb(0x30, 4),
                tomb(0x10, 100_000),
                tomb(0x10, 1),
                tomb(0x40, u64::MAX),
            ],
        }
    }

    fn parse(bytes: Vec<u8>) -> Result<DeltaPatchSidecar> {
        DeltaPatchSidecar::parse(Bytes::from(bytes), Sha256(PACK))
    }

    fn rebuild(f: &[u8], p: ContainerParams, name: &str, bytes: Vec<u8>) -> Vec<u8> {
        let r = NrmxReader::open(f.to_vec()).unwrap();
        let mut w = NrmxWriter::new(SidecarKind::DeltaPatch, p);
        let mut replacement = Some(bytes);
        for n in SidecarKind::DeltaPatch.section_names() {
            let b = match replacement.take_if(|_| *n == name) {
                Some(b) => b,
                None => r.section(n).unwrap().to_vec(),
            };
            w.section(n, b).unwrap();
        }
        w.finish().unwrap()
    }

    fn u64s(v: &[u64]) -> Vec<u8> {
        v.iter().flat_map(|x| x.to_le_bytes()).collect()
    }

    #[test]
    fn round_trip_across_segments() {
        let input = sample();
        let f = build_delta_patch(params(0x90), &input).unwrap();
        let p = parse(f.clone()).unwrap();
        assert_eq!(p.tx(), input.tx);
        assert_eq!(p.wal_id(), input.wal_id);
        assert!(!p.is_empty());

        let keys: Vec<(u64, u64)> = p
            .version_overrides()
            .iter()
            .map(|o| (o.segment_id.get(), o.version_id.get()))
            .collect();
        assert_eq!(keys, [(0x10, 2), (0x10, 9), (0x20, 5), (0x30, u64::MAX)]);
        for o in &input.version_overrides {
            assert_eq!(p.get(o.segment_id, o.version_id), Some(o));
        }
        assert!(p.get(seg(0x10), VersionId::new(5).unwrap()).is_none());
        assert!(p.get(seg(0x20), VersionId::new(2).unwrap()).is_none());

        let tombs: Vec<(u64, u64)> = p
            .edge_tombstones()
            .iter()
            .map(|t| (t.segment_id.get(), t.edge_id.get()))
            .collect();
        assert_eq!(
            tombs,
            [(0x10, 1), (0x10, 100_000), (0x30, 4), (0x40, u64::MAX)]
        );
        for t in &input.edge_tombstones {
            assert!(p.is_edge_tombstoned(t.segment_id, t.edge_id));
        }
        assert!(!p.is_edge_tombstoned(seg(0x20), EdgeId::new(4).unwrap()));

        assert_eq!(
            p.touched_segments()
                .into_iter()
                .map(SegmentId::get)
                .collect::<Vec<_>>(),
            [0x10, 0x20, 0x30, 0x40]
        );
        let s10 = p.overrides_for_segment(seg(0x10));
        assert_eq!(s10.len(), 2);
        assert_eq!(s10[0].shadows, vec![rec(21, 23, 30), rec(25, 30, 31)]);
        assert_eq!(s10[1].shadows, vec![rec(3, 5, 7)]);
        assert_eq!(p.overrides_for_segment(seg(0x20)).len(), 1);
        assert!(p.overrides_for_segment(seg(0x40)).is_empty());
        assert!(p.overrides_for_segment(seg(0x15)).is_empty());
        assert_eq!(p.tombstones_for_segment(seg(0x10)).len(), 2);
        assert_eq!(p.tombstones_for_segment(seg(0x40)), [tomb(0x40, u64::MAX)]);
        assert!(p.tombstones_for_segment(seg(0x20)).is_empty());

        let r = NrmxReader::open(f).unwrap();
        assert_eq!(r.header().kind, SidecarKind::DeltaPatch);
        assert_eq!(r.header().params, params(0x90));
        let meta = r.section("meta").unwrap();
        assert_eq!(meta.len(), 32);
        assert_eq!(&meta[0..8], &77u64.to_le_bytes());
        assert_eq!(&meta[8..16], &0x90u64.to_le_bytes());
        assert!(meta[16..].iter().all(|&b| b == 0));
        assert_eq!(r.section("vseg").unwrap(), u64s(&[0x10, 0x10, 0x20, 0x30]));
        assert_eq!(r.section("vid").unwrap(), u64s(&[2, 9, 5, u64::MAX]));
        assert_eq!(r.section("soff").unwrap(), u64s(&[0, 2, 3, 3, 3]));
        assert_eq!(r.section("eseg").unwrap(), u64s(&[0x10, 0x10, 0x30, 0x40]));
        assert_eq!(r.section("eid").unwrap(), u64s(&[1, 100_000, 4, u64::MAX]));
    }

    #[test]
    fn records_match_the_state_patch_layout() {
        let input = sample();
        let f = build_delta_patch(params(0x90), &input).unwrap();
        let sorted: Vec<PatchOverride> = parse(f.clone())
            .unwrap()
            .version_overrides()
            .iter()
            .enumerate()
            .map(|(i, o)| {
                PatchOverride::new(VersionOrd::new(u32::try_from(i).unwrap()), o.state)
                    .with_shadows(o.shadows.clone())
            })
            .collect();
        let sp = build_patch(
            ContainerParams::default(),
            input.tx,
            &sorted,
            &RoaringBitmap::new(),
        )
        .unwrap();
        let delta = NrmxReader::open(f).unwrap();
        let state = NrmxReader::open(sp).unwrap();
        for name in ["vstate", "soff", "srec"] {
            assert_eq!(
                delta.section(name).unwrap(),
                state.section(name).unwrap(),
                "{name}"
            );
        }
        assert_eq!(delta.section("vstate").unwrap().len(), 4 * 24);
        assert_eq!(delta.section("srec").unwrap().len(), 3 * 12);
    }

    #[test]
    fn bytes_do_not_depend_on_input_order() {
        let input = sample();
        let f = build_delta_patch(params(0x90), &input).unwrap();
        let mut rev = input.clone();
        rev.version_overrides.reverse();
        rev.edge_tombstones.reverse();
        let g = build_delta_patch(params(0x90), &rev).unwrap();
        assert_eq!(sha256(&f), sha256(&g));
        assert_eq!(f, build_delta_patch(params(0x90), &input).unwrap());
    }

    #[test]
    fn empty_delta_patch() {
        let input = DeltaPatchInput {
            tx: Tx::new(1).unwrap(),
            wal_id: seg(1),
            version_overrides: Vec::new(),
            edge_tombstones: Vec::new(),
        };
        let f = build_delta_patch(params(1), &input).unwrap();
        let p = parse(f).unwrap();
        assert!(p.is_empty());
        assert!(p.version_overrides().is_empty());
        assert!(p.edge_tombstones().is_empty());
        assert!(p.touched_segments().is_empty());
        assert!(p.overrides_for_segment(seg(1)).is_empty());
        assert!(p.tombstones_for_segment(seg(1)).is_empty());
        assert_eq!(p.tx(), Tx::new(1).unwrap());
    }

    #[test]
    fn rejects_duplicate_keys() {
        let mut dup = sample();
        dup.version_overrides
            .push(ov(0x20, 5, st(9, Lifecycle::Verified, false), vec![]));
        assert_eq!(
            build_delta_patch(params(0x90), &dup).unwrap_err().code(),
            normadb_types::ErrorCode::InvalidRequest
        );
        let mut dup = sample();
        dup.edge_tombstones.push(tomb(0x10, 1));
        assert_eq!(
            build_delta_patch(params(0x90), &dup).unwrap_err().code(),
            normadb_types::ErrorCode::InvalidRequest
        );
        let mut same_id_other_segment = sample();
        same_id_other_segment.version_overrides.push(ov(
            0x21,
            5,
            st(9, Lifecycle::Verified, false),
            vec![],
        ));
        same_id_other_segment.edge_tombstones.push(tomb(0x11, 1));
        assert!(build_delta_patch(params(0x90), &same_id_other_segment).is_ok());
    }

    #[test]
    fn validates_shadow_lists_and_states() {
        let base = sample();
        for shadows in [
            vec![rec(5, 6, 9), rec(1, 2, 9)],
            vec![rec(1, 3, 9), rec(2, 4, 9)],
            vec![rec(5, 12, 9)],
            vec![rec(1, 2, 0)],
            vec![rec(2, 2, 9)],
        ] {
            let mut bad = base.clone();
            bad.version_overrides[1].shadows = shadows;
            assert!(build_delta_patch(params(0x90), &bad).is_err());
        }
        let mut undated = base.clone();
        undated.version_overrides[1].state.asserted_at = Assertion::UNKNOWN;
        assert!(build_delta_patch(params(0x90), &undated).is_err());
        undated.version_overrides[1].shadows.clear();
        assert!(build_delta_patch(params(0x90), &undated).is_ok());
        let mut day_max = base;
        day_max.version_overrides[0].state.asserted_at = Assertion::from_raw(i32::MAX);
        assert!(build_delta_patch(params(0x90), &day_max).is_err());
    }

    #[test]
    fn rejects_mismatched_identity() {
        let input = sample();
        assert!(build_delta_patch(params(0x91), &input).is_err());
        let f = build_delta_patch(params(0x90), &input).unwrap();
        let e = DeltaPatchSidecar::parse(Bytes::from(f.clone()), Sha256([0; 32])).unwrap_err();
        assert_eq!(e.code(), normadb_types::ErrorCode::Corrupt);
        let other_header = rebuild(&f, params(0x91), "vseg", u64s(&[0x10, 0x10, 0x20, 0x30]));
        assert!(parse(other_header).is_err());
        let mut p = params(0x90);
        p.pack_sha256 = [1; 32];
        assert!(DeltaPatchSidecar::parse(
            Bytes::from(rebuild(&f, p, "eid", u64s(&[1, 100_000, 4, u64::MAX]))),
            Sha256([1; 32])
        )
        .is_ok());
    }

    #[test]
    fn detects_crc_and_reserved_byte_corruption() {
        let f = build_delta_patch(params(0x90), &sample()).unwrap();
        let layout = NrmxLayout::parse(&f).unwrap();
        for name in SidecarKind::DeltaPatch.section_names() {
            let e = layout.entry(name).unwrap();
            if e.length == 0 {
                continue;
            }
            let mut bad = f.clone();
            let at = usize::try_from(e.offset).unwrap();
            bad[at] ^= 0x01;
            let err = parse(bad).unwrap_err();
            assert_eq!(err.code(), normadb_types::ErrorCode::Corrupt, "{name}");
        }
        let mut padded = f.clone();
        let last = padded.len() - 1;
        padded[last] = 1;
        assert!(parse(padded).is_err());

        let r = NrmxReader::open(f.as_slice().to_vec()).unwrap();
        let mut meta = r.section("meta").unwrap().to_vec();
        meta[31] = 1;
        assert!(parse(rebuild(&f, params(0x90), "meta", meta)).is_err());
        let mut short = r.section("meta").unwrap().to_vec();
        short.truncate(24);
        assert!(parse(rebuild(&f, params(0x90), "meta", short)).is_err());
        let mut zero_tx = r.section("meta").unwrap().to_vec();
        zero_tx[0..8].fill(0);
        assert!(parse(rebuild(&f, params(0x90), "meta", zero_tx)).is_err());
        let mut vstate = r.section("vstate").unwrap().to_vec();
        vstate[23] = 1;
        assert!(parse(rebuild(&f, params(0x90), "vstate", vstate)).is_err());
    }

    #[test]
    fn rejects_unsorted_or_malformed_sections() {
        let f = build_delta_patch(params(0x90), &sample()).unwrap();
        let cases: [(&str, Vec<u8>); 10] = [
            ("vseg", u64s(&[0x10, 0x10, 0x30, 0x20])),
            ("vseg", u64s(&[0x10, 0x10, 0x20, 0])),
            ("vseg", u64s(&[0x10, 0x10, 0x20])),
            ("vid", u64s(&[9, 2, 5, u64::MAX])),
            ("vid", u64s(&[2, 2, 5, u64::MAX])),
            ("vid", u64s(&[0, 9, 5, u64::MAX])),
            ("eseg", u64s(&[0x10, 0x10, 0x40, 0x30])),
            ("eid", u64s(&[1, 1, 4, u64::MAX])),
            ("eid", u64s(&[1, 100_000, 0, u64::MAX])),
            ("soff", u64s(&[0, 1, 3, 3, 3])),
        ];
        for (name, bytes) in cases {
            let bad = rebuild(&f, params(0x90), name, bytes);
            let err = parse(bad).unwrap_err();
            assert_eq!(err.code(), normadb_types::ErrorCode::Corrupt, "{name}");
        }
        assert!(parse(rebuild(&f, params(0x90), "eid", u64s(&[1, 2]))).is_err());
        assert!(parse(rebuild(&f, params(0x90), "srec", vec![0; 13])).is_err());
        let state = build_patch(
            params(0x90),
            Tx::new(1).unwrap(),
            &[],
            &RoaringBitmap::new(),
        )
        .unwrap();
        assert!(parse(state).is_err());
    }
}
