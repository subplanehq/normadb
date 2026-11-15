//! The state patch (spec 04 §11, kind 9): for one older segment, every item
//! whose state changed after the segment was built.
//!
//! | Section | Content |
//! |---|---|
//! | `meta` | `tx: u64`, padded to 32 bytes |
//! | `vord` | `u32[N]`: sorted `VersionOrd`s whose state is overridden |
//! | `vstate` | `N` records of 24 bytes |
//! | `soff` | `u64[N+1]`: record index of each override's first shadow record in `srec` |
//! | `srec` | 12-byte shadow records `(from, to, a)`, sorted by `from` within an override |
//! | `etomb` | canonical Roaring bitmap of `EdgeOrd`s that are no longer current |
//!
//! Override record (spec 04 §11):
//!
//! ```text
//! 0   4   valid_from     4   4   valid_to
//! 8   4   asserted_at    (i32::MIN if unknown)
//! 12  4   acl_set_id     16  4   flags
//! 20  1   lifecycle      21  1   tier
//! 22  1   gone           23  1   reserved (0)
//! ```
//!
//! `srec[soff[i] .. soff[i+1])` is the complete current shadow list of
//! override `i`, empty when it has none. Overrides are evaluated on their
//! own against the full read context and are never gated by the temporal
//! sidecar's `assert_lo` / `assert_hi`.

use bytes::Bytes;
use normadb_arith::roaring_canon::{deserialize_canonical_roaring, serialize_canonical_roaring};
use normadb_types::{
    is_effective, Assertion, Day, EdgeOrd, Lifecycle, Result, ShadowRecord, Tx, VersionOrd,
};
use roaring::RoaringBitmap;

use crate::container::{ContainerParams, NrmxReader, NrmxWriter, SidecarKind};
use crate::le::{
    check_sorted, corrupt, element_count, expect_len, invalid, partition_point, rd_i32, rd_u32,
    rd_u64, to_u64, u32_at,
};
use crate::shadow::{
    check_input, check_offsets, check_shadow_list, offset_at, push_record, records, records_into,
    records_iter,
};

/// Size of an override record.
pub const VSTATE_LEN: usize = 24;

/// A `chunks_exact(VSTATE_LEN)` chunk as a fixed-size array.
#[inline]
pub(crate) fn fixed_record(c: &[u8]) -> &[u8; VSTATE_LEN] {
    c.first_chunk().unwrap_or(&[0; VSTATE_LEN])
}

/// The overridden state of a version.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct VersionStateOverride {
    /// Start of validity.
    pub valid_from: Day,
    /// End of validity.
    pub valid_to: Day,
    /// The current assertion day ([`Assertion::UNKNOWN`] when unknown).
    pub asserted_at: Assertion,
    /// ACL set.
    pub acl_set_id: u32,
    /// Flags.
    pub flags: u32,
    /// Lifecycle state.
    pub lifecycle: Lifecycle,
    /// Tier rank.
    pub tier: u8,
    /// True if the version is erased or withdrawn.
    pub gone: bool,
}

impl VersionStateOverride {
    pub(crate) fn encode(&self) -> [u8; VSTATE_LEN] {
        let mut b = [0u8; VSTATE_LEN];
        b[0..4].copy_from_slice(&self.valid_from.0.to_le_bytes());
        b[4..8].copy_from_slice(&self.valid_to.0.to_le_bytes());
        b[8..12].copy_from_slice(&self.asserted_at.raw().to_le_bytes());
        b[12..16].copy_from_slice(&self.acl_set_id.to_le_bytes());
        b[16..20].copy_from_slice(&self.flags.to_le_bytes());
        b[20] = self.lifecycle.as_u8();
        b[21] = self.tier;
        b[22] = u8::from(self.gone);
        b
    }

    /// Decodes one record; the fixed-size array removes every bounds check.
    #[inline]
    pub(crate) fn decode(b: &[u8; VSTATE_LEN]) -> Result<Self> {
        if b[22] > 1 || b[23] != 0 {
            return Err(corrupt("bad override record"));
        }
        let (fixed, b) = (b, b.as_slice());
        let asserted_at = Assertion::from_raw(rd_i32(b, 8));
        if !asserted_at.is_valid() {
            return Err(corrupt("override asserted_at is DAY_MAX"));
        }
        Ok(Self {
            valid_from: Day(rd_i32(b, 0)),
            valid_to: Day(rd_i32(b, 4)),
            asserted_at,
            acl_set_id: rd_u32(b, 12),
            flags: rd_u32(b, 16),
            lifecycle: Lifecycle::from_u8(fixed[20])?,
            tier: fixed[21],
            gone: fixed[22] == 1,
        })
    }
}

/// One override of a state patch: the version, its current state and its
/// complete current shadow list.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct PatchOverride {
    /// The overridden version.
    pub ord: VersionOrd,
    /// Its current state.
    pub state: VersionStateOverride,
    /// Its complete current shadow records (spec 04 §4.1), sorted by
    /// `from`; empty when it has none.
    pub shadows: Vec<ShadowRecord>,
}

impl PatchOverride {
    /// An override with no shadow records.
    #[must_use]
    pub fn new(ord: VersionOrd, state: VersionStateOverride) -> Self {
        Self {
            ord,
            state,
            shadows: Vec::new(),
        }
    }

    /// The same override with these shadow records.
    #[must_use]
    pub fn with_shadows(mut self, shadows: Vec<ShadowRecord>) -> Self {
        self.shadows = shadows;
        self
    }

    /// Whether the overridden version is in force by time on `day` under
    /// `cutoff`: not gone, and [`normadb_types::is_effective`] over its
    /// override state and shadows. Void (an immutable attribute, from the
    /// bitmaps sidecar), lifecycle, ACL and the other filters are the
    /// caller's.
    #[must_use]
    #[inline]
    pub fn is_in_force(&self, day: Day, cutoff: Option<Day>) -> bool {
        !self.state.gone
            && is_effective(
                self.state.valid_from,
                self.state.valid_to,
                self.state.asserted_at,
                &self.shadows,
                day,
                cutoff,
            )
    }
}

/// Builds a state patch. `overrides` may be in any order; a `VersionOrd`
/// may appear once. Every shadow list must be in canonical form (sorted,
/// disjoint, inside the override's valid interval, `a` known and after its
/// known `asserted_at`; none when `asserted_at` is unknown).
///
/// # Errors
///
/// `invalid_request` when a `VersionOrd` repeats, an `asserted_at` is `DAY_MAX`, or a shadow list is not canonical.
pub fn build_patch(
    params: ContainerParams,
    tx: Tx,
    overrides: &[PatchOverride],
    tombstones: &RoaringBitmap,
) -> Result<Vec<u8>> {
    let mut sorted: Vec<&PatchOverride> = overrides.iter().collect();
    sorted.sort_unstable_by_key(|x| x.ord);
    if sorted.windows(2).any(|w| w[0].ord == w[1].ord) {
        return Err(invalid("duplicate VersionOrd in state patch"));
    }
    let mut meta = vec![0u8; 32];
    meta[0..8].copy_from_slice(&tx.get().to_le_bytes());
    let mut vord = Vec::with_capacity(sorted.len() * 4);
    let mut vstate = Vec::with_capacity(sorted.len() * VSTATE_LEN);
    let mut soff = Vec::with_capacity((sorted.len() + 1) * 8);
    let mut srec = Vec::new();
    let mut total = 0usize;
    soff.extend_from_slice(&0u64.to_le_bytes());
    for o in sorted {
        let st = &o.state;
        if !st.asserted_at.is_valid() {
            return Err(invalid("override asserted_at is DAY_MAX"));
        }
        check_input(st.valid_from, st.valid_to, st.asserted_at, &o.shadows)?;
        vord.extend_from_slice(&o.ord.get().to_le_bytes());
        vstate.extend_from_slice(&st.encode());
        for r in &o.shadows {
            push_record(&mut srec, r);
        }
        total += o.shadows.len();
        soff.extend_from_slice(&to_u64(total).to_le_bytes());
    }
    let mut w = NrmxWriter::new(SidecarKind::StatePatch, params);
    w.section("meta", meta)?;
    w.section("vord", vord)?;
    w.section("vstate", vstate)?;
    w.section("soff", soff)?;
    w.section("srec", srec)?;
    w.section("etomb", serialize_canonical_roaring(tombstones))?;
    w.finish()
}

/// A validated state patch.
#[derive(Clone, Debug)]
pub struct PatchSidecar {
    tx: Tx,
    n: usize,
    vord: Bytes,
    vstate: Bytes,
    soff: Bytes,
    srec: Bytes,
    etomb: RoaringBitmap,
}

/// The state-patch reader (alias of [`PatchSidecar`]).
pub type PatchReader = PatchSidecar;

impl PatchSidecar {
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
        reader.expect_kind(SidecarKind::StatePatch)?;
        let meta = reader.section("meta")?;
        if meta.len() != 32 || meta[8..].iter().any(|&b| b != 0) {
            return Err(corrupt("bad state patch meta"));
        }
        let tx = Tx::new(rd_u64(&meta, 0)).ok_or_else(|| corrupt("state patch tx is 0"))?;
        let vord = reader.section("vord")?;
        let n = element_count(&vord, 4, "vord")?;
        check_sorted(n, true, |i| u32_at(&vord, i), "vord")?;
        let vstate = reader.section("vstate")?;
        expect_len(&vstate, VSTATE_LEN, n, "vstate")?;
        let soff = reader.section("soff")?;
        let srec = reader.section("srec")?;
        check_offsets(&soff, n, &srec, false)?;
        let mut rs: Vec<ShadowRecord> = Vec::new();
        for (i, c) in vstate.chunks_exact(VSTATE_LEN).enumerate() {
            let st = VersionStateOverride::decode(fixed_record(c))?;
            records_into(&srec, offset_at(&soff, i), offset_at(&soff, i + 1), &mut rs);
            check_shadow_list(st.valid_from, st.valid_to, st.asserted_at, &rs).map_err(corrupt)?;
        }
        let etomb = deserialize_canonical_roaring(&reader.section("etomb")?)?;
        Ok(Self {
            tx,
            n,
            vord,
            vstate,
            soff,
            srec,
            etomb,
        })
    }

    /// The commit the patch is current as of.
    #[must_use]
    #[inline]
    pub fn tx(&self) -> Tx {
        self.tx
    }

    /// The number of overridden versions (`N`).
    #[must_use]
    #[inline]
    pub fn len(&self) -> usize {
        self.n
    }

    /// True if the patch overrides no version.
    #[must_use]
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.n == 0
    }

    /// The number of overridden versions (same as [`len`](Self::len)).
    #[must_use]
    #[inline]
    pub fn override_count(&self) -> usize {
        self.n
    }

    /// The overridden `VersionOrd`s as a bitmap.
    #[must_use]
    #[inline]
    pub fn vord_bitmap(&self) -> RoaringBitmap {
        (0..self.n).map(|i| u32_at(&self.vord, i)).collect()
    }

    /// The overridden `VersionOrd`s as a bitmap (same as
    /// [`vord_bitmap`](Self::vord_bitmap)).
    #[must_use]
    #[inline]
    pub fn overridden_vords(&self) -> RoaringBitmap {
        self.vord_bitmap()
    }

    /// The total number of shadow records across every override.
    #[must_use]
    #[inline]
    pub fn shadow_record_count(&self) -> usize {
        self.srec.len() / crate::shadow::SHADOW_RECORD_LEN
    }

    fn record(&self, i: usize) -> VersionStateOverride {
        let raw = i
            .checked_mul(VSTATE_LEN)
            .and_then(|at| self.vstate.get(at..))
            .and_then(<[u8]>::first_chunk::<VSTATE_LEN>);
        raw.ok_or_else(|| corrupt("override index out of range"))
            .and_then(VersionStateOverride::decode)
            .unwrap_or(VersionStateOverride {
                valid_from: Day(0),
                valid_to: Day(0),
                asserted_at: Assertion::UNKNOWN,
                acl_set_id: 0,
                flags: 0,
                lifecycle: Lifecycle::Proposed,
                tier: 0,
                gone: true,
            })
    }

    fn shadows_at(&self, i: usize) -> Vec<ShadowRecord> {
        records(
            &self.srec,
            offset_at(&self.soff, i),
            offset_at(&self.soff, i + 1),
        )
    }

    fn index_of(&self, vord: VersionOrd) -> Option<usize> {
        let k = vord.get();
        let i = partition_point(self.n, |i| u32_at(&self.vord, i) < k);
        (i < self.n && u32_at(&self.vord, i) == k).then_some(i)
    }

    fn override_at(&self, i: usize) -> PatchOverride {
        PatchOverride {
            ord: VersionOrd::new(u32_at(&self.vord, i)),
            state: self.record(i),
            shadows: self.shadows_at(i),
        }
    }

    /// The override of a version (state only), if any.
    #[must_use]
    #[inline]
    pub fn get_override(&self, vord: VersionOrd) -> Option<VersionStateOverride> {
        self.index_of(vord).map(|i| self.record(i))
    }

    /// The override of a version with its shadow list, if any.
    #[must_use]
    #[inline]
    pub fn get(&self, vord: VersionOrd) -> Option<PatchOverride> {
        self.index_of(vord).map(|i| self.override_at(i))
    }

    /// The shadow list of an overridden version (empty when it has none or
    /// is not overridden).
    #[must_use]
    #[inline]
    pub fn shadows(&self, vord: VersionOrd) -> Vec<ShadowRecord> {
        self.index_of(vord)
            .map(|i| self.shadows_at(i))
            .unwrap_or_default()
    }

    /// The shadow list of an overridden version, read in place.
    pub fn shadows_iter(
        &self,
        vord: VersionOrd,
    ) -> impl ExactSizeIterator<Item = ShadowRecord> + '_ {
        let (a, b) = self.index_of(vord).map_or((0, 0), |i| {
            (offset_at(&self.soff, i), offset_at(&self.soff, i + 1))
        });
        records_iter(&self.srec, a, b)
    }

    /// Every override with its shadow list, in `VersionOrd` order.
    pub fn iter(&self) -> impl ExactSizeIterator<Item = PatchOverride> + '_ {
        (0..self.n).map(|i| self.override_at(i))
    }

    /// Every override (state only), in `VersionOrd` order.
    pub fn overrides(
        &self,
    ) -> impl ExactSizeIterator<Item = (VersionOrd, VersionStateOverride)> + '_ {
        (0..self.n).map(|i| (VersionOrd::new(u32_at(&self.vord, i)), self.record(i)))
    }

    /// The tombstoned `EdgeOrd`s.
    #[must_use]
    #[inline]
    pub fn tombstoned_edges(&self) -> &RoaringBitmap {
        &self.etomb
    }

    /// True if the edge is tombstoned.
    #[must_use]
    #[inline]
    pub fn is_edge_tombstoned(&self, eord: EdgeOrd) -> bool {
        self.etomb.contains(eord.get())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use normadb_arith::hash::sha256;

    fn ov(from: i32, l: Lifecycle, gone: bool) -> VersionStateOverride {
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

    fn po(ord: u32, st: VersionStateOverride, shadows: Vec<ShadowRecord>) -> PatchOverride {
        PatchOverride::new(VersionOrd::new(ord), st).with_shadows(shadows)
    }

    #[test]
    fn round_trip() {
        let overrides = vec![
            po(9, ov(5, Lifecycle::Retracted, false), vec![]),
            po(2, ov(1, Lifecycle::Verified, true), vec![rec(3, 5, 7)]),
            po(
                4,
                ov(20, Lifecycle::Verified, false),
                vec![rec(21, 23, 30), rec(25, 30, 31)],
            ),
        ];
        let tomb: RoaringBitmap = [4u32, 100_000].into_iter().collect();
        let tx = Tx::new(42).unwrap();
        let f = build_patch(ContainerParams::default(), tx, &overrides, &tomb).unwrap();
        let r = NrmxReader::open(f.clone()).unwrap();
        let vs = r.section("vstate").unwrap();
        assert_eq!(vs.len(), 72);
        assert_eq!(&vs[0..4], &1i32.to_le_bytes());
        assert_eq!(&vs[4..8], &11i32.to_le_bytes());
        assert_eq!(&vs[8..12], &1i32.to_le_bytes());
        assert_eq!(&vs[12..16], &3u32.to_le_bytes());
        assert_eq!(&vs[16..20], &1u32.to_le_bytes());
        assert_eq!(&vs[20..24], &[1, 2, 1, 0]);
        let soff = r.section("soff").unwrap();
        let offs: Vec<u64> = soff
            .chunks_exact(8)
            .map(|c| u64::from_le_bytes(c.try_into().unwrap()))
            .collect();
        assert_eq!(offs, vec![0, 1, 3, 3]);
        let srec = r.section("srec").unwrap();
        assert_eq!(srec.len(), 36);
        assert_eq!(
            &srec[0..12],
            &[3i32, 5, 7].map(i32::to_le_bytes).concat()[..]
        );

        let p = PatchReader::open(f.clone()).unwrap();
        assert_eq!(p.tx(), tx);
        assert_eq!(p.len(), 3);
        assert!(!p.is_empty());
        assert_eq!(p.override_count(), 3);
        assert_eq!(p.shadow_record_count(), 3);
        assert_eq!(p.vord_bitmap().iter().collect::<Vec<_>>(), vec![2, 4, 9]);
        assert_eq!(p.overridden_vords(), p.vord_bitmap());
        for o in &overrides {
            assert_eq!(p.get_override(o.ord), Some(o.state));
            assert_eq!(p.get(o.ord).as_ref(), Some(o));
            assert_eq!(p.shadows(o.ord), o.shadows);
            assert_eq!(p.shadows_iter(o.ord).collect::<Vec<_>>(), o.shadows);
        }
        assert_eq!(p.get_override(VersionOrd::new(3)), None);
        assert!(p.get(VersionOrd::new(3)).is_none());
        assert!(p.shadows(VersionOrd::new(3)).is_empty());
        let all: Vec<PatchOverride> = p.iter().collect();
        assert_eq!(
            all.iter().map(|o| o.ord.get()).collect::<Vec<_>>(),
            vec![2, 4, 9]
        );
        assert_eq!(all[1], overrides[2]);
        assert_eq!(p.overrides().count(), 3);
        assert!(p.is_edge_tombstoned(EdgeOrd::new(100_000)));
        assert!(!p.is_edge_tombstoned(EdgeOrd::new(5)));
        assert_eq!(p.tombstoned_edges(), &tomb);

        let mut rev = overrides;
        rev.reverse();
        let g = build_patch(ContainerParams::default(), tx, &rev, &tomb).unwrap();
        assert_eq!(sha256(&f), sha256(&g));
    }

    #[test]
    fn override_evaluation() {
        let o = po(
            4,
            ov(20, Lifecycle::Verified, false),
            vec![rec(21, 23, 30), rec(25, 30, 31)],
        );
        assert!(o.is_in_force(Day(20), None));
        assert!(!o.is_in_force(Day(21), None));
        assert!(o.is_in_force(Day(21), Some(Day(29))));
        assert!(!o.is_in_force(Day(21), Some(Day(30))));
        assert!(o.is_in_force(Day(24), None));
        assert!(!o.is_in_force(Day(26), Some(Day(31))));
        assert!(o.is_in_force(Day(26), Some(Day(30))));
        assert!(!o.is_in_force(Day(20), Some(Day(19))));
        let g = po(4, ov(20, Lifecycle::Verified, true), vec![]);
        assert!(!g.is_in_force(Day(20), None));
        let mut st = ov(20, Lifecycle::Verified, false);
        st.asserted_at = Assertion::UNKNOWN;
        let u = po(4, st, vec![]);
        assert!(u.is_in_force(Day(20), None));
        assert!(!u.is_in_force(Day(20), Some(Day(100))));
    }

    #[test]
    fn empty_duplicates_and_bad_shadows() {
        let tx = Tx::new(1).unwrap();
        let f = build_patch(ContainerParams::default(), tx, &[], &RoaringBitmap::new()).unwrap();
        let p = PatchSidecar::open(f).unwrap();
        assert_eq!(p.override_count(), 0);
        assert!(p.is_empty());
        assert!(p.tombstoned_edges().is_empty());
        let d = vec![
            po(1, ov(0, Lifecycle::Verified, false), vec![]),
            po(1, ov(0, Lifecycle::Verified, false), vec![]),
        ];
        assert!(build_patch(ContainerParams::default(), tx, &d, &RoaringBitmap::new()).is_err());
        for shadows in [
            vec![rec(5, 6, 9), rec(1, 2, 9)],
            vec![rec(5, 11, 9)],
            vec![rec(1, 2, 0)],
        ] {
            let b = vec![po(1, ov(0, Lifecycle::Verified, false), shadows)];
            assert!(
                build_patch(ContainerParams::default(), tx, &b, &RoaringBitmap::new()).is_err()
            );
        }
        let mut st = ov(0, Lifecycle::Verified, false);
        st.asserted_at = Assertion::UNKNOWN;
        let b = vec![po(1, st, vec![rec(1, 2, 5)])];
        assert!(build_patch(ContainerParams::default(), tx, &b, &RoaringBitmap::new()).is_err());
    }

    #[test]
    fn rejects_corrupt_offsets() {
        let tx = Tx::new(1).unwrap();
        let o = vec![po(1, ov(0, Lifecycle::Verified, false), vec![rec(1, 2, 5)])];
        let f = build_patch(ContainerParams::default(), tx, &o, &RoaringBitmap::new()).unwrap();
        let r = NrmxReader::open(f).unwrap();
        let with = |name: &str, bytes: Vec<u8>| -> Vec<u8> {
            let mut w = NrmxWriter::new(SidecarKind::StatePatch, ContainerParams::default());
            for n in SidecarKind::StatePatch.section_names() {
                let b = if *n == name {
                    bytes.clone()
                } else {
                    r.section(n).unwrap().to_vec()
                };
                w.section(n, b).unwrap();
            }
            w.finish().unwrap()
        };
        let u64s = |v: &[u64]| -> Vec<u8> { v.iter().flat_map(|x| x.to_le_bytes()).collect() };
        assert!(PatchSidecar::open(with("soff", u64s(&[0, 2]))).is_err());
        assert!(PatchSidecar::open(with("soff", u64s(&[1, 1]))).is_err());
        assert!(PatchSidecar::open(with("soff", u64s(&[0]))).is_err());
        assert!(PatchSidecar::open(with("srec", vec![0; 13])).is_err());
        assert!(PatchSidecar::open(with("vstate", vec![0; 20])).is_err());
    }
}
