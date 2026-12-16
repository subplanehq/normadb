//! The temporal sidecar (spec 04 §4, kind 2): which versions are in force
//! on day `D` under assertion cutoff `A`.
//!
//! | Section | Content |
//! |---|---|
//! | `vfrom` | `i32[V]`: `valid_from` by `VersionOrd`, non-decreasing |
//! | `vto` | `i32[V]`: `valid_to` by `VersionOrd`, as asserted |
//! | `vast` | `i32[V]`: `asserted_at` by `VersionOrd`; `i32::MIN` if unknown |
//! | `eto` | `i32[V]`: effective end at unbounded cutoff |
//! | `cto`, `cord` | versions with `eto ≠ DAY_MAX` sorted by `(eto, VersionOrd)`: `i32[C]`, `u32[C]` |
//! | `dir`, `data` | checkpoint bitmaps: key `j` (decimal), `j ≥ 1`, `j × 65536 ≤ C`, holds `cord[0 .. j × 65536)` |
//! | `frag` | `u32[F]`: sorted `VersionOrd`s whose shadow union is not a single suffix |
//! | `sord` | `u32[S]`: sorted `VersionOrd`s with at least one shadow record |
//! | `soff` | `u64[S+1]`: record index of each `sord` entry's first record in `srec` |
//! | `srec` | 12-byte shadow records `(from, to, a)`, sorted by `from` within a version |
//! | `meta` | `assert_lo: i32, assert_hi: i32`; `(i32::MAX, i32::MIN)` when no day is known |
//!
//! The reader offers the three in-force paths of spec 04 §4 through
//! [`TemporalSidecar::in_force`] and, for callers that must count
//! `omitted.undated_versions`, [`TemporalSidecar::in_force_detailed`].

use bytes::Bytes;
use normadb_types::{
    effective_end_unbounded, Assertion, Day, Result, ShadowRecord, VersionOrd, DAY_MAX,
};
use roaring::RoaringBitmap;

use crate::container::{
    BitmapDirectory, BitmapDirectoryBuilder, ContainerParams, NrmxReader, NrmxWriter, SidecarKind,
};
use crate::le::{
    check_sorted, corrupt, element_count, expect_len, i32_at, i32s, i32s_from, invalid,
    partition_point, rd_i32, to_u32, to_u64, u32_at, u32s, u64s, ux,
};
use crate::shadow::{
    check_input, check_offsets, check_shadow_list, offset_at, push_record, records, records_into,
    records_iter, superseded_in,
};

/// The checkpoint interval (spec 04 §4).
pub const CHECKPOINT_INTERVAL: usize = 65_536;

/// `assert_lo` of a segment with no known assertion day.
pub const EMPTY_ASSERT_LO: i32 = i32::MAX;
/// `assert_hi` of a segment with no known assertion day.
pub const EMPTY_ASSERT_HI: i32 = i32::MIN;

/// The temporal input of one version, by `VersionOrd`.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct TemporalVersion {
    /// Inclusive start of validity.
    pub valid_from: Day,
    /// Exclusive end of validity, as asserted.
    pub valid_to: Day,
    /// The assertion day ([`Assertion::UNKNOWN`] when unknown).
    pub asserted_at: Assertion,
    /// The canonical shadow records (spec 04 §4.1), from
    /// [`normadb_types::compute_member_shadows`]; empty outside every
    /// resolution set.
    pub shadows: Vec<ShadowRecord>,
}

impl TemporalVersion {
    /// A version with no shadow records.
    #[must_use]
    pub fn new(valid_from: Day, valid_to: Day, asserted_at: Assertion) -> Self {
        Self {
            valid_from,
            valid_to,
            asserted_at,
            shadows: Vec::new(),
        }
    }

    /// The same version with these shadow records.
    #[must_use]
    pub fn with_shadows(mut self, shadows: Vec<ShadowRecord>) -> Self {
        self.shadows = shadows;
        self
    }
}

/// Builds the temporal sidecar from each version's validity, assertion day
/// and shadow records, by `VersionOrd`.
///
/// `valid_from` must be non-decreasing (the segment sort order guarantees
/// it); every shadow list must be in canonical form (sorted, disjoint,
/// inside the valid interval, `a` known and after the version's own known
/// `asserted_at`; none for an undated version).
///
/// # Errors
///
/// `invalid_request` when `valid_from` decreases, an `asserted_at` is `DAY_MAX`, a shadow list is not canonical, or the version count exceeds `u32`.
pub fn build_temporal(params: ContainerParams, versions: &[TemporalVersion]) -> Result<Vec<u8>> {
    to_u32(versions.len(), "version count")?;
    if versions
        .windows(2)
        .any(|w| w[0].valid_from > w[1].valid_from)
    {
        return Err(invalid("valid_from must be non-decreasing by VersionOrd"));
    }
    let n = versions.len();
    let mut vfrom = Vec::with_capacity(n);
    let mut vto = Vec::with_capacity(n);
    let mut vast = Vec::with_capacity(n);
    let mut eto = Vec::with_capacity(n);
    let mut closed: Vec<(i32, u32)> = Vec::new();
    let mut frag: Vec<u32> = Vec::new();
    let mut sord: Vec<u32> = Vec::new();
    let mut soff: Vec<u64> = vec![0];
    let mut srec: Vec<u8> = Vec::new();
    let mut records_total = 0usize;
    let (mut lo, mut hi) = (EMPTY_ASSERT_LO, EMPTY_ASSERT_HI);
    for (i, v) in versions.iter().enumerate() {
        let ord = to_u32(i, "version ordinal")?;
        if !v.asserted_at.is_valid() {
            return Err(invalid("asserted_at is DAY_MAX"));
        }
        check_input(v.valid_from, v.valid_to, v.asserted_at, &v.shadows)?;
        let (end, fragmented) = effective_end_unbounded(v.valid_from, v.valid_to, &v.shadows);
        vfrom.push(v.valid_from.0);
        vto.push(v.valid_to.0);
        vast.push(v.asserted_at.raw());
        eto.push(end.0);
        if end != DAY_MAX {
            closed.push((end.0, ord));
        }
        if fragmented {
            frag.push(ord);
        }
        if let Some(d) = v.asserted_at.as_day() {
            lo = lo.min(d.0);
            hi = hi.max(d.0);
        }
        if !v.shadows.is_empty() {
            sord.push(ord);
            for r in &v.shadows {
                push_record(&mut srec, r);
                lo = lo.min(r.a.0);
                hi = hi.max(r.a.0);
            }
            records_total += v.shadows.len();
            soff.push(to_u64(records_total));
        }
    }
    closed.sort_unstable();
    let cord: Vec<u32> = closed.iter().map(|x| x.1).collect();

    let mut dir = BitmapDirectoryBuilder::new();
    let mut acc = RoaringBitmap::new();
    for (j, chunk) in cord.chunks_exact(CHECKPOINT_INTERVAL).enumerate() {
        acc.extend(chunk.iter().copied());
        dir.set((j + 1).to_string().into_bytes(), acc.clone());
    }
    let (dir, data) = dir.encode()?;

    let mut meta = Vec::with_capacity(8);
    meta.extend_from_slice(&lo.to_le_bytes());
    meta.extend_from_slice(&hi.to_le_bytes());

    let mut w = NrmxWriter::new(SidecarKind::Temporal, params);
    w.section("vfrom", i32s(&vfrom))?;
    w.section("vto", i32s(&vto))?;
    w.section("vast", i32s(&vast))?;
    w.section("eto", i32s(&eto))?;
    w.section("cto", i32s_from(closed.iter().map(|x| x.0)))?;
    w.section("cord", u32s(&cord))?;
    w.section("dir", dir)?;
    w.section("data", data)?;
    w.section("frag", u32s(&frag))?;
    w.section("sord", u32s(&sord))?;
    w.section("soff", u64s(&soff))?;
    w.section("srec", srec)?;
    w.section("meta", meta)?;
    w.finish()
}

/// Which in-force path a cutoff takes in a segment (spec 04 §4).
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub enum CutoffPath {
    /// Unbounded cutoff: the base algorithm; undated versions are in force.
    Unbounded,
    /// Bounded `A ≥ assert_hi` (with a known day): the base algorithm, with
    /// undated versions set aside.
    Fast,
    /// Bounded `A < assert_lo`, including a segment with no known day: no
    /// dated version is in force.
    Before,
    /// Bounded `assert_lo ≤ A < assert_hi`: each candidate is tested on its
    /// own.
    Straddling,
}

/// The result of [`TemporalSidecar::in_force_detailed`].
#[derive(Clone, Debug, Default, PartialEq)]
pub struct InForceSet {
    /// The candidates in force on `D` under the cutoff.
    pub in_force: RoaringBitmap,
    /// Under a bounded cutoff, the candidates with an unknown `asserted_at`
    /// that pass every other test (`vfrom ≤ D < vto`; undated versions have
    /// no shadow records): the versions to count into
    /// `omitted.undated_versions`. Always empty under an unbounded cutoff,
    /// where undated versions are in [`InForceSet::in_force`].
    pub undated: RoaringBitmap,
}

/// Formats `j` in decimal into `buf` without allocating (the checkpoint key
/// the builder writes with `j.to_string()`).
#[inline]
fn decimal_key(mut j: usize, buf: &mut [u8; 20]) -> &[u8] {
    let mut at = buf.len();
    loop {
        at -= 1;
        buf[at] = b'0' + u8::try_from(j % 10).unwrap_or(0);
        j /= 10;
        if j == 0 {
            break;
        }
    }
    buf.get(at..).unwrap_or_default()
}

/// A validated temporal sidecar.
#[derive(Clone, Debug)]
pub struct TemporalSidecar {
    v: usize,
    c: usize,
    vfrom: Bytes,
    vto: Bytes,
    vast: Bytes,
    eto: Bytes,
    cto: Bytes,
    cord: Bytes,
    checkpoints: BitmapDirectory,
    frag: Vec<u32>,
    s: usize,
    sord: Bytes,
    soff: Bytes,
    srec: Bytes,
    assert_lo: i32,
    assert_hi: i32,
    /// Versions whose `vast` is unknown (derived on open).
    undated: RoaringBitmap,
}

impl TemporalSidecar {
    /// Opens and validates a whole file.
    ///
    /// # Errors
    ///
    /// `corrupt` when `bytes` is not a valid container of this kind or any section fails validation.
    pub fn open(bytes: impl Into<Bytes>) -> Result<Self> {
        Self::from_reader(&NrmxReader::open(bytes)?)
    }

    /// Validates the sections of an opened container. Every derived section
    /// (`eto`, `cto`, `cord`, `frag`, `meta`) is checked against `vfrom`,
    /// `vto`, `vast` and the shadow records.
    ///
    /// # Errors
    ///
    /// `corrupt` when the container is of another kind or any section fails validation.
    pub fn from_reader(reader: &NrmxReader) -> Result<Self> {
        reader.expect_kind(SidecarKind::Temporal)?;
        let vfrom = reader.section("vfrom")?;
        let v = element_count(&vfrom, 4, "vfrom")?;
        check_sorted(v, false, |i| i32_at(&vfrom, i), "vfrom")?;
        let vto = reader.section("vto")?;
        expect_len(&vto, 4, v, "vto")?;
        let vast = reader.section("vast")?;
        expect_len(&vast, 4, v, "vast")?;
        let eto = reader.section("eto")?;
        expect_len(&eto, 4, v, "eto")?;
        let cto = reader.section("cto")?;
        let c = element_count(&cto, 4, "cto")?;
        let cord = reader.section("cord")?;
        expect_len(&cord, 4, c, "cord")?;
        check_sorted(c, true, |i| (i32_at(&cto, i), u32_at(&cord, i)), "cto")?;
        let checkpoints = BitmapDirectory::parse(reader.section("dir")?, reader.section("data")?)?;
        if checkpoints.len() != c / CHECKPOINT_INTERVAL {
            return Err(corrupt("wrong number of temporal checkpoints"));
        }
        let frag_b = reader.section("frag")?;
        let f = element_count(&frag_b, 4, "frag")?;
        check_sorted(f, true, |i| u32_at(&frag_b, i), "frag")?;
        let frag: Vec<u32> = (0..f).map(|i| u32_at(&frag_b, i)).collect();
        let sord = reader.section("sord")?;
        let s = element_count(&sord, 4, "sord")?;
        check_sorted(s, true, |i| u32_at(&sord, i), "sord")?;
        if s > 0 && ux(u32_at(&sord, s - 1)) >= v {
            return Err(corrupt("sord holds an ordinal past V"));
        }
        let soff = reader.section("soff")?;
        let srec = reader.section("srec")?;
        check_offsets(&soff, s, &srec, true)?;
        let meta = reader.section("meta")?;
        if meta.len() != 8 {
            return Err(corrupt("temporal meta must be 8 bytes"));
        }
        let (assert_lo, assert_hi) = (rd_i32(&meta, 0), rd_i32(&meta, 4));

        let (mut lo, mut hi) = (EMPTY_ASSERT_LO, EMPTY_ASSERT_HI);
        let mut undated = RoaringBitmap::new();
        let mut closed = 0usize;
        let mut want_frag: Vec<u32> = Vec::with_capacity(f);
        let mut shadows: Vec<ShadowRecord> = Vec::new();
        let mut k = 0usize;
        for i in 0..v {
            let ord = to_u32(i, "version ordinal")?;
            let from = Day(i32_at(&vfrom, i));
            let to = Day(i32_at(&vto, i));
            let asserted = Assertion::from_raw(i32_at(&vast, i));
            if !asserted.is_valid() {
                return Err(corrupt("vast holds DAY_MAX"));
            }
            match asserted.as_day() {
                Some(d) => {
                    lo = lo.min(d.0);
                    hi = hi.max(d.0);
                }
                None => {
                    undated.insert(ord);
                }
            }
            if k < s && u32_at(&sord, k) == ord {
                records_into(
                    &srec,
                    offset_at(&soff, k),
                    offset_at(&soff, k + 1),
                    &mut shadows,
                );
                k += 1;
            } else {
                shadows.clear();
            }
            check_shadow_list(from, to, asserted, &shadows).map_err(corrupt)?;
            for r in &shadows {
                lo = lo.min(r.a.0);
                hi = hi.max(r.a.0);
            }
            let (end, fragmented) = effective_end_unbounded(from, to, &shadows);
            if i32_at(&eto, i) != end.0 {
                return Err(corrupt(format!("eto of version {i} is inconsistent")));
            }
            if end != DAY_MAX {
                closed += 1;
            }
            if fragmented {
                want_frag.push(ord);
            }
        }
        if closed != c {
            return Err(corrupt("cto does not list every closed eto"));
        }
        for i in 0..c {
            let o = ux(u32_at(&cord, i));
            if o >= v || i32_at(&eto, o) != i32_at(&cto, i) {
                return Err(corrupt("cord and cto disagree with eto"));
            }
        }
        if want_frag != frag {
            return Err(corrupt("frag is inconsistent with the shadow records"));
        }
        if (lo, hi) != (assert_lo, assert_hi) {
            return Err(corrupt("temporal meta assertion bounds are inconsistent"));
        }
        Ok(Self {
            v,
            c,
            vfrom,
            vto,
            vast,
            eto,
            cto,
            cord,
            checkpoints,
            frag,
            s,
            sord,
            soff,
            srec,
            assert_lo,
            assert_hi,
            undated,
        })
    }

    /// `V`: the number of versions.
    #[must_use]
    #[inline]
    pub fn version_count(&self) -> usize {
        self.v
    }

    /// `C`: the number of versions whose effective end is not `DAY_MAX`.
    #[must_use]
    #[inline]
    pub fn closed_count(&self) -> usize {
        self.c
    }

    /// `(valid_from, valid_to)` of a version, if it exists.
    #[must_use]
    #[inline]
    pub fn validity(&self, vord: VersionOrd) -> Option<(Day, Day)> {
        let i = vord.index();
        (i < self.v).then(|| (Day(i32_at(&self.vfrom, i)), Day(i32_at(&self.vto, i))))
    }

    /// `valid_from` of version `ord`.
    ///
    /// # Panics
    ///
    /// Panics if `ord ≥ V`.
    #[must_use]
    #[inline]
    pub fn valid_from(&self, ord: u32) -> Day {
        Day(i32_at(&self.vfrom, ux(ord)))
    }

    /// `valid_to` of version `ord`, as asserted.
    ///
    /// # Panics
    ///
    /// Panics if `ord ≥ V`.
    #[must_use]
    #[inline]
    pub fn valid_to(&self, ord: u32) -> Day {
        Day(i32_at(&self.vto, ux(ord)))
    }

    /// `asserted_at` of version `ord`.
    ///
    /// # Panics
    ///
    /// Panics if `ord ≥ V`.
    #[must_use]
    #[inline]
    pub fn asserted_at(&self, ord: u32) -> Assertion {
        Assertion::from_raw(i32_at(&self.vast, ux(ord)))
    }

    /// The effective end of version `ord` at unbounded cutoff (`eto`).
    ///
    /// # Panics
    ///
    /// Panics if `ord ≥ V`.
    #[must_use]
    #[inline]
    pub fn effective_to(&self, ord: u32) -> Day {
        Day(i32_at(&self.eto, ux(ord)))
    }

    /// The `soff` index of version `ord`'s records, if it has any.
    fn sord_index(&self, ord: u32) -> Option<usize> {
        let i = partition_point(self.s, |i| u32_at(&self.sord, i) < ord);
        (i < self.s && u32_at(&self.sord, i) == ord).then_some(i)
    }

    /// The record range of version `ord` in `srec` (empty if it has none).
    fn shadow_range(&self, ord: u32) -> (usize, usize) {
        self.sord_index(ord).map_or((0, 0), |k| {
            (offset_at(&self.soff, k), offset_at(&self.soff, k + 1))
        })
    }

    /// The shadow records of version `ord`, sorted by `from` (empty when it
    /// has none or does not exist).
    #[must_use]
    #[inline]
    pub fn shadows(&self, ord: u32) -> Vec<ShadowRecord> {
        let (a, b) = self.shadow_range(ord);
        records(&self.srec, a, b)
    }

    /// The shadow records of version `ord`, read in place.
    pub fn shadows_iter(&self, ord: u32) -> impl ExactSizeIterator<Item = ShadowRecord> + '_ {
        let (a, b) = self.shadow_range(ord);
        records_iter(&self.srec, a, b)
    }

    /// The number of versions with at least one shadow record (`S`).
    #[must_use]
    #[inline]
    pub fn shadowed_count(&self) -> usize {
        self.s
    }

    /// The total number of shadow records.
    #[must_use]
    #[inline]
    pub fn shadow_record_count(&self) -> usize {
        self.srec.len() / crate::shadow::SHADOW_RECORD_LEN
    }

    /// The sorted `VersionOrd`s that have at least one shadow record.
    pub fn shadowed_versions(&self) -> impl ExactSizeIterator<Item = u32> + '_ {
        (0..self.s).map(|i| u32_at(&self.sord, i))
    }

    /// The sorted `VersionOrd`s whose shadow union is not a single suffix
    /// (`frag`); they are tested one by one.
    #[must_use]
    #[inline]
    pub fn frag(&self) -> &[u32] {
        &self.frag
    }

    /// The versions whose `asserted_at` is unknown.
    #[must_use]
    #[inline]
    pub fn undated(&self) -> &RoaringBitmap {
        &self.undated
    }

    /// Whether version `ord` is in force on `day` under `cutoff`, evaluated
    /// directly from its stored state ([`normadb_types::is_effective`]).
    /// False for an ordinal past `V`.
    #[must_use]
    #[inline]
    pub fn is_in_force(&self, ord: u32, day: Day, cutoff: Option<Day>) -> bool {
        let i = ux(ord);
        if i >= self.v {
            return false;
        }
        let (a, b) = self.shadow_range(ord);
        let (from, to) = (self.valid_from(ord), self.valid_to(ord));
        from <= day
            && day < to
            && self.asserted_at(ord).passes_cutoff(cutoff)
            && !superseded_in(&self.srec, a, b, day, cutoff)
    }

    /// Like [`is_in_force`](Self::is_in_force) through the shared
    /// definition, decoding the shadow list. Used by tests.
    #[cfg(test)]
    fn is_effective_reference(&self, ord: u32, day: Day, cutoff: Option<Day>) -> bool {
        normadb_types::is_effective(
            self.valid_from(ord),
            self.valid_to(ord),
            self.asserted_at(ord),
            &self.shadows(ord),
            day,
            cutoff,
        )
    }

    /// Raw `assert_lo` (`i32::MAX` when no day is known).
    #[must_use]
    #[inline]
    pub fn assert_lo_raw(&self) -> i32 {
        self.assert_lo
    }

    /// Raw `assert_hi` (`i32::MIN` when no day is known).
    #[must_use]
    #[inline]
    pub fn assert_hi_raw(&self) -> i32 {
        self.assert_hi
    }

    /// `assert_lo` as a day (`DAY_MAX` when no day is known).
    #[must_use]
    #[inline]
    pub fn assert_lo(&self) -> Day {
        Day(self.assert_lo)
    }

    /// `assert_hi` as a day (`DAY_MIN` when no day is known).
    #[must_use]
    #[inline]
    pub fn assert_hi(&self) -> Day {
        Day(self.assert_hi)
    }

    /// `(assert_lo, assert_hi)`, or `None` when the segment has no known
    /// assertion day (in its `vast` or its shadow records).
    #[must_use]
    #[inline]
    pub fn assert_bounds(&self) -> Option<(Day, Day)> {
        (self.assert_lo <= self.assert_hi).then_some((Day(self.assert_lo), Day(self.assert_hi)))
    }

    /// The in-force path `cutoff` takes in this segment (spec 04 §4).
    #[must_use]
    pub fn cutoff_path(&self, cutoff: Option<Day>) -> CutoffPath {
        match (cutoff, self.assert_bounds()) {
            (None, _) => CutoffPath::Unbounded,
            (Some(_), None) => CutoffPath::Before,
            (Some(a), Some((lo, hi))) => {
                if a >= hi {
                    CutoffPath::Fast
                } else if a < lo {
                    CutoffPath::Before
                } else {
                    CutoffPath::Straddling
                }
            }
        }
    }

    /// The number of versions with `vfrom ≤ day` (the `vfrom` prefix).
    #[must_use]
    #[inline]
    pub fn vfrom_prefix(&self, day: Day) -> u32 {
        u32::try_from(partition_point(self.v, |i| i32_at(&self.vfrom, i) <= day.0))
            .unwrap_or(u32::MAX)
    }

    /// The base algorithm without `frag`: `[0, a) − ended`, over `eto`.
    fn base(&self, day: Day) -> Result<RoaringBitmap> {
        let d = day.0;
        let a = self.vfrom_prefix(day);
        let p = partition_point(self.c, |i| i32_at(&self.cto, i) <= d);
        let j = p / CHECKPOINT_INTERVAL;
        let mut ended = if j == 0 {
            RoaringBitmap::new()
        } else {
            let mut key = [0u8; 20];
            self.checkpoints
                .get(decimal_key(j, &mut key))?
                .ok_or_else(|| corrupt(format!("missing temporal checkpoint {j}")))?
        };
        let residual = self
            .cord
            .get(j * CHECKPOINT_INTERVAL * 4..p * 4)
            .ok_or_else(|| corrupt("temporal residual past cord"))?;
        ended.extend(residual.chunks_exact(4).map(|c| u32_at(c, 0)));
        let mut inforce = RoaringBitmap::new();
        if a > 0 {
            inforce.insert_range(0..a);
        }
        inforce -= ended;
        Ok(inforce)
    }

    /// The base algorithm of spec 04 §4: every version in force on `day` at
    /// an unbounded cutoff (undated versions included). Two binary searches,
    /// one checkpoint, fewer than 65,536 residual entries and the `frag`
    /// list.
    ///
    /// # Errors
    ///
    /// `corrupt` when a checkpoint bitmap is missing or does not deserialize.
    pub fn in_force_unbounded(&self, day: Day) -> Result<RoaringBitmap> {
        let mut inforce = self.base(day)?;
        for &f in &self.frag {
            if self.is_in_force(f, day, None) {
                inforce.insert(f);
            }
        }
        Ok(inforce)
    }

    /// The versions in force on `day` under `cutoff` (spec 04 §4), over
    /// every version of the segment, before patches. Under a bounded cutoff
    /// undated versions are never in force; see
    /// [`in_force_detailed`](Self::in_force_detailed) to count them.
    ///
    /// # Errors
    ///
    /// `corrupt` when a checkpoint bitmap is missing or does not deserialize.
    pub fn in_force(&self, day: Day, cutoff: Option<Day>) -> Result<RoaringBitmap> {
        Ok(self.in_force_detailed(day, cutoff, None)?.in_force)
    }

    /// The in-force set on `day` under `cutoff`, restricted to `candidates`
    /// (all versions when `None`), together with the undated candidates to
    /// count into `omitted.undated_versions`.
    ///
    /// `candidates` should already be `fixed` (including `!void`) ∩ the
    /// state bitmaps − the patch's overridden versions: the straddling path
    /// then only tests those versions, and [`InForceSet::undated`] is exact
    /// (spec 04 §4: undated versions are counted after `fixed` and every
    /// other test). A caller applying further filters afterwards must apply
    /// them to both sets.
    ///
    /// * [`CutoffPath::Unbounded`]: the base algorithm; `undated` is empty.
    /// * [`CutoffPath::Fast`]: the base algorithm, undated versions moved to
    ///   `undated`.
    /// * [`CutoffPath::Before`]: `in_force` is empty; `undated` holds the
    ///   undated candidates with `vfrom ≤ D < vto`.
    /// * [`CutoffPath::Straddling`]: each candidate of the `vfrom` prefix is
    ///   tested against `vto`, `vast` and its active shadow records.
    ///
    /// # Errors
    ///
    /// `corrupt` when a checkpoint bitmap is missing or does not deserialize.
    pub fn in_force_detailed(
        &self,
        day: Day,
        cutoff: Option<Day>,
        candidates: Option<&RoaringBitmap>,
    ) -> Result<InForceSet> {
        let restrict = |mut b: RoaringBitmap| {
            if let Some(c) = candidates {
                b &= c;
            }
            b
        };
        match self.cutoff_path(cutoff) {
            CutoffPath::Unbounded => Ok(InForceSet {
                in_force: restrict(self.in_force_unbounded(day)?),
                undated: RoaringBitmap::new(),
            }),
            CutoffPath::Fast => {
                let all = restrict(self.in_force_unbounded(day)?);
                let undated = &all & &self.undated;
                Ok(InForceSet {
                    in_force: all - &undated,
                    undated,
                })
            }
            CutoffPath::Before => {
                let a = self.vfrom_prefix(day);
                let mut undated = RoaringBitmap::new();
                for o in self.undated.iter().take_while(|&o| o < a) {
                    if candidates.is_none_or(|c| c.contains(o)) && day < self.valid_to(o) {
                        undated.insert(o);
                    }
                }
                Ok(InForceSet {
                    in_force: RoaringBitmap::new(),
                    undated,
                })
            }
            CutoffPath::Straddling => {
                let a = self.vfrom_prefix(day);
                let mut prefix = RoaringBitmap::new();
                if a > 0 {
                    prefix.insert_range(0..a);
                }
                Ok(self.straddle(day, cutoff, &restrict(prefix)))
            }
        }
    }

    /// The straddling path over `candidates` (all of which have
    /// `vfrom ≤ day`): one linear pass with a merge cursor over `sord`.
    fn straddle(&self, day: Day, cutoff: Option<Day>, candidates: &RoaringBitmap) -> InForceSet {
        let mut out = InForceSet::default();
        let mut k = 0usize;
        for o in candidates {
            if day >= self.valid_to(o) {
                continue;
            }
            let asserted = self.asserted_at(o);
            if asserted.is_unknown() {
                out.undated.insert(o);
                continue;
            }
            if !asserted.passes_cutoff(cutoff) {
                continue;
            }
            while k < self.s && u32_at(&self.sord, k) < o {
                k += 1;
            }
            let superseded = k < self.s
                && u32_at(&self.sord, k) == o
                && superseded_in(
                    &self.srec,
                    offset_at(&self.soff, k),
                    offset_at(&self.soff, k + 1),
                    day,
                    cutoff,
                );
            if !superseded {
                out.in_force.insert(o);
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use normadb_arith::hash::sha256;
    use normadb_types::{
        compute_member_shadows, is_effective, ResolutionMember, VersionId, DAY_MIN,
    };

    fn dated(from: i32, to: Day, a: i32) -> TemporalVersion {
        TemporalVersion::new(Day(from), to, Assertion::known(Day(a)))
    }

    fn rec(from: i32, to: i32, a: i32) -> ShadowRecord {
        ShadowRecord {
            from: Day(from),
            to: Day(to),
            a: Day(a),
        }
    }

    fn naive(vs: &[TemporalVersion], d: Day, cutoff: Option<Day>) -> RoaringBitmap {
        vs.iter()
            .enumerate()
            .filter(|(_, v)| {
                is_effective(
                    v.valid_from,
                    v.valid_to,
                    v.asserted_at,
                    &v.shadows,
                    d,
                    cutoff,
                )
            })
            .map(|(i, _)| i as u32)
            .collect()
    }

    fn naive_undated(vs: &[TemporalVersion], d: Day) -> RoaringBitmap {
        vs.iter()
            .enumerate()
            .filter(|(_, v)| v.asserted_at.is_unknown() && v.valid_from <= d && d < v.valid_to)
            .map(|(i, _)| i as u32)
            .collect()
    }

    /// Deterministic pseudo-random sequence.
    fn lcg(state: &mut u64) -> u64 {
        *state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        *state >> 33
    }

    fn build(vs: &[TemporalVersion]) -> TemporalSidecar {
        TemporalSidecar::open(build_temporal(ContainerParams::default(), vs).unwrap()).unwrap()
    }

    fn synthetic(n: usize) -> Vec<TemporalVersion> {
        let mut s = 42u64;
        let mut from = -1000i32;
        (0..n)
            .map(|_| {
                from += (lcg(&mut s) % 3) as i32;
                let to = if lcg(&mut s).is_multiple_of(5) {
                    DAY_MAX
                } else {
                    Day(from + 1 + (lcg(&mut s) % 5000) as i32)
                };
                dated(from, to, 1)
            })
            .collect()
    }

    #[test]
    fn small_exact() {
        let v = vec![
            dated(0, Day(10), 1),
            dated(0, DAY_MAX, 1),
            dated(5, Day(6), 1),
            dated(7, Day(20), 1),
        ];
        let t = build(&v);
        assert_eq!(t.closed_count(), 3);
        for d in -2..25 {
            assert_eq!(t.in_force(Day(d), None).unwrap(), naive(&v, Day(d), None));
        }
        assert_eq!(t.validity(VersionOrd::new(2)), Some((Day(5), Day(6))));
        assert_eq!(t.assert_bounds(), Some((Day(1), Day(1))));
    }

    #[test]
    fn section_layout() {
        let v = vec![
            dated(0, Day(10), 2).with_shadows(vec![rec(5, 10, 9)]),
            dated(1, Day(20), 3).with_shadows(vec![rec(2, 4, 7), rec(10, 12, 8)]),
            TemporalVersion::new(Day(3), Day(30), Assertion::UNKNOWN),
            dated(4, DAY_MAX, 4),
        ];
        let f = build_temporal(ContainerParams::default(), &v).unwrap();
        let r = NrmxReader::open(f.clone()).unwrap();
        let ints = |n: &str| -> Vec<i32> {
            r.section(n)
                .unwrap()
                .chunks_exact(4)
                .map(|c| i32::from_le_bytes(c.try_into().unwrap()))
                .collect()
        };
        assert_eq!(ints("vfrom"), vec![0, 1, 3, 4]);
        assert_eq!(ints("vto"), vec![10, 20, 30, i32::MAX]);
        assert_eq!(ints("vast"), vec![2, 3, i32::MIN, 4]);
        assert_eq!(ints("eto"), vec![5, 1, 30, i32::MAX]);
        assert_eq!(ints("cto"), vec![1, 5, 30]);
        assert_eq!(ints("cord"), vec![1, 0, 2]);
        assert_eq!(ints("frag"), vec![1]);
        assert_eq!(ints("sord"), vec![0, 1]);
        let soff = r.section("soff").unwrap();
        assert_eq!(soff.len(), 24);
        assert_eq!(&soff[8..16], &1u64.to_le_bytes());
        assert_eq!(&soff[16..24], &3u64.to_le_bytes());
        assert_eq!(ints("srec"), vec![5, 10, 9, 2, 4, 7, 10, 12, 8]);
        assert_eq!(ints("meta"), vec![2, 9]);

        let t = TemporalSidecar::open(f).unwrap();
        assert_eq!(t.valid_from(1), Day(1));
        assert_eq!(t.valid_to(1), Day(20));
        assert_eq!(t.asserted_at(2), Assertion::UNKNOWN);
        assert_eq!(t.effective_to(0), Day(5));
        assert_eq!(t.shadows(1), vec![rec(2, 4, 7), rec(10, 12, 8)]);
        assert_eq!(t.shadows_iter(0).collect::<Vec<_>>(), vec![rec(5, 10, 9)]);
        assert!(t.shadows(2).is_empty());
        assert!(t.shadows(99).is_empty());
        assert_eq!(t.frag(), &[1]);
        assert_eq!(t.shadowed_versions().collect::<Vec<_>>(), vec![0, 1]);
        assert_eq!(t.shadow_record_count(), 3);
        assert_eq!(t.undated().iter().collect::<Vec<_>>(), vec![2]);
        assert_eq!((t.assert_lo(), t.assert_hi()), (Day(2), Day(9)));
        assert_eq!(t.vfrom_prefix(Day(2)), 2);
        assert_eq!(t.vfrom_prefix(Day(-1)), 0);
        assert_eq!(t.cutoff_path(None), CutoffPath::Unbounded);
        assert_eq!(t.cutoff_path(Some(Day(9))), CutoffPath::Fast);
        assert_eq!(t.cutoff_path(Some(Day(1))), CutoffPath::Before);
        assert_eq!(t.cutoff_path(Some(Day(5))), CutoffPath::Straddling);
        let all: Vec<u32> = t.in_force(Day(11), None).unwrap().iter().collect();
        assert_eq!(all, vec![2, 3]);
        let d = t.in_force_detailed(Day(11), Some(Day(7)), None).unwrap();
        assert_eq!(d.in_force.iter().collect::<Vec<_>>(), vec![1, 3]);
        assert_eq!(d.undated.iter().collect::<Vec<_>>(), vec![2]);
        let d = t.in_force_detailed(Day(6), Some(Day(8)), None).unwrap();
        assert_eq!(d.in_force.iter().collect::<Vec<_>>(), vec![0, 1, 3]);
    }

    #[test]
    fn empty_known_segment() {
        let v = vec![
            TemporalVersion::new(Day(0), Day(10), Assertion::UNKNOWN),
            TemporalVersion::new(Day(5), DAY_MAX, Assertion::UNKNOWN),
        ];
        let t = build(&v);
        assert_eq!(t.assert_bounds(), None);
        assert_eq!(t.assert_lo_raw(), i32::MAX);
        assert_eq!(t.assert_hi_raw(), i32::MIN);
        assert_eq!(t.cutoff_path(Some(Day(i32::MAX - 1))), CutoffPath::Before);
        let d = t.in_force_detailed(Day(7), Some(Day(100)), None).unwrap();
        assert!(d.in_force.is_empty());
        assert_eq!(d.undated.iter().collect::<Vec<_>>(), vec![0, 1]);
        let mask: RoaringBitmap = [1u32].into_iter().collect();
        let d = t
            .in_force_detailed(Day(7), Some(Day(100)), Some(&mask))
            .unwrap();
        assert_eq!(d.undated.iter().collect::<Vec<_>>(), vec![1]);
        assert_eq!(t.in_force(Day(7), None).unwrap().len(), 2);
    }

    #[test]
    fn checkpoints_cross_the_boundary() {
        let v = synthetic(2 * CHECKPOINT_INTERVAL + 40_000);
        let f = build_temporal(ContainerParams::default(), &v).unwrap();
        let t = TemporalSidecar::open(f.clone()).unwrap();
        assert!(t.closed_count() >= 2 * CHECKPOINT_INTERVAL);
        assert_eq!(t.checkpoints.len(), t.closed_count() / CHECKPOINT_INTERVAL);
        let max_day = v.last().unwrap().valid_from.0 + 6000;
        let mut s = 7u64;
        let mut days: Vec<i32> = (0..12)
            .map(|_| -1000 + (lcg(&mut s) % (max_day as u64 + 1000)) as i32)
            .collect();
        days.extend([-2000, max_day + 10, i32::MAX - 1]);
        let mut sorted: Vec<i32> = v
            .iter()
            .filter(|x| x.valid_to != DAY_MAX)
            .map(|x| x.valid_to.0)
            .collect();
        sorted.sort_unstable();
        days.push(sorted[CHECKPOINT_INTERVAL - 1]);
        days.push(sorted[CHECKPOINT_INTERVAL]);
        days.push(sorted[2 * CHECKPOINT_INTERVAL - 1]);
        for d in days {
            assert_eq!(
                t.in_force(Day(d), None).unwrap(),
                naive(&v, Day(d), None),
                "day {d}"
            );
        }
        let again = build_temporal(ContainerParams::default(), &v).unwrap();
        assert_eq!(sha256(&f), sha256(&again));
    }

    /// A random segment built from random resolution sets: versions of a
    /// few keys with random validity and assertion days (some undated),
    /// shadows from the shared canonical construction, sorted by
    /// `valid_from`.
    fn random_segment(seed: u64, n: usize, undated_pct: u64, span: i32) -> Vec<TemporalVersion> {
        let mut s = seed;
        let keys = 1 + (lcg(&mut s) % 6) as usize;
        let mut members: Vec<(usize, ResolutionMember)> = Vec::new();
        let mut used_days: Vec<Vec<i32>> = vec![Vec::new(); keys];
        for i in 0..n {
            let key = (lcg(&mut s) % keys as u64) as usize;
            let from = (lcg(&mut s) % span as u64) as i32 - span / 4;
            let to = match lcg(&mut s) % 6 {
                0 => DAY_MAX,
                _ => Day(from + 1 + (lcg(&mut s) % (span as u64 / 2 + 1)) as i32),
            };
            let from = if lcg(&mut s).is_multiple_of(10) {
                DAY_MIN
            } else {
                Day(from)
            };
            let asserted = if lcg(&mut s) % 100 < undated_pct {
                Assertion::UNKNOWN
            } else {
                let mut a = (lcg(&mut s) % 60) as i32 + 100;
                while used_days[key].contains(&a) {
                    a += 1;
                }
                used_days[key].push(a);
                Assertion::known(Day(a))
            };
            members.push((
                key,
                ResolutionMember {
                    version_id: VersionId::new(i as u64 + 1).unwrap(),
                    valid_from: from,
                    valid_to: to,
                    asserted_at: asserted,
                    void: false,
                },
            ));
        }
        let mut out: Vec<TemporalVersion> = members
            .iter()
            .map(|(key, m)| {
                let set: Vec<ResolutionMember> = members
                    .iter()
                    .filter(|(k, _)| k == key)
                    .map(|(_, m)| *m)
                    .collect();
                TemporalVersion {
                    valid_from: m.valid_from,
                    valid_to: m.valid_to,
                    asserted_at: m.asserted_at,
                    shadows: compute_member_shadows(m, &set),
                }
            })
            .collect();
        out.sort_by_key(|v| v.valid_from);
        out
    }

    fn check_all_paths(vs: &[TemporalVersion], seed: u64) {
        let t = build(vs);
        let mut s = seed ^ 0xABCD;
        let mut days: Vec<i32> = vs
            .iter()
            .flat_map(|v| {
                let mut d = vec![v.valid_from.0, v.valid_to.0.saturating_sub(1)];
                d.extend(
                    v.shadows
                        .iter()
                        .flat_map(|r| [r.from.0, r.to.0, r.to.0 - 1]),
                );
                d
            })
            .filter(|d| *d != i32::MIN && *d != i32::MAX)
            .collect();
        days.extend((0..6).map(|_| (lcg(&mut s) % 400) as i32 - 150));
        days.sort_unstable();
        days.dedup();
        let mut cutoffs: Vec<Option<Day>> = vec![None];
        cutoffs.extend((80..175).step_by(3).map(|a| Some(Day(a))));
        if let Some((lo, hi)) = t.assert_bounds() {
            for c in [lo.0 - 1, lo.0, hi.0 - 1, hi.0, hi.0 + 1] {
                cutoffs.push(Some(Day(c)));
            }
        }
        let mask: RoaringBitmap = (0..vs.len() as u32)
            .filter(|_| !lcg(&mut s).is_multiple_of(3))
            .collect();
        for &d in &days {
            let day = Day(d);
            for &c in &cutoffs {
                let want = naive(vs, day, c);
                let want_undated = if c.is_some() {
                    naive_undated(vs, day)
                } else {
                    RoaringBitmap::new()
                };
                let got = t.in_force_detailed(day, c, None).unwrap();
                assert_eq!(got.in_force, want, "seed {seed} day {d} cutoff {c:?}");
                assert_eq!(
                    got.undated, want_undated,
                    "seed {seed} day {d} cutoff {c:?}"
                );
                let masked = t.in_force_detailed(day, c, Some(&mask)).unwrap();
                assert_eq!(masked.in_force, &want & &mask);
                assert_eq!(masked.undated, &want_undated & &mask);
                let mut prefix = RoaringBitmap::new();
                let a = t.vfrom_prefix(day);
                if a > 0 {
                    prefix.insert_range(0..a);
                }
                if c.is_some() {
                    let st = t.straddle(day, c, &prefix);
                    assert_eq!(st.in_force, want, "straddle seed {seed} day {d} {c:?}");
                    assert_eq!(st.undated, want_undated);
                }
                for o in 0..vs.len() as u32 {
                    assert_eq!(t.is_in_force(o, day, c), want.contains(o));
                    assert_eq!(t.is_effective_reference(o, day, c), want.contains(o));
                }
            }
            assert_eq!(
                t.in_force_unbounded(day).unwrap(),
                naive(vs, day, None),
                "unbounded seed {seed} day {d}"
            );
        }
    }

    #[test]
    fn three_paths_agree_with_brute_force() {
        let mut saw_frag = false;
        let mut saw_suffix = false;
        let mut paths = std::collections::BTreeSet::new();
        for seed in 0..120u64 {
            let n = 1 + (seed as usize * 7) % 40;
            let undated = [0, 10, 40, 100][(seed % 4) as usize];
            let vs = random_segment(seed, n, undated, 200);
            let t = build(&vs);
            saw_frag |= !t.frag().is_empty();
            saw_suffix |= (0..vs.len() as u32).any(|o| {
                !t.shadows(o).is_empty() && !t.frag().contains(&o) && t.effective_to(o) != DAY_MAX
            });
            for c in [None, Some(Day(80)), Some(Day(130)), Some(Day(200))] {
                paths.insert(format!("{:?}", t.cutoff_path(c)));
            }
            check_all_paths(&vs, seed);
            let a = build_temporal(ContainerParams::default(), &vs).unwrap();
            let b = build_temporal(ContainerParams::default(), &vs.clone()).unwrap();
            assert_eq!(sha256(&a), sha256(&b));
        }
        assert!(saw_frag, "random segments must include fragmented versions");
        assert!(saw_suffix, "random segments must include suffix shadows");
        assert_eq!(paths.len(), 4, "every path exercised: {paths:?}");
    }

    #[test]
    fn retroactive_merged_suffix() {
        let ms: Vec<ResolutionMember> = [
            (1u64, 0, DAY_MAX, 100),
            (2, 10, DAY_MAX, 110),
            (3, 5, Day(20), 105),
        ]
        .iter()
        .map(|&(id, f, t, a)| ResolutionMember {
            version_id: VersionId::new(id).unwrap(),
            valid_from: Day(f),
            valid_to: t,
            asserted_at: Assertion::known(Day(a)),
            void: false,
        })
        .collect();
        let vs: Vec<TemporalVersion> = ms
            .iter()
            .map(|m| TemporalVersion {
                valid_from: m.valid_from,
                valid_to: m.valid_to,
                asserted_at: m.asserted_at,
                shadows: compute_member_shadows(m, &ms),
            })
            .collect();
        let mut sorted = vs;
        sorted.sort_by_key(|v| v.valid_from);
        let t = build(&sorted);
        assert_eq!(t.effective_to(0), Day(5));
        assert_eq!(t.shadows(0), vec![rec(5, 20, 105), rec(20, i32::MAX, 110)]);
        assert!(!t.frag().contains(&0));
        check_all_paths(&sorted, 9);
    }

    #[test]
    fn rejects_bad_input() {
        let p = ContainerParams::default();
        assert!(build_temporal(p, &[dated(5, DAY_MAX, 1), dated(4, DAY_MAX, 1)]).is_err());
        let v = dated(0, Day(10), 1).with_shadows(vec![rec(1, 5, 3), rec(4, 6, 3)]);
        assert!(build_temporal(p, &[v]).is_err());
        let v = dated(0, Day(10), 1).with_shadows(vec![rec(5, 11, 3)]);
        assert!(build_temporal(p, &[v]).is_err());
        let v = dated(0, Day(10), 5).with_shadows(vec![rec(1, 2, 5)]);
        assert!(build_temporal(p, &[v]).is_err());
        let v = TemporalVersion::new(Day(0), Day(10), Assertion::UNKNOWN)
            .with_shadows(vec![rec(1, 2, 5)]);
        assert!(build_temporal(p, &[v]).is_err());
        let v = TemporalVersion::new(Day(0), Day(10), Assertion::from_raw(i32::MAX));
        assert!(build_temporal(p, &[v]).is_err());
    }

    #[test]
    fn rejects_inconsistent_sections() {
        let v = vec![
            dated(0, Day(10), 2).with_shadows(vec![rec(5, 10, 9)]),
            dated(1, Day(20), 3),
        ];
        let good = build_temporal(ContainerParams::default(), &v).unwrap();
        let r = NrmxReader::open(good).unwrap();
        let rebuild = |name: &str, bytes: Vec<u8>| -> Vec<u8> {
            let mut w = NrmxWriter::new(SidecarKind::Temporal, ContainerParams::default());
            for n in SidecarKind::Temporal.section_names() {
                let b = if *n == name {
                    bytes.clone()
                } else {
                    r.section(n).unwrap().to_vec()
                };
                w.section(n, b).unwrap();
            }
            w.finish().unwrap()
        };
        assert!(TemporalSidecar::open(rebuild("meta", i32s(&[2, 8]))).is_err());
        assert!(TemporalSidecar::open(rebuild("eto", i32s(&[6, 20]))).is_err());
        assert!(TemporalSidecar::open(rebuild("frag", u32s(&[0]))).is_err());
        assert!(TemporalSidecar::open(rebuild("soff", u64s(&[0, 2]))).is_err());
        assert!(TemporalSidecar::open(rebuild("sord", u32s(&[1]))).is_err());
        assert!(TemporalSidecar::open(rebuild("vast", i32s(&[2, i32::MAX]))).is_err());
        assert!(TemporalSidecar::open(rebuild("meta", vec![0; 4])).is_err());
    }

    #[test]
    fn empty() {
        let f = build_temporal(ContainerParams::default(), &[]).unwrap();
        let t = TemporalSidecar::open(f).unwrap();
        assert!(t.in_force(Day(0), None).unwrap().is_empty());
        assert!(t.in_force(Day(0), Some(Day(0))).unwrap().is_empty());
        assert_eq!(t.assert_bounds(), None);
    }

    #[test]
    fn checkpoint_keys_match_to_string() {
        let mut buf = [0u8; 20];
        for j in (0..2000usize).chain([65_535, 65_536, 1 << 40, usize::MAX]) {
            assert_eq!(
                decimal_key(j, &mut buf),
                j.to_string().as_bytes(),
                "j = {j}"
            );
        }
    }
}
