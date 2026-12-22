//! Partially resident containers, for readers that range-read their large
//! sections (spec 04 §1 "range reads").
//!
//! A lazy reader holds the small sections of a sidecar in memory, each
//! checked against its section-table CRC32C ([`NrmxSections`]), and only
//! *locates* the large ones ([`remote_sections`]): their byte range in the
//! file. An operation first asks the reader which file ranges it needs,
//! the caller fetches them (verified, through its cache) into a
//! [`FetchedRanges`], and the reader then computes over those bytes.
//!
//! This crate does no I/O: fetching and verifying the ranges is the
//! caller's job. The same readers also work fully resident (every section
//! in memory, built from a whole file), in which case no range is ever
//! requested.

use std::ops::Range;

use bytes::Bytes;
use normadb_types::Result;

use crate::container::{NrmxLayout, NrmxReader, SidecarKind};
use crate::le::{corrupt, invalid, to_u64, u64_to_usize};

/// The sections a lazy reader of `kind` leaves in the file and range-reads
/// per operation: vector `codes`, graph `ents`, and lexical `post` and
/// `pos`. Every other section is held resident.
#[must_use]
pub const fn remote_sections(kind: SidecarKind) -> &'static [&'static str] {
    match kind {
        SidecarKind::Vector => &["codes"],
        SidecarKind::Graph => &["ents"],
        SidecarKind::Lexical => &["post", "pos"],
        _ => &[],
    }
}

/// The sections a lazy reader of `kind` may page through a sparse fence
/// index instead of holding them ([`crate::paged`]): rows `eid` and `eck`,
/// URI `ustr` and `ufilt`, lexical `dlen`.
#[must_use]
pub const fn paged_sections(kind: SidecarKind) -> &'static [&'static str] {
    match kind {
        SidecarKind::Rows => &["eid", "eck"],
        SidecarKind::Uri => &["ustr", "ufilt"],
        SidecarKind::Lexical => &["dlen"],
        _ => &[],
    }
}

/// A validated layout with the bytes of some of its sections, each checked
/// against its table CRC32C. The other sections are located only.
#[derive(Clone, Debug)]
pub struct NrmxSections {
    layout: NrmxLayout,
    /// Per table entry, its bytes when resident.
    resident: Vec<Option<Bytes>>,
}

impl NrmxSections {
    /// A layout with the bytes of the sections in `resident` (by name, any
    /// order); each is checked with [`NrmxLayout::verify_section`].
    ///
    /// # Errors
    ///
    /// `unavailable` when the layout is a known stale kind version;
    /// `invalid_request` when a name is not in the layout or given twice;
    /// `corrupt` when a buffer fails its length or CRC32C check.
    pub fn new(layout: NrmxLayout, resident: Vec<(String, Bytes)>) -> Result<Self> {
        if let Some(stale) = layout.header.stale() {
            return Err(stale.error());
        }
        let mut slots: Vec<Option<Bytes>> = vec![None; layout.sections.len()];
        for (name, bytes) in resident {
            let i = layout
                .sections
                .iter()
                .position(|e| e.name_str() == name)
                .ok_or_else(|| invalid(format!("no section `{name}` in the layout")))?;
            layout.verify_section(&name, &bytes)?;
            let slot = slots
                .get_mut(i)
                .ok_or_else(|| invalid("section index out of range"))?;
            if slot.replace(bytes).is_some() {
                return Err(invalid(format!("section `{name}` given twice")));
            }
        }
        Ok(Self {
            layout,
            resident: slots,
        })
    }

    /// Every section of a whole, validated container, resident.
    #[must_use]
    pub fn from_reader(reader: &NrmxReader) -> Self {
        let layout = reader.layout().clone();
        let resident = layout
            .sections
            .iter()
            .map(|e| reader.section(e.name_str()).ok())
            .collect();
        Self { layout, resident }
    }

    /// Opens and validates a whole file, every section resident.
    ///
    /// # Errors
    ///
    /// As [`NrmxReader::open`].
    pub fn open(bytes: impl Into<Bytes>) -> Result<Self> {
        Ok(Self::from_reader(&NrmxReader::open(bytes)?))
    }

    /// The layout.
    #[must_use]
    #[inline]
    pub fn layout(&self) -> &NrmxLayout {
        &self.layout
    }

    /// Fails unless the container is of `kind`.
    ///
    /// # Errors
    ///
    /// `corrupt` when the container is of another kind.
    pub fn expect_kind(&self, kind: SidecarKind) -> Result<()> {
        if self.layout.header.kind != kind {
            return Err(corrupt(format!(
                "expected a {kind:?} sidecar, found {:?}",
                self.layout.header.kind
            )));
        }
        Ok(())
    }

    /// The bytes of a resident section.
    ///
    /// # Errors
    ///
    /// `corrupt` when the layout has no such section or it is not resident.
    pub fn resident(&self, name: &str) -> Result<Bytes> {
        match self.section(name)? {
            Section::Resident(b) => Ok(b),
            Section::Remote { .. } => Err(corrupt(format!("section `{name}` is not resident"))),
        }
    }

    /// A section, resident or located.
    pub(crate) fn section(&self, name: &str) -> Result<Section> {
        let i = self
            .layout
            .sections
            .iter()
            .position(|e| e.name_str() == name)
            .ok_or_else(|| corrupt(format!("no section `{name}`")))?;
        let entry = self
            .layout
            .sections
            .get(i)
            .ok_or_else(|| corrupt(format!("no section `{name}`")))?;
        Ok(match self.resident.get(i).cloned().flatten() {
            Some(b) => Section::Resident(b),
            None => Section::Remote {
                offset: entry.offset,
                len: u64_to_usize(entry.length)?,
            },
        })
    }

    /// The bytes held in memory: the sum of the resident sections' lengths.
    #[must_use]
    pub fn resident_bytes(&self) -> u64 {
        self.resident
            .iter()
            .flatten()
            .map(|b| to_u64(b.len()))
            .sum()
    }
}

/// One section of a lazy reader: its bytes, or where it lies in the file.
#[derive(Clone, Debug)]
pub(crate) enum Section {
    /// Held in memory.
    Resident(Bytes),
    /// Left in the file at `offset`, `len` bytes long.
    Remote {
        /// Byte offset of the section in the file.
        offset: u64,
        /// Length in bytes.
        len: usize,
    },
}

impl Section {
    /// The section length in bytes.
    #[inline]
    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Resident(b) => b.len(),
            Self::Remote { len, .. } => *len,
        }
    }

    /// The file offset of a remote section; `None` when resident.
    #[inline]
    pub(crate) fn offset(&self) -> Option<u64> {
        match self {
            Self::Resident(_) => None,
            Self::Remote { offset, .. } => Some(*offset),
        }
    }

    /// The bytes held in memory.
    #[inline]
    pub(crate) fn resident_len(&self) -> u64 {
        match self {
            Self::Resident(b) => to_u64(b.len()),
            Self::Remote { .. } => 0,
        }
    }

    /// The file range holding section bytes `r`; `None` when the section is
    /// resident (nothing to fetch).
    ///
    /// # Errors
    ///
    /// `corrupt` when `r` is not inside the section.
    pub(crate) fn fetch_range(&self, r: Range<usize>) -> Result<Option<Range<u64>>> {
        check_inside(&r, self.len())?;
        Ok(match self {
            Self::Resident(_) => None,
            Self::Remote { offset, .. } => Some(file_range(*offset, &r)?),
        })
    }

    /// Section bytes `r`: in place when resident, else from `fetched`.
    ///
    /// # Errors
    ///
    /// `corrupt` when `r` is not inside the section or was not fetched.
    ///
    /// # Panics
    ///
    /// In debug builds only, when `r` was not fetched: every reader plans
    /// its fetches and decodes from the same resident sections, so a range
    /// missing from `fetched` is an internal planning error, never the
    /// effect of damaged data.
    #[inline]
    pub(crate) fn get<'a>(
        &'a self,
        r: Range<usize>,
        fetched: &'a FetchedRanges,
    ) -> Result<&'a [u8]> {
        check_inside(&r, self.len())?;
        match self {
            Self::Resident(b) => b
                .get(r)
                .ok_or_else(|| corrupt("section range out of bounds")),
            Self::Remote { offset, .. } => {
                let fr = file_range(*offset, &r)?;
                let got = fetched.get(fr.clone());
                debug_assert!(
                    got.is_some(),
                    "internal planning error: file range {fr:?} was not fetched"
                );
                got.ok_or_else(|| not_fetched(&fr))
            }
        }
    }
}

/// A section range a read needs but its caller did not fetch: the fetch
/// plan and the decoder disagree, which only a logic error can cause.
#[cold]
#[inline(never)]
fn not_fetched(fr: &Range<u64>) -> normadb_types::NormaError {
    corrupt(format!(
        "internal planning error: file range {fr:?} was not fetched \
         (the fetch plan and the decoder disagree)"
    ))
}

#[inline]
fn check_inside(r: &Range<usize>, len: usize) -> Result<()> {
    if r.start > r.end || r.end > len {
        return Err(corrupt(format!(
            "range {r:?} lies outside a {len}-byte section"
        )));
    }
    Ok(())
}

#[inline]
fn file_range(offset: u64, r: &Range<usize>) -> Result<Range<u64>> {
    let start = offset.checked_add(to_u64(r.start));
    let end = offset.checked_add(to_u64(r.end));
    match (start, end) {
        (Some(s), Some(e)) => Ok(s..e),
        _ => Err(corrupt("section range overflows the file")),
    }
}

/// Verified byte ranges of one sidecar file, fetched for one operation:
/// non-overlapping pieces, each keyed by its start offset in the file.
#[derive(Clone, Debug, Default)]
pub struct FetchedRanges {
    pieces: Vec<(u64, Bytes)>,
}

impl FetchedRanges {
    /// No ranges.
    #[must_use]
    pub const fn new() -> Self {
        Self { pieces: Vec::new() }
    }

    /// Fetched pieces `(file range, bytes)`, in any order. The caller has
    /// verified the bytes.
    ///
    /// # Errors
    ///
    /// `invalid_request` when a piece's length differs from its range, or
    /// two pieces overlap.
    pub fn from_pieces(pieces: Vec<(Range<u64>, Bytes)>) -> Result<Self> {
        let mut out: Vec<(u64, Bytes)> = Vec::with_capacity(pieces.len());
        for (r, b) in pieces {
            if r.end.checked_sub(r.start) != Some(to_u64(b.len())) {
                return Err(invalid(format!(
                    "fetched piece {r:?} has {} bytes",
                    b.len()
                )));
            }
            out.push((r.start, b));
        }
        out.sort_unstable_by_key(|(s, _)| *s);
        for w in out.windows(2) {
            if let [(a, ab), (b, _)] = w {
                if a.saturating_add(to_u64(ab.len())) > *b {
                    return Err(invalid("fetched pieces overlap"));
                }
            }
        }
        Ok(Self { pieces: out })
    }

    /// The bytes of file range `r`, when one piece holds all of it.
    #[must_use]
    pub fn get(&self, r: Range<u64>) -> Option<&[u8]> {
        if r.start > r.end {
            return None;
        }
        let i = self.pieces.partition_point(|(s, _)| *s <= r.start);
        let (start, bytes) = self.pieces.get(i.checked_sub(1)?)?;
        let a = usize::try_from(r.start - start).ok()?;
        let b = usize::try_from(r.end - start).ok()?;
        bytes.get(a..b)
    }

    pub(crate) fn get_bytes(&self, r: Range<u64>) -> Option<Bytes> {
        if r.start > r.end {
            return None;
        }
        let i = self.pieces.partition_point(|(s, _)| *s <= r.start);
        let (start, bytes) = self.pieces.get(i.checked_sub(1)?)?;
        let a = usize::try_from(r.start - start).ok()?;
        let b = usize::try_from(r.end - start).ok()?;
        (b <= bytes.len()).then(|| bytes.slice(a..b))
    }

    /// Adds the pieces of `other`, joining pieces that overlap or touch
    /// into one, so a range across them reads as one piece. Both hold
    /// verified bytes of the same file, so where they overlap they agree.
    ///
    /// # Errors
    ///
    /// `corrupt` when a joined piece would not fit in the address space.
    pub fn merge(&mut self, other: Self) -> Result<()> {
        let mut all = std::mem::take(&mut self.pieces);
        all.extend(other.pieces);
        all.sort_unstable_by_key(|(s, b)| (*s, std::cmp::Reverse(b.len())));
        let mut out: Vec<(u64, Bytes)> = Vec::with_capacity(all.len());
        for (start, bytes) in all {
            let end = start.saturating_add(to_u64(bytes.len()));
            match out.last_mut() {
                Some((s, b)) if start <= s.saturating_add(to_u64(b.len())) => {
                    let have = s.saturating_add(to_u64(b.len()));
                    if end > have {
                        let skip = u64_to_usize(have - start)?;
                        let mut joined = Vec::with_capacity(u64_to_usize(end - *s)?);
                        joined.extend_from_slice(b);
                        joined.extend_from_slice(bytes.get(skip..).unwrap_or_default());
                        *b = Bytes::from(joined);
                    }
                }
                _ => out.push((start, bytes)),
            }
        }
        self.pieces = out;
        Ok(())
    }

    /// The fetched pieces, by start offset.
    pub fn pieces(&self) -> impl ExactSizeIterator<Item = (u64, &[u8])> + '_ {
        self.pieces.iter().map(|(s, b)| (*s, &b[..]))
    }

    /// True when nothing was fetched.
    #[must_use]
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.pieces.is_empty()
    }

    /// The total number of bytes fetched.
    #[must_use]
    pub fn byte_len(&self) -> u64 {
        self.pieces.iter().map(|(_, b)| to_u64(b.len())).sum()
    }
}

/// Sorts `ranges` and merges those that overlap, touch, or lie at most
/// `gap` bytes apart, so one fetch serves neighbouring reads. Empty ranges
/// are dropped.
#[must_use]
pub fn coalesce_ranges(mut ranges: Vec<Range<u64>>, gap: u64) -> Vec<Range<u64>> {
    ranges.retain(|r| r.start < r.end);
    ranges.sort_unstable_by_key(|r| (r.start, r.end));
    let mut out: Vec<Range<u64>> = Vec::with_capacity(ranges.len());
    for r in ranges {
        match out.last_mut() {
            Some(last) if r.start <= last.end.saturating_add(gap) => {
                last.end = last.end.max(r.end);
            }
            _ => out.push(r),
        }
    }
    out
}

/// Test helpers: a sidecar file opened lazily, and its ranges "fetched"
/// straight from the file bytes.
#[cfg(test)]
pub(crate) mod testing {
    use super::*;

    /// `file` with every section resident but those in `remote`.
    pub(crate) fn sections_without(file: &[u8], remote: &[&str]) -> NrmxSections {
        let layout = NrmxLayout::parse(file).unwrap();
        let resident = layout
            .sections
            .iter()
            .filter(|e| !remote.contains(&e.name_str()))
            .map(|e| {
                let r = e.range();
                (
                    e.name_str().to_owned(),
                    Bytes::copy_from_slice(&file[r.start as usize..r.end as usize]),
                )
            })
            .collect();
        NrmxSections::new(layout, resident).unwrap()
    }

    /// `file` with every section but [`remote_sections`] resident.
    pub(crate) fn lazy_sections(file: &[u8]) -> NrmxSections {
        let kind = NrmxLayout::parse(file).unwrap().header.kind;
        sections_without(file, remote_sections(kind))
    }

    /// Runs a read that needs ranges its caller never fetched: an internal
    /// planning error, which panics in debug builds (the `debug_assert!` of
    /// [`Section::get`]) and is `corrupt` in release builds.
    pub(crate) fn assert_unfetched<T: std::fmt::Debug>(read: impl FnOnce() -> Result<T>) {
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(read));
        if cfg!(debug_assertions) {
            let panic = outcome.unwrap_err();
            let msg = panic
                .downcast_ref::<String>()
                .map(String::as_str)
                .unwrap_or_default();
            assert!(msg.contains("internal planning error"), "{msg}");
        } else {
            let e = outcome.unwrap().unwrap_err();
            assert_eq!(e.code(), normadb_types::ErrorCode::Corrupt);
            assert!(e.to_string().contains("internal planning error"), "{e}");
        }
    }

    /// `file` with neither [`remote_sections`] nor [`paged_sections`]
    /// resident, as a query opens a large file.
    pub(crate) fn paged_lazy_sections(file: &[u8]) -> NrmxSections {
        let kind = NrmxLayout::parse(file).unwrap().header.kind;
        sections_without(
            file,
            &[remote_sections(kind), paged_sections(kind)].concat(),
        )
    }

    /// The bytes of section `name` of `file`.
    pub(crate) fn section(file: &[u8], name: &str) -> Bytes {
        NrmxReader::open(file.to_vec())
            .unwrap()
            .section(name)
            .unwrap()
    }

    /// Runs a lazy read by key to completion, "fetching" each range it
    /// asks for from `file`; the result and the number of fetch rounds.
    pub(crate) fn drive<T>(
        file: &[u8],
        mut step: impl FnMut(&FetchedRanges) -> Result<crate::paged::Search<T>>,
    ) -> Result<(T, usize)> {
        let mut known = FetchedRanges::new();
        let mut rounds = 0;
        loop {
            match step(&known)? {
                crate::paged::Search::Done(t) => return Ok((t, rounds)),
                crate::paged::Search::Fetch(ranges) => {
                    assert!(!ranges.is_empty() && rounds < 64, "{ranges:?}");
                    for r in &ranges {
                        assert!(known.get(r.clone()).is_none(), "{r:?} fetched twice");
                    }
                    known.merge(fetch(file, ranges))?;
                    rounds += 1;
                }
            }
        }
    }

    /// The coalesced `ranges` of `file`, as a caller would fetch them.
    pub(crate) fn fetch(file: &[u8], ranges: Vec<Range<u64>>) -> FetchedRanges {
        FetchedRanges::from_pieces(
            coalesce_ranges(ranges, 64)
                .into_iter()
                .map(|r| {
                    let b = Bytes::copy_from_slice(&file[r.start as usize..r.end as usize]);
                    (r, b)
                })
                .collect(),
        )
        .unwrap()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::container::{ContainerParams, NrmxWriter};

    fn hints_file() -> Vec<u8> {
        let mut w = NrmxWriter::new(SidecarKind::Hints, ContainerParams::default());
        w.section("hnode", vec![1, 2, 3]).unwrap();
        w.section("hday", vec![4; 100]).unwrap();
        w.section("hmask", vec![5; 7]).unwrap();
        w.section("hast", vec![]).unwrap();
        w.finish().unwrap()
    }

    #[test]
    fn partial_sections_verify_and_locate() {
        let f = hints_file();
        let layout = NrmxLayout::parse(&f).unwrap();
        let slice = |name: &str| {
            let r = layout.section_range(name).unwrap();
            Bytes::copy_from_slice(&f[r.start as usize..r.end as usize])
        };
        let s = NrmxSections::new(
            layout.clone(),
            vec![
                ("hnode".into(), slice("hnode")),
                ("hast".into(), slice("hast")),
            ],
        )
        .unwrap();
        assert_eq!(&s.resident("hnode").unwrap()[..], &[1, 2, 3]);
        assert!(s.resident("hday").is_err());
        assert_eq!(s.resident_bytes(), 3);
        let Section::Remote { offset, len } = s.section("hday").unwrap() else {
            panic!("hday should be remote");
        };
        assert_eq!(len, 100);
        assert_eq!(offset, layout.section_range("hday").unwrap().start);

        let mut bad = slice("hnode").to_vec();
        bad[0] ^= 1;
        let err =
            NrmxSections::new(layout.clone(), vec![("hnode".into(), bad.into())]).unwrap_err();
        assert_eq!(err.code(), normadb_types::ErrorCode::Corrupt);
        assert!(NrmxSections::new(layout.clone(), vec![("nope".into(), Bytes::new())]).is_err());
        assert!(NrmxSections::new(
            layout.clone(),
            vec![
                ("hnode".into(), slice("hnode")),
                ("hnode".into(), slice("hnode"))
            ]
        )
        .is_err());
    }

    #[test]
    fn remote_section_reads_only_fetched_ranges() {
        let f = hints_file();
        let s = NrmxSections::new(NrmxLayout::parse(&f).unwrap(), Vec::new()).unwrap();
        let day = s.section("hday").unwrap();
        let fr = day.fetch_range(10..20).unwrap().unwrap();
        assert!(day.fetch_range(90..101).is_err());
        let none = FetchedRanges::new();
        testing::assert_unfetched(|| day.get(10..20, &none));
        let fetched = FetchedRanges::from_pieces(vec![(
            fr.clone(),
            Bytes::copy_from_slice(&f[fr.start as usize..fr.end as usize]),
        )])
        .unwrap();
        assert_eq!(day.get(12..15, &fetched).unwrap(), &[4, 4, 4]);
        testing::assert_unfetched(|| day.get(5..15, &fetched));
        let all = NrmxSections::open(f).unwrap();
        let day = all.section("hday").unwrap();
        assert_eq!(day.fetch_range(0..100).unwrap(), None);
        assert_eq!(day.get(0..2, &none).unwrap(), &[4, 4]);
    }

    #[test]
    fn fetched_ranges_lookup() {
        let f = FetchedRanges::from_pieces(vec![
            (100..104, Bytes::from_static(&[1, 2, 3, 4])),
            (10..12, Bytes::from_static(&[9, 8])),
        ])
        .unwrap();
        assert_eq!(f.get(10..12), Some(&[9, 8][..]));
        assert_eq!(f.get(101..103), Some(&[2, 3][..]));
        assert_eq!(f.get(100..100), Some(&[][..]));
        assert_eq!(f.get(11..13), None);
        assert_eq!(f.get(0..1), None);
        assert_eq!(f.get(103..105), None);
        assert_eq!(f.byte_len(), 6);
        assert!(FetchedRanges::from_pieces(vec![(0..2, Bytes::from_static(&[1]))]).is_err());
        assert!(FetchedRanges::from_pieces(vec![
            (0..2, Bytes::from_static(&[1, 2])),
            (1..3, Bytes::from_static(&[1, 2])),
        ])
        .is_err());
    }

    #[test]
    fn coalescing() {
        assert_eq!(
            coalesce_ranges(vec![20..30, 0..10, 5..12, 40..41, 13..14, 7..7], 1),
            vec![0..14, 20..30, 40..41]
        );
        assert_eq!(coalesce_ranges(vec![0..1, 2..3], 0), vec![0..1, 2..3]);
        assert_eq!(coalesce_ranges(vec![0..1, 1..3], 0), vec![0..3]);
        assert!(coalesce_ranges(vec![], 10).is_empty());
    }
}
