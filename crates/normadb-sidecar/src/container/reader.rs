use std::ops::Range;

use bytes::Bytes;
use normadb_arith::hash::crc32c;
use normadb_types::Result;

use crate::le::{corrupt, invalid, rd_u16, rd_u32, rd_u64, to_u64, u64_to_usize};

use super::types::{
    align_up, checked_align_up, encode_name, ContainerParams, NrmxHeader, SectionEntry,
    SidecarKind, ALIGN, CONTAINER_VERSION, HEADER_LEN, MAGIC, SECTION_ENTRY_LEN,
};

/// A validated header and section table, parsed without the sections.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NrmxLayout {
    /// The header.
    pub header: NrmxHeader,
    /// The section table, in order.
    pub sections: Vec<SectionEntry>,
}

impl NrmxLayout {
    /// The number of bytes needed to parse the header alone.
    pub const HEADER_LEN: usize = HEADER_LEN;

    /// Parses just the 64-byte header (first step of a range read).
    ///
    /// A current or known stale kind version is recognized and recorded in
    /// [`NrmxHeader::version_state`]; readers reject a stale container with a
    /// distinct `unavailable` error.
    ///
    /// # Errors
    ///
    /// `corrupt` when the prefix is shorter than the header, or the magic,
    /// container version, kind, kind version or reserved field is wrong.
    pub fn parse_header(bytes: &[u8]) -> Result<NrmxHeader> {
        let Some(bytes) = bytes.first_chunk::<HEADER_LEN>() else {
            return Err(corrupt("file shorter than the 64-byte header"));
        };
        let bytes: &[u8] = bytes;
        if bytes.first_chunk::<4>() != Some(&MAGIC) {
            return Err(corrupt("bad magic"));
        }
        let version = rd_u16(bytes, 4);
        if version != CONTAINER_VERSION {
            return Err(corrupt(format!("unsupported container version {version}")));
        }
        let kind = SidecarKind::from_code(rd_u16(bytes, 6))?;
        let kind_version = rd_u32(bytes, 8);
        if kind.classify_kind_version(kind_version).is_none() {
            return Err(corrupt(format!(
                "unsupported kind version {kind_version} for a {kind:?} sidecar"
            )));
        }
        if rd_u32(bytes, 28) != 0 {
            return Err(corrupt("reserved header field is not zero"));
        }
        let pack_sha256 = bytes.last_chunk::<32>().copied().unwrap_or_default();
        Ok(NrmxHeader {
            kind,
            kind_version,
            params: ContainerParams {
                layout_epoch: rd_u32(bytes, 12),
                segment_id: rd_u64(bytes, 16),
                pack_sha256,
            },
            section_count: rd_u32(bytes, 24),
        })
    }

    /// The length of the header plus section table described by a header
    /// (saturating, as `section_count` may come from an untrusted header).
    #[must_use]
    pub fn prefix_len(header: &NrmxHeader) -> usize {
        SECTION_ENTRY_LEN
            .saturating_mul(crate::le::ux(header.section_count))
            .saturating_add(HEADER_LEN)
    }

    /// Parses and validates the header and section table from a prefix of
    /// the file at least [`Self::prefix_len`] bytes long. A known stale kind
    /// version is parsed structurally and recorded in the header; readers
    /// reject it with a stale error.
    ///
    /// # Errors
    ///
    /// `corrupt` when the header is invalid, the prefix is too short, or a
    /// section entry has the wrong name, a non-zero reserved field, or is
    /// not canonically placed.
    pub fn parse(prefix: &[u8]) -> Result<Self> {
        let header = Self::parse_header(prefix)?;
        let names = header
            .kind
            .sections_at(header.kind_version)
            .ok_or_else(|| corrupt("unsupported kind version"))?;
        if crate::le::ux(header.section_count) != names.len() {
            return Err(corrupt(format!(
                "{:?} sidecar has {} sections; expected {}",
                header.kind,
                header.section_count,
                names.len()
            )));
        }
        let need = Self::prefix_len(&header);
        if prefix.len() < need {
            return Err(corrupt("file shorter than its section table"));
        }
        let mut pos = align_up(to_u64(need));
        let mut sections = Vec::with_capacity(names.len());
        for (i, expected) in names.iter().enumerate() {
            let at = HEADER_LEN + i * SECTION_ENTRY_LEN;
            let Some(raw) = prefix
                .get(at..)
                .and_then(<[u8]>::first_chunk::<SECTION_ENTRY_LEN>)
            else {
                return Err(corrupt("file shorter than its section table"));
            };
            let raw: &[u8] = raw;
            let name = raw.first_chunk::<8>().copied().unwrap_or_default();
            if name != encode_name(expected)? {
                return Err(corrupt(format!(
                    "section {i} of a {:?} sidecar must be `{expected}`",
                    header.kind
                )));
            }
            let e = SectionEntry {
                name,
                offset: rd_u64(raw, 8),
                length: rd_u64(raw, 16),
                crc32c: rd_u32(raw, 24),
            };
            if rd_u32(raw, 28) != 0 {
                return Err(corrupt(format!(
                    "section `{expected}`: reserved is not zero"
                )));
            }
            if !e.offset.is_multiple_of(ALIGN as u64) {
                return Err(corrupt(format!(
                    "section `{expected}` is not 64-byte aligned"
                )));
            }
            if e.offset != pos {
                return Err(corrupt(format!(
                    "section `{expected}` at offset {} is not canonically placed (expected {pos})",
                    e.offset
                )));
            }
            pos = e
                .offset
                .checked_add(e.length)
                .and_then(checked_align_up)
                .ok_or_else(|| corrupt("section bounds overflow"))?;
            sections.push(e);
        }
        Ok(Self { header, sections })
    }

    /// The canonical file length: the end of the last section, padded to 64.
    #[must_use]
    pub fn file_len(&self) -> u64 {
        self.sections.last().map_or_else(
            || align_up(to_u64(Self::prefix_len(&self.header))),
            |e| align_up(e.offset.saturating_add(e.length)),
        )
    }

    /// The entry of a named section.
    ///
    /// # Errors
    ///
    /// `corrupt` when the layout has no section named `name`.
    pub fn entry(&self, name: &str) -> Result<&SectionEntry> {
        self.sections
            .iter()
            .find(|e| e.is_named(name))
            .ok_or_else(|| corrupt(format!("no section `{name}`")))
    }

    /// The byte range of a named section within the file.
    ///
    /// # Errors
    ///
    /// `corrupt` when the layout has no section named `name`.
    pub fn section_range(&self, name: &str) -> Result<Range<u64>> {
        Ok(self.entry(name)?.range())
    }

    /// Checks fetched section bytes against the table (length and CRC32C).
    ///
    /// # Errors
    ///
    /// `corrupt` when the section is unknown, or its length or CRC32C does
    /// not match the table.
    pub fn verify_section(&self, name: &str, bytes: &[u8]) -> Result<()> {
        let e = self.entry(name)?;
        if to_u64(bytes.len()) != e.length {
            return Err(corrupt(format!(
                "section `{name}` has {} bytes; the table says {}",
                bytes.len(),
                e.length
            )));
        }
        if crc32c(bytes) != e.crc32c {
            return Err(corrupt(format!("section `{name}` fails its CRC32C")));
        }
        Ok(())
    }
}

/// A validated container whose sections are available as [`Bytes`].
#[derive(Clone, Debug)]
pub struct NrmxReader {
    layout: NrmxLayout,
    sections: Vec<Bytes>,
}

impl NrmxReader {
    /// Validates a whole file: header, table, canonical placement, zero
    /// padding, file length and every section's CRC32C.
    ///
    /// A known older kind version is a stale container: after the structure
    /// validates, `open` reports it as `unavailable` with rule
    /// [`crate::container::STALE_SIDECAR_RULE`], never as corruption.
    ///
    /// # Errors
    ///
    /// `corrupt` when any structural or CRC check fails; `unavailable` when
    /// the container is a known stale kind version (`is_stale_sidecar`).
    pub fn open(bytes: impl Into<Bytes>) -> Result<Self> {
        let bytes: Bytes = bytes.into();
        let layout = NrmxLayout::parse(&bytes)?;
        if to_u64(bytes.len()) != layout.file_len() {
            return Err(corrupt(format!(
                "file is {} bytes; its layout requires {}",
                bytes.len(),
                layout.file_len()
            )));
        }
        let out_of_file = || corrupt("section lies outside the file");
        let section_range = |e: &SectionEntry| -> Result<Range<usize>> {
            let end = e.offset.checked_add(e.length).ok_or_else(out_of_file)?;
            Ok(u64_to_usize(e.offset)?..u64_to_usize(end)?)
        };
        let mut gap_start = NrmxLayout::prefix_len(&layout.header);
        for e in &layout.sections {
            let r = section_range(e)?;
            let gap = bytes.get(gap_start..r.start).ok_or_else(out_of_file)?;
            if gap.iter().any(|&b| b != 0) {
                return Err(corrupt("padding bytes are not zero"));
            }
            gap_start = r.end;
        }
        let tail = bytes.get(gap_start..).ok_or_else(out_of_file)?;
        if tail.iter().any(|&b| b != 0) {
            return Err(corrupt("padding bytes are not zero"));
        }
        let mut sections = Vec::with_capacity(layout.sections.len());
        for e in &layout.sections {
            let r = section_range(e)?;
            if r.end > bytes.len() {
                return Err(out_of_file());
            }
            let s = bytes.slice(r);
            if crc32c(&s) != e.crc32c {
                return Err(corrupt(format!(
                    "section `{}` fails its CRC32C",
                    e.name_str()
                )));
            }
            sections.push(s);
        }
        if let Some(stale) = layout.header.stale() {
            return Err(stale.error());
        }
        Ok(Self { layout, sections })
    }

    /// Assembles a reader from a parsed layout and the bytes of every section
    /// (in table order), fetched separately; each is verified.
    ///
    /// # Errors
    ///
    /// `invalid_request` when the number of buffers does not match the
    /// layout; `corrupt` when a buffer fails [`NrmxLayout::verify_section`];
    /// `unavailable` when the layout is a known stale kind version.
    pub fn from_sections(layout: NrmxLayout, sections: Vec<Bytes>) -> Result<Self> {
        if sections.len() != layout.sections.len() {
            return Err(invalid(format!(
                "{} section buffers given; the layout has {}",
                sections.len(),
                layout.sections.len()
            )));
        }
        for (e, s) in layout.sections.iter().zip(&sections) {
            layout.verify_section(e.name_str(), s)?;
        }
        if let Some(stale) = layout.header.stale() {
            return Err(stale.error());
        }
        Ok(Self { layout, sections })
    }

    /// Opens a file and requires it to be of `kind`.
    ///
    /// # Errors
    ///
    /// As [`Self::open`], and `corrupt` when the file is of another kind.
    pub fn open_kind(bytes: impl Into<Bytes>, kind: SidecarKind) -> Result<Self> {
        let r = Self::open(bytes)?;
        r.expect_kind(kind)?;
        Ok(r)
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

    /// The header.
    #[must_use]
    #[inline]
    pub fn header(&self) -> &NrmxHeader {
        &self.layout.header
    }

    /// The layout.
    #[must_use]
    #[inline]
    pub fn layout(&self) -> &NrmxLayout {
        &self.layout
    }

    /// The bytes of a named section (a cheap reference-counted slice).
    ///
    /// # Errors
    ///
    /// `corrupt` when the container has no section named `name`.
    pub fn section(&self, name: &str) -> Result<Bytes> {
        self.layout
            .sections
            .iter()
            .position(|e| e.is_named(name))
            .and_then(|i| self.sections.get(i))
            .cloned()
            .ok_or_else(|| corrupt(format!("no section `{name}`")))
    }
}
