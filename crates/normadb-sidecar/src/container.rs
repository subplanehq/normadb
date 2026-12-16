//! The `.nrmx` sidecar container (spec 04 §1) and the shared bitmap
//! directory (spec 04 §2).
//!
//! # Layout
//!
//! ```text
//! Header, 64 bytes
//!   0   4   magic              "NRMX"
//!   4   2   container_version  = 1
//!   6   2   kind
//!   8   4   kind_version       one of accepted_kind_versions(kind)
//!   12  4   layout_epoch
//!   16  8   segment_id
//!   24  4   section_count
//!   28  4   reserved           = 0
//!   32  32  pack_sha256
//! Section table, section_count × 32 bytes
//!   0   8   name               ASCII, zero-padded
//!   8   8   offset             multiple of 64
//!   16  8   length
//!   24  4   crc32c             of the section bytes
//!   28  4   reserved           = 0
//! Sections, each starting at a 64-byte boundary, in table order
//! ```
//!
//! **Canonical placement.** The writer places the first section at the first
//! 64-byte boundary after the section table and every following section at
//! the first 64-byte boundary after the end of the previous one; the file is
//! zero-padded to a multiple of 64 bytes. An empty section has length 0 and
//! the (aligned) offset at which it would start. The reader accepts exactly
//! this placement, so a container has one valid byte form per content.
//!
//! # Reading
//!
//! [`NrmxReader::open`] validates a whole file in memory, including every
//! section's CRC32C and the zero padding. For range reads,
//! [`NrmxLayout::parse`] validates the header and section table from a
//! prefix of the file (its length is [`NrmxLayout::prefix_len`]); the caller
//! then fetches only the sections it needs with
//! [`NrmxLayout::section_range`] and assembles them with
//! [`NrmxReader::from_sections`], which verifies the CRC32C of each one.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufReader, BufWriter, Write};
use std::ops::Range;

use bytes::Bytes;
use crc32c::crc32c_append;
use normadb_arith::hash::crc32c;
use normadb_arith::roaring_canon::{deserialize_portable_roaring, serialize_canonical_roaring};
use normadb_types::{LayoutEpoch, Result, SegmentId, Sha256};
use roaring::RoaringBitmap;

use crate::le::{corrupt, invalid, rd_u16, rd_u32, rd_u64, to_u64, try_rd_u16, u64_to_usize};
use crate::spool::{
    into_rewound_file, io_error, StreamedFile, StreamedFileWriter, TempLocation, IO_BUFFER_BYTES,
};

/// The container magic.
pub const MAGIC: [u8; 4] = *b"NRMX";
/// The only container version.
pub const CONTAINER_VERSION: u16 = 1;
/// The kind version every sidecar kind is written with today.
pub const KIND_VERSION: u32 = 1;
/// Header size in bytes.
pub const HEADER_LEN: usize = 64;
/// Size of one section-table entry.
pub const SECTION_ENTRY_LEN: usize = 32;
/// Section alignment.
pub const ALIGN: usize = 64;
/// The longest section name.
pub const MAX_NAME_LEN: usize = 8;

/// The kind of a sidecar (spec 04 §1).
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u16)]
pub enum SidecarKind {
    /// `index/rows.nrmx`.
    Rows = 1,
    /// `index/temporal.nrmx`.
    Temporal = 2,
    /// `index/bitmaps.nrmx`.
    Bitmaps = 3,
    /// `index/graph.out.nrmx`, `index/graph.in.nrmx`.
    Graph = 4,
    /// `index/hints.nrmx`.
    Hints = 5,
    /// `index/vector.<space>.nrmx`.
    Vector = 6,
    /// `index/lexical.<field>.nrmx`.
    Lexical = 7,
    /// `index/uri.nrmx`.
    Uri = 8,
    /// `patches/<segment_id>/<tx>.nrmx`.
    StatePatch = 9,
    /// `wal/<wal_id>.patch.nrmx`.
    DeltaPatch = 10,
}

impl SidecarKind {
    /// Every kind, by code.
    pub const ALL: [Self; 10] = [
        Self::Rows,
        Self::Temporal,
        Self::Bitmaps,
        Self::Graph,
        Self::Hints,
        Self::Vector,
        Self::Lexical,
        Self::Uri,
        Self::StatePatch,
        Self::DeltaPatch,
    ];

    /// The stored code.
    #[must_use]
    #[inline]
    pub const fn code(self) -> u16 {
        self as u16
    }

    /// The kind with a stored code.
    ///
    /// # Errors
    ///
    /// `corrupt` when `code` names no sidecar kind.
    pub fn from_code(code: u16) -> Result<Self> {
        Ok(match code {
            1 => Self::Rows,
            2 => Self::Temporal,
            3 => Self::Bitmaps,
            4 => Self::Graph,
            5 => Self::Hints,
            6 => Self::Vector,
            7 => Self::Lexical,
            8 => Self::Uri,
            9 => Self::StatePatch,
            10 => Self::DeltaPatch,
            _ => return Err(corrupt(format!("unknown sidecar kind {code}"))),
        })
    }

    /// The section names of this kind, in their required order.
    #[must_use]
    pub const fn section_names(self) -> &'static [&'static str] {
        match self {
            Self::Rows => &[
                "vid", "vnode", "vpass", "vblock", "vidk", "vido", "nvk", "nvo", "nfilt", "eid",
                "eck", "redir",
            ],
            Self::Temporal => &[
                "vfrom", "vto", "vast", "eto", "cto", "cord", "dir", "data", "frag", "sord",
                "soff", "srec", "meta",
            ],
            Self::Bitmaps => &["dir", "data"],
            Self::Graph => &["nodes", "offs", "ents", "skip", "nfilt", "ment"],
            Self::Hints => &["hnode", "hday", "hmask", "hast"],
            Self::Vector => &["meta", "pord", "codes", "slot", "cent", "loff"],
            Self::Lexical => &["meta", "dlen", "tidx", "tdir", "post"],
            Self::Uri => &["uidx", "ustr", "ufilt"],
            Self::StatePatch => &["meta", "vord", "vstate", "soff", "srec", "etomb"],
            Self::DeltaPatch => &[
                "meta", "vseg", "vid", "vstate", "soff", "srec", "eseg", "eid",
            ],
        }
    }

    /// The kind version this kind is written with.
    #[must_use]
    #[inline]
    pub const fn current_kind_version(self) -> u32 {
        KIND_VERSION
    }
}

/// The `kind_version` values a reader accepts for `kind`, oldest first.
#[must_use]
pub const fn accepted_kind_versions(kind: SidecarKind) -> &'static [u32] {
    match kind {
        SidecarKind::Rows
        | SidecarKind::Temporal
        | SidecarKind::Bitmaps
        | SidecarKind::Graph
        | SidecarKind::Hints
        | SidecarKind::Vector
        | SidecarKind::Lexical
        | SidecarKind::Uri
        | SidecarKind::StatePatch
        | SidecarKind::DeltaPatch => &[KIND_VERSION],
    }
}

/// The identity fields of a container header that the builder supplies.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, Default)]
pub struct ContainerParams {
    /// The layout epoch the sidecar was built under.
    pub layout_epoch: u32,
    /// The segment the sidecar indexes.
    pub segment_id: u64,
    /// The pack hash.
    pub pack_sha256: [u8; 32],
}

impl ContainerParams {
    /// Parameters from typed identifiers.
    #[must_use]
    pub fn new(layout_epoch: LayoutEpoch, segment_id: SegmentId, pack: Sha256) -> Self {
        Self {
            layout_epoch: layout_epoch.get(),
            segment_id: segment_id.get(),
            pack_sha256: pack.0,
        }
    }
}

/// A parsed container header.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct NrmxHeader {
    /// The sidecar kind.
    pub kind: SidecarKind,
    /// The identity fields.
    pub params: ContainerParams,
    /// Number of sections.
    pub section_count: u32,
}

/// One section-table entry.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct SectionEntry {
    /// The zero-padded ASCII name.
    pub name: [u8; 8],
    /// Byte offset from the start of the file.
    pub offset: u64,
    /// Length in bytes.
    pub length: u64,
    /// CRC32C of the section bytes.
    pub crc32c: u32,
}

impl SectionEntry {
    /// The name without its zero padding.
    #[inline]
    #[must_use]
    pub fn name_str(&self) -> &str {
        let end = self.name.iter().position(|&b| b == 0).unwrap_or(8);
        std::str::from_utf8(self.name.get(..end).unwrap_or_default()).unwrap_or("")
    }

    /// Whether the entry is named `name`: a byte comparison against the
    /// zero-padded name, without the UTF-8 check of [`Self::name_str`].
    #[inline]
    fn is_named(&self, name: &str) -> bool {
        let n = name.as_bytes();
        match (self.name.get(..n.len()), self.name.get(n.len())) {
            (Some(head), Some(&next)) => head == n && next == 0,
            (Some(head), None) => head == n,
            (None, _) => false,
        }
    }

    /// The byte range of the section within the file (saturating: an entry
    /// from a parsed layout never overflows).
    #[inline]
    #[must_use]
    pub fn range(&self) -> Range<u64> {
        self.offset..self.offset.saturating_add(self.length)
    }
}

#[inline]
fn align_up(v: u64) -> u64 {
    v.div_ceil(ALIGN as u64) * ALIGN as u64
}

/// [`align_up`] for untrusted values: `None` when the aligned value does not
/// fit in a `u64`.
fn checked_align_up(v: u64) -> Option<u64> {
    v.div_ceil(ALIGN as u64).checked_mul(ALIGN as u64)
}

fn encode_name(name: &str) -> Result<[u8; 8]> {
    if name.is_empty() || name.len() > MAX_NAME_LEN || !name.bytes().all(|b| b.is_ascii_graphic()) {
        return Err(invalid(format!("invalid section name {name:?}")));
    }
    let mut out = [0u8; 8];
    out[..name.len()].copy_from_slice(name.as_bytes());
    Ok(out)
}

/// Builds a container's bytes deterministically.
#[derive(Debug)]
pub struct NrmxWriter {
    kind: SidecarKind,
    params: ContainerParams,
    sections: Vec<([u8; 8], Vec<u8>)>,
}

impl NrmxWriter {
    /// A writer for a sidecar of `kind`.
    #[must_use]
    pub fn new(kind: SidecarKind, params: ContainerParams) -> Self {
        Self {
            kind,
            params,
            sections: Vec::new(),
        }
    }

    /// Appends a section. Sections are written in the order added.
    ///
    /// # Errors
    ///
    /// `invalid_request` when the name is empty, longer than 8 bytes, not printable ASCII, or already added.
    pub fn section(&mut self, name: &str, bytes: Vec<u8>) -> Result<&mut Self> {
        let name = encode_name(name)?;
        if self.sections.iter().any(|(n, _)| *n == name) {
            return Err(invalid("duplicate section name"));
        }
        self.sections.push((name, bytes));
        Ok(self)
    }

    /// Writes the container. When the kind has a fixed section list (every
    /// kind does), the sections added must match it exactly, in order.
    ///
    /// # Errors
    ///
    /// `invalid_request` when the sections added are not exactly the kind's section list, in order.
    pub fn finish(self) -> Result<Vec<u8>> {
        let names: Vec<[u8; 8]> = self.sections.iter().map(|(n, _)| *n).collect();
        check_section_names(self.kind, &names)?;
        let (entries, end) = place_sections(
            self.sections
                .iter()
                .map(|(n, b)| (*n, to_u64(b.len()), crc32c(b))),
        )?;
        let total = u64_to_usize(end)?;
        let mut out = encode_prefix(self.kind, &self.params, &entries)?;
        out.reserve(total.saturating_sub(out.len()));
        for (e, (_, bytes)) in entries.iter().zip(&self.sections) {
            out.resize(u64_to_usize(e.offset)?, 0);
            out.extend_from_slice(bytes);
        }
        out.resize(total, 0);
        Ok(out)
    }
}

fn check_section_names(kind: SidecarKind, names: &[[u8; 8]]) -> Result<()> {
    let expected = kind.section_names();
    let want: Vec<[u8; 8]> = expected
        .iter()
        .map(|n| encode_name(n))
        .collect::<Result<_>>()?;
    if want.as_slice() != names {
        return Err(invalid(format!(
            "sections of a {kind:?} sidecar must be exactly {expected:?}"
        )));
    }
    Ok(())
}

fn place_sections(
    sections: impl ExactSizeIterator<Item = ([u8; 8], u64, u32)>,
) -> Result<(Vec<SectionEntry>, u64)> {
    let table_end = to_u64(HEADER_LEN + SECTION_ENTRY_LEN * sections.len());
    let mut pos = align_up(table_end);
    let mut entries = Vec::with_capacity(sections.len());
    for (name, length, crc32c) in sections {
        entries.push(SectionEntry {
            name,
            offset: pos,
            length,
            crc32c,
        });
        pos = pos
            .checked_add(length)
            .and_then(checked_align_up)
            .ok_or_else(|| invalid("container length overflows u64"))?;
    }
    Ok((entries, pos))
}

fn encode_prefix(
    kind: SidecarKind,
    params: &ContainerParams,
    entries: &[SectionEntry],
) -> Result<Vec<u8>> {
    let count = u32::try_from(entries.len()).map_err(|_| invalid("too many sections"))?;
    let mut out = Vec::with_capacity(HEADER_LEN + SECTION_ENTRY_LEN * entries.len());
    out.extend_from_slice(&MAGIC);
    out.extend_from_slice(&CONTAINER_VERSION.to_le_bytes());
    out.extend_from_slice(&kind.code().to_le_bytes());
    out.extend_from_slice(&kind.current_kind_version().to_le_bytes());
    out.extend_from_slice(&params.layout_epoch.to_le_bytes());
    out.extend_from_slice(&params.segment_id.to_le_bytes());
    out.extend_from_slice(&count.to_le_bytes());
    out.extend_from_slice(&0u32.to_le_bytes());
    out.extend_from_slice(&params.pack_sha256);
    debug_assert_eq!(out.len(), HEADER_LEN);
    for e in entries {
        out.extend_from_slice(&e.name);
        out.extend_from_slice(&e.offset.to_le_bytes());
        out.extend_from_slice(&e.length.to_le_bytes());
        out.extend_from_slice(&e.crc32c.to_le_bytes());
        out.extend_from_slice(&0u32.to_le_bytes());
    }
    Ok(out)
}

/// One section's bytes written to a temporary file, with its running
/// length and CRC32C, so a section never has to be held in memory.
#[derive(Debug)]
pub struct SectionSpool {
    out: BufWriter<File>,
    len: u64,
    crc: u32,
}

impl SectionSpool {
    /// An empty spool in a new temporary file under `location`.
    ///
    /// # Errors
    ///
    /// `unavailable` when the file cannot be created.
    pub fn create(location: &TempLocation) -> Result<Self> {
        Ok(Self {
            out: BufWriter::with_capacity(IO_BUFFER_BYTES, location.create()?),
            len: 0,
            crc: 0,
        })
    }

    /// Bytes written so far.
    #[must_use]
    #[inline]
    pub fn len(&self) -> u64 {
        self.len
    }

    /// Whether nothing was written yet.
    #[must_use]
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The CRC32C of the bytes written so far.
    #[must_use]
    #[inline]
    pub fn crc32c(&self) -> u32 {
        self.crc
    }

    /// Appends `bytes`.
    ///
    /// # Errors
    ///
    /// `unavailable` when the write fails.
    pub fn write_bytes(&mut self, bytes: &[u8]) -> Result<()> {
        self.write_all(bytes)
            .map_err(|e| io_error("cannot write a section spool", &e))
    }
}

impl Write for SectionSpool {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let n = self.out.write(buf)?;
        let written = buf.get(..n).unwrap_or(buf);
        self.crc = crc32c_append(self.crc, written);
        self.len = self.len.saturating_add(to_u64(n));
        Ok(n)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.out.flush()
    }
}

#[derive(Debug)]
enum SectionPayload {
    Bytes(Vec<u8>),
    Spool(SectionSpool),
}

impl SectionPayload {
    fn len(&self) -> u64 {
        match self {
            Self::Bytes(b) => to_u64(b.len()),
            Self::Spool(s) => s.len(),
        }
    }

    fn crc32c(&self) -> u32 {
        match self {
            Self::Bytes(b) => crc32c(b),
            Self::Spool(s) => s.crc32c(),
        }
    }

    fn copy_into(self, out: &mut StreamedFileWriter) -> Result<()> {
        match self {
            Self::Bytes(b) => out.write_bytes(&b),
            Self::Spool(s) => {
                let expected = s.len();
                let file = into_rewound_file(s.out)?;
                let mut reader = BufReader::with_capacity(IO_BUFFER_BYTES, file);
                let copied = std::io::copy(&mut reader, out)
                    .map_err(|e| io_error("cannot copy a section spool", &e))?;
                if copied != expected {
                    return Err(corrupt(format!(
                        "section spool holds {copied} bytes; {expected} were written"
                    )));
                }
                Ok(())
            }
        }
    }
}

fn write_zeros(out: &mut StreamedFileWriter, mut n: u64) -> Result<()> {
    const ZEROS: [u8; ALIGN] = [0; ALIGN];
    while n > 0 {
        let step = n.min(to_u64(ALIGN));
        out.write_bytes(ZEROS.get(..u64_to_usize(step)?).unwrap_or_default())?;
        n -= step;
    }
    Ok(())
}

/// Builds a container in a temporary file, byte for byte the file
/// [`NrmxWriter`] builds from the same sections. Large sections are written
/// to [`SectionSpool`]s and copied once into the output, which is hashed
/// with SHA-256 as it is written.
#[derive(Debug)]
pub struct StreamingNrmxWriter {
    kind: SidecarKind,
    params: ContainerParams,
    location: TempLocation,
    sections: Vec<([u8; 8], SectionPayload)>,
}

impl StreamingNrmxWriter {
    /// A writer for a sidecar of `kind` whose temporary files live under
    /// `location`.
    #[must_use]
    pub fn new(kind: SidecarKind, params: ContainerParams, location: TempLocation) -> Self {
        Self {
            kind,
            params,
            location,
            sections: Vec::new(),
        }
    }

    /// Where the temporary files live.
    #[must_use]
    #[inline]
    pub fn location(&self) -> &TempLocation {
        &self.location
    }

    /// A new spool under this writer's location.
    ///
    /// # Errors
    ///
    /// `unavailable` when the file cannot be created.
    pub fn spool(&self) -> Result<SectionSpool> {
        SectionSpool::create(&self.location)
    }

    fn push(&mut self, name: &str, payload: SectionPayload) -> Result<&mut Self> {
        let name = encode_name(name)?;
        if self.sections.iter().any(|(n, _)| *n == name) {
            return Err(invalid("duplicate section name"));
        }
        self.sections.push((name, payload));
        Ok(self)
    }

    /// Appends a section held in memory. Sections are written in the order
    /// added.
    ///
    /// # Errors
    ///
    /// As [`NrmxWriter::section`].
    pub fn section(&mut self, name: &str, bytes: Vec<u8>) -> Result<&mut Self> {
        self.push(name, SectionPayload::Bytes(bytes))
    }

    /// Appends a spooled section. Sections are written in the order added.
    ///
    /// # Errors
    ///
    /// As [`NrmxWriter::section`].
    pub fn section_spool(&mut self, name: &str, spool: SectionSpool) -> Result<&mut Self> {
        self.push(name, SectionPayload::Spool(spool))
    }

    /// Writes the container to a temporary file.
    ///
    /// # Errors
    ///
    /// As [`NrmxWriter::finish`], and `unavailable` when a temporary file
    /// cannot be written or read.
    pub fn finish(self) -> Result<StreamedFile> {
        let names: Vec<[u8; 8]> = self.sections.iter().map(|(n, _)| *n).collect();
        check_section_names(self.kind, &names)?;
        let (entries, end) =
            place_sections(self.sections.iter().map(|(n, p)| (*n, p.len(), p.crc32c())))?;
        let prefix = encode_prefix(self.kind, &self.params, &entries)?;
        let mut out = StreamedFileWriter::create(&self.location)?;
        out.write_bytes(&prefix)?;
        let mut pos = to_u64(prefix.len());
        for (e, (_, payload)) in entries.iter().zip(self.sections) {
            write_zeros(&mut out, e.offset.saturating_sub(pos))?;
            payload.copy_into(&mut out)?;
            pos = e.offset.saturating_add(e.length);
        }
        write_zeros(&mut out, end.saturating_sub(pos))?;
        out.finish()
    }
}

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
        let kv = rd_u32(bytes, 8);
        if !accepted_kind_versions(kind).contains(&kv) {
            return Err(corrupt(format!(
                "unsupported kind version {kv} for a {kind:?} sidecar"
            )));
        }
        if rd_u32(bytes, 28) != 0 {
            return Err(corrupt("reserved header field is not zero"));
        }
        let pack_sha256 = bytes.last_chunk::<32>().copied().unwrap_or_default();
        Ok(NrmxHeader {
            kind,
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
    /// the file at least [`Self::prefix_len`] bytes long.
    ///
    /// # Errors
    ///
    /// `corrupt` when the header is invalid, the prefix is too short, or a
    /// section entry has the wrong name, a non-zero reserved field, or is
    /// not canonically placed.
    pub fn parse(prefix: &[u8]) -> Result<Self> {
        let header = Self::parse_header(prefix)?;
        let names = header.kind.section_names();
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
    /// # Errors
    ///
    /// `corrupt` when any of those checks fails.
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
        Ok(Self { layout, sections })
    }

    /// Assembles a reader from a parsed layout and the bytes of every section
    /// (in table order), fetched separately; each is verified.
    ///
    /// # Errors
    ///
    /// `invalid_request` when the number of buffers does not match the
    /// layout; `corrupt` when a buffer fails [`NrmxLayout::verify_section`].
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

/// Builds a bitmap directory: the `dir` and `data` sections of spec 04 §2.
///
/// Keys are sorted by bytes; bitmaps use the canonical Roaring form and are
/// concatenated in key order, each `offset` relative to the start of `data`.
#[derive(Clone, Debug, Default)]
pub struct BitmapDirectoryBuilder {
    entries: BTreeMap<Vec<u8>, RoaringBitmap>,
}

impl BitmapDirectoryBuilder {
    /// An empty builder.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds `member` to the bitmap named `key`, creating it if needed.
    pub fn insert(&mut self, key: impl AsRef<[u8]>, member: u32) {
        let key = key.as_ref();
        if let Some(bm) = self.entries.get_mut(key) {
            bm.insert(member);
        } else {
            let mut bm = RoaringBitmap::new();
            bm.insert(member);
            self.entries.insert(key.to_vec(), bm);
        }
    }

    /// Sets the bitmap named `key` (replacing any previous one).
    pub fn set(&mut self, key: impl Into<Vec<u8>>, bitmap: RoaringBitmap) {
        self.entries.insert(key.into(), bitmap);
    }

    /// The number of keys.
    #[must_use]
    #[inline]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// True if there are no keys.
    #[must_use]
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Encodes `(dir, data)`.
    ///
    /// # Errors
    ///
    /// `invalid_request` when there are more than `u32::MAX` keys or a key
    /// is longer than 65,535 bytes.
    pub fn encode(&self) -> Result<(Vec<u8>, Vec<u8>)> {
        let count = u32::try_from(self.entries.len())
            .map_err(|_| invalid("too many bitmap directory keys"))?;
        let mut dir = count.to_le_bytes().to_vec();
        let mut data = Vec::new();
        for (key, bm) in &self.entries {
            let key_len = u16::try_from(key.len())
                .map_err(|_| invalid("bitmap directory key longer than 65535 bytes"))?;
            let bytes = serialize_canonical_roaring(bm);
            dir.extend_from_slice(&key_len.to_le_bytes());
            dir.extend_from_slice(key);
            dir.extend_from_slice(&to_u64(data.len()).to_le_bytes());
            dir.extend_from_slice(&to_u64(bytes.len()).to_le_bytes());
            data.extend_from_slice(&bytes);
        }
        Ok((dir, data))
    }
}

#[derive(Clone, Debug)]
struct DirEntry {
    key: Range<usize>,
    data: Range<usize>,
}

/// A parsed bitmap directory over its `dir` and `data` sections.
#[derive(Clone, Debug)]
pub struct BitmapDirectory {
    dir: Bytes,
    data: Bytes,
    entries: Vec<DirEntry>,
}

impl BitmapDirectory {
    /// Parses and validates a directory: keys strictly ascending, bitmaps
    /// contiguous in key order and covering `data` exactly.
    ///
    /// # Errors
    ///
    /// `corrupt` when `dir` is truncated or has trailing bytes, keys are not
    /// strictly ascending, or the offsets are not contiguous over `data`.
    pub fn parse(dir: Bytes, data: Bytes) -> Result<Self> {
        if dir.len() < 4 {
            return Err(corrupt("bitmap directory shorter than its count"));
        }
        let count = crate::le::ux(rd_u32(&dir, 0));
        let mut entries: Vec<DirEntry> = Vec::with_capacity(count.min(dir.len() / 18));
        let mut pos = 4usize;
        let mut expected_off = 0u64;
        for _ in 0..count {
            let Some(key_len) = try_rd_u16(&dir, pos) else {
                return Err(corrupt("bitmap directory truncated"));
            };
            let key = pos + 2..pos + 2 + usize::from(key_len);
            if key.end + 16 > dir.len() {
                return Err(corrupt("bitmap directory truncated"));
            }
            let off = rd_u64(&dir, key.end);
            let len = rd_u64(&dir, key.end + 8);
            if off != expected_off {
                return Err(corrupt("bitmap directory offsets are not contiguous"));
            }
            expected_off = off
                .checked_add(len)
                .ok_or_else(|| corrupt("bitmap directory overflow"))?;
            if let Some(prev) = entries.last() {
                if dir.get(prev.key.clone()) >= dir.get(key.clone()) {
                    return Err(corrupt("bitmap directory keys are not strictly ascending"));
                }
            }
            pos = key.end + 16;
            entries.push(DirEntry {
                key,
                data: u64_to_usize(off)?..u64_to_usize(expected_off)?,
            });
        }
        if pos != dir.len() {
            return Err(corrupt("trailing bytes in bitmap directory"));
        }
        if expected_off != to_u64(data.len()) {
            return Err(corrupt("bitmap directory does not cover its data section"));
        }
        Ok(Self { dir, data, entries })
    }

    /// The number of keys.
    #[must_use]
    #[inline]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// True if there are no keys.
    #[must_use]
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// The key bytes of an entry (validated on parse).
    #[inline]
    fn key_of(&self, e: &DirEntry) -> &[u8] {
        self.dir.get(e.key.clone()).unwrap_or_default()
    }

    /// Every key, in byte order.
    pub fn keys(&self) -> impl ExactSizeIterator<Item = &[u8]> + '_ {
        self.entries.iter().map(|e| self.key_of(e))
    }

    /// The serialized bitmap of a key, without decoding it.
    #[must_use]
    pub fn get_raw(&self, key: &[u8]) -> Option<&[u8]> {
        let i = self
            .entries
            .binary_search_by(|e| self.key_of(e).cmp(key))
            .ok()?;
        self.data.get(self.entries.get(i)?.data.clone())
    }

    /// The bitmap of a key.
    ///
    /// # Errors
    ///
    /// `corrupt` when the stored bitmap does not deserialize.
    pub fn get(&self, key: &[u8]) -> Result<Option<RoaringBitmap>> {
        self.get_raw(key)
            .map(deserialize_portable_roaring)
            .transpose()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn params() -> ContainerParams {
        ContainerParams {
            layout_epoch: 3,
            segment_id: 0x0102_0304_0506_0708,
            pack_sha256: [0xAB; 32],
        }
    }

    fn hints_file(a: Vec<u8>, b: Vec<u8>, c: Vec<u8>) -> Vec<u8> {
        let mut w = NrmxWriter::new(SidecarKind::Hints, params());
        w.section("hnode", a).unwrap();
        w.section("hday", b).unwrap();
        w.section("hmask", c).unwrap();
        w.section("hast", vec![]).unwrap();
        w.finish().unwrap()
    }

    #[test]
    fn header_and_table_bytes() {
        let f = hints_file(vec![1, 2, 3], vec![], vec![9; 70]);
        assert_eq!(&f[0..4], b"NRMX");
        assert_eq!(rd_u16(&f, 4), 1);
        assert_eq!(rd_u16(&f, 6), 5);
        assert_eq!(rd_u32(&f, 8), 1);
        assert_eq!(rd_u32(&f, 12), 3);
        assert_eq!(rd_u64(&f, 16), 0x0102_0304_0506_0708);
        assert_eq!(rd_u32(&f, 24), 4);
        assert_eq!(rd_u32(&f, 28), 0);
        assert_eq!(&f[32..64], &[0xAB; 32]);
        assert_eq!(&f[64..72], b"hnode\0\0\0");
        assert_eq!(rd_u64(&f, 72), 192);
        assert_eq!(rd_u64(&f, 80), 3);
        assert_eq!(rd_u32(&f, 88), crc32c(&[1, 2, 3]));
        assert_eq!(rd_u32(&f, 92), 0);
        assert_eq!(&f[96..104], b"hday\0\0\0\0");
        assert_eq!(rd_u64(&f, 104), 256);
        assert_eq!(rd_u64(&f, 112), 0);
        assert_eq!(rd_u32(&f, 120), crc32c(&[]));
        assert_eq!(rd_u64(&f, 136), 256);
        assert_eq!(rd_u64(&f, 144), 70);
        assert_eq!(f.len(), 384);
        assert_eq!(&f[160..168], b"hast\0\0\0\0");
        assert_eq!(rd_u64(&f, 176), 0);
        assert!(f[326..].iter().all(|&b| b == 0));

        let r = NrmxReader::open_kind(f.clone(), SidecarKind::Hints).unwrap();
        assert_eq!(r.header().params, params());
        assert_eq!(&r.section("hnode").unwrap()[..], &[1, 2, 3]);
        assert!(r.section("hday").unwrap().is_empty());
        assert_eq!(r.section("hmask").unwrap().len(), 70);
        assert!(NrmxReader::open_kind(f, SidecarKind::Rows).is_err());
    }

    #[test]
    fn every_section_is_aligned() {
        let f = hints_file(vec![7; 1], vec![7; 64], vec![7; 65]);
        let layout = NrmxLayout::parse(&f).unwrap();
        for e in &layout.sections {
            assert_eq!(e.offset % 64, 0);
        }
        assert_eq!(f.len() % 64, 0);
    }

    #[test]
    fn tamper_detection() {
        let f = hints_file(vec![1, 2, 3], vec![4; 8], vec![5; 8]);
        let mut t = f.clone();
        t[192] ^= 1;
        assert!(NrmxReader::open(t).is_err());
        let mut t = f.clone();
        t[200] = 1;
        assert!(NrmxReader::open(t).is_err());
        for (at, v) in [(0usize, b'X'), (4, 2), (6, 99), (8, 2), (28, 1), (92, 1)] {
            let mut t = f.clone();
            t[at] = v;
            assert!(NrmxReader::open(t).is_err(), "byte {at}");
        }
        let mut t = f.clone();
        t[72] = 193;
        assert!(NrmxReader::open(t).is_err());
        assert!(NrmxReader::open(f[..f.len() - 64].to_vec()).is_err());
        assert!(NrmxReader::open(f[..100].to_vec()).is_err());
        let mut t = f;
        t.extend_from_slice(&[0; 64]);
        assert!(NrmxReader::open(t).is_err());
    }

    #[test]
    fn range_read() {
        let f = hints_file(vec![1, 2, 3], vec![], vec![9; 70]);
        let header = NrmxLayout::parse_header(&f[..64]).unwrap();
        let n = NrmxLayout::prefix_len(&header);
        let layout = NrmxLayout::parse(&f[..n]).unwrap();
        let fetch = |name: &str| {
            let r = layout.section_range(name).unwrap();
            Bytes::copy_from_slice(&f[r.start as usize..r.end as usize])
        };
        let mask = fetch("hmask");
        layout.verify_section("hmask", &mask).unwrap();
        assert!(layout.verify_section("hmask", &mask[1..]).is_err());
        let sections = vec![fetch("hnode"), fetch("hday"), mask, fetch("hast")];
        let r = NrmxReader::from_sections(layout.clone(), sections).unwrap();
        assert_eq!(&r.section("hnode").unwrap()[..], &[1, 2, 3]);
        let bad = vec![
            Bytes::from_static(&[1, 2, 4]),
            fetch("hday"),
            fetch("hmask"),
            fetch("hast"),
        ];
        assert!(NrmxReader::from_sections(layout, bad).is_err());
    }

    fn pattern(len: usize, seed: u8) -> Vec<u8> {
        (0..len)
            .map(|i| (i as u8).wrapping_mul(31).wrapping_add(seed))
            .collect()
    }

    fn in_memory_file(kind: SidecarKind, sections: &[(&str, Vec<u8>, bool)]) -> Vec<u8> {
        let mut w = NrmxWriter::new(kind, params());
        for (name, bytes, _) in sections {
            w.section(name, bytes.clone()).unwrap();
        }
        w.finish().unwrap()
    }

    fn streamed_file(kind: SidecarKind, sections: &[(&str, Vec<u8>, bool)]) -> StreamedFile {
        let mut w = StreamingNrmxWriter::new(kind, params(), TempLocation::system());
        for (name, bytes, spooled) in sections {
            if *spooled {
                let mut s = w.spool().unwrap();
                assert!(s.is_empty());
                for chunk in bytes.chunks(7919) {
                    s.write_bytes(chunk).unwrap();
                }
                assert_eq!(s.len(), bytes.len() as u64);
                assert_eq!(s.crc32c(), crc32c(bytes));
                w.section_spool(name, s).unwrap();
            } else {
                w.section(name, bytes.clone()).unwrap();
            }
        }
        w.finish().unwrap()
    }

    fn assert_streamed_equals_in_memory(kind: SidecarKind, sections: &[(&str, Vec<u8>, bool)]) {
        let want = in_memory_file(kind, sections);
        let got = streamed_file(kind, sections);
        assert_eq!(got.size(), want.len() as u64);
        assert_eq!(got.sha256(), Sha256::digest(&want));
        assert_eq!(got.read_to_vec().unwrap(), want);
        NrmxReader::open_kind(want, kind).unwrap();
    }

    #[test]
    fn streaming_writer_is_byte_identical() {
        let large = 3 * IO_BUFFER_BYTES + 17;
        let cases: Vec<Vec<(&str, Vec<u8>, bool)>> = vec![
            vec![
                ("hnode", vec![1, 2, 3], true),
                ("hday", vec![], false),
                ("hmask", vec![9; 70], true),
                ("hast", vec![], true),
            ],
            vec![
                ("hnode", vec![], true),
                ("hday", vec![], true),
                ("hmask", vec![], true),
                ("hast", vec![], true),
            ],
            vec![
                ("hnode", pattern(64, 1), true),
                ("hday", pattern(128, 2), false),
                ("hmask", pattern(63, 3), true),
                ("hast", pattern(65, 4), false),
            ],
            vec![
                ("hnode", pattern(large, 5), true),
                ("hday", pattern(1, 6), true),
                ("hmask", pattern(large + 64, 7), false),
                ("hast", pattern(large - 1, 8), true),
            ],
        ];
        for sections in &cases {
            assert_streamed_equals_in_memory(SidecarKind::Hints, sections);
        }
        let vector = vec![
            ("meta", pattern(32, 9), false),
            ("pord", pattern(4 * 1000, 10), true),
            ("codes", pattern(1000 * 24, 11), true),
            ("slot", pattern(4 * 1300, 12), true),
            ("cent", vec![], false),
            ("loff", vec![], false),
        ];
        assert_streamed_equals_in_memory(SidecarKind::Vector, &vector);
    }

    #[test]
    fn streaming_writer_rejects_wrong_sections() {
        let mut w = StreamingNrmxWriter::new(SidecarKind::Hints, params(), TempLocation::system());
        assert_eq!(w.location(), &TempLocation::system());
        w.section("hnode", vec![]).unwrap();
        assert!(w.section("hnode", vec![1]).is_err());
        let spool = w.spool().unwrap();
        assert!(w.section_spool("toolongname", spool).is_err());
        assert!(w.finish().is_err());
        let mut w = StreamingNrmxWriter::new(SidecarKind::Hints, params(), TempLocation::system());
        for name in ["hday", "hnode", "hmask", "hast"] {
            w.section(name, vec![]).unwrap();
        }
        assert!(w.finish().is_err());
    }

    #[test]
    fn writer_rejects_wrong_sections() {
        let mut w = NrmxWriter::new(SidecarKind::Hints, params());
        w.section("hnode", vec![]).unwrap();
        assert!(w.finish().is_err());
        let mut w = NrmxWriter::new(SidecarKind::Hints, params());
        assert!(w.section("toolongname", vec![]).is_err());
    }

    #[test]
    fn bitmap_directory_round_trip() {
        let mut b = BitmapDirectoryBuilder::new();
        b.insert("b", 5);
        b.insert("a", 1);
        b.insert("a", 70_000);
        b.insert("ab", 2);
        let (dir, data) = b.encode().unwrap();
        assert_eq!(rd_u32(&dir, 0), 3);
        assert_eq!(rd_u16(&dir, 4), 1);
        assert_eq!(dir[6], b'a');
        let d = BitmapDirectory::parse(Bytes::from(dir), Bytes::from(data)).unwrap();
        let keys: Vec<&[u8]> = d.keys().collect();
        assert_eq!(keys, vec![&b"a"[..], b"ab", b"b"]);
        let a = d.get(b"a").unwrap().unwrap();
        assert_eq!(a.iter().collect::<Vec<_>>(), vec![1, 70_000]);
        assert!(d.get(b"c").unwrap().is_none());
        assert!(d.get(b"").unwrap().is_none());
    }

    #[test]
    fn empty_bitmap_directory() {
        let (dir, data) = BitmapDirectoryBuilder::new().encode().unwrap();
        assert_eq!(dir, vec![0, 0, 0, 0]);
        assert!(data.is_empty());
        let d = BitmapDirectory::parse(Bytes::from(dir), Bytes::from(data)).unwrap();
        assert!(d.is_empty());
    }

    #[test]
    fn exhaustive_from_code_matches_the_kind_table() {
        for code in 0..=u16::MAX {
            let linear = SidecarKind::ALL.into_iter().find(|k| k.code() == code);
            assert_eq!(SidecarKind::from_code(code).ok(), linear, "code {code}");
        }
    }

    #[test]
    fn byte_name_match_equals_name_str_comparison() {
        let probes = [
            "", "v", "vi", "vid", "vidk", "vidkx", "dir", "data", "metaXXXX", "ufilt",
        ];
        for kind in SidecarKind::ALL {
            for name in kind.section_names() {
                let e = SectionEntry {
                    name: encode_name(name).unwrap(),
                    offset: 0,
                    length: 0,
                    crc32c: 0,
                };
                for probe in probes.iter().chain(kind.section_names()) {
                    assert_eq!(
                        e.is_named(probe),
                        e.name_str() == *probe,
                        "{name} vs {probe}"
                    );
                }
            }
        }
        let full = SectionEntry {
            name: *b"abcdefgh",
            offset: 0,
            length: 0,
            crc32c: 0,
        };
        assert!(full.is_named("abcdefgh"));
        assert!(!full.is_named("abcdefg"));
        assert!(!full.is_named("abcdefghi"));
    }

    #[test]
    fn kind_versions_are_checked_per_kind() {
        for kind in SidecarKind::ALL {
            let accepted = accepted_kind_versions(kind);
            assert_eq!(accepted, &[1]);
            assert!(accepted.contains(&kind.current_kind_version()));
        }
        assert_eq!(SidecarKind::from_code(10).unwrap(), SidecarKind::DeltaPatch);
        assert_eq!(
            SidecarKind::DeltaPatch.section_names(),
            ["meta", "vseg", "vid", "vstate", "soff", "srec", "eseg", "eid"]
        );
        let mut f = hints_file(vec![1], vec![], vec![]);
        assert!(NrmxReader::open(f.clone()).is_ok());
        for bad in [0u32, 2, u32::MAX] {
            f[8..12].copy_from_slice(&bad.to_le_bytes());
            let e = NrmxReader::open(f.clone()).unwrap_err();
            assert_eq!(e.code(), normadb_types::ErrorCode::Corrupt);
            assert!(NrmxLayout::parse_header(&f).is_err());
        }
    }

    #[test]
    fn untrusted_section_count_does_not_overflow_prefix_len() {
        assert!(NrmxLayout::parse_header(&[0u8; HEADER_LEN - 1]).is_err());
        let header = NrmxHeader {
            kind: SidecarKind::Rows,
            params: ContainerParams::default(),
            section_count: u32::MAX,
        };
        assert!(NrmxLayout::prefix_len(&header) >= HEADER_LEN);
        let e = SectionEntry {
            name: [0; 8],
            offset: u64::MAX - 1,
            length: 10,
            crc32c: 0,
        };
        assert_eq!(e.range().end, u64::MAX);
    }
}
