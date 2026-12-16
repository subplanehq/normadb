use std::ops::Range;

use normadb_types::{LayoutEpoch, Result, SegmentId, Sha256};

use crate::le::{corrupt, invalid};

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
    pub(super) fn is_named(&self, name: &str) -> bool {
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
pub(super) fn align_up(v: u64) -> u64 {
    v.div_ceil(ALIGN as u64) * ALIGN as u64
}

/// [`align_up`] for untrusted values: `None` when the aligned value does not
/// fit in a `u64`.
pub(super) fn checked_align_up(v: u64) -> Option<u64> {
    v.div_ceil(ALIGN as u64).checked_mul(ALIGN as u64)
}

pub(super) fn encode_name(name: &str) -> Result<[u8; 8]> {
    if name.is_empty() || name.len() > MAX_NAME_LEN || !name.bytes().all(|b| b.is_ascii_graphic()) {
        return Err(invalid(format!("invalid section name {name:?}")));
    }
    let mut out = [0u8; 8];
    out[..name.len()].copy_from_slice(name.as_bytes());
    Ok(out)
}
