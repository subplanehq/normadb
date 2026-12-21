use std::ops::Range;

use normadb_types::{ErrorCode, ErrorDetail, LayoutEpoch, NormaError, Result, SegmentId, Sha256};

use crate::le::{corrupt, invalid};

/// The container magic.
pub const MAGIC: [u8; 4] = *b"NRMX";
/// The only container version.
pub const CONTAINER_VERSION: u16 = 1;
/// The kind version every sidecar kind except [`SidecarKind::Lexical`] is written with today.
pub const KIND_VERSION: u32 = 1;
/// The kind version of [`SidecarKind::Lexical`] sidecars without token positions.
pub const LEXICAL_KIND_VERSION: u32 = 2;
/// The kind version of [`SidecarKind::Lexical`] sidecars with token positions
/// (the `pidx` and `pos` sections), written for fields with `positions = true`.
pub const LEXICAL_POSITIONS_KIND_VERSION: u32 = 3;
/// The sections of a lexical sidecar with token positions.
const LEXICAL_POSITIONS_SECTIONS: &[&str] =
    &["meta", "dlen", "tidx", "tdir", "post", "pidx", "pos"];
/// The rule of the error detail on a stale-sidecar error.
pub const STALE_SIDECAR_RULE: &str = "stale_sidecar";

/// How a container's kind version relates to its kind's current version.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub enum KindVersion {
    /// The version the kind is written with today.
    Current,
    /// A known older version: the derived sidecar is stale and needs a rebuild.
    Stale,
}

/// A sidecar header at a known older kind version.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct StaleSidecar {
    /// The sidecar kind.
    pub kind: SidecarKind,
    /// The kind version the header names.
    pub kind_version: u32,
    /// The kind version the kind is written with today.
    pub current_version: u32,
}

impl StaleSidecar {
    /// The human-readable description.
    #[must_use]
    pub fn message(&self) -> String {
        format!(
            "sidecar: {:?} sidecar at kind version {} is stale; rebuild to kind version {}",
            self.kind, self.kind_version, self.current_version
        )
    }

    /// The `unavailable` error reporting this stale container.
    #[cold]
    #[inline(never)]
    #[must_use]
    pub fn error(&self) -> NormaError {
        stale_error(self.message())
    }
}

/// The `unavailable` error reporting stale derived sidecar data, marked with
/// [`STALE_SIDECAR_RULE`] so callers can tell it apart from corruption.
#[cold]
#[inline(never)]
#[must_use]
pub fn stale_error(message: impl Into<String>) -> NormaError {
    let message = message.into();
    NormaError::with_details(
        ErrorCode::Unavailable,
        message.clone(),
        vec![ErrorDetail::rule(STALE_SIDECAR_RULE, message)],
    )
}

/// Whether `e` reports stale derived sidecar data that needs a rebuild.
#[must_use]
pub fn is_stale_sidecar(e: &NormaError) -> bool {
    e.code() == ErrorCode::Unavailable
        && e.details()
            .iter()
            .any(|d| d.rule.as_deref() == Some(STALE_SIDECAR_RULE))
}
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

    /// The section names of this kind at [`Self::current_kind_version`], in
    /// their required order.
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

    /// The base kind version of this kind: the one it is written with when
    /// it carries no optional sections, and the one a stale sidecar is
    /// rebuilt to.
    #[must_use]
    #[inline]
    pub const fn current_kind_version(self) -> u32 {
        match self {
            Self::Lexical => LEXICAL_KIND_VERSION,
            _ => KIND_VERSION,
        }
    }

    /// Every kind version this kind is written with today, oldest first.
    #[must_use]
    pub const fn current_kind_versions(self) -> &'static [u32] {
        match self {
            Self::Lexical => &[LEXICAL_KIND_VERSION, LEXICAL_POSITIONS_KIND_VERSION],
            _ => &[KIND_VERSION],
        }
    }

    /// The older kind versions known to this reader as stale.
    #[must_use]
    pub const fn stale_kind_versions(self) -> &'static [u32] {
        match self {
            Self::Lexical => &[1],
            _ => &[],
        }
    }

    /// Whether `version` is current, a known stale version, or unknown.
    #[must_use]
    pub const fn classify_kind_version(self, version: u32) -> Option<KindVersion> {
        if contains(self.current_kind_versions(), version) {
            Some(KindVersion::Current)
        } else if contains(self.stale_kind_versions(), version) {
            Some(KindVersion::Stale)
        } else {
            None
        }
    }

    /// The section names of this kind at kind version `version`, in their
    /// required order; `None` for a version this reader does not know.
    #[must_use]
    pub const fn sections_at(self, version: u32) -> Option<&'static [&'static str]> {
        match self.classify_kind_version(version) {
            None => None,
            Some(_)
                if matches!(self, Self::Lexical) && version == LEXICAL_POSITIONS_KIND_VERSION =>
            {
                Some(LEXICAL_POSITIONS_SECTIONS)
            }
            Some(_) => Some(self.section_names()),
        }
    }

    /// The sidecar kind of an index file `name`, for example `lexical.body`.
    #[must_use]
    pub fn from_sidecar_name(name: &str) -> Option<Self> {
        Some(match name {
            "rows" => Self::Rows,
            "temporal" => Self::Temporal,
            "bitmaps" => Self::Bitmaps,
            "graph.out" | "graph.in" => Self::Graph,
            "hints" => Self::Hints,
            "uri" => Self::Uri,
            _ if name.starts_with("vector.") => Self::Vector,
            _ if name.starts_with("lexical.") => Self::Lexical,
            _ => return None,
        })
    }
}

/// The `kind_version` values a reader uses for `kind`, oldest first.
#[must_use]
pub const fn accepted_kind_versions(kind: SidecarKind) -> &'static [u32] {
    kind.current_kind_versions()
}

const fn contains(versions: &[u32], version: u32) -> bool {
    let mut i = 0;
    while i < versions.len() {
        if versions[i] == version {
            return true;
        }
        i += 1;
    }
    false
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
    /// The kind version the header names.
    pub kind_version: u32,
    /// The identity fields.
    pub params: ContainerParams,
    /// Number of sections.
    pub section_count: u32,
}

impl NrmxHeader {
    /// How the header's kind version relates to its kind's current version.
    #[must_use]
    pub const fn version_state(&self) -> KindVersion {
        match self.kind.classify_kind_version(self.kind_version) {
            Some(KindVersion::Stale) => KindVersion::Stale,
            _ => KindVersion::Current,
        }
    }

    /// The stale kind version, when this header names a known older one.
    #[must_use]
    pub const fn stale(&self) -> Option<StaleSidecar> {
        match self.kind.classify_kind_version(self.kind_version) {
            Some(KindVersion::Stale) => Some(StaleSidecar {
                kind: self.kind,
                kind_version: self.kind_version,
                current_version: self.kind.current_kind_version(),
            }),
            _ => None,
        }
    }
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

/// The current kind version of `kind` whose section list is exactly
/// `names`, in order.
pub(super) fn kind_version_of(kind: SidecarKind, names: &[[u8; 8]]) -> Result<u32> {
    for &version in kind.current_kind_versions() {
        let Some(expected) = kind.sections_at(version) else {
            continue;
        };
        let want: Vec<[u8; 8]> = expected
            .iter()
            .map(|n| encode_name(n))
            .collect::<Result<_>>()?;
        if want.as_slice() == names {
            return Ok(version);
        }
    }
    Err(invalid(format!(
        "sections of a {kind:?} sidecar must be exactly {:?}",
        kind.section_names()
    )))
}

pub(super) fn encode_name(name: &str) -> Result<[u8; 8]> {
    if name.is_empty() || name.len() > MAX_NAME_LEN || !name.bytes().all(|b| b.is_ascii_graphic()) {
        return Err(invalid(format!("invalid section name {name:?}")));
    }
    let mut out = [0u8; 8];
    out[..name.len()].copy_from_slice(name.as_bytes());
    Ok(out)
}
