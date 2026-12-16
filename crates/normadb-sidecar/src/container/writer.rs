use std::fs::File;
use std::io::{BufReader, BufWriter, Write};

use crc32c::crc32c_append;
use normadb_arith::hash::crc32c;
use normadb_types::Result;

use crate::le::{corrupt, invalid, to_u64, u64_to_usize};
use crate::spool::{
    into_rewound_file, io_error, StreamedFile, StreamedFileWriter, TempLocation, IO_BUFFER_BYTES,
};

use super::types::{
    align_up, checked_align_up, encode_name, ContainerParams, SectionEntry, SidecarKind, ALIGN,
    CONTAINER_VERSION, HEADER_LEN, MAGIC, SECTION_ENTRY_LEN,
};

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
