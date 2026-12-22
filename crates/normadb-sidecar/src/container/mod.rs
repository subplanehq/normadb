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
//!   8   4   kind_version       a current_kind_versions entry or a known stale version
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
//! [`NrmxSections::new`](crate::lazy::NrmxSections::new), which verifies
//! the CRC32C of each one.

mod bitmaps;
mod reader;
mod types;
mod writer;

#[cfg(test)]
mod tests;

pub use bitmaps::{BitmapDirectory, BitmapDirectoryBuilder};
pub use reader::{NrmxLayout, NrmxReader};
pub use types::{
    accepted_kind_versions, is_stale_sidecar, stale_error, ContainerParams, KindVersion,
    NrmxHeader, SectionEntry, SidecarKind, StaleSidecar, ALIGN, CONTAINER_VERSION, HEADER_LEN,
    KIND_VERSION, LEXICAL_KIND_VERSION, LEXICAL_POSITIONS_KIND_VERSION, MAGIC, MAX_NAME_LEN,
    SECTION_ENTRY_LEN, STALE_SIDECAR_RULE,
};
pub use writer::{NrmxWriter, SectionSpool, StreamingNrmxWriter};
