use normadb_sidecar::container::{NrmxLayout, NrmxReader, SidecarKind, ALIGN, HEADER_LEN};

const FILE_BYTES: usize = 128;

fn crc32c_unconstrained(_bytes: &[u8]) -> u32 {
    kani::any()
}

#[kani::proof]
#[kani::stub(std::fmt::format, crate::format_without_text)]
fn header_parse_never_panics() {
    let bytes: [u8; HEADER_LEN] = kani::any();
    if let Ok(header) = NrmxLayout::parse_header(&bytes) {
        assert_eq!(&bytes[..4], b"NRMX");
        assert!(header
            .kind
            .classify_kind_version(header.kind_version)
            .is_some());
    }
}

#[kani::proof]
#[kani::unwind(10)]
#[kani::stub(std::fmt::format, crate::format_without_text)]
fn layout_parse_never_panics_and_places_sections_canonically() {
    let bytes: [u8; FILE_BYTES] = kani::any();
    if let Ok(layout) = NrmxLayout::parse(&bytes) {
        assert_eq!(layout.header.kind, SidecarKind::Bitmaps);
        let mut expected = FILE_BYTES as u64;
        for e in &layout.sections {
            assert_eq!(e.offset, expected);
            expected = (e.offset + e.length).div_ceil(ALIGN as u64) * ALIGN as u64;
        }
        assert_eq!(layout.file_len(), expected);
    }
}

#[kani::proof]
#[kani::unwind(10)]
#[kani::stub(std::fmt::format, crate::format_without_text)]
#[kani::stub(normadb_arith::hash::crc32c, crc32c_unconstrained)]
fn reader_open_never_panics() {
    let bytes: [u8; FILE_BYTES] = kani::any();
    let _reader = NrmxReader::open(bytes.to_vec());
}
