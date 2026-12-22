#![no_main]

use bytes::Bytes;
use libfuzzer_sys::fuzz_target;
use normadb_sidecar::{
    BitmapsSidecar, DeltaPatchSidecar, HintsSidecar, LazyGraphSidecar, LazyLexicalSidecar,
    LazyRowsSidecar, LazyUriSidecar, LazyVectorSidecar, NrmxLayout, NrmxReader, PatchSidecar,
    RowsSidecar, TemporalSidecar,
};
use normadb_types::Sha256;

fuzz_target!(|data: &[u8]| {
    let bytes = Bytes::copy_from_slice(data);
    let _ = NrmxLayout::parse(data);
    let _ = NrmxReader::open(bytes.clone());
    let _ = RowsSidecar::open(bytes.clone());
    let _ = LazyRowsSidecar::open(bytes.clone());
    let _ = LazyGraphSidecar::open(bytes.clone());
    let _ = LazyVectorSidecar::open(bytes.clone());
    let _ = LazyLexicalSidecar::open(bytes.clone());
    let _ = TemporalSidecar::open(bytes.clone());
    let _ = BitmapsSidecar::open(bytes.clone());
    let _ = HintsSidecar::open(bytes.clone());
    let _ = LazyUriSidecar::open(bytes.clone());
    let _ = PatchSidecar::open(bytes.clone());
    let _ = DeltaPatchSidecar::parse(bytes, Sha256::digest(data));
});
