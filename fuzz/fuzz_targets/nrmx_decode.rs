#![no_main]

use bytes::Bytes;
use libfuzzer_sys::fuzz_target;
use normadb_sidecar::{
    BitmapsSidecar, DeltaPatchSidecar, GraphSidecar, HintsSidecar, LexicalSidecar, NrmxLayout,
    NrmxReader, PatchSidecar, RowsSidecar, TemporalSidecar, UriSidecar, VectorSidecar,
};
use normadb_types::Sha256;

fuzz_target!(|data: &[u8]| {
    let bytes = Bytes::copy_from_slice(data);
    let _ = NrmxLayout::parse(data);
    let _ = NrmxReader::open(bytes.clone());
    let _ = RowsSidecar::open(bytes.clone());
    let _ = GraphSidecar::open(bytes.clone());
    let _ = VectorSidecar::open(bytes.clone());
    let _ = LexicalSidecar::open(bytes.clone());
    let _ = TemporalSidecar::open(bytes.clone());
    let _ = BitmapsSidecar::open(bytes.clone());
    let _ = HintsSidecar::open(bytes.clone());
    let _ = UriSidecar::open(bytes.clone());
    let _ = PatchSidecar::open(bytes.clone());
    let _ = DeltaPatchSidecar::parse(bytes, Sha256::digest(data));
});
