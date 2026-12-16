#![no_main]

use libfuzzer_sys::fuzz_target;
use normadb_protocol::{
    CreateDatabaseRequest, LookupRequest, MutateRequest, QueryRequest, ScanRequest, SyncRequest,
};

fuzz_target!(|data: &[u8]| {
    let _ = serde_json::from_slice::<QueryRequest>(data);
    let _ = serde_json::from_slice::<MutateRequest>(data);
    let _ = serde_json::from_slice::<SyncRequest>(data);
    let _ = serde_json::from_slice::<CreateDatabaseRequest>(data);
    let _ = serde_json::from_slice::<LookupRequest>(data);
    let _ = serde_json::from_slice::<ScanRequest>(data);
});
