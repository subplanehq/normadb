#![no_main]

use bytes::Bytes;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let _ = normadb_canonical::decode_wal_parquet(Bytes::copy_from_slice(data));
});
