//! Object-store access, the manifest log and the local cache.
//!
//! Wraps `object_store` so every backend (local filesystem, memory, S3,
//! HTTP) offers the same conditional-write semantics the manifest log needs.
//!
//! Modules:
//!
//! * [`backend`]: [`ObjectStoreClient`], one database prefix in any object
//!   store, with create-if-absent, ranged and verified reads (spec 02 §2),
//!   and [`WritePermits`], which fence a node's writes against a deletion;
//! * [`multipart`]: [`MultipartConfig`], when large segment files are
//!   uploaded in parts (spec 02 §2.1);
//! * [`layout`]: every object key of spec 02 §3;
//! * [`manifest`]: [`Manifest`] and the hash-chain rules (spec 03 §2, §12);
//! * [`records`]: marker, head hint, views, leases, pins, GC plans;
//! * [`log`]: [`DatabaseStore`], the manifest log and record I/O
//!   (spec 03 §1–§3, §7);
//! * [`cache`]: [`TwoTierCache`], the verified two-tier cache (spec 07 §6);
//! * [`manifest_cache`]: [`ManifestCache`], decoded manifests within a
//!   byte budget shared across databases;
//! * [`reader`]: [`CachedByteRangeReader`], a synchronous verified
//!   `ByteRangeReader` for `normadb-canonical`;
//! * [`segment_digests`]: [`SegmentDigests`], the per-segment block digests
//!   sidecar that lets cold range reads fetch only the blocks they need;
//! * `ObjectStoreClient::counted` (feature `request-counts`): backend
//!   requests by kind and downloaded bytes, for request-count gates;
//! * `s3_mock` (feature `s3-mock`): an in-process S3-compatible HTTP server
//!   for tests.
//!
//! Layering: this crate may depend only on the NormaDB crates listed in its
//! `Cargo.toml`; see `ARCHITECTURE.md` for the repository layout.

pub mod backend;
pub mod cache;
pub mod layout;
mod local;
pub mod log;
pub mod manifest;
pub mod manifest_cache;
pub mod multipart;
pub mod reader;
pub mod records;
#[cfg(feature = "s3-mock")]
pub mod s3_mock;
pub mod segment_digests;

pub use backend::{
    default_retry_config, default_write_bound, is_missing_object, is_write_refused, verify_bytes,
    BackoffConfig, FenceTiming, ObjectMeta, ObjectStoreClient, RetryConfig, S3ConditionalPut,
    S3Config, StagedObject, WritePermit, WritePermits, FENCE_PERMIT, FENCE_SLACK,
    MISSING_OBJECT_RULE, STORE_REQUEST_TIMEOUT, UNSUPPORTED_STORE_RULE, WRITE_PERMIT_RULE,
};
#[cfg(feature = "request-counts")]
pub use backend::{Fault, FaultHook, ListHold, RequestCounts, RequestKind, RequestTally};
pub use cache::{
    BlockKey, CacheConfig, CacheMetrics, ClockRing, FileKey, TwoTierCache, BLOCK_SIZE,
    COLD_FILL_MAX_BYTES, COLD_FILL_RING_DIVISOR, DEFAULT_RAM_BLOCKS, DEFAULT_RESIDENT_BYTES,
    DEFAULT_SMALL_FILE_LIMIT, RESIDENT_AFTER_READS, RESIDENT_FILE_DIVISOR,
};
#[doc(hidden)]
pub use local::{LocalWriteProbe, LocalWriteStep};
pub use log::{DatabaseStore, Head, HeadWatch, UncachedManifest};
pub use manifest::prepared::PreparedManifest;
pub use manifest::root::{ManifestHeader, SegmentListRef, SEGMENT_LIST_CHUNK};
pub use manifest::{
    CanonicalFileRef, CommitSummary, FileRef, IndexFileRef, LexicalFieldStats, Manifest, NextIds,
    PackRef, PatchFileRef, SegmentEntry, SegmentIdRanges, SegmentRowCounts, SegmentZoneMap,
    WalEntry, WalPatchRef, WriterInfo, ACCEPTED_MANIFEST_FORMATS, MANIFEST_FORMAT,
    MANIFEST_FORMAT_V1, MANIFEST_FORMAT_V2, MANIFEST_FORMAT_V3,
};
pub use manifest_cache::{
    estimate_manifest_bytes, ManifestCache, ManifestCacheMetrics,
    DEFAULT_LOCAL_MANIFEST_CACHE_BYTES, DEFAULT_MANIFEST_CACHE_BYTES,
};
pub use multipart::{
    MultipartConfig, DEFAULT_MULTIPART_CONCURRENCY, DEFAULT_MULTIPART_PART_SIZE,
    DEFAULT_MULTIPART_THRESHOLD, MAX_MULTIPART_PARTS,
};
pub use reader::{block_on_safely, CachedByteRangeReader, BLOCKING_RUNTIME_RULE};
pub use records::{
    lease_expired, CommitPin, DbMarker, DeletingMarker, DraftRecord, GcPlan, HeadHint,
    MultipartUploadRecord, PendingMultipartUpload, ReaderLease, StoredLease, ViewDocument,
    ViewFileEntry, DRAFT_FORMAT, LEASE_RENEW_SECS, LEASE_STOP_SECS, LEASE_TTL_SECS,
    MULTIPART_RECORD_FORMAT,
};
pub use segment_digests::{FileDigests, SegmentDigests};

/// The version of this crate, as set in the workspace manifest.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<ObjectStoreClient>();
    assert_send_sync::<S3Config>();
    assert_send_sync::<WritePermit>();
    assert_send_sync::<WritePermits>();
    assert_send_sync::<DatabaseStore>();
    assert_send_sync::<TwoTierCache>();
    assert_send_sync::<CachedByteRangeReader>();
    assert_send_sync::<SegmentDigests>();
    assert_send_sync::<ClockRing<BlockKey, bytes::Bytes>>();
    assert_send_sync::<Manifest>();
    assert_send_sync::<ManifestHeader>();
    assert_send_sync::<PreparedManifest>();
    assert_send_sync::<ManifestCache>();
    assert_send_sync::<ManifestCacheMetrics>();
    assert_send_sync::<FileRef>();
    assert_send_sync::<WalEntry>();
    assert_send_sync::<DraftRecord>();
    assert_send_sync::<DeletingMarker>();
    assert_send_sync::<CacheMetrics>();
    assert_send_sync::<MultipartConfig>();
    assert_send_sync::<PendingMultipartUpload>();
    assert_send_sync::<normadb_types::NormaError>();
    #[cfg(feature = "s3-mock")]
    assert_send_sync::<s3_mock::MockS3Server>();
};

#[cfg(test)]
mod send_tests {
    //! The futures of the async API must be `Send`, so callers can
    //! `tokio::spawn` them (`api-types-send`, `async-no-lock-await`: a
    //! `parking_lot` guard held across an `.await` would make them `!Send`).

    use super::*;
    use normadb_types::{Sha256, Tx};

    fn assert_send<T: Send>(_: &T) {}

    #[test]
    fn async_api_futures_are_send() {
        let client = ObjectStoreClient::in_memory("db").expect("in-memory store");
        let store = DatabaseStore::new(client.clone());
        let cache = TwoTierCache::default();
        let file = FileRef::of_bytes("x", b"x");
        let tx = Tx::MIN;

        assert_send(&store.read_head(None));
        assert_send(&store.read_manifest_arc(tx));
        assert_send(&store.verify_chain(tx, tx));
        assert_send(&store.find_head_tx(None));
        assert_send(&store.list_leases());
        assert_send(&store.list_pins());
        assert_send(&store.read_file(&file));
        assert_send(&store.pin_files(Sha256::digest(b"h"), Vec::new()));
        assert_send(&cache.read_file(&client, &file));
        assert_send(&cache.read_range(&client, &file, 0..1));
        assert_send(&cache.load_pinned(&client, Sha256::digest(b"h"), &file));
        assert_send(&client.put_if_absent("k", bytes::Bytes::new()));
        assert_send(&client.get_verified("k", 0, Sha256::digest(b"")));
        assert_send(&client.put_immutable_large(
            "segments/00000000000000a1/canonical/v.parquet",
            bytes::Bytes::new(),
            0,
            Sha256::digest(b""),
        ));
        assert_send(&client.list_multipart_uploads());
        assert_send(&store.put_immutable_large(
            "segments/00000000000000a1/canonical/v.parquet",
            bytes::Bytes::new(),
        ));
        assert_send(&store.put_segment_file(
            "segments/00000000000000a1/canonical/v.parquet",
            bytes::Bytes::new(),
        ));
        let local = std::sync::Arc::new(tempfile::tempfile().expect("temporary file"));
        assert_send(&client.put_immutable_large_file(
            "segments/00000000000000a1/canonical/v.parquet",
            std::sync::Arc::clone(&local),
            0,
            Sha256::digest(b""),
        ));
        assert_send(&client.remove_empty_dirs());
        assert_send(&client.digest_object("k"));
        assert_send(&store.put_wal_file("wal/00000000000000a1.parquet", bytes::Bytes::new()));
        assert_send(&store.read_draft("d"));
        assert_send(&store.list_drafts());
        assert_send(&store.read_deleting_marker());
        assert_send(&store.delete_prefix_all("drafts"));
        assert_send(&store.put_segment_file_from_file(
            "segments/00000000000000a1/canonical/v.parquet",
            local,
            0,
            Sha256::digest(b""),
        ));
    }
}
