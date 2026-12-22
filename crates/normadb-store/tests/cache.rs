//! The two-tier verified cache and the synchronous reader (spec 07 §6).
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use normadb_canonical::{
    batches_to_rows, chunk_text, rows_to_batch, ByteRangeReader, CanonicalFormat, CanonicalRow,
    FileWriteMeta, ParquetFormat, TableKind, TextBlockRow,
};
use normadb_store::*;
use normadb_types::{DbId, ErrorCode, NormaError, Result, SegmentId, Sha256, VersionId};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta as StoreMeta,
    ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use tokio::sync::watch;

const MIB: usize = 1 << 20;
const BLK: usize = 256 * 1024;

fn pattern(len: usize, seed: u8) -> Bytes {
    Bytes::from(
        (0..len)
            .map(|i| u8::try_from((i * 31 + usize::from(seed)) % 251).unwrap())
            .collect::<Vec<u8>>(),
    )
}

async fn put(client: &ObjectStoreClient, path: &str, bytes: &Bytes) -> FileRef {
    client.delete(path).await.unwrap();
    assert!(client.put_if_absent(path, bytes.clone()).await.unwrap());
    FileRef::of_bytes(path, bytes)
}

fn r(a: usize, b: usize) -> Range<u64> {
    u64::try_from(a).unwrap()..u64::try_from(b).unwrap()
}

#[tokio::test]
async fn pinned_tier_retention() {
    let client = ObjectStoreClient::in_memory("db").unwrap();
    let cache = TwoTierCache::new(CacheConfig {
        ring_blocks: 0,
        ..CacheConfig::default()
    });
    let a = pattern(1000, 1);
    let b = pattern(2000, 2);
    let fa = put(&client, "segments/0000000000000001/index/e1/terms.nrmx", &a).await;
    let fb = put(&client, "segments/0000000000000001/index/e1/bloom.nrmx", &b).await;
    let m1 = Sha256::digest(b"manifest-1");
    let m2 = Sha256::digest(b"manifest-2");

    cache.load_pinned(&client, m1, &fa).await.unwrap();
    cache.load_pinned(&client, m1, &fb).await.unwrap();
    cache.load_pinned(&client, m2, &fa).await.unwrap();
    let met = cache.metrics();
    assert_eq!(met.pinned_files, 2);
    assert_eq!(met.pinned_bytes, 3000);
    assert_eq!(met.misses, 2);
    assert_eq!(met.hits, 1);

    client.delete(&fa.path).await.unwrap();
    assert_eq!(cache.read_file(&client, &fa).await.unwrap(), a);
    assert_eq!(
        cache.read_range(&client, &fa, 10..20).await.unwrap(),
        a.slice(10..20)
    );

    assert_eq!(cache.unpin_manifest_set(m1), 1);
    assert!(cache.get_pinned(&FileKey::of(&fa)).is_some());
    assert!(cache.get_pinned(&FileKey::of(&fb)).is_none());
    assert_eq!(cache.metrics().pinned_bytes, 1000);
    assert_eq!(cache.metrics().ring_bytes, 0);
    assert_eq!(cache.unpin_manifest_set(m2), 1);
    assert_eq!(cache.metrics().pinned_bytes, 0);
    assert!(is_missing_object(
        &cache.read_file(&client, &fa).await.unwrap_err()
    ));

    let e = cache
        .insert_pinned(m1, &fb, Bytes::from_static(b"tampered"))
        .unwrap_err();
    assert_eq!(e.code(), ErrorCode::Corrupt);
    assert_eq!(cache.metrics().pinned_files, 0);
    assert!(!cache.pin_key(m1, &FileKey::of(&fb)));
}

#[tokio::test]
async fn ring_clock_eviction_and_capacity() {
    let client = ObjectStoreClient::in_memory("db").unwrap();
    let cache = TwoTierCache::new(CacheConfig {
        ring_blocks: 3,
        small_file_limit: 4 * BLOCK_SIZE,
        ..CacheConfig::default()
    });
    let mut files = Vec::new();
    for (i, name) in ["a", "b", "c", "d", "e", "f"].iter().enumerate() {
        let data = pattern(100 + i, u8::try_from(i).unwrap());
        files.push(put(&client, &format!("blocks/{name}.bin"), &data).await);
    }
    let key = |f: &FileRef| BlockKey {
        file: FileKey::of(f),
        block: 0,
    };
    for f in &files[..3] {
        cache.read_file(&client, f).await.unwrap();
    }
    assert_eq!(cache.metrics().ring_blocks, 3);
    cache.read_file(&client, &files[0]).await.unwrap();
    assert_eq!(cache.metrics().hits, 1);
    cache.read_file(&client, &files[3]).await.unwrap();
    assert!(!cache.ring_contains(&key(&files[1])));
    cache.read_file(&client, &files[4]).await.unwrap();
    assert!(!cache.ring_contains(&key(&files[2])));
    cache.read_file(&client, &files[5]).await.unwrap();
    assert!(!cache.ring_contains(&key(&files[0])));
    for f in &files[3..] {
        assert!(cache.ring_contains(&key(f)));
    }
    let m = cache.metrics();
    assert_eq!(m.evictions, 3);
    assert_eq!(m.ring_blocks, 3);
    assert_eq!(m.ring_bytes, 103 + 104 + 105);

    let big = pattern(3 * MIB + 7, 9);
    let fbig = put(&client, "blocks/big.bin", &big).await;
    assert_eq!(cache.read_file(&client, &fbig).await.unwrap(), big);
    let m = cache.metrics();
    assert_eq!(m.ring_blocks, 3);
    assert!(m.ring_bytes <= 3 * BLOCK_SIZE);
}

#[tokio::test]
async fn corrupted_bytes_are_rejected_and_never_cached() {
    let client = ObjectStoreClient::in_memory("db").unwrap();
    let cache = TwoTierCache::new(CacheConfig::default());
    let good = pattern(2 * MIB + 5, 3);
    let file = FileRef::of_bytes(
        "segments/0000000000000001/canonical/passages.parquet",
        &good,
    );
    let mut bad = good.to_vec();
    bad[MIB + 17] ^= 0xff;
    put(&client, &file.path, &Bytes::from(bad)).await;

    let e = cache.read_file(&client, &file).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::Corrupt);
    let e = cache
        .read_range(&client, &file, r(0, 10))
        .await
        .unwrap_err();
    assert_eq!(e.code(), ErrorCode::Corrupt);
    let m = cache.metrics();
    assert_eq!((m.ring_blocks, m.ring_bytes, m.pinned_files), (0, 0, 0));
    assert!(cache.block_digests(&FileKey::of(&file)).is_none());
    assert_eq!(cache.lookup_range(&file, r(0, 10)).unwrap(), None);

    put(&client, &file.path, &good.slice(..MIB)).await;
    assert_eq!(
        cache.read_file(&client, &file).await.unwrap_err().code(),
        ErrorCode::Corrupt
    );

    put(&client, &file.path, &good).await;
    assert_eq!(
        cache
            .read_range(&client, &file, r(MIB + 10, MIB + 20))
            .await
            .unwrap(),
        good.slice(MIB + 10..MIB + 20)
    );
}

/// Large files: the first miss streams and verifies the whole file and
/// records per-block digests; later misses fetch single blocks and verify
/// them against those digests, so tampering after the first read is caught.
#[tokio::test]
async fn large_file_block_verification() {
    assert_eq!(u64::try_from(BLK).unwrap(), BLOCK_SIZE);
    let client = ObjectStoreClient::in_memory("db").unwrap();
    let cache = TwoTierCache::new(CacheConfig {
        ring_blocks: 2,
        small_file_limit: MIB as u64,
        ..CacheConfig::default()
    });
    let data = pattern(5 * BLK + 123, 4);
    let file = put(
        &client,
        "segments/0000000000000002/index/e1/postings.nrmx",
        &data,
    )
    .await;

    let got = cache
        .read_range(&client, &file, r(2 * BLK - 5, 2 * BLK + 5))
        .await
        .unwrap();
    assert_eq!(got, data.slice(2 * BLK - 5..2 * BLK + 5));
    let digests = cache.block_digests(&FileKey::of(&file)).unwrap();
    assert_eq!(digests.len(), 6);
    assert_eq!(cache.metrics().ring_blocks, 2);

    assert!(cache
        .lookup_range(&file, r(2 * BLK, 2 * BLK + 1))
        .unwrap()
        .is_some());

    let got = cache
        .read_range(&client, &file, r(5 * BLK, 5 * BLK + 123))
        .await
        .unwrap();
    assert_eq!(got, data.slice(5 * BLK..));

    let mut bad = data.to_vec();
    bad[3 * BLK + 1] ^= 1;
    put(&client, &file.path, &Bytes::from(bad)).await;
    let before = cache.metrics().ring_bytes;
    let e = cache
        .read_range(&client, &file, r(3 * BLK, 3 * BLK + 10))
        .await
        .unwrap_err();
    assert_eq!(e.code(), ErrorCode::Corrupt);
    assert!(!cache.ring_contains(&BlockKey {
        file: FileKey::of(&file),
        block: 3
    }));
    assert_eq!(cache.metrics().ring_bytes, before);
}

/// A filling cold read of a large file streams it once and, within budget,
/// admits every verified block, so the reads that follow need no object
/// store round trip; over budget it keeps only the blocks asked for.
#[tokio::test]
async fn filling_cold_read_admits_the_whole_file_within_budget() {
    let data = pattern(5 * BLK + 123, 7);
    let path = "segments/0000000000000003/index/e1/graph.nrmx";
    let config = |ring_blocks| CacheConfig {
        ring_blocks,
        small_file_limit: MIB as u64,
        ..CacheConfig::default()
    };

    let client = ObjectStoreClient::in_memory("db").unwrap();
    let file = put(&client, path, &data).await;
    let cache = TwoTierCache::new(config(24));
    assert!(cache.fills_whole_file(file.size));
    let got = cache
        .read_range_filling(&client, &file, r(10, 20))
        .await
        .unwrap();
    assert_eq!(got, data.slice(10..20));
    assert_eq!(cache.metrics().misses, 1);
    assert_eq!(cache.metrics().ring_blocks, 6);
    assert_eq!(cache.block_digests(&FileKey::of(&file)).unwrap().len(), 6);
    client.delete(&file.path).await.unwrap();
    for b in 0..6 {
        let range = r(b * BLK, (b * BLK + 100).min(data.len()));
        let got = cache
            .read_range(&client, &file, range.clone())
            .await
            .unwrap();
        assert_eq!(got, data.slice(b * BLK..(b * BLK + 100).min(data.len())));
    }
    assert_eq!(cache.metrics().misses, 1, "no read after the first");

    let client = ObjectStoreClient::in_memory("db").unwrap();
    let file = put(&client, path, &data).await;
    let cache = TwoTierCache::new(config(20));
    assert!(!cache.fills_whole_file(file.size));
    cache
        .read_range_filling(&client, &file, r(10, 20))
        .await
        .unwrap();
    assert_eq!(cache.metrics().ring_blocks, 1);
    cache
        .read_range(&client, &file, r(3 * BLK, 3 * BLK + 1))
        .await
        .unwrap();
    assert_eq!(cache.metrics().misses, 2);
    let huge = TwoTierCache::new(config(1 << 20));
    assert!(huge.fills_whole_file(COLD_FILL_MAX_BYTES));
    assert!(!huge.fills_whole_file(COLD_FILL_MAX_BYTES + 1));
    let client = ObjectStoreClient::in_memory("db").unwrap();
    let file = put(&client, path, &data).await;
    let cache = TwoTierCache::new(config(24));
    cache.read_range(&client, &file, r(10, 20)).await.unwrap();
    assert_eq!(cache.metrics().ring_blocks, 1);

    let mut bad = data.to_vec();
    bad[4 * BLK + 7] ^= 1;
    let client = ObjectStoreClient::in_memory("db").unwrap();
    put(&client, path, &Bytes::from(bad)).await;
    let cache = TwoTierCache::new(config(24));
    let e = cache
        .read_range_filling(&client, &file, r(10, 20))
        .await
        .unwrap_err();
    assert_eq!(e.code(), ErrorCode::Corrupt);
    assert_eq!(cache.metrics().ring_blocks, 0);
    assert!(cache.block_digests(&FileKey::of(&file)).is_none());
}

#[tokio::test]
async fn persisted_digests_verify_each_block_without_a_whole_file_read() {
    let client = ObjectStoreClient::in_memory("db").unwrap();
    let cache = TwoTierCache::default();
    let block = usize::try_from(BLOCK_SIZE).unwrap();
    let data = pattern(3 * MIB, 5);
    let file = put(&client, "x.parquet", &data).await;
    let holder = Sha256::digest(b"manifest");
    let digests = FileDigests::of_bytes("x.parquet", &data);
    cache.pin_block_digests(holder, FileKey::of(&file), digests.blocks.clone().into());

    let got = cache
        .read_range(&client, &file, r(block - 1, block + 1))
        .await
        .unwrap();
    assert_eq!(got, data.slice(block - 1..block + 1));
    assert_eq!(cache.metrics().ring_blocks, 2, "only the covering blocks");

    let mut bad = data.to_vec();
    bad[2 * block + 3] ^= 1;
    put(&client, "x.parquet", &Bytes::from(bad)).await;
    let e = cache
        .read_range(&client, &file, r(2 * block, 2 * block + 10))
        .await
        .unwrap_err();
    assert_eq!(e.code(), ErrorCode::Corrupt);
    assert_eq!(
        cache.metrics().ring_blocks,
        2,
        "a damaged block is never admitted"
    );

    cache.unpin_manifest_set(holder);
    assert!(cache.block_digests(&FileKey::of(&file)).is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_reads_are_consistent() {
    let client = ObjectStoreClient::in_memory("db").unwrap();
    let cache = Arc::new(TwoTierCache::new(CacheConfig {
        ring_blocks: 4,
        small_file_limit: MIB as u64,
        ..CacheConfig::default()
    }));
    let data = pattern(6 * MIB + 3, 6);
    let file = put(&client, "big.bin", &data).await;
    let mut tasks = Vec::new();
    for i in 0..32usize {
        let (cache, client, file, data) =
            (cache.clone(), client.clone(), file.clone(), data.clone());
        tasks.push(tokio::spawn(async move {
            let start = (i * 197_003) % (6 * MIB);
            let end = (start + 300_000).min(data.len());
            let got = cache
                .read_range(&client, &file, r(start, end))
                .await
                .unwrap();
            assert_eq!(got, data.slice(start..end));
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
    let m = cache.metrics();
    assert!(m.ring_blocks <= 4);
    assert!(m.ring_bytes <= 4 * BLOCK_SIZE);
}

fn parquet_file() -> (Vec<TextBlockRow>, Bytes) {
    let mut rows = Vec::new();
    for v in 0..3u64 {
        let text: String = (0..300_000)
            .map(|i| char::from(b'a' + u8::try_from((i * 7 + v) % 26).unwrap()))
            .collect();
        rows.extend(chunk_text(VersionId::new(100 + v).unwrap(), &text));
    }
    let meta = FileWriteMeta::segment(
        TableKind::TextBlocks,
        SegmentId::new(1).unwrap(),
        DbId::parse("6f1c2d3e-4f50-4a6b-8c7d-9e0f1a2b3c4d").unwrap(),
    );
    let batch = rows_to_batch(&rows).unwrap();
    let bytes = ParquetFormat::new()
        .write_table(&meta, TextBlockRow::schema(), &[batch])
        .unwrap();
    (rows, bytes)
}

fn check_take(reader: &CachedByteRangeReader, rows: &[TextBlockRow]) {
    let fmt = ParquetFormat::new();
    assert_eq!(fmt.read_row_count(reader).unwrap(), rows.len() as u64);
    let batches = fmt.take(reader, &[5, 0, 5], None).unwrap();
    let got: Vec<TextBlockRow> = batches_to_rows(&batches).unwrap();
    assert_eq!(got, vec![rows[5].clone(), rows[0].clone(), rows[5].clone()]);
    let all: Vec<TextBlockRow> = batches_to_rows(&fmt.scan(reader, None, None).unwrap()).unwrap();
    assert_eq!(all, rows);
    let metadata = ParquetFormat::load_metadata(reader).unwrap();
    let projected = metadata.columns(&["text", "byte_offset"]);
    assert_eq!(projected, vec![2, 3]);
    let same = fmt
        .take_with_metadata(reader, &metadata, &[5, 0, 5], Some(&[0, 1, 2, 3]))
        .unwrap();
    assert_eq!(same, batches);
    let ranges = [10..20, 0..4, 10..20, 7..7];
    let each: Vec<_> = ranges
        .iter()
        .map(|r| reader.read_range(r.clone()).unwrap())
        .collect();
    assert_eq!(reader.read_ranges(&ranges).unwrap(), each);
    assert!(reader.read_ranges(&[0..4, 0..reader.len() + 1]).is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reader_in_multi_thread_runtime_serves_parquet() {
    let store = DatabaseStore::new(ObjectStoreClient::in_memory("db").unwrap());
    let (rows, bytes) = parquet_file();
    let file = store
        .put_immutable(
            "segments/0000000000000001/canonical/text_blocks.parquet",
            bytes.clone(),
        )
        .await
        .unwrap();
    let reader = store.reader(file.clone());
    assert_eq!(ByteRangeReader::len(&reader), bytes.len() as u64);
    check_take(&reader, &rows);
    assert!(store.cache().metrics().misses > 0);
    assert!(reader.read_range(0..bytes.len() as u64 + 1).is_err());
    let r2 = reader.clone();
    tokio::task::spawn_blocking(move || check_take(&r2, &rows))
        .await
        .unwrap();
    let client = store.client().clone();
    client.delete(&file.path).await.unwrap();
    let mut bad = bytes.to_vec();
    let n = bad.len();
    bad[n - 100] ^= 0xff;
    client
        .put_if_absent(&file.path, Bytes::from(bad))
        .await
        .unwrap();
    let cold = DatabaseStore::new(client).reader(file);
    let e = ParquetFormat::new().read_row_count(&cold).unwrap_err();
    assert_eq!(NormaError::from(e).code(), ErrorCode::Corrupt);
}

#[test]
fn reader_outside_any_runtime_uses_captured_handle() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let (rows, bytes) = parquet_file();
    let store = DatabaseStore::new(ObjectStoreClient::in_memory("db").unwrap());
    let reader = rt.block_on(async {
        let file = store.put_immutable("t.parquet", bytes).await.unwrap();
        store.reader(file)
    });
    std::thread::spawn(move || check_take(&reader, &rows))
        .join()
        .unwrap();

    let file = FileRef::of_bytes("t.parquet", b"x");
    let cache = Arc::new(TwoTierCache::default());
    let no_rt = CachedByteRangeReader::new(cache, store.client().clone(), file);
    let e = no_rt.read_range(0..1).unwrap_err();
    assert_eq!(NormaError::from(e).code(), ErrorCode::Unavailable);
}

#[tokio::test(flavor = "current_thread")]
async fn reader_in_current_thread_runtime_needs_prefetch() {
    let store = DatabaseStore::new(ObjectStoreClient::in_memory("db").unwrap());
    let (rows, bytes) = parquet_file();
    let file = store.put_immutable("t.parquet", bytes).await.unwrap();
    let reader = store.reader(file.clone());
    let e = reader.read_range(0..4).unwrap_err();
    assert_eq!(NormaError::from(e).code(), ErrorCode::Unavailable);
    assert_eq!(&reader.read_range_async(0..4).await.unwrap()[..], b"PAR1");
    let reader = reader.prefetch().await.unwrap();
    check_take(&reader, &rows);
    let other = store.reader(file);
    match other.read_range(0..4) {
        Ok(b) => assert_eq!(&b[..], b"PAR1"),
        Err(e) => assert_eq!(NormaError::from(e).code(), ErrorCode::Unavailable),
    }
}

#[tokio::test]
async fn pin_and_release_through_database_store() {
    let store = DatabaseStore::new(ObjectStoreClient::in_memory("db").unwrap());
    let a = store
        .put_immutable("p/a.bin", pattern(10, 1))
        .await
        .unwrap();
    let b = store
        .put_immutable("p/b.bin", pattern(20, 2))
        .await
        .unwrap();
    let holder = Sha256::digest(b"m");
    assert_eq!(
        store
            .pin_files(holder, [a.clone(), b.clone()])
            .await
            .unwrap(),
        2
    );
    assert_eq!(store.cache().metrics().pinned_bytes, 30);
    assert_eq!(store.release_manifest(holder), 2);
    assert_eq!(store.cache().metrics().pinned_bytes, 0);
}

#[derive(Debug)]
struct GatedStore {
    inner: InMemory,
    full_gets: AtomicUsize,
    range_gets: AtomicUsize,
    fail_next_full_get: AtomicBool,
    gate: watch::Sender<bool>,
}

impl GatedStore {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: InMemory::new(),
            full_gets: AtomicUsize::new(0),
            range_gets: AtomicUsize::new(0),
            fail_next_full_get: AtomicBool::new(false),
            gate: watch::Sender::new(true),
        })
    }

    fn client(self: &Arc<Self>) -> ObjectStoreClient {
        let store: Arc<dyn ObjectStore> = Arc::clone(self) as Arc<dyn ObjectStore>;
        ObjectStoreClient::new(store, Path::from("db"))
    }

    fn close_gate(&self) {
        self.gate.send_replace(false);
    }

    fn open_gate(&self) {
        self.gate.send_replace(true);
    }

    fn fail_next_full_get(&self) {
        self.fail_next_full_get.store(true, Ordering::SeqCst);
    }

    fn full_gets(&self) -> usize {
        self.full_gets.load(Ordering::SeqCst)
    }

    fn range_gets(&self) -> usize {
        self.range_gets.load(Ordering::SeqCst)
    }
}

impl std::fmt::Display for GatedStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("GatedStore")
    }
}

#[async_trait]
impl ObjectStore for GatedStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        if options.head {
            return self.inner.get_opts(location, options).await;
        }
        if options.range.is_some() {
            self.range_gets.fetch_add(1, Ordering::SeqCst);
            return self.inner.get_opts(location, options).await;
        }
        self.full_gets.fetch_add(1, Ordering::SeqCst);
        let mut gate = self.gate.subscribe();
        let opened = gate.wait_for(|open| *open).await.is_ok();
        if !opened || self.fail_next_full_get.swap(false, Ordering::SeqCst) {
            return Err(object_store::Error::Generic {
                store: "gated",
                source: "injected transient failure".into(),
            });
        }
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<StoreMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

async fn until(mut done: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(20), async {
        while !done() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
}

fn spawn_read_files(
    n: usize,
    cache: &Arc<TwoTierCache>,
    client: &ObjectStoreClient,
    file: &FileRef,
) -> Vec<tokio::task::JoinHandle<Result<Bytes>>> {
    (0..n)
        .map(|_| {
            let (cache, client, file) = (Arc::clone(cache), client.clone(), file.clone());
            tokio::spawn(async move { cache.read_file(&client, &file).await })
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_cold_read_file_shares_one_download() {
    let store = GatedStore::new();
    let client = store.client();
    let cache = Arc::new(TwoTierCache::default());
    let data = pattern(3 * MIB + 11, 21);
    let file = put(
        &client,
        "segments/00000000000000b1/index/e1/vectors.nrmx",
        &data,
    )
    .await;
    let key = FileKey::of(&file);

    store.close_gate();
    let tasks = spawn_read_files(16, &cache, &client, &file);
    until(|| store.full_gets() == 1 && cache.cold_fetch_waiters(&key) == Some(15)).await;
    store.open_gate();
    for t in tasks {
        assert_eq!(t.await.unwrap().unwrap(), data);
    }
    assert_eq!(store.full_gets(), 1);
    assert_eq!(store.range_gets(), 0);
    assert_eq!(cache.cold_fetch_waiters(&key), None);
    assert_eq!(cache.metrics().misses, 16);
    assert_eq!(cache.read_file(&client, &file).await.unwrap(), data);
    assert_eq!(store.full_gets(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mixed_cold_reads_of_a_small_file_share_one_download() {
    let store = GatedStore::new();
    let client = store.client();
    let cache = Arc::new(TwoTierCache::default());
    let data = pattern(2 * MIB + 333, 22);
    let file = put(
        &client,
        "segments/00000000000000b2/canonical/nodes.parquet",
        &data,
    )
    .await;
    let key = FileKey::of(&file);
    let holder = Sha256::digest(b"manifest-mixed");

    store.close_gate();
    let tasks: Vec<_> = (0..16usize)
        .map(|i| {
            let (cache, client, file, len) =
                (Arc::clone(&cache), client.clone(), file.clone(), data.len());
            tokio::spawn(async move {
                let start = (i * 131_071) % (2 * MIB);
                let end = (start + 70_000).min(len);
                let got = match i % 4 {
                    0 => cache.read_file(&client, &file).await?,
                    1 => cache.load_pinned(&client, holder, &file).await?,
                    2 => cache.read_range(&client, &file, r(start, end)).await?,
                    _ => {
                        cache
                            .read_range_filling(&client, &file, r(start, end))
                            .await?
                    }
                };
                Ok::<_, NormaError>((i, start, end, got))
            })
        })
        .collect();
    until(|| store.full_gets() == 1 && cache.cold_fetch_waiters(&key) == Some(15)).await;
    store.open_gate();
    for t in tasks {
        let (i, start, end, got) = t.await.unwrap().unwrap();
        if i % 4 < 2 {
            assert_eq!(got, data);
        } else {
            assert_eq!(got, data.slice(start..end));
        }
    }
    assert_eq!(store.full_gets(), 1);
    assert_eq!(store.range_gets(), 0);
    assert_eq!(cache.cold_fetch_waiters(&key), None);
    assert_eq!(cache.metrics().pinned_files, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_cold_range_reads_of_a_large_file_stream_it_once() {
    let store = GatedStore::new();
    let client = store.client();
    let cache = Arc::new(TwoTierCache::new(CacheConfig {
        ring_blocks: 64,
        small_file_limit: MIB as u64,
        resident_bytes: 0,
        ..CacheConfig::default()
    }));
    let data = pattern(5 * BLK + 123, 23);
    let file = put(
        &client,
        "segments/00000000000000b3/index/e1/postings.nrmx",
        &data,
    )
    .await;
    let key = FileKey::of(&file);

    store.close_gate();
    let tasks: Vec<_> = (0..16usize)
        .map(|i| {
            let (cache, client, file, len) =
                (Arc::clone(&cache), client.clone(), file.clone(), data.len());
            tokio::spawn(async move {
                let start = (i * 345_679) % (5 * BLK);
                let end = (start + 200_000).min(len);
                let got = cache.read_range(&client, &file, r(start, end)).await?;
                Ok::<_, NormaError>((start, end, got))
            })
        })
        .collect();
    until(|| store.full_gets() == 1 && cache.cold_fetch_waiters(&key) == Some(15)).await;
    store.open_gate();
    for t in tasks {
        let (start, end, got) = t.await.unwrap().unwrap();
        assert_eq!(got, data.slice(start..end));
    }
    assert_eq!(store.full_gets(), 1);
    assert!(store.range_gets() <= 2 * 15);
    assert_eq!(cache.block_digests(&key).unwrap().len(), 6);
    assert_eq!(cache.cold_fetch_waiters(&key), None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_filling_cold_reads_stream_once_and_fill_the_ring() {
    let store = GatedStore::new();
    let client = store.client();
    let cache = Arc::new(TwoTierCache::new(CacheConfig {
        ring_blocks: 64,
        small_file_limit: MIB as u64,
        ..CacheConfig::default()
    }));
    let data = pattern(5 * BLK + 123, 24);
    let file = put(
        &client,
        "segments/00000000000000b4/index/e1/graph.nrmx",
        &data,
    )
    .await;
    let key = FileKey::of(&file);
    assert!(cache.fills_whole_file(file.size));

    store.close_gate();
    let tasks: Vec<_> = (0..16usize)
        .map(|i| {
            let (cache, client, file, len) =
                (Arc::clone(&cache), client.clone(), file.clone(), data.len());
            tokio::spawn(async move {
                let start = (i * 345_679) % (5 * BLK);
                let end = (start + 200_000).min(len);
                let got = cache
                    .read_range_filling(&client, &file, r(start, end))
                    .await?;
                Ok::<_, NormaError>((start, end, got))
            })
        })
        .collect();
    until(|| store.full_gets() == 1 && cache.cold_fetch_waiters(&key) == Some(15)).await;
    store.open_gate();
    for t in tasks {
        let (start, end, got) = t.await.unwrap().unwrap();
        assert_eq!(got, data.slice(start..end));
    }
    assert_eq!(store.full_gets(), 1);
    assert_eq!(store.range_gets(), 0);
    assert_eq!(cache.metrics().ring_blocks, 6);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancelled_leader_hands_the_download_to_a_waiter() {
    let store = GatedStore::new();
    let client = store.client();
    let cache = Arc::new(TwoTierCache::default());
    let data = pattern(MIB + 77, 25);
    let file = put(
        &client,
        "segments/00000000000000b5/canonical/versions.parquet",
        &data,
    )
    .await;
    let key = FileKey::of(&file);

    store.close_gate();
    let timed_out =
        tokio::time::timeout(Duration::from_millis(50), cache.read_file(&client, &file)).await;
    assert!(timed_out.is_err());
    assert_eq!(store.full_gets(), 1);
    assert_eq!(cache.cold_fetch_waiters(&key), None);

    let leader = spawn_read_files(1, &cache, &client, &file).pop().unwrap();
    until(|| store.full_gets() == 2).await;
    let waiters = spawn_read_files(15, &cache, &client, &file);
    until(|| cache.cold_fetch_waiters(&key) == Some(15)).await;
    leader.abort();
    assert!(leader.await.unwrap_err().is_cancelled());
    until(|| store.full_gets() == 3 && cache.cold_fetch_waiters(&key) == Some(14)).await;
    store.open_gate();
    for t in waiters {
        assert_eq!(t.await.unwrap().unwrap(), data);
    }
    assert_eq!(store.full_gets(), 3);
    assert_eq!(cache.cold_fetch_waiters(&key), None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_leader_wakes_waiters_and_the_next_download_succeeds() {
    let store = GatedStore::new();
    let client = store.client();
    let cache = Arc::new(TwoTierCache::default());
    let data = pattern(MIB + 99, 26);
    let file = put(
        &client,
        "segments/00000000000000b6/canonical/passages.parquet",
        &data,
    )
    .await;
    let key = FileKey::of(&file);

    store.close_gate();
    store.fail_next_full_get();
    let tasks = spawn_read_files(16, &cache, &client, &file);
    until(|| store.full_gets() == 1 && cache.cold_fetch_waiters(&key) == Some(15)).await;
    store.open_gate();
    for t in tasks {
        let e = t.await.unwrap().unwrap_err();
        assert_eq!(e.code(), ErrorCode::Unavailable);
    }
    assert_eq!(store.full_gets(), 1);
    assert_eq!(cache.cold_fetch_waiters(&key), None);
    assert_eq!(cache.metrics().ring_blocks, 0);

    store.close_gate();
    let tasks = spawn_read_files(16, &cache, &client, &file);
    until(|| store.full_gets() == 2 && cache.cold_fetch_waiters(&key) == Some(15)).await;
    store.open_gate();
    for t in tasks {
        assert_eq!(t.await.unwrap().unwrap(), data);
    }
    assert_eq!(store.full_gets(), 2);
    assert_eq!(cache.cold_fetch_waiters(&key), None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cold_downloads_of_different_files_run_concurrently() {
    let store = GatedStore::new();
    let client = store.client();
    let cache = Arc::new(TwoTierCache::default());
    let a = pattern(MIB + 5, 27);
    let b = pattern(MIB + 6, 28);
    let fa = put(
        &client,
        "segments/00000000000000b7/canonical/nodes.parquet",
        &a,
    )
    .await;
    let fb = put(
        &client,
        "segments/00000000000000b8/canonical/nodes.parquet",
        &b,
    )
    .await;

    store.close_gate();
    let ta = spawn_read_files(4, &cache, &client, &fa);
    let tb = spawn_read_files(4, &cache, &client, &fb);
    until(|| {
        store.full_gets() == 2
            && cache.cold_fetch_waiters(&FileKey::of(&fa)) == Some(3)
            && cache.cold_fetch_waiters(&FileKey::of(&fb)) == Some(3)
    })
    .await;
    store.open_gate();
    for t in ta {
        assert_eq!(t.await.unwrap().unwrap(), a);
    }
    for t in tb {
        assert_eq!(t.await.unwrap().unwrap(), b);
    }
    assert_eq!(store.full_gets(), 2);
}

#[tokio::test]
async fn hot_files_become_resident_and_serve_zero_copy_slices() {
    let client = ObjectStoreClient::in_memory("db").unwrap();
    let cache = TwoTierCache::new(CacheConfig {
        ring_blocks: 16,
        small_file_limit: BLOCK_SIZE,
        ..CacheConfig::default()
    });
    let data = pattern(3 * BLK + 5, 31);
    let f = put(&client, "seg/hot.bin", &data).await;
    let across = r(BLK - 9, BLK + 9);
    for _ in 0..2 * RESIDENT_AFTER_READS {
        cache.read_range(&client, &f, across.clone()).await.unwrap();
    }
    assert_eq!(
        cache.metrics().resident_files,
        0,
        "a file read only in part is never fetched whole"
    );
    cache
        .read_range(&client, &f, r(0, data.len()))
        .await
        .unwrap();
    for _ in 2..RESIDENT_AFTER_READS {
        cache.read_range(&client, &f, across.clone()).await.unwrap();
    }
    assert_eq!(cache.metrics().resident_files, 0);
    cache.read_range(&client, &f, across.clone()).await.unwrap();
    let m = cache.metrics();
    assert_eq!((m.resident_files, m.resident_bytes), (1, data.len() as u64));
    let a = cache.read_range(&client, &f, across.clone()).await.unwrap();
    let b = cache.read_range(&client, &f, across.clone()).await.unwrap();
    assert_eq!(a, data.slice(BLK - 9..BLK + 9));
    assert_eq!(a.as_ptr(), b.as_ptr(), "a cross-block range is not copied");
    client.delete(&f.path).await.unwrap();
    let far = cache
        .read_range(&client, &f, r(3 * BLK, 3 * BLK + 5))
        .await
        .unwrap();
    assert_eq!(far, data.slice(3 * BLK..3 * BLK + 5));
}

#[tokio::test]
async fn resident_tier_stays_within_its_budget() {
    let client = ObjectStoreClient::in_memory("db").unwrap();
    let size = 2 * BLK + 10;
    let budget = RESIDENT_FILE_DIVISOR * size as u64;
    let cache = TwoTierCache::new(CacheConfig {
        ring_blocks: 64,
        small_file_limit: BLOCK_SIZE,
        resident_bytes: budget,
        ..CacheConfig::default()
    });
    let mut files = Vec::new();
    for i in 0..6u8 {
        files.push(put(&client, &format!("seg/{i}.bin"), &pattern(size, i)).await);
    }
    let big = put(&client, "seg/big.bin", &pattern(size + 1, 9)).await;
    for f in files.iter().chain([&big]) {
        for _ in 0..RESIDENT_AFTER_READS {
            cache.read_range(&client, f, 0..f.size).await.unwrap();
        }
    }
    let m = cache.metrics();
    assert_eq!(m.resident_files, RESIDENT_FILE_DIVISOR);
    assert!(m.resident_bytes <= budget);
    cache.clear_ring();
    assert_eq!(cache.metrics().resident_files, 0);
}

#[tokio::test]
async fn cached_bytes_do_not_keep_the_downloaded_buffer_alive() {
    let holder = Sha256::digest(b"manifest");
    for case in ["whole file", "ranged get", "streamed file", "pinned file"] {
        let client = ObjectStoreClient::in_memory("db").unwrap();
        let cache = TwoTierCache::new(CacheConfig {
            small_file_limit: if case == "whole file" {
                BLOCK_SIZE * 8
            } else {
                0
            },
            ..CacheConfig::default()
        });
        let buffer = pattern(5 * BLK + 9, 3);
        let file = put(
            &client,
            "segments/0000000000000001/index/e1/x.nrmx",
            &buffer,
        )
        .await;
        assert!(!buffer.is_unique(), "the store serves this very buffer");
        let range = r(BLK, 3 * BLK);
        match case {
            "whole file" => drop(cache.read_file(&client, &file).await.unwrap()),
            "pinned file" => drop(cache.load_pinned(&client, holder, &file).await.unwrap()),
            _ => {
                if case == "ranged get" {
                    let digests = FileDigests::of_bytes(file.path.clone(), &buffer).blocks;
                    cache.pin_block_digests(holder, FileKey::of(&file), digests.into());
                }
                drop(
                    cache
                        .read_range(&client, &file, range.clone())
                        .await
                        .unwrap(),
                );
            }
        }
        client.delete(&file.path).await.unwrap();
        let cached = cache.lookup_range(&file, range).unwrap().unwrap();
        assert_eq!(cached, buffer.slice(BLK..3 * BLK), "{case}");
        assert!(
            buffer.is_unique(),
            "{case}: the cache still holds the buffer"
        );
    }
}
