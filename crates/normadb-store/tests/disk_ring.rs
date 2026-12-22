//! The optional disk-backed ring tier (spec 07 §6.2): admitted blocks live
//! in content-addressed files on local disk, verified on admission and
//! again when promoted back to the RAM tier above it, and adopted again by
//! the next cache opened on the directory.
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

use std::path::Path;

use bytes::Bytes;
use normadb_store::*;
use normadb_types::ErrorCode;

const BLK: usize = 256 * 1024;

fn pattern(len: usize, seed: u8) -> Bytes {
    Bytes::from(
        (0..len)
            .map(|i| u8::try_from((i * 31 + usize::from(seed)) % 251).unwrap())
            .collect::<Vec<u8>>(),
    )
}

async fn put(client: &ObjectStoreClient, path: &str, bytes: &Bytes) -> FileRef {
    assert!(client.put_if_absent(path, bytes.clone()).await.unwrap());
    FileRef::of_bytes(path, bytes)
}

fn disk_cache(dir: &Path, ring_blocks: usize, small_file_limit: u64) -> TwoTierCache {
    disk_cache_with_ram(dir, ring_blocks, small_file_limit, DEFAULT_RAM_BLOCKS)
}

fn disk_cache_with_ram(
    dir: &Path,
    ring_blocks: usize,
    small_file_limit: u64,
    ram_blocks: usize,
) -> TwoTierCache {
    TwoTierCache::try_new(CacheConfig {
        ring_blocks,
        small_file_limit,
        ring_dir: Some(dir.to_path_buf()),
        ram_blocks,
        resident_bytes: 0,
    })
    .unwrap()
}

fn block_files(dir: &Path) -> Vec<String> {
    let mut v: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .filter(|n| n.ends_with(".blk"))
        .collect();
    v.sort();
    v
}

fn key(f: &FileRef, block: u64) -> BlockKey {
    BlockKey {
        file: FileKey::of(f),
        block,
    }
}

#[tokio::test]
async fn disk_ring_admits_and_hits_from_local_files() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("ring");
    let client = ObjectStoreClient::in_memory("db").unwrap();
    let cache = disk_cache(&dir, 8, 4 * BLOCK_SIZE);
    assert!(dir.is_dir(), "the ring directory is created");
    assert_eq!(cache.ring_dir(), Some(dir.as_path()));

    let data = pattern(2 * BLK + 17, 3);
    let f = put(&client, "seg/a.bin", &data).await;
    assert_eq!(cache.read_file(&client, &f).await.unwrap(), data);
    let m = cache.metrics();
    assert_eq!((m.ring_blocks, m.misses, m.hits), (3, 1, 0));
    assert_eq!(m.ring_bytes, data.len() as u64);
    let files = block_files(&dir);
    assert_eq!(files.len(), 3);
    let digests = cache.block_digests(&FileKey::of(&f)).unwrap();
    for (i, d) in digests.iter().enumerate() {
        let p = cache.ring_block_path(&key(&f, i as u64)).unwrap();
        assert_eq!(p, dir.join(format!("{d}.blk")));
        let on_disk = std::fs::read(&p).unwrap();
        assert_eq!(normadb_types::Sha256::digest(&on_disk), *d);
    }

    client.delete(&f.path).await.unwrap();
    assert_eq!(cache.read_file(&client, &f).await.unwrap(), data);
    let mid = BLOCK_SIZE - 5..BLOCK_SIZE + 9;
    assert_eq!(
        cache.read_range(&client, &f, mid.clone()).await.unwrap(),
        data.slice(usize::try_from(mid.start).unwrap()..usize::try_from(mid.end).unwrap())
    );
    assert_eq!(cache.metrics().hits, 2);
    assert_eq!(cache.metrics().misses, 1);

    let twin = put(&client, "seg/twin.bin", &data).await;
    cache.read_file(&client, &twin).await.unwrap();
    assert_eq!(cache.metrics().ring_blocks, 6);
    assert_eq!(block_files(&dir).len(), 3);

    cache.clear_ring();
    assert!(block_files(&dir).is_empty());
    assert_eq!(cache.metrics().ring_blocks, 0);
}

#[tokio::test]
async fn disk_ring_clock_eviction_deletes_files() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().to_path_buf();
    let client = ObjectStoreClient::in_memory("db").unwrap();
    let cache = disk_cache(&dir, 3, 4 * BLOCK_SIZE);
    let mut files = Vec::new();
    for (i, name) in ["a", "b", "c", "d", "e"].iter().enumerate() {
        let data = pattern(100 + i, u8::try_from(i).unwrap());
        files.push(put(&client, &format!("blocks/{name}.bin"), &data).await);
    }
    for f in &files[..3] {
        cache.read_file(&client, f).await.unwrap();
    }
    assert_eq!(block_files(&dir).len(), 3);
    cache.read_file(&client, &files[0]).await.unwrap();
    let b_path = cache.ring_block_path(&key(&files[1], 0)).unwrap();
    assert!(b_path.is_file());
    cache.read_file(&client, &files[3]).await.unwrap();
    assert!(!cache.ring_contains(&key(&files[1], 0)));
    assert!(!b_path.exists(), "the evicted block's file is deleted");
    let c_path = cache.ring_block_path(&key(&files[2], 0)).unwrap();
    cache.read_file(&client, &files[4]).await.unwrap();
    assert!(!c_path.exists());
    assert!(cache.ring_contains(&key(&files[0], 0)));
    let m = cache.metrics();
    assert_eq!((m.ring_blocks, m.evictions), (3, 2));
    assert_eq!(m.ring_bytes, 100 + 103 + 104);
    assert_eq!(block_files(&dir).len(), 3, "disk use stays bounded");

    std::fs::write(dir.join("keep.txt"), b"x").unwrap();
    std::fs::write(dir.join(format!("{}.1.2.tmp", files[0].sha256)), b"t").unwrap();
    let kept = block_files(&dir);
    drop(cache);
    assert_eq!(
        block_files(&dir),
        kept,
        "dropping the cache keeps its files"
    );
    let stale = format!("{}.blk", normadb_types::Sha256::digest(b"stale"));
    std::fs::write(dir.join(&stale), b"stale").unwrap();
    let again = disk_cache(&dir, 3, 4 * BLOCK_SIZE);
    assert_eq!(
        block_files(&dir).len(),
        3,
        "orphans never exceed the capacity"
    );
    assert!(dir.join("keep.txt").is_file());
    assert!(
        std::fs::read_dir(&dir).unwrap().all(|e| !e
            .unwrap()
            .file_name()
            .to_string_lossy()
            .ends_with(".tmp")),
        "temporary files are removed"
    );
    again.clear_ring();
    assert!(block_files(&dir).is_empty(), "clearing removes orphans too");
}

#[tokio::test]
async fn a_restarted_cache_adopts_block_files_by_persisted_digest() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().to_path_buf();
    let client = ObjectStoreClient::in_memory("db").unwrap();
    let data = pattern(3 * BLK + 11, 9);
    let f = put(
        &client,
        "segments/0000000000000001/canonical/t.parquet",
        &data,
    )
    .await;
    let digests: std::sync::Arc<[normadb_types::Sha256]> =
        FileDigests::of_bytes(f.path.clone(), &data).blocks.into();
    let holder = normadb_types::Sha256::digest(b"manifest");
    let range = BLK as u64 - 3..BLK as u64 + 3;

    let cache = disk_cache(&dir, 8, BLOCK_SIZE);
    cache.pin_block_digests(holder, FileKey::of(&f), digests.clone());
    cache.read_range(&client, &f, range.clone()).await.unwrap();
    assert_eq!(block_files(&dir).len(), 2, "only the two covering blocks");
    drop(cache);

    client.delete(&f.path).await.unwrap();
    let restarted = disk_cache(&dir, 8, BLOCK_SIZE);
    restarted.pin_block_digests(holder, FileKey::of(&f), digests);
    let got = restarted
        .read_range(&client, &f, range.clone())
        .await
        .unwrap();
    assert_eq!(
        got,
        data.slice(BLK - 3..BLK + 3),
        "served from adopted files"
    );
    assert_eq!(restarted.metrics().ring_blocks, 2);
    let far = 3 * BLK as u64..3 * BLK as u64 + 1;
    assert!(
        restarted.read_range(&client, &f, far).await.is_err(),
        "a block never cached needs the store"
    );
}

#[tokio::test]
async fn a_damaged_orphan_block_file_is_replaced_by_the_fetched_bytes() {
    let client = ObjectStoreClient::in_memory("db").unwrap();
    let data = pattern(3 * BLK + 11, 9);
    let path = "segments/0000000000000001/canonical/t.parquet";
    let f = put(&client, path, &data).await;
    let digests: std::sync::Arc<[normadb_types::Sha256]> =
        FileDigests::of_bytes(f.path.clone(), &data).blocks.into();
    let holder = normadb_types::Sha256::digest(b"manifest");
    let damages: [fn(&mut Vec<u8>); 3] = [|b| b.truncate(100), Vec::clear, |b| b.fill(0)];
    for damage in damages {
        for by_digest in [true, false] {
            let tmp = tempfile::tempdir().unwrap();
            let open = || {
                let cache = disk_cache_with_ram(tmp.path(), 8, 4 * BLOCK_SIZE, 0);
                if by_digest {
                    cache.pin_block_digests(holder, FileKey::of(&f), digests.clone());
                }
                cache
            };
            let range = BLOCK_SIZE + 10..BLOCK_SIZE + 20;
            let want = data.slice(BLK + 10..BLK + 20);
            let cache = open();
            cache.read_range(&client, &f, range.clone()).await.unwrap();
            let file = cache.ring_block_path(&key(&f, 1)).unwrap();
            drop(cache);
            let mut bytes = std::fs::read(&file).unwrap();
            damage(&mut bytes);
            std::fs::write(&file, &bytes).unwrap();

            let cache = open();
            for _ in 0..2 {
                let got = cache.read_range(&client, &f, range.clone()).await;
                assert_eq!(got.unwrap(), want, "by digest: {by_digest}");
            }
            assert_eq!(std::fs::read(&file).unwrap(), data.slice(BLK..2 * BLK));
        }
    }
}

#[tokio::test]
async fn disk_ring_without_a_ram_tier_detects_tampering_on_every_hit() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().to_path_buf();
    let client = ObjectStoreClient::in_memory("db").unwrap();
    let cache = disk_cache_with_ram(&dir, 8, BLOCK_SIZE, 0);
    let data = pattern(3 * BLK + 11, 7);
    let f = put(&client, "seg/big.bin", &data).await;
    let r1 = BLOCK_SIZE + 10..BLOCK_SIZE + 20;
    let got = cache.read_range(&client, &f, r1.clone()).await.unwrap();
    assert_eq!(&got[..], &data[BLK + 10..BLK + 20]);
    let p = cache.ring_block_path(&key(&f, 1)).unwrap();

    let mut bytes = std::fs::read(&p).unwrap();
    bytes[3] ^= 0xFF;
    std::fs::write(&p, &bytes).unwrap();
    let e = cache.read_range(&client, &f, r1.clone()).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::Corrupt);
    let e = cache.lookup_range(&f, r1.clone());
    assert!(
        matches!(e, Ok(None)),
        "the damaged block was dropped from the ring"
    );
    assert!(!p.exists(), "the damaged file is removed");
    let got = cache.read_range(&client, &f, r1.clone()).await.unwrap();
    assert_eq!(&got[..], &data[BLK + 10..BLK + 20]);
    assert!(cache.ring_block_path(&key(&f, 1)).unwrap().is_file());

    let p = cache.ring_block_path(&key(&f, 1)).unwrap();
    std::fs::write(&p, &bytes[..100]).unwrap();
    let e = cache.lookup_range(&f, r1.clone()).unwrap_err();
    assert_eq!(e.code(), ErrorCode::Corrupt);

    cache.read_range(&client, &f, r1.clone()).await.unwrap();
    std::fs::remove_file(cache.ring_block_path(&key(&f, 1)).unwrap()).unwrap();
    assert!(matches!(cache.lookup_range(&f, r1.clone()), Ok(None)));

    let other = pattern(2000, 9);
    let fo = FileRef::of_bytes("seg/other.bin", &other);
    assert!(client
        .put_if_absent(
            "seg/other.bin",
            Bytes::from_static(b"not the recorded bytes")
        )
        .await
        .unwrap());
    let before = block_files(&dir).len();
    assert!(cache.read_file(&client, &fo).await.is_err());
    assert_eq!(block_files(&dir).len(), before);
}

#[tokio::test]
async fn in_memory_ring_is_the_default() {
    let cache = TwoTierCache::new(CacheConfig::default());
    assert!(cache.ring_dir().is_none());
    assert!(CacheConfig::default().ring_dir.is_none());
    let client = ObjectStoreClient::in_memory("db").unwrap();
    let data = pattern(500, 1);
    let f = put(&client, "x.bin", &data).await;
    cache.read_file(&client, &f).await.unwrap();
    assert!(cache.ring_contains(&key(&f, 0)));
    assert!(cache.ring_block_path(&key(&f, 0)).is_none());
}

#[tokio::test]
async fn ram_tier_reads_and_hashes_each_disk_block_once() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().to_path_buf();
    let client = ObjectStoreClient::in_memory("db").unwrap();
    let data = pattern(4 * BLK + 11, 5);
    let f = put(&client, "segments/0000000000000001/vector.bin", &data).await;
    let digests: std::sync::Arc<[normadb_types::Sha256]> =
        FileDigests::of_bytes(f.path.clone(), &data).blocks.into();
    let holder = normadb_types::Sha256::digest(b"manifest");
    let across = BLK as u64 - 7..BLK as u64 + 7;
    let want = data.slice(BLK - 7..BLK + 7);

    let cache = disk_cache_with_ram(&dir, 8, BLOCK_SIZE, 2);
    cache.pin_block_digests(holder, FileKey::of(&f), digests.clone());
    assert_eq!(
        cache.read_range(&client, &f, across.clone()).await.unwrap(),
        want
    );
    let later = 3 * BLK as u64 - 7..3 * BLK as u64 + 7;
    cache.read_range(&client, &f, later).await.unwrap();
    let m = cache.metrics();
    assert_eq!((m.ring_blocks, m.ram_blocks, m.disk_reads), (4, 2, 0));
    for _ in 0..10 {
        assert_eq!(
            cache.read_range(&client, &f, across.clone()).await.unwrap(),
            want
        );
    }
    assert_eq!(
        cache.metrics().disk_reads,
        2,
        "one read and one hash per promoted block, not per hit"
    );
    drop(cache);

    let restarted = disk_cache(&dir, 8, BLOCK_SIZE);
    restarted.pin_block_digests(holder, FileKey::of(&f), digests);
    for _ in 0..10 {
        assert_eq!(
            restarted
                .read_range(&client, &f, across.clone())
                .await
                .unwrap(),
            want
        );
    }
    let m = restarted.metrics();
    assert_eq!(m.disk_reads, 2, "adopted files are read and hashed once");
    assert_eq!(m.misses, 1, "nothing is fetched from the store");
}

#[tokio::test]
async fn tampered_block_file_is_rejected_at_promotion() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().to_path_buf();
    let client = ObjectStoreClient::in_memory("db").unwrap();
    let cache = disk_cache_with_ram(&dir, 8, BLOCK_SIZE, 1);
    let data = pattern(3 * BLK + 11, 8);
    let f = put(&client, "seg/tamper.bin", &data).await;
    let r1 = BLOCK_SIZE + 10..BLOCK_SIZE + 20;
    let r2 = 2 * BLOCK_SIZE + 10..2 * BLOCK_SIZE + 20;
    cache.read_range(&client, &f, r1.clone()).await.unwrap();
    cache.read_range(&client, &f, r2).await.unwrap();
    assert_eq!(cache.metrics().ram_blocks, 1, "block 1 left the RAM tier");
    let p = cache.ring_block_path(&key(&f, 1)).unwrap();
    let mut bytes = std::fs::read(&p).unwrap();
    bytes[5] ^= 0x55;
    std::fs::write(&p, &bytes).unwrap();

    let e = cache.read_range(&client, &f, r1.clone()).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::Corrupt);
    assert_eq!(cache.metrics().disk_reads, 1);
    assert!(!cache.ring_contains(&key(&f, 1)), "the block is dropped");
    assert!(!p.exists(), "the damaged file is removed");
    let got = cache.read_range(&client, &f, r1.clone()).await.unwrap();
    assert_eq!(&got[..], &data[BLK + 10..BLK + 20]);
    cache.read_range(&client, &f, r1).await.unwrap();
    assert_eq!(
        cache.metrics().disk_reads,
        1,
        "the refetched block is in RAM"
    );
}
