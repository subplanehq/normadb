//! The optional disk-backed ring tier (spec 07 §6.2): admitted 1 MiB blocks
//! live in content-addressed files on local disk, verified on admission
//! and again on every read back.
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

use std::path::Path;

use bytes::Bytes;
use normadb_store::*;
use normadb_types::ErrorCode;

const MIB: usize = 1 << 20;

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
    TwoTierCache::try_new(CacheConfig {
        ring_blocks,
        small_file_limit,
        ring_dir: Some(dir.to_path_buf()),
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

    let data = pattern(2 * MIB + 17, 3);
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
        cache
            .read_range(&client, &f, mid.clone(), &Verification::FullFile)
            .await
            .unwrap(),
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
    drop(cache);
    assert!(
        block_files(&dir).is_empty(),
        "dropping the cache removes its files"
    );
    let stale = format!("{}.blk", normadb_types::Sha256::digest(b"stale"));
    std::fs::write(dir.join(&stale), b"stale").unwrap();
    let again = disk_cache(&dir, 3, 4 * BLOCK_SIZE);
    assert!(block_files(&dir).is_empty());
    assert!(dir.join("keep.txt").is_file());
    drop(again);
}

#[tokio::test]
async fn disk_ring_detects_tampering() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().to_path_buf();
    let client = ObjectStoreClient::in_memory("db").unwrap();
    let cache = disk_cache(&dir, 8, BLOCK_SIZE);
    let data = pattern(3 * MIB + 11, 7);
    let f = put(&client, "seg/big.bin", &data).await;
    let r1 = BLOCK_SIZE + 10..BLOCK_SIZE + 20;
    let got = cache
        .read_range(&client, &f, r1.clone(), &Verification::FullFile)
        .await
        .unwrap();
    assert_eq!(&got[..], &data[MIB + 10..MIB + 20]);
    let p = cache.ring_block_path(&key(&f, 1)).unwrap();

    let mut bytes = std::fs::read(&p).unwrap();
    bytes[3] ^= 0xFF;
    std::fs::write(&p, &bytes).unwrap();
    let e = cache
        .read_range(&client, &f, r1.clone(), &Verification::FullFile)
        .await
        .unwrap_err();
    assert_eq!(e.code(), ErrorCode::Corrupt);
    let e = cache.lookup_range(&f, r1.clone());
    assert!(
        matches!(e, Ok(None)),
        "the damaged block was dropped from the ring"
    );
    assert!(!p.exists(), "the damaged file is removed");
    let got = cache
        .read_range(&client, &f, r1.clone(), &Verification::FullFile)
        .await
        .unwrap();
    assert_eq!(&got[..], &data[MIB + 10..MIB + 20]);
    assert!(cache.ring_block_path(&key(&f, 1)).unwrap().is_file());

    let p = cache.ring_block_path(&key(&f, 1)).unwrap();
    std::fs::write(&p, &bytes[..100]).unwrap();
    let e = cache.lookup_range(&f, r1.clone()).unwrap_err();
    assert_eq!(e.code(), ErrorCode::Corrupt);

    cache
        .read_range(&client, &f, r1.clone(), &Verification::FullFile)
        .await
        .unwrap();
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
