//! The object-store client: create-if-absent, ranges, listing, verification,
//! URL parsing (spec 02 §2).
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use std::sync::Arc;

use bytes::Bytes;
use common::{count, flip, pattern, small_parts, FlakyMultipart, SEGMENT_FILE};
use normadb_store::*;
use normadb_types::{ErrorCode, Sha256};

async fn exercise(c: &ObjectStoreClient) {
    assert!(is_missing_object(&c.get("a/x.bin").await.unwrap_err()));
    assert_eq!(c.get_opt("a/x.bin").await.unwrap(), None);
    assert!(c
        .put_if_absent("a/x.bin", Bytes::from_static(b"hello world"))
        .await
        .unwrap());
    assert!(!c
        .put_if_absent("a/x.bin", Bytes::from_static(b"other"))
        .await
        .unwrap());
    assert_eq!(&c.get("a/x.bin").await.unwrap()[..], b"hello world");
    assert_eq!(&c.get_range("a/x.bin", 6..11).await.unwrap()[..], b"world");
    assert!(c.get_range("a/x.bin", 3..3).await.unwrap().is_empty());
    let meta = c.head("a/x.bin").await.unwrap();
    assert_eq!(meta.size, 11);
    assert_eq!(meta.path, "a/x.bin");
    assert!(meta.last_modified.0 > 0);

    let sha = Sha256::digest(b"hello world");
    assert_eq!(
        &c.get_verified("a/x.bin", 11, sha).await.unwrap()[..],
        b"hello world"
    );
    let e = c
        .get_verified("a/x.bin", 11, Sha256::digest(b"x"))
        .await
        .unwrap_err();
    assert_eq!(e.code(), ErrorCode::Corrupt);
    let e = c.get_verified("a/x.bin", 12, sha).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::Corrupt);

    c.put_overwrite("_head.json", Bytes::from_static(b"{\"tx\":1}"))
        .await
        .unwrap();
    c.put_overwrite("_head.json", Bytes::from_static(b"{\"tx\":2}"))
        .await
        .unwrap();
    assert_eq!(&c.get("_head.json").await.unwrap()[..], b"{\"tx\":2}");

    for k in ["a/z.bin", "a/b/y.bin", "ab/q.bin"] {
        assert!(c.put_if_absent(k, Bytes::from_static(b"1")).await.unwrap());
    }
    let listed: Vec<String> = c
        .list_prefix("a")
        .await
        .unwrap()
        .into_iter()
        .map(|m| m.path)
        .collect();
    assert_eq!(listed, ["a/b/y.bin", "a/x.bin", "a/z.bin"]);
    let after: Vec<String> = c
        .list_prefix_after("a", "a/x.bin")
        .await
        .unwrap()
        .into_iter()
        .map(|m| m.path)
        .collect();
    assert_eq!(after, ["a/z.bin"]);
    let all = c.list_prefix("").await.unwrap();
    assert_eq!(all.len(), 5);
    assert!(all.windows(2).all(|w| w[0].path < w[1].path));

    c.delete("a/x.bin").await.unwrap();
    c.delete("a/x.bin").await.unwrap();
    assert!(is_missing_object(&c.get("a/x.bin").await.unwrap_err()));

    for bad in ["", "/a", "a/", "a//b", "../a", "a/./b", "a/../b"] {
        assert_eq!(
            c.get(bad).await.unwrap_err().code(),
            ErrorCode::InvalidRequest,
            "{bad:?}"
        );
    }
}

#[tokio::test]
async fn in_memory_backend() {
    exercise(&ObjectStoreClient::in_memory("tenant/db").unwrap()).await;
    exercise(&ObjectStoreClient::in_memory("").unwrap()).await;
}

#[tokio::test]
async fn local_fs_backend() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("nested/db");
    exercise(&ObjectStoreClient::local_fs(&root).unwrap()).await;
    assert!(root.join("_head.json").is_file());
    assert!(root.join("a/z.bin").is_file());
}

#[tokio::test]
async fn local_fs_remove_empty_dirs_prunes_only_empty_directories() {
    let dir = tempfile::tempdir().unwrap();
    let db_dir = dir.path().join("db");
    let c = ObjectStoreClient::local_fs(&db_dir).unwrap();
    assert!(c
        .put_if_absent("segments/a/canonical/x.parquet", Bytes::from_static(b"x"))
        .await
        .unwrap());
    assert!(c
        .put_if_absent("manifests/1.json", Bytes::from_static(b"m"))
        .await
        .unwrap());
    c.delete("segments/a/canonical/x.parquet").await.unwrap();
    assert!(
        db_dir.join("segments/a/canonical").is_dir(),
        "a generic delete leaves directories alone"
    );
    c.remove_empty_dirs().await.unwrap();
    assert!(!db_dir.join("segments").exists());
    assert!(db_dir.join("manifests/1.json").is_file());
    assert!(db_dir.is_dir(), "a non-empty root survives");
    c.delete("manifests/1.json").await.unwrap();
    c.remove_empty_dirs().await.unwrap();
    assert!(!db_dir.exists(), "an empty database root is pruned");
    assert!(dir.path().is_dir(), "the parent store root remains");
    c.remove_empty_dirs().await.unwrap();
    let recreated = ObjectStoreClient::local_fs(&db_dir).unwrap();
    assert!(recreated
        .put_if_absent("segments/a/canonical/x.parquet", Bytes::from_static(b"y"))
        .await
        .unwrap());
    assert!(db_dir.join("segments/a/canonical/x.parquet").is_file());
}

#[tokio::test]
async fn remote_remove_empty_dirs_is_a_no_op() {
    let c = ObjectStoreClient::in_memory("db").unwrap();
    assert!(c
        .put_if_absent("segments/a/x.parquet", Bytes::from_static(b"x"))
        .await
        .unwrap());
    c.remove_empty_dirs().await.unwrap();
    assert_eq!(&c.get("segments/a/x.parquet").await.unwrap()[..], b"x");
}

/// Many racers creating one key through separate clients on one directory:
/// exactly one wins and the stored bytes are the winner's, complete.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn local_fs_create_if_absent_is_atomic() {
    let dir = tempfile::tempdir().unwrap();
    for round in 0..5 {
        let key = format!("race/{round}.bin");
        let mut tasks = Vec::new();
        for i in 0..32u8 {
            let c = ObjectStoreClient::local_fs(dir.path()).unwrap();
            let key = key.clone();
            tasks.push(tokio::spawn(async move {
                let body = Bytes::from(vec![i; 256 * 1024]);
                (i, c.put_if_absent(&key, body).await.unwrap())
            }));
        }
        let mut winners = Vec::new();
        for t in tasks {
            let (i, won) = t.await.unwrap();
            if won {
                winners.push(i);
            }
        }
        assert_eq!(winners.len(), 1, "round {round}: winners {winners:?}");
        let c = ObjectStoreClient::local_fs(dir.path()).unwrap();
        let stored = c.get(&key).await.unwrap();
        assert_eq!(stored.len(), 256 * 1024);
        assert!(stored.iter().all(|&b| b == winners[0]));
    }
    let c = ObjectStoreClient::local_fs(dir.path()).unwrap();
    assert_eq!(c.list_prefix("race").await.unwrap().len(), 5);
}

#[tokio::test]
async fn from_url_schemes() {
    let c = ObjectStoreClient::from_url("memory:///tenant/db").unwrap();
    assert_eq!(c.prefix().as_ref(), "tenant/db");
    exercise(&c).await;

    let dir = tempfile::tempdir().unwrap();
    let url = url::Url::from_directory_path(dir.path().join("db")).unwrap();
    let c = ObjectStoreClient::from_url(url.as_str()).unwrap();
    assert!(c
        .put_if_absent("k.bin", Bytes::from_static(b"1"))
        .await
        .unwrap());
    assert!(dir.path().join("db/k.bin").is_file());

    for bad in ["not a url", "ftp://host/x", "gopher://x"] {
        let e = ObjectStoreClient::from_url(bad).unwrap_err();
        assert_eq!(e.code(), ErrorCode::InvalidRequest, "{bad}");
    }
}

#[test]
fn from_url_s3_configures_without_io() {
    match ObjectStoreClient::from_url("s3://bucket/tenant/db") {
        Ok(c) => assert_eq!(c.prefix().as_ref(), "tenant/db"),
        Err(e) => assert_eq!(e.code(), ErrorCode::InvalidRequest, "{e}"),
    }
}

#[tokio::test]
async fn shared_backend_with_prefixes_is_isolated() {
    let store: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let a = ObjectStoreClient::new(Arc::clone(&store), "a".into());
    let b = ObjectStoreClient::new(store, "b".into());
    assert!(a
        .put_if_absent("k", Bytes::from_static(b"a"))
        .await
        .unwrap());
    assert!(b
        .put_if_absent("k", Bytes::from_static(b"b"))
        .await
        .unwrap());
    assert_eq!(&a.get("k").await.unwrap()[..], b"a");
    assert_eq!(b.list_prefix("").await.unwrap().len(), 1);
}

async fn exercise_large(c: ObjectStoreClient) {
    let c = c.with_multipart_config(small_parts(64, 100));
    let body = pattern(1050, 7);
    let sha = Sha256::digest(&body);
    assert!(c
        .put_immutable_large(SEGMENT_FILE, body.clone(), 1050, sha)
        .await
        .unwrap());
    assert_eq!(c.get(SEGMENT_FILE).await.unwrap(), body);
    assert_eq!(c.head(SEGMENT_FILE).await.unwrap().size, 1050);

    let rival = pattern(1050, 9);
    let rival_sha = Sha256::digest(&rival);
    assert!(!c
        .put_immutable_large(SEGMENT_FILE, rival, 1050, rival_sha)
        .await
        .unwrap());
    assert_eq!(c.get(SEGMENT_FILE).await.unwrap(), body);

    let sidecar = "segments/00000000000000a1/index/e1/rows.nrmx";
    for (size, digest) in [(1049, sha), (1050, Sha256::digest(b"x"))] {
        assert_eq!(
            c.put_immutable_large(sidecar, body.clone(), size, digest)
                .await
                .unwrap_err()
                .code(),
            ErrorCode::Corrupt
        );
    }
    assert_eq!(c.get_opt(sidecar).await.unwrap(), None);

    let pack = layout::pack_path(&Sha256::digest(b"pack"));
    for key in [
        "manifests/00000000000000000001.json",
        layout::MARKER,
        layout::HEAD,
        "pins/audit.json",
        "gc/00000000000000000001.json",
        "patches/00000000000000a1/00000000000000000002.nrmx",
        pack.as_str(),
    ] {
        assert_eq!(
            c.put_immutable_large(key, body.clone(), 1050, sha)
                .await
                .unwrap_err()
                .code(),
            ErrorCode::InvalidRequest,
            "{key}"
        );
        assert_eq!(c.get_opt(key).await.unwrap(), None, "{key}");
    }
    assert!(c.list_multipart_uploads().await.unwrap().is_empty());

    let store = DatabaseStore::new(c.clone());
    let small = pattern(40, 1);
    let small_ref = store
        .put_segment_file(
            "segments/00000000000000b2/canonical/nodes.parquet",
            small.clone(),
        )
        .await
        .unwrap();
    assert_eq!(small_ref, FileRef::of_bytes(small_ref.path.clone(), &small));
    let big = pattern(530, 2);
    let big_path = "segments/00000000000000b2/canonical/passages.parquet";
    let big_ref = store.put_segment_file(big_path, big.clone()).await.unwrap();
    assert_eq!(big_ref, FileRef::of_bytes(big_path, &big));
    assert_eq!(store.read_file(&big_ref).await.unwrap(), big);
    assert_eq!(
        store.put_segment_file(big_path, big.clone()).await.unwrap(),
        big_ref
    );
    assert_eq!(
        store
            .put_segment_file(big_path, pattern(530, 3))
            .await
            .unwrap_err()
            .code(),
        ErrorCode::Conflict
    );
    assert!(c.list_multipart_uploads().await.unwrap().is_empty());
}

#[tokio::test]
async fn large_segment_files_in_memory() {
    let c = ObjectStoreClient::in_memory("tenant/db").unwrap();
    assert!(c.tracks_multipart_uploads());
    exercise_large(c).await;
}

#[tokio::test]
async fn large_segment_files_on_local_fs() {
    let dir = tempfile::tempdir().unwrap();
    let c = ObjectStoreClient::local_fs(dir.path()).unwrap();
    assert!(!c.tracks_multipart_uploads());
    exercise_large(c).await;
    assert_eq!(
        std::fs::read(dir.path().join(SEGMENT_FILE)).unwrap(),
        pattern(1050, 7)
    );
}

#[tokio::test]
async fn large_segment_files_through_a_journaled_backend() {
    let flaky = Arc::new(FlakyMultipart::default());
    exercise_large(flaky.client("db")).await;
    assert_eq!(count(&flaky.created), 2);
    assert_eq!(count(&flaky.completed), 2);
    assert_eq!(count(&flaky.aborted), 0);
}

#[tokio::test]
async fn failed_multipart_uploads_are_aborted() {
    let flaky = Arc::new(FlakyMultipart::default());
    let c = flaky
        .client("db")
        .with_multipart_config(small_parts(16, 64));
    let body = pattern(300, 4);
    let sha = Sha256::digest(&body);

    for flag in [&flaky.fail_parts, &flaky.fail_complete] {
        flip(flag, true);
        let e = c
            .put_immutable_large(SEGMENT_FILE, body.clone(), 300, sha)
            .await
            .unwrap_err();
        assert_eq!(e.code(), ErrorCode::Unavailable);
        flip(flag, false);
        assert_eq!(c.get_opt(SEGMENT_FILE).await.unwrap(), None);
        assert!(c.list_multipart_uploads().await.unwrap().is_empty());
    }
    assert_eq!(count(&flaky.created), 2);
    assert_eq!(count(&flaky.aborted), 2);
    assert_eq!(count(&flaky.completed), 0);

    flip(&flaky.fail_complete, true);
    flip(&flaky.fail_abort, true);
    assert!(c
        .put_immutable_large(SEGMENT_FILE, body.clone(), 300, sha)
        .await
        .is_err());
    let orphans = c.list_multipart_uploads().await.unwrap();
    assert_eq!(orphans.len(), 1);
    assert_eq!(orphans[0].record.path, SEGMENT_FILE);
    assert_eq!(orphans[0].record.format, MULTIPART_RECORD_FORMAT);
    assert!(orphans[0].record_key.starts_with("multipart/"));
    let e = c.abort_multipart_upload(&orphans[0]).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::Unavailable);
    assert_eq!(e.rule(), None, "a failed abort is transient: {e:?}");
    assert_eq!(c.list_multipart_uploads().await.unwrap(), orphans);

    flip(&flaky.fail_complete, false);
    flip(&flaky.fail_abort, false);
    c.abort_multipart_upload(&orphans[0]).await.unwrap();
    assert!(c.list_multipart_uploads().await.unwrap().is_empty());
    assert_eq!(count(&flaky.aborted), 3);

    assert!(c
        .put_immutable_large(SEGMENT_FILE, body.clone(), 300, sha)
        .await
        .unwrap());
    assert_eq!(c.get(SEGMENT_FILE).await.unwrap(), body);
}

#[tokio::test]
async fn a_plain_backend_can_neither_abort_nor_run_multipart_uploads() {
    let flaky = Arc::new(FlakyMultipart::default());
    let journaled = flaky
        .client("db")
        .with_multipart_config(small_parts(16, 64));
    flip(&flaky.fail_complete, true);
    flip(&flaky.fail_abort, true);
    let body = pattern(100, 5);
    assert!(journaled
        .put_immutable_large(SEGMENT_FILE, body.clone(), 100, Sha256::digest(&body))
        .await
        .is_err());
    let store: Arc<dyn object_store::ObjectStore> =
        Arc::clone(&flaky.inner) as Arc<dyn object_store::ObjectStore>;
    let plain = ObjectStoreClient::new(store, "db".into());
    let orphans = plain.list_multipart_uploads().await.unwrap();
    assert_eq!(orphans.len(), 1);
    let e = plain.abort_multipart_upload(&orphans[0]).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::Unavailable);
    assert_eq!(e.rule(), Some(UNSUPPORTED_STORE_RULE));
    assert_eq!(plain.list_multipart_uploads().await.unwrap(), orphans);
    let e = plain
        .put_immutable_large(SEGMENT_FILE, body.clone(), 100, Sha256::digest(&body))
        .await
        .unwrap_err();
    assert_eq!(e.rule(), Some(UNSUPPORTED_STORE_RULE));
}

#[cfg(feature = "request-counts")]
#[tokio::test]
async fn a_fault_hook_fails_loses_and_delays_requests_until_cleared() {
    let (c, counts) = ObjectStoreClient::in_memory("db").unwrap().counted();
    for name in ["a/1", "a/2", "a/3"] {
        c.put_overwrite(name, Bytes::from_static(b"x"))
            .await
            .unwrap();
    }
    let hook: Arc<FaultHook> = Arc::new(|kind, path: &str| match (kind, path) {
        (RequestKind::Get, p) if p.ends_with("a/1") => Some(Fault::Fail),
        (RequestKind::Put, p) if p.ends_with("b/lost") => Some(Fault::LoseResponse),
        (RequestKind::Put, p) if p.ends_with("b/failed") => Some(Fault::Fail),
        (RequestKind::List, _) => Some(Fault::LoseResponse),
        (RequestKind::Head | RequestKind::Delete, _) => Some(Fault::Delay(3)),
        _ => None,
    });
    counts.set_faults(Some(hook));
    let failed = c.get("a/1").await.unwrap_err();
    assert_eq!(failed.code(), ErrorCode::Unavailable);
    assert_eq!(&c.get("a/2").await.unwrap()[..], b"x");
    let lost = c.put_overwrite("b/lost", Bytes::from_static(b"y")).await;
    assert_eq!(lost.unwrap_err().code(), ErrorCode::Unavailable);
    let refused = c.put_overwrite("b/failed", Bytes::from_static(b"z")).await;
    assert_eq!(refused.unwrap_err().code(), ErrorCode::Unavailable);
    assert_eq!(
        c.list_prefix("a/").await.unwrap_err().code(),
        ErrorCode::Unavailable
    );
    assert_eq!(c.head("a/3").await.unwrap().size, 1);
    c.delete("a/3").await.unwrap();
    counts.set_faults(None);
    assert_eq!(&c.get("b/lost").await.unwrap()[..], b"y");
    assert!(is_missing_object(&c.get("b/failed").await.unwrap_err()));
    let listed: Vec<String> = c
        .list_prefix("a/")
        .await
        .unwrap()
        .into_iter()
        .map(|m| m.path)
        .collect();
    assert_eq!(listed, ["a/1", "a/2"]);
}
