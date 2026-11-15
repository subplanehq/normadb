//! Segment files uploaded from local files, part by part, without loading
//! them into memory (spec 02 §2.1).
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use std::io::Write;
use std::sync::Arc;

use bytes::Bytes;
use common::{count, flip, pattern, small_parts, FlakyMultipart, SEGMENT_FILE};
use normadb_store::*;
use normadb_types::{ErrorCode, Sha256};

fn local(bytes: &[u8]) -> Arc<std::fs::File> {
    let mut f = tempfile::tempfile().unwrap();
    f.write_all(bytes).unwrap();
    Arc::new(f)
}

async fn exercise_file_upload(c: ObjectStoreClient) {
    let c = c.with_multipart_config(small_parts(64, 100));
    let body = pattern(1050, 7);
    let sha = Sha256::digest(&body);
    assert!(c
        .put_immutable_large_file(SEGMENT_FILE, local(&body), 1050, sha)
        .await
        .unwrap());
    assert_eq!(c.get(SEGMENT_FILE).await.unwrap(), body);
    assert_eq!(c.digest_object(SEGMENT_FILE).await.unwrap(), (1050, sha));
    let rival = pattern(1050, 9);
    assert!(!c
        .put_immutable_large_file(SEGMENT_FILE, local(&rival), 1050, Sha256::digest(&rival))
        .await
        .unwrap());
    assert_eq!(c.get(SEGMENT_FILE).await.unwrap(), body);

    let other = "segments/00000000000000a1/index/e1/rows.nrmx";
    for (size, digest) in [(1049, sha), (1051, sha), (1050, Sha256::digest(b"x"))] {
        assert_eq!(
            c.put_immutable_large_file(other, local(&body), size, digest)
                .await
                .unwrap_err()
                .code(),
            ErrorCode::Corrupt
        );
    }
    assert_eq!(c.get_opt(other).await.unwrap(), None);
    assert_eq!(
        c.put_immutable_large_file(
            "manifests/00000000000000000001.json",
            local(&body),
            1050,
            sha
        )
        .await
        .unwrap_err()
        .code(),
        ErrorCode::InvalidRequest
    );
    assert!(c.list_multipart_uploads().await.unwrap().is_empty());

    let store = DatabaseStore::new(c.clone());
    for (path, len, seed) in [
        ("segments/00000000000000b2/canonical/nodes.parquet", 40, 1u8),
        (
            "segments/00000000000000b2/canonical/passages.parquet",
            530,
            2,
        ),
        (
            "segments/00000000000000b2/index/e1/vector.default.nrmx",
            1,
            3,
        ),
        ("segments/00000000000000b2/index/e1/lexical.body.nrmx", 0, 4),
    ] {
        let bytes = pattern(len, seed);
        let sha = Sha256::digest(&bytes);
        let size = bytes.len() as u64;
        let file = store
            .put_segment_file_from_file(path, local(&bytes), size, sha)
            .await
            .unwrap();
        assert_eq!(file, FileRef::of_bytes(path, &bytes));
        assert_eq!(store.read_file(&file).await.unwrap(), bytes);
        assert_eq!(
            store
                .put_segment_file_from_file(path, local(&bytes), size, sha)
                .await
                .unwrap(),
            file
        );
        let rival = pattern(len, seed.wrapping_add(100));
        if rival != bytes {
            assert_eq!(
                store
                    .put_segment_file_from_file(path, local(&rival), size, Sha256::digest(&rival))
                    .await
                    .unwrap_err()
                    .code(),
                ErrorCode::Conflict,
                "{path}"
            );
        }
        assert_eq!(
            store
                .put_segment_file_from_file(path, local(&bytes), size + 1, sha)
                .await
                .unwrap_err()
                .code(),
            ErrorCode::Corrupt,
            "{path}"
        );
    }
    assert!(c.list_multipart_uploads().await.unwrap().is_empty());
}

#[tokio::test]
async fn file_uploads_in_memory() {
    exercise_file_upload(ObjectStoreClient::in_memory("tenant/db").unwrap()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn file_uploads_on_local_fs() {
    let dir = tempfile::tempdir().unwrap();
    exercise_file_upload(ObjectStoreClient::local_fs(dir.path()).unwrap()).await;
    assert_eq!(
        std::fs::read(dir.path().join(SEGMENT_FILE)).unwrap(),
        pattern(1050, 7)
    );
}

#[tokio::test]
async fn file_uploads_through_a_journaled_backend() {
    let flaky = Arc::new(FlakyMultipart::default());
    exercise_file_upload(flaky.client("db")).await;
    assert!(count(&flaky.completed) >= 2);
    assert_eq!(count(&flaky.aborted), 0);
}

#[tokio::test]
async fn file_upload_equals_in_memory_upload() {
    let body = pattern(5000, 11);
    let sha = Sha256::digest(&body);
    let a = ObjectStoreClient::in_memory("a")
        .unwrap()
        .with_multipart_config(small_parts(16, 333));
    let b = ObjectStoreClient::in_memory("b")
        .unwrap()
        .with_multipart_config(small_parts(16, 333));
    assert!(a
        .put_immutable_large(SEGMENT_FILE, body.clone(), 5000, sha)
        .await
        .unwrap());
    assert!(b
        .put_immutable_large_file(SEGMENT_FILE, local(&body), 5000, sha)
        .await
        .unwrap());
    assert_eq!(
        a.get(SEGMENT_FILE).await.unwrap(),
        b.get(SEGMENT_FILE).await.unwrap()
    );
    assert_eq!(b.digest_object(SEGMENT_FILE).await.unwrap(), (5000, sha));
    assert_eq!(
        Bytes::from(body.to_vec()),
        b.get(SEGMENT_FILE).await.unwrap()
    );
}

#[tokio::test]
async fn failed_file_uploads_are_aborted() {
    let flaky = Arc::new(FlakyMultipart::default());
    let c = flaky
        .client("db")
        .with_multipart_config(small_parts(16, 64));
    let body = pattern(300, 4);
    let sha = Sha256::digest(&body);
    for flag in [&flaky.fail_parts, &flaky.fail_complete] {
        flip(flag, true);
        let e = c
            .put_immutable_large_file(SEGMENT_FILE, local(&body), 300, sha)
            .await
            .unwrap_err();
        assert_eq!(e.code(), ErrorCode::Unavailable);
        flip(flag, false);
        assert_eq!(c.get_opt(SEGMENT_FILE).await.unwrap(), None);
        assert!(c.list_multipart_uploads().await.unwrap().is_empty());
    }
    assert_eq!(count(&flaky.created), 2);
    assert_eq!(count(&flaky.aborted), 2);
    assert!(c
        .put_immutable_large_file(SEGMENT_FILE, local(&body), 300, sha)
        .await
        .unwrap());
    assert_eq!(c.get(SEGMENT_FILE).await.unwrap(), body);
}
