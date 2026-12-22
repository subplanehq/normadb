//! `repair_patches`: a corrupt state patch that `verify` reports is rebuilt
//! from canonical rows and published by a new commit, never in place.

mod common;

use bytes::Bytes;
use common::*;
use normadb_maint::{repair_patches, verify, VerifyCheck};
use normadb_sidecar::{NrmxReader, NrmxWriter};
use normadb_types::ErrorCode;

#[tokio::test(flavor = "multi_thread")]
async fn a_corrupt_patch_is_reported_then_repaired_by_a_new_commit() {
    let db = db(LEGAL).await;
    let uris = rich_dataset(&db).await;
    let head = db.head().await;
    assert!(head.wal.is_empty());
    assert!(verify(&db.store, &VerifyCheck::ALL).await.unwrap().passed);
    let clean = repair_patches(&db.c).await.unwrap();
    assert!(clean.repaired.is_empty() && clean.manifest_sha256.is_none());
    assert_eq!(clean.tx, head.tx);
    let before = read_fingerprint(&fresh_engine(&db), &uris).await;

    let seg = head.segments.iter().find(|s| s.patch.is_some()).unwrap();
    let target = seg.patch.clone().unwrap();
    let mut bytes = db.store.client().get(&target.path).await.unwrap().to_vec();
    let mid = bytes.len() / 2;
    bytes[mid] ^= 0xFF;
    let corrupt = Bytes::from(bytes);
    db.store
        .client()
        .put_overwrite(&target.path, corrupt.clone())
        .await
        .unwrap();
    let r = verify(&db.store, &[VerifyCheck::Rebuild]).await.unwrap();
    assert!(!r.passed);
    assert!(r
        .check(VerifyCheck::Rebuild)
        .unwrap()
        .issues
        .iter()
        .any(|i| i.rule == "patch" && i.target.as_deref() == Some(target.path.as_str())));
    assert_eq!(
        db.store.client().get(&target.path).await.unwrap(),
        corrupt,
        "verify never repairs"
    );

    let out = repair_patches(&db.c).await.unwrap();
    assert_eq!(out.repaired, vec![seg.id]);
    assert!(out.manifest_sha256.is_some());
    let after = db.head().await;
    assert_eq!(after.tx, out.tx);
    assert!(after.tx > head.tx);
    let fixed = after.segment(seg.id).unwrap().patch.clone().unwrap();
    assert_ne!(fixed.path, target.path, "a new file, never an overwrite");
    assert_eq!(fixed.tx, after.tx);
    assert_eq!(
        db.store.client().get(&target.path).await.unwrap(),
        corrupt,
        "the old patch file is left to GC"
    );
    for s in &head.segments {
        if s.id != seg.id {
            assert_eq!(after.segment(s.id).unwrap().patch, s.patch);
        }
        assert_eq!(after.segment(s.id).unwrap().index, s.index);
    }
    let r = verify(&db.store, &VerifyCheck::ALL).await.unwrap();
    assert!(r.passed, "{r:#?}");
    assert_eq!(read_fingerprint(&fresh_engine(&db), &uris).await, before);
    let again = repair_patches(&db.c).await.unwrap();
    assert!(again.repaired.is_empty() && again.manifest_sha256.is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_missing_patch_record_is_repaired() {
    let db = db(LEGAL).await;
    let uris = rich_dataset(&db).await;
    let before = read_fingerprint(&fresh_engine(&db), &uris).await;
    let head = db.head().await;
    let seg = head.segments.iter().find(|s| s.patch.is_some()).unwrap();
    db.store
        .client()
        .delete(&seg.patch.as_ref().unwrap().path)
        .await
        .unwrap();
    assert!(
        !verify(&db.store, &[VerifyCheck::Rebuild])
            .await
            .unwrap()
            .passed
    );
    let out = repair_patches(&db.c).await.unwrap();
    assert_eq!(out.repaired, vec![seg.id]);
    assert!(verify(&db.store, &VerifyCheck::ALL).await.unwrap().passed);
    assert_eq!(read_fingerprint(&fresh_engine(&db), &uris).await, before);
}

#[tokio::test(flavor = "multi_thread")]
async fn rows_sidecars_with_unsorted_edge_ids_are_corrupt_before_any_lookup() {
    let db = db(LEGAL).await;
    rich_dataset(&db).await;
    let head = db.head().await;
    for damaged in ["eid", "eck"] {
        let mut files = Vec::new();
        for seg in &head.segments {
            let f = seg.index.iter().find(|f| f.name == "rows").unwrap();
            let bytes = db.store.client().get(&f.path).await.unwrap();
            let r = NrmxReader::open(bytes.clone()).unwrap();
            let header = r.header();
            let mut w = NrmxWriter::new(header.kind, header.params);
            for name in header.kind.section_names() {
                let mut section = r.section(name).unwrap().to_vec();
                if *name == damaged && section.len() >= 16 {
                    section[..16].rotate_left(8);
                }
                w.section(name, section).unwrap();
            }
            let bad = Bytes::from(w.finish().unwrap());
            if bad != bytes {
                files.push((seg.id, f.path.clone(), bytes, bad));
            }
        }
        assert!(!files.is_empty());
        for (_, path, _, bad) in &files {
            let put = db.store.client().put_overwrite(path, bad.clone());
            put.await.unwrap();
        }
        let report = verify(&db.store, &[VerifyCheck::Rebuild]).await.unwrap();
        let issues = &report.check(VerifyCheck::Rebuild).unwrap().issues;
        for (id, ..) in &files {
            let target = format!("segment {id}");
            assert!(
                issues.iter().any(|i| i.rule == "patch"
                    && i.target.as_deref() == Some(target.as_str())
                    && i.message.contains("rows sidecar unreadable")),
                "{damaged}: {issues:#?}"
            );
        }
        let err = repair_patches(&db.c).await.unwrap_err();
        assert_eq!(err.code(), ErrorCode::Corrupt, "{damaged}: {err}");
        for (_, path, bytes, _) in files {
            db.store.client().put_overwrite(&path, bytes).await.unwrap();
        }
    }
}
