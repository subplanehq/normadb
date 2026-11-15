//! `verify` on a clean database and its detection of tampering
//! (spec 07 §6).
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use bytes::Bytes;
use common::*;
use normadb_maint::{apply_pack_change, verify, VerifyCheck, VerifyReport};
use normadb_pack::DomainPack;
use normadb_store::layout;
use normadb_types::Tx;

fn rules(r: &VerifyReport, check: VerifyCheck) -> Vec<String> {
    r.check(check)
        .unwrap()
        .issues
        .iter()
        .map(|i| i.rule.clone())
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_clean_database_passes_every_check() {
    let db = db(LEGAL).await;
    rich_dataset(&db).await;
    let r = verify(&db.store, &VerifyCheck::ALL).await.unwrap();
    assert!(r.passed, "{r:#?}");
    assert_eq!(r.tx, db.head().await.tx);
    assert_eq!(r.checks.len(), VerifyCheck::ALL.len());
    for c in &r.checks {
        assert!(c.passed && c.issues.is_empty(), "{c:#?}");
        assert!(c.checked > 0, "{:?} checked nothing", c.check);
    }
    let r = verify(&db.store, &[VerifyCheck::Chain]).await.unwrap();
    assert_eq!(r.checks.len(), 1);
    assert!(r.check(VerifyCheck::Files).is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_tampered_sidecar_fails_files_and_rebuild() {
    let db = db(LEGAL).await;
    rich_dataset(&db).await;
    let head = db.head().await;
    let target = head
        .segments
        .iter()
        .flat_map(|s| s.index.iter())
        .max_by_key(|f| f.size)
        .unwrap()
        .clone();
    let mut bytes = db.store.client().get(&target.path).await.unwrap().to_vec();
    let mid = bytes.len() / 2;
    bytes[mid] ^= 0xFF;
    db.store
        .client()
        .put_overwrite(&target.path, Bytes::from(bytes))
        .await
        .unwrap();

    let r = verify(&db.store, &VerifyCheck::ALL).await.unwrap();
    assert!(!r.passed);
    assert!(r.check(VerifyCheck::Chain).unwrap().passed);
    let files = r.check(VerifyCheck::Files).unwrap();
    assert!(!files.passed);
    assert!(rules(&r, VerifyCheck::Files).contains(&"sha256".to_owned()));
    assert!(files
        .issues
        .iter()
        .any(|i| i.target.as_deref() == Some(target.path.as_str())));
    let rebuild = r.check(VerifyCheck::Rebuild).unwrap();
    assert!(!rebuild.passed, "{rebuild:#?}");
    assert!(rebuild
        .issues
        .iter()
        .any(|i| i.message.contains("stored sidecar")));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rewritten_manifest_breaks_the_hash_chain() {
    let db = db(LEGAL).await;
    rich_dataset(&db).await;
    assert!(db.head().await.tx.get() >= 4);
    let path = layout::manifest_path(Tx::new(3).unwrap());
    let raw = db.store.client().get(&path).await.unwrap();
    let mut doc: serde_json::Value = serde_json::from_slice(&raw).unwrap();
    let at = doc["committed_at"].as_i64().expect("committed_at in µs");
    doc["committed_at"] = serde_json::json!(at + 1);
    let edited = serde_json::to_vec(&doc).unwrap();
    assert_ne!(edited, raw.to_vec());
    db.store
        .client()
        .put_overwrite(&path, Bytes::from(edited))
        .await
        .unwrap();

    let r = verify(&db.store, &[VerifyCheck::Chain]).await.unwrap();
    assert!(!r.passed);
    let chain = r.check(VerifyCheck::Chain).unwrap();
    let broken = chain
        .issues
        .iter()
        .find(|i| i.rule == "prev_sha256")
        .unwrap_or_else(|| panic!("{chain:#?}"));
    assert_eq!(broken.target.as_deref(), Some("manifest 4"), "{broken:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_missing_manifest_is_a_gap() {
    let db = db(LEGAL).await;
    rich_dataset(&db).await;
    let path = layout::manifest_path(Tx::new(2).unwrap());
    db.store.client().delete(&path).await.unwrap();
    let r = verify(&db.store, &[VerifyCheck::Chain]).await.unwrap();
    assert!(!r.passed);
    assert!(
        rules(&r, VerifyCheck::Chain).contains(&"gap".to_owned()),
        "{r:#?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stricter_pack_exposes_invariant_violations() {
    let db = db(LEGAL).await;
    rich_dataset(&db).await;
    let text = LEGAL.replace(r#"version = "1.0.0""#, r#"version = "1.0.1""#)
        + "\n[[invariant]]\ntype = \"required_attr\"\nnode_kind = \"statute_section\"\nkeys = [\"enacted_by\"]\n";
    let strict = DomainPack::parse(&text).unwrap();
    apply_pack_change(&db.c, &strict).await.unwrap();
    let r = verify(&db.store, &VerifyCheck::ALL).await.unwrap();
    assert!(!r.passed);
    let inv = r.check(VerifyCheck::Invariants).unwrap();
    assert!(!inv.passed);
    assert!(
        inv.issues.iter().all(|i| i.rule == "required_attr"),
        "{inv:#?}"
    );
    assert!(r.check(VerifyCheck::Chain).unwrap().passed);
    assert!(r.check(VerifyCheck::Files).unwrap().passed);
    let rb = r.check(VerifyCheck::Rebuild).unwrap();
    assert!(rb.passed, "{rb:#?}");
}
