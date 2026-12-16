//! Physical erasure through the write-ahead log (spec 07 §5, D28, D44):
//! content erased while it lives in `wal/` is flushed into a level-0
//! segment without it, and the WAL files are collected at once, pins and
//! retention notwithstanding.

use normadb_conformance::golden::{empty_db_with_pack, writer, GoldenKind, LEGAL_PACK};
use normadb_maint::{
    check_exact_replay, create_pin, get_pin, run_erasure_pipeline, verify, CompactionReason,
    VerifyCheck,
};
use normadb_types::{ErrorCode, TargetType, TimestampUs, VersionId};
use normadb_write::build::segment::{load_segment_data, LoadScope};
use serde_json::json;

#[tokio::test]
async fn erasing_logged_content_flushes_it_out_and_deletes_the_wal_files() {
    let mut db = empty_db_with_pack(GoldenKind::Legal, LEGAL_PACK, false)
        .await
        .unwrap();
    db.wal = true;
    let b = db
        .batch()
        .node("/s/1", "statute_section", json!({}))
        .version("secret", "/s/1", "Confidential rule on wages.", json!({}))
        .passage_at("secret", 0, 0, 27, None)
        .node("/s/2", "statute_section", json!({}))
        .version("keep", "/s/2", "Public rule on wages.", json!({}))
        .passage_at("keep", 0, 0, 21, None);
    db.commit(b).await.unwrap();
    let later = db
        .batch()
        .node("/s/3", "statute_section", json!({}))
        .version("other", "/s/3", "Another public rule.", json!({}))
        .passage_at("other", 0, 0, 20, None);
    db.commit(later).await.unwrap();
    let (t, _) = db.head().await.unwrap();
    assert!(t.segments.is_empty());
    assert_eq!(t.wal.len(), 2);
    let held: Vec<String> = t
        .wal
        .iter()
        .flat_map(|w| {
            std::iter::once(w.data.path.clone()).chain(w.delta_patch.iter().map(|p| p.path.clone()))
        })
        .collect();
    create_pin(&db.store, "audit", t.tx, "alice", "evidence", None)
        .await
        .unwrap();

    let secret = db.id("secret").unwrap();
    db.committer
        .commit_erase_wal(
            &[(TargetType::Version, secret)],
            "court order",
            false,
            &writer(),
        )
        .await
        .unwrap();
    let (erased, _) = db.head().await.unwrap();
    assert_eq!(erased.wal.len(), 3, "the erase itself is logged");

    let report = run_erasure_pipeline(&db.committer, true, TimestampUs::now())
        .await
        .unwrap();
    assert_eq!(report.compactions.len(), 1);
    let flush = &report.compactions[0];
    assert_eq!(flush.removed.len(), 1, "only the entry holding the content");
    assert!(flush.removed_content.versions >= 1);
    assert!(flush.removed_content.text_rows >= 1);

    let (head, _) = db.head().await.unwrap();
    assert_eq!(head.wal.len(), 2, "later entries stay in the log");
    assert_eq!(head.segments.len(), 1);
    let seg = &head.segments[0];
    assert_eq!(Some(seg.id), flush.added);
    let data = load_segment_data(&db.store, seg, LoadScope::All)
        .await
        .unwrap();
    let texts = data.version_texts().unwrap();
    let secret_id = VersionId::new(secret).unwrap();
    assert!(texts.get(&secret_id).is_none_or(String::is_empty));
    assert!(texts.values().any(|t| t == "Public rule on wages."));
    assert!(data.passages.iter().all(|p| p.version_id != secret_id));

    let gone = db.store.client().get_opt(&held[0]).await.unwrap().is_none();
    assert!(gone, "the flushed WAL entry's files are deleted at once");
    for f in &held[1..] {
        assert!(
            db.store.client().get_opt(f).await.unwrap().is_some(),
            "{f}: entries without erased content stay"
        );
    }
    assert!(get_pin(&db.store, "audit").await.is_ok(), "the pin stays");
    let e = check_exact_replay(&db.store, t.tx).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::ReplayUnavailable);

    let v = verify(&db.store, &VerifyCheck::ALL).await.unwrap();
    for c in &v.checks {
        assert!(c.passed, "{:?}: {:?}", c.check, c.issues);
    }
    assert_eq!(
        normadb_maint::WalFlushReason::Erasure.compaction_reason(),
        CompactionReason::Erasure
    );
}
