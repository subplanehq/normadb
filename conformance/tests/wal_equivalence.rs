//! Write-ahead log equivalence (spec 03 §7.3, spec 09): the golden
//! histories committed through the write-ahead log answer every golden
//! query exactly as the segment path does, before and after the log is
//! flushed into level-0 segments, and their tokens replay.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test harness code: a failed step must abort the test"
)]

use normadb_conformance::golden::{build, build_through_wal, GoldenDb, GoldenKind};
use normadb_conformance::queries::{expected_level, golden_queries, summarize, GoldenQuery};
use normadb_maint::{
    execute_wal_flush, select_wal_flush_plan, verify, VerifyCheck, WalFlushTrigger,
};
use normadb_types::{CommitKind, Tx};
use serde_json::Value;

async fn content_commits(db: &GoldenDb, through: u64) -> Vec<u64> {
    let mut out = Vec::new();
    for t in 1..=through {
        let (m, _) = db
            .store
            .read_manifest_arc(Tx::new(t).unwrap())
            .await
            .unwrap();
        if m.kind != CommitKind::Reserve {
            out.push(t);
        }
    }
    out
}

async fn pinned_on(q: &GoldenQuery, seg: &GoldenDb, db: &GoldenDb) -> GoldenQuery {
    let mut q = q.clone();
    let Some(t) = q.request.get("tx").and_then(Value::as_u64) else {
        return q;
    };
    let nth = content_commits(seg, t).await.len();
    let (head, _) = db.head().await.unwrap();
    let mapped = content_commits(db, head.tx.get()).await[nth - 1];
    if let Value::Object(m) = &mut q.request {
        m.insert("tx".to_owned(), Value::from(mapped));
    }
    q
}

fn normalized(mut v: Value) -> Value {
    if let Value::Object(m) = &mut v {
        m.remove("result_sha256");
        m.remove("tx");
        if let Some(Value::Array(items)) = m.get_mut("items") {
            for i in items {
                if let Value::Object(o) = i {
                    o.remove("version_id");
                }
            }
        }
    }
    v
}

async fn answers(seg: &GoldenDb, db: &GoldenDb, kind: GoldenKind) -> Vec<(String, Value)> {
    let mut out = Vec::new();
    for q in golden_queries().into_iter().filter(|q| q.db == kind) {
        let q = pinned_on(&q, seg, db).await;
        let r = q
            .run(db)
            .await
            .unwrap_or_else(|e| panic!("{}: {e:?}", q.name));
        let replay = q
            .replay(db, &r)
            .await
            .unwrap_or_else(|e| panic!("{} replay: {e:?}", q.name));
        let level = expected_level(db, r.pack.context.tx).await.unwrap();
        assert_eq!(replay.pack.replay.level, level, "{}", q.name);
        out.push((q.name.to_owned(), normalized(summarize(&r))));
    }
    out
}

async fn verified(db: &GoldenDb) {
    let report = verify(&db.store, &VerifyCheck::ALL).await.unwrap();
    for c in &report.checks {
        assert!(c.passed, "{:?}: {:?}", c.check, c.issues);
    }
}

async fn equivalent(kind: GoldenKind) {
    let seg = build(kind).await.unwrap();
    let wal = build_through_wal(kind).await.unwrap();
    let (head, _) = wal.head().await.unwrap();
    assert!(
        !head.wal.is_empty(),
        "the history lives in the write-ahead log"
    );
    assert!(
        head.wal.iter().any(|w| w.delta_patch.is_some()),
        "later entries patch earlier ones"
    );
    let (seg_head, _) = seg.head().await.unwrap();
    assert!(seg_head.wal.is_empty());
    let want = answers(&seg, &seg, kind).await;
    let got = answers(&seg, &wal, kind).await;
    assert_eq!(want.len(), got.len());
    for ((name, a), (_, b)) in want.iter().zip(&got) {
        assert_eq!(a, b, "{name}");
    }
    verified(&wal).await;

    let plan = select_wal_flush_plan(&head, WalFlushTrigger::Force, head.committed_at)
        .expect("a forced plan flushes the log");
    execute_wal_flush(&wal.committer, &plan).await.unwrap();
    let (flushed, _) = wal.head().await.unwrap();
    assert!(flushed.wal.len() < head.wal.len());
    let after = answers(&seg, &wal, kind).await;
    for ((name, a), (_, b)) in want.iter().zip(&after) {
        assert_eq!(a, b, "{name} after a flush");
    }
    verified(&wal).await;
}

#[tokio::test]
async fn the_legal_history_through_the_log_answers_like_segments() {
    Box::pin(equivalent(GoldenKind::Legal)).await;
}

#[tokio::test]
async fn the_clinical_history_through_the_log_answers_like_segments() {
    Box::pin(equivalent(GoldenKind::Clinical)).await;
}
