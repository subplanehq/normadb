//! WAL flush cost and byte-for-byte equivalence from delta-only builds.

#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use common::*;
use normadb_maint::{
    execute_wal_flush, select_wal_flush_plan, verify, VerifyCheck, WalFlushTrigger,
};
use normadb_types::TimestampUs;
use normadb_write::commit::GroupOp;
use serde_json::json;

async fn flush_all(db: &Db) {
    let head = db.head().await;
    let Some(plan) = select_wal_flush_plan(&head, WalFlushTrigger::Force, TimestampUs::now())
    else {
        return;
    };
    execute_wal_flush(&db.c, &plan).await.unwrap();
}

fn section(i: usize) -> B {
    let uri = format!("/s/reg/{i}");
    B::new()
        .node(&uri, "statute_section", json!({"issuer": "agency"}))
        .vp(
            "v",
            &uri,
            &format!("Rule {i} on wages and hours."),
            json!({}),
        )
}

#[tokio::test(flavor = "multi_thread")]
async fn a_flush_reads_only_the_delta_it_flushes_and_rebuilds_byte_identically() {
    let db = db(LEGAL).await;
    for i in 0..12 {
        let b = section(i);
        db.c.commit_wal_batch(GroupOp::new(b.0, alice()))
            .await
            .unwrap();
        flush_all(&db).await;
    }
    let b = section(12);
    db.c.commit_wal_batch(GroupOp::new(b.0, alice()))
        .await
        .unwrap();
    let head = db.head().await;
    assert_eq!(head.segments.len(), 12);
    db.store.cache().clear_ring();
    let before = db.store.cache().metrics().misses;
    let plan = select_wal_flush_plan(&head, WalFlushTrigger::Force, TimestampUs::now()).unwrap();
    execute_wal_flush(&db.c, &plan).await.unwrap();
    let reads = db.store.cache().metrics().misses - before;
    assert!(
        reads <= 8,
        "flushing one entry read {reads} cold files with {} live segments",
        head.segments.len()
    );
    let report = verify(&db.store, &VerifyCheck::ALL).await.unwrap();
    assert!(report.passed, "{report:#?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_flush_and_a_concurrent_commit_both_survive_and_keep_their_order() {
    let db = db(LEGAL).await;
    for i in 0..3 {
        let b = section(i);
        db.c.commit_wal_batch(GroupOp::new(b.0, alice()))
            .await
            .unwrap();
    }
    let head = db.head().await;
    let plan = select_wal_flush_plan(&head, WalFlushTrigger::Force, TimestampUs::now()).unwrap();
    let b = section(3);
    let (flushed, committed) = tokio::join!(
        execute_wal_flush(&db.c, &plan),
        db.c.commit_wal_batch(GroupOp::new(b.0, alice()))
    );
    flushed.unwrap();
    committed.unwrap();
    let after = db.head().await;
    assert_eq!(after.wal.len(), 1, "only the concurrent entry stays");
    assert_eq!(after.segments.len(), 1);
    let report = verify(&db.store, &VerifyCheck::ALL).await.unwrap();
    assert!(report.passed, "{report:#?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_flushes_commit_one_output_and_conflict_the_other() {
    let db = db(LEGAL).await;
    for i in 0..3 {
        let b = section(i);
        db.c.commit_wal_batch(GroupOp::new(b.0, alice()))
            .await
            .unwrap();
    }
    let head = db.head().await;
    let plan = select_wal_flush_plan(&head, WalFlushTrigger::Force, TimestampUs::now()).unwrap();
    let (a, b) = tokio::join!(
        execute_wal_flush(&db.c, &plan),
        execute_wal_flush(&db.c, &plan)
    );
    let conflicts = usize::from(
        a.as_ref()
            .is_err_and(|e| e.code() == normadb_types::ErrorCode::Conflict),
    ) + usize::from(
        b.as_ref()
            .is_err_and(|e| e.code() == normadb_types::ErrorCode::Conflict),
    );
    assert_eq!(conflicts, 1, "a={a:?} b={b:?}");
    let after = db.head().await;
    assert!(after.wal.is_empty());
    assert_eq!(after.segments.len(), 1);
    let report = verify(&db.store, &VerifyCheck::ALL).await.unwrap();
    assert!(report.passed, "{report:#?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_flush_of_an_erased_node_keeps_the_rebuilt_sidecars_identical() {
    let db = db(LEGAL).await;
    let o = db
        .ok(&B::new()
            .node("/p/node", "statute_section", json!({"holder": "Ada"}))
            .vp("v", "/p/node", "Rule about wages.", json!({}))
            .node("/p/other", "statute_section", json!({}))
            .vp("w", "/p/other", "Another rule.", json!({})))
        .await;
    db.c.commit_wal_batch(GroupOp::new(
        B::new().vp("x", "/p/node", "Amended rule.", json!({})).0,
        alice(),
    ))
    .await
    .unwrap();
    let node = o.assigned.nodes["/p/node"];
    db.c.commit_wal_batch(GroupOp::new(
        B::new().erase("node", u64::from(node.get()), false).0,
        alice(),
    ))
    .await
    .unwrap();
    flush_all(&db).await;
    let report = verify(&db.store, &VerifyCheck::ALL).await.unwrap();
    assert!(report.passed, "{report:#?}");
}
