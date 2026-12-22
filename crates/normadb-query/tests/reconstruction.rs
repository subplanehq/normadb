//! The kept reconstruction of an older commit: loaded once for every page
//! and caller, and never served past the head it was reconstructed from.
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use std::sync::Arc;
use std::time::{Duration, Instant};

use common::*;
use normadb_query::{QueryEngine, ScanResponse};
use normadb_store::{layout, CacheConfig, DatabaseStore, TwoTierCache};
use normadb_types::{Identity, Tx};
use serde_json::{json, Value};

const SEALED: &str = "court:sealed";

fn node(r: &str) -> String {
    format!("/g/{r}")
}

fn guidance(r: &str) -> B {
    B::new().node(&node(r), "guidance", json!({})).vp(
        r,
        &node(r),
        &format!("Guidance {r}."),
        json!({"title": format!("Title {r}")}),
    )
}

/// An engine whose store keeps no file it reads, so that every read of one
/// is a cache miss.
fn uncached(db: &Db) -> QueryEngine {
    let cache = TwoTierCache::new(CacheConfig {
        ring_blocks: 0,
        ram_blocks: 0,
        resident_bytes: 0,
        ring_dir: None,
        ..CacheConfig::default()
    });
    let store = DatabaseStore::with_cache(db.store.client().clone(), Arc::new(cache));
    QueryEngine::new(Arc::new(store)).with_today(today())
}

/// Deletes the manifest of `tx`, so that only a reconstruction serves it.
async fn forget(db: &Db, tx: Tx) {
    let path = layout::manifest_path(tx);
    db.store.client().delete(&path).await.unwrap();
}

async fn scan(e: &QueryEngine, who: &Identity, tx: Tx, page: Value) -> ScanResponse {
    let req = json!({"tx": tx.get(), "lifecycle": any_life(), "page": page});
    e.scan(who, &serde_json::from_value(req).unwrap())
        .await
        .unwrap()
}

fn titles(r: &ScanResponse) -> Vec<&str> {
    r.rows
        .iter()
        .map(|r| r.version.title.as_deref().unwrap_or_default())
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_second_page_loads_no_canonical_file_again() {
    let db = db(LEGAL).await;
    db.ok(&guidance("a")).await;
    let at = db.ok(&guidance("b")).await.tx;
    db.ok(&guidance("c")).await;
    forget(&db, at).await;

    let e = uncached(&db);
    let who = reader(&[]);
    let misses = || e.store().cache().metrics().misses;
    let both = scan(&e, &who, at, json!({})).await;
    assert_eq!(titles(&both), ["Title a", "Title b"]);
    let loaded = misses();
    let first = scan(&e, &who, at, json!({"limit": 1})).await;
    assert_eq!(titles(&first), ["Title a"]);
    let page = json!({"limit": 1, "cursor": first.next_cursor.unwrap()});
    let second = scan(&e, &who, at, page).await;
    assert_eq!(titles(&second), ["Title b"]);
    assert_eq!(misses(), loaded, "the pages read a file again");
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_first_reads_share_one_load() {
    let db = db(LEGAL).await;
    db.ok(&guidance("a")).await;
    let at = db.ok(&guidance("b")).await.tx;
    db.ok(&guidance("c")).await;
    forget(&db, at).await;

    let who = reader(&[]);
    let reads = |n: usize| {
        let (db, who) = (&db, &who);
        async move {
            let e = uncached(db);
            let head = json!({"lifecycle": any_life()});
            e.scan(who, &serde_json::from_value(head).unwrap())
                .await
                .unwrap();
            let before = e.store().cache().metrics().misses;
            let scans = (0..n).map(|_| scan(&e, who, at, json!({})));
            let pages = futures::future::join_all(scans).await;
            assert!(pages.iter().all(|p| titles(p) == ["Title a", "Title b"]));
            e.store().cache().metrics().misses - before
        }
    };
    let one = reads(1).await;
    assert!(one > 0);
    assert_eq!(reads(8).await, one);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_new_head_or_idling_drops_the_kept_reconstruction() {
    let db = db(LEGAL).await;
    let at = db.ok(&guidance("a")).await.tx;
    db.ok(&guidance("b")).await;
    forget(&db, at).await;
    let e = uncached(&db);
    let who = reader(&[]);
    let misses = || e.store().cache().metrics().misses;
    let load = || async {
        let before = misses();
        assert_eq!(titles(&scan(&e, &who, at, json!({})).await), ["Title a"]);
        misses() - before
    };
    load().await;
    assert_eq!(load().await, 0);

    db.ok(&guidance("c")).await;
    let head = json!({"lifecycle": any_life()});
    e.scan(&who, &serde_json::from_value(head).unwrap())
        .await
        .unwrap();
    assert!(load().await > 0, "served past its head");
    assert_eq!(load().await, 0);

    assert!(!e.evict_idle_overlay_base(Duration::from_secs(3600)));
    assert_eq!(load().await, 0);
    assert!(!e.evict_idle_overlay_base(Duration::ZERO));
    assert!(load().await > 0, "kept while idle");
}

/// Reads `tx` before and after `change` on one engine, and checks that its
/// second answer is what an engine that kept nothing gives.
async fn across(
    db: &Db,
    who: &Identity,
    tx: Tx,
    change: impl std::future::Future<Output = ()>,
) -> (ScanResponse, ScanResponse) {
    let e = uncached(db);
    let before = scan(&e, who, tx, json!({})).await;
    change.await;
    e.store().latest_head(Instant::now()).await.unwrap();
    let after = scan(&e, who, tx, json!({})).await;
    assert_eq!(after, scan(&uncached(db), who, tx, json!({})).await);
    (before, after)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_removal_reaches_the_kept_reconstruction() {
    let db = db(LEGAL).await;
    let erased = vid(&db.ok(&guidance("a")).await, "a");
    let purged = guidance("b");
    db.ok(&purged).await;
    let at = db.ok(&guidance("c")).await.tx;
    db.ok(&guidance("d")).await;
    forget(&db, at).await;
    let who = reader(&[]);

    let (before, after) = Box::pin(across(&db, &who, at, async {
        db.ok(&B::new().erase("version", erased.get(), false)).await;
    }))
    .await;
    assert_eq!(titles(&before), ["Title a", "Title b", "Title c"]);
    assert_eq!(titles(&after), ["", "Title b", "Title c"]);

    let (before, after) = Box::pin(across(&db, &who, at, async {
        db.c.commit_rollback(&[purged.id()], true, "purge", &alice())
            .await
            .unwrap();
    }))
    .await;
    assert_eq!(titles(&before), ["", "Title b", "Title c"]);
    assert_eq!(titles(&after), ["", "", "Title c"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_kept_reconstruction_decides_nothing_for_its_callers() {
    let db = db(LEGAL).await;
    let a = vid(&db.ok(&guidance("a")).await, "a");
    let open = db.ok(&guidance("b")).await.tx;
    let public = reader(&[]);
    let insider = reader(&[SEALED]);
    let acl = json!({"acl": {"allow": [SEALED]}});
    let seal = B::new().change("version", a.get(), acl);
    db.ok(&guidance("c")).await;
    forget(&db, open).await;

    let (before, after) = Box::pin(across(&db, &public, open, async {
        db.ok(&seal).await;
    }))
    .await;
    assert_eq!(titles(&before), ["Title a", "Title b"]);
    assert_eq!(before.rows, after.rows, "the labels of that commit hold");

    let sealed = db.head().await.tx;
    db.ok(&guidance("d")).await;
    forget(&db, sealed).await;
    let e = uncached(&db);
    for _ in 0..2 {
        let r = scan(&e, &insider, sealed, json!({})).await;
        assert_eq!(titles(&r), ["Title a", "Title b", "Title c"]);
        let r = scan(&e, &public, sealed, json!({})).await;
        assert_eq!(titles(&r), ["Title b", "Title c"]);
    }
}
