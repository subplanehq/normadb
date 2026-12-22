//! A facet filter never matches a removed value: the bitmaps index the
//! attributes of an erased node, and of an erased or purged version, until
//! maintenance rewrites them (spec 01 §11).
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use common::*;
use normadb_query::{QueryEngine, ScanRequest};
use normadb_types::Identity;
use serde_json::{json, Value};

const S1: &str = "/us/ny/facet/s1";
const S2: &str = "/us/ny/facet/s2";

/// The versions a query and a scan with `filter` find at `tx`, which must
/// agree, on every read path of `db`.
async fn matches(db: &Db, who: &Identity, filter: &Value, tx: Option<u64>) -> Vec<u64> {
    let mut out: Option<Vec<u64>> = None;
    for engine in [&db.engine, &db.ranged, &db.reconstructed] {
        let got = found(engine, who, filter, tx).await;
        assert_eq!(
            *out.get_or_insert_with(|| got.clone()),
            got,
            "{filter} {tx:?}"
        );
    }
    out.unwrap()
}

async fn found(e: &QueryEngine, who: &Identity, filter: &Value, tx: Option<u64>) -> Vec<u64> {
    let query = json!({"tx": tx, "query": {"text": "leave"}, "filter": filter, "closure": null, "lifecycle": any_life(),
                       "retrieval": {"top_k": 100, "collapse_variants": false},
                       "budget": {"max_bytes": 1_000_000}});
    let r = e
        .query(who, &serde_json::from_value(query).unwrap())
        .await
        .unwrap();
    let mut queried: Vec<u64> = r
        .pack
        .items
        .iter()
        .map(|i| i.version.version_id.get())
        .collect();
    queried.sort_unstable();
    let scan = json!({"tx": tx, "filter": filter, "lifecycle": any_life(), "count": true});
    let r = e
        .scan(who, &serde_json::from_value::<ScanRequest>(scan).unwrap())
        .await
        .unwrap();
    let mut scanned: Vec<u64> = r.rows.iter().map(|x| x.version.version_id.get()).collect();
    scanned.sort_unstable();
    assert_eq!(r.total_count, Some(scanned.len() as u64), "{filter} {tx:?}");
    assert_eq!(queried, scanned, "{filter} {tx:?}");
    scanned
}

#[tokio::test(flavor = "multi_thread")]
async fn erased_node_attributes_match_no_facet_filter() {
    let db = db(LEGAL).await;
    let issuer = json!({"issuer": "legislature"});
    let first = B::new()
        .node(S1, "statute_section", issuer.clone())
        .node(S2, "statute_section", issuer)
        .vp("s1", S1, "Annual leave.", json!({}))
        .vp("s2", S2, "Sick leave.", json!({}));
    let a = db.ok(&first).await;
    let later = B::new().vp("s1fr", S1, "Parental leave.", json!({"variant": "fr"}));
    let b = db.ok(&later).await;
    let before = db.head().await.tx.get();
    let who = reader(&[]);
    let filter = json!({"facets": {"issuer": ["legislature"]}});
    let ids = [vid(&a, "s1"), vid(&a, "s2"), vid(&b, "s1fr")].map(|v| v.get());
    assert_eq!(matches(&db, &who, &filter, None).await, ids);

    let node = u64::from(a.assigned.nodes[S1].get());
    db.ok(&B::new().erase("node_attrs", node, false)).await;
    let kept = [vid(&a, "s2").get()];
    assert_eq!(matches(&db, &who, &filter, None).await, kept);
    assert_eq!(matches(&db, &who, &filter, Some(before)).await, kept);
    assert_eq!(matches(&db, &who, &json!({}), None).await, ids);
}

#[tokio::test(flavor = "multi_thread")]
async fn removed_version_attributes_match_no_facet_filter_at_older_commits() {
    let db = db(CLINICAL).await;
    let dosing = |r: &str, uri: &str| {
        B::new().node(uri, "label_section", json!({})).vp(
            r,
            uri,
            "Dosing and leave.",
            json!({"attrs": {"population": "adult"}}),
        )
    };
    let kept = vid(&db.ok(&dosing("kept", "/label/kept")).await, "kept").get();
    let erased = vid(&db.ok(&dosing("erased", "/label/erased")).await, "erased").get();
    let purge = dosing("purged", "/label/purged");
    let purged = vid(&db.ok(&purge).await, "purged").get();
    let before = db.head().await.tx.get();
    let who = reader(&[]);
    let filter = json!({"facets": {"population": ["adult"]}});
    let all = matches(&db, &who, &filter, Some(before)).await;
    assert_eq!(all, [kept, erased, purged]);

    db.ok(&B::new().erase("version", erased, false)).await;
    db.c.commit_rollback(&[purge.id()], true, "purge", &alice())
        .await
        .unwrap();
    for tx in [None, Some(before)] {
        assert_eq!(matches(&db, &who, &filter, tx).await, [kept], "{tx:?}");
    }
}
