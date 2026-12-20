//! Traverse entries: `created_tx`, opt-in `source`, the caller's labels,
//! and how node visibility and the lifecycle filter shape a hop compared
//! with an edge scan.
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use common::*;
use normadb_query::{ScanRequest, TraverseRequest, TraverseResponse};
use normadb_types::Identity;
use serde_json::{json, Value};

const A: &str = "/s/a";
const B1: &str = "/s/b";
const C: &str = "/s/c";
const SEALED: &str = "court:sealed";

fn verified(extra: Value) -> Value {
    let mut s = json!({"valid_from": "2000-01-01", "lifecycle": "verified", "tier": "machine"});
    if let (Value::Object(a), Value::Object(b)) = (&mut s, extra) {
        a.extend(b);
    }
    json!({ "state": s })
}

async fn traverse(db: &Db, who: &Identity, body: Value) -> TraverseResponse {
    let req: TraverseRequest = serde_json::from_value(body).unwrap();
    db.engine.traverse(who, &req).await.unwrap()
}

async fn edge_ids(db: &Db, who: &Identity, body: Value) -> Vec<u64> {
    let req: ScanRequest = serde_json::from_value(body).unwrap();
    let r = db.engine.scan(who, &req).await.unwrap();
    r.edges
        .unwrap()
        .iter()
        .map(|row| row.edge.edge_id.get())
        .collect()
}

fn entry_ids(r: &TraverseResponse) -> Vec<u64> {
    r.entries.iter().map(|e| e.edge_id.get()).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn traverse_entries_carry_created_tx_and_opt_in_source() {
    let db = db(TT).await;
    let first = db
        .ok(&B::new()
            .node(A, "section", json!({}))
            .node(B1, "section", json!({}))
            .vp("a", A, "Section a.", json!({}))
            .vp("b", B1, "Section b.", json!({}))
            .edge("old", "refers", A, B1, json!({"attrs": {"k": "v"}})))
        .await;
    let old = eid(&first, "old").get();
    let mut later = json!({"source": {"uri": "https://example.org/later", "producer": "p2"}});
    later["attrs"] = json!({"n": "1"});
    let second = db
        .ok(&B::new().edge("new", "refers", A, B1, later).change(
            "edge",
            old,
            json!({"flags_set": ["hide"]}),
        ))
        .await;
    let new = eid(&second, "new").get();
    let public = reader(&[]);
    let body = json!({"node": A, "direction": "out", "lifecycle": any_life()});
    let plain = traverse(&db, &public, body.clone()).await;
    let mut ids = entry_ids(&plain);
    ids.sort_unstable();
    assert_eq!(ids, vec![old, new]);
    let created: Vec<(u64, u64)> = plain
        .entries
        .iter()
        .map(|e| (e.edge_id.get(), e.created_tx.get()))
        .collect();
    assert!(created.contains(&(old, first.tx.get())), "{created:?}");
    assert!(created.contains(&(new, second.tx.get())), "{created:?}");
    let wire = serde_json::to_value(&plain).unwrap();
    for e in wire["entries"].as_array().unwrap() {
        assert!(e.get("source").is_none() && e.get("attrs").is_none(), "{e}");
        assert!(e["created_tx"].is_u64(), "{e}");
    }

    let mut with_source = body.clone();
    with_source["include_source"] = json!(true);
    let sourced = traverse(&db, &public, with_source).await;
    assert_eq!(entry_ids(&sourced), entry_ids(&plain));
    for e in &sourced.entries {
        let s = e.source.as_ref().unwrap();
        if e.edge_id.get() == new {
            assert_eq!(
                (s.uri.as_str(), s.producer.as_str()),
                ("https://example.org/later", "p2")
            );
        } else {
            assert_eq!(s.uri, "https://example.org/edges");
        }
        assert!(e.attrs.is_none());
    }

    let scan = json!({"target": "edges", "lifecycle": any_life(), "filter": {"src_uri": A}});
    let req: ScanRequest = serde_json::from_value(scan).unwrap();
    let rows = db.engine.scan(&public, &req).await.unwrap().edges.unwrap();
    for row in rows {
        let e = sourced
            .entries
            .iter()
            .find(|e| e.edge_id == row.edge.edge_id)
            .unwrap();
        assert_eq!(e.created_tx, row.edge.created_tx);
        assert_eq!(e.source.as_ref(), Some(&row.edge.source));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn traverse_source_never_reveals_edges_the_caller_cannot_read() {
    let db = db(TT).await;
    let sealed = json!({"allow": [SEALED]});
    let o = db
        .ok(&B::new()
            .node(A, "section", json!({}))
            .node(B1, "section", json!({}))
            .node(C, "section", json!({}))
            .vp("a", A, "Section a.", json!({}))
            .vp("b", B1, "Section b.", json!({}))
            .vp(
                "c",
                C,
                "Sealed section c.",
                json!({"state": {"valid_from": "2000-01-01", "tier": "machine", "acl": sealed}}),
            )
            .edge("open", "refers", A, B1, json!({}))
            .edge("to_sealed", "refers", A, C, json!({}))
            .edge(
                "sealed_edge",
                "refers",
                A,
                B1,
                json!({"state": {"valid_from": "2000-01-01", "tier": "machine", "acl": sealed}}),
            ))
        .await;
    let e = |refs: &[&str]| {
        let mut v: Vec<u64> = refs.iter().map(|r| eid(&o, r).get()).collect();
        v.sort_unstable();
        v
    };
    for (who, want) in [
        (reader(&[]), e(&["open"])),
        (reader(&[SEALED]), e(&["open", "to_sealed", "sealed_edge"])),
    ] {
        for extra in [
            json!({}),
            json!({"include_source": true}),
            json!({"include_source": true, "include_attrs": true}),
        ] {
            let mut body = json!({"node": A, "direction": "out", "lifecycle": any_life()});
            if let (Value::Object(a), Value::Object(b)) = (&mut body, extra) {
                a.extend(b);
            }
            let r = traverse(&db, &who, body.clone()).await;
            let mut got = entry_ids(&r);
            got.sort_unstable();
            assert_eq!(got, want, "{body}");
        }
    }
    let hidden = traverse(
        &db,
        &reader(&[]),
        json!({"node": C, "direction": "in", "lifecycle": any_life(), "include_source": true}),
    )
    .await;
    assert!(hidden.node.is_none() && hidden.entries.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn traverse_needs_visible_nodes_while_an_edge_scan_checks_only_labels() {
    let db = db(TT).await;
    let o = db
        .ok(&B::new()
            .node(A, "section", json!({}))
            .node(B1, "section", json!({}))
            .vp("a", A, "Proposed section a.", json!({}))
            .vp("b", B1, "Verified section b.", verified(json!({})))
            .approve("version", "b")
            .edge("e", "refers", A, B1, verified(json!({})))
            .approve("edge", "e"))
        .await;
    let e = eid(&o, "e").get();
    let public = reader(&[]);
    let only_verified = json!(["verified"]);

    let from_a = traverse(
        &db,
        &public,
        json!({"node": A, "direction": "out", "lifecycle": only_verified}),
    )
    .await;
    assert!(from_a.node.is_none() && from_a.entries.is_empty());
    let into_b = traverse(
        &db,
        &public,
        json!({"node": B1, "direction": "in", "lifecycle": only_verified}),
    )
    .await;
    assert_eq!(into_b.node.as_ref().map(|n| n.uri.as_str()), Some(B1));
    assert!(into_b.entries.is_empty(), "the far node fails the filter");
    let into_b_any = traverse(
        &db,
        &public,
        json!({"node": B1, "direction": "in", "lifecycle": any_life()}),
    )
    .await;
    assert_eq!(entry_ids(&into_b_any), vec![e]);

    for filter in [json!({"src_uri": A}), json!({"dst_uri": B1})] {
        let body = json!({"target": "edges", "lifecycle": only_verified, "filter": filter});
        assert_eq!(edge_ids(&db, &public, body).await, vec![e]);
    }
}
