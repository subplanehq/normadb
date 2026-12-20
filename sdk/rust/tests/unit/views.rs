use normadb_client::{Lifecycle, ReadParams, ScanOrder, ScanRequest, ScanTarget};
use serde_json::{json, Value};

use crate::{ctx, node_json, not_found, offline, ok, pack_json, Mock, BIG};

#[test]
fn at_is_pure_and_inherits_until_cleared() {
    let db = offline().database("d");
    let base = db
        .at()
        .as_of("2024-05-01")
        .assertion_cutoff("2024-04-01")
        .lifecycle([Lifecycle::Verified])
        .min_tier("reviewed")
        .labels(["eu"])
        .tx(41);
    let child = base.at().as_of("2025-01-01");
    let r = child.read_params();
    assert_eq!(
        r.as_of.as_deref(),
        Some("2025-01-01"),
        "set fields override"
    );
    assert_eq!(
        r.assertion_cutoff.as_deref(),
        Some("2024-04-01"),
        "others inherit"
    );
    assert_eq!(r.tx, Some(41));
    assert_eq!(base.read_params().as_of.as_deref(), Some("2024-05-01"));

    let wide = child
        .at()
        .clear_as_of()
        .clear_assertion_cutoff()
        .clear_lifecycle()
        .clear_min_tier()
        .clear_labels()
        .clear_tx();
    assert_eq!(wide.read_params(), &ReadParams::default(), "clear_* widens");

    let by_time = base.at().as_of_tx_time(1_700_000_000_000_000);
    assert_eq!(
        by_time.read_params().tx,
        None,
        "tx and as_of_tx_time exclude"
    );
    assert_eq!(
        by_time.read_params().as_of_tx_time,
        Some(1_700_000_000_000_000)
    );
    assert_eq!(by_time.at().tx(3).read_params().as_of_tx_time, None);

    let overlay = base.with_overlay("01JOV");
    assert_eq!(overlay.read_params().overlay.as_deref(), Some("01JOV"));
    assert_eq!(overlay.at().clear_overlay().read_params().overlay, None);
    assert_eq!(db.name(), "d");
    assert_eq!(db.at().read_params(), &ReadParams::default());
}

#[tokio::test]
async fn view_context_reaches_every_read() {
    let m = Mock::start(|s| match s.path.as_str() {
        "/v1/db/d/query" => ok(pack_json()),
        "/v1/db/d/lookup" => ok(json!({"context": ctx(Value::Null), "results": [null]})),
        _ => not_found(),
    })
    .await;
    let db = m.client().database("d");
    let view = db
        .with_overlay("01JOV")
        .at()
        .as_of("2024-05-01")
        .lifecycle([Lifecycle::Proposed]);
    view.query("x").await.unwrap();
    view.at().clear_lifecycle().get("/s").await.unwrap();
    let seen = m.seen();
    assert_eq!(
        seen[0].json(),
        json!({"as_of": "2024-05-01", "lifecycle": ["proposed"], "overlay": "01JOV",
            "query": {"text": "x"}})
    );
    assert_eq!(
        seen[1].json(),
        json!({"as_of": "2024-05-01", "overlay": "01JOV", "uris": ["/s"]})
    );
}

#[tokio::test]
async fn snapshot_pins_the_head_tx() {
    let m = Mock::start(|s| match s.path.as_str() {
        "/v1/db/d/head" => ok(json!({"tx": 77})),
        "/v1/db/d/query" => ok(pack_json()),
        _ => not_found(),
    })
    .await;
    let db = m.client().database("d");
    let snap = db.snapshot().await.unwrap();
    assert_eq!(snap.read_params().tx, Some(77));
    snap.query("a").await.unwrap();
    snap.at().as_of("2020-01-01").query("b").await.unwrap();
    let seen = m.seen();
    assert_eq!(seen.len(), 3, "one GET /head, then only the queries");
    assert_eq!(seen[1].json()["tx"], 77);
    assert_eq!(seen[2].json()["tx"], 77);
    assert_eq!(seen[2].json()["as_of"], "2020-01-01");
}

#[tokio::test]
async fn raw_responses_carry_tx_request_id_and_headers() {
    let m = Mock::start(|s| {
        let body = if s.path.ends_with("/head") {
            json!({"tx": 41})
        } else {
            pack_json()
        };
        (
            200,
            vec![
                ("x-normadb-tx", "41".into()),
                ("x-normadb-request-id", "req-9".into()),
                ("x-extra", "yes".into()),
            ],
            body.to_string(),
        )
    })
    .await;
    let db = m.client().database("d");
    let raw = db.with_raw_response();
    let r = raw.query("x").await.unwrap();
    assert_eq!(r.tx, Some(41));
    assert_eq!(r.request_id.as_deref(), Some("req-9"));
    assert_eq!(r.headers["x-extra"], "yes");
    assert_eq!(r.data.result_sha256, "res");
    assert_eq!(r.data.audit_record().expect_result_sha256, "res");
    let head = raw.admin().info().await.unwrap();
    assert_eq!((head.tx, head.data.tx), (Some(41), 41));
    let view = db.at().as_of("2024-01-01").with_raw_response();
    let r = view.query("y").await.unwrap();
    assert_eq!(r.request_id.as_deref(), Some("req-9"));
    assert_eq!(m.seen()[2].json()["as_of"], "2024-01-01");
}

fn scan_page(rows: Vec<Value>, next: Value) -> Value {
    json!({"normadb": "0.1", "context": ctx(Value::Null),
        "request_sha256": "ee", "replay": {"level": "exact", "token": "t"}, "mode": "timeline",
        "order": "valid_from_desc", "rows": rows, "total_count": 3, "next_cursor": next,
        "budget": {"max_bytes": 100, "used_bytes": 50}, "result_sha256": "ff"})
}

fn scan_row(id: u64, superseded: bool) -> Value {
    json!({"node": node_json("/f", 2),
        "version": {"version_id": id, "node_id": 2, "variant": "en", "title": null,
            "valid_from": "2020-01-01", "valid_to": null, "asserted_at": "2019-12-01",
            "effective": [{"from": "2020-01-01", "to": null}], "superseded": superseded,
            "lifecycle": "verified", "tier": null, "flags": [], "text_sha256": "dd",
            "source": {"uri": "https://example.org", "producer": "alice"}},
        "text": {"text": "abc", "truncated": true}})
}

#[tokio::test]
async fn scan_pager_follows_cursors_lazily() {
    let m = Mock::start(|s| {
        let b = s.json();
        match b["page"].get("cursor").and_then(Value::as_str) {
            None => ok(scan_page(
                vec![scan_row(BIG, false), scan_row(8, false)],
                json!("c1"),
            )),
            Some("c1") => ok(scan_page(vec![scan_row(7, true)], json!("c2"))),
            _ => ok(scan_page(vec![], Value::Null)),
        }
    })
    .await;
    let db = m.client().database("d");
    let req = ScanRequest::timeline(Some("2024-01-01"), None::<&str>)
        .include_superseded(true)
        .order(ScanOrder::ValidFromDesc)
        .limit(2)
        .count(true)
        .text(3)
        .max_bytes(100)
        .assertion_cutoff(Some("2024-05-01"));
    let mut pager = db.at().as_of("2024-06-01").scan(req.clone());
    assert!(m.seen().is_empty(), "a pager is lazy");
    let first = pager.next().await.unwrap().unwrap();
    assert_eq!(first.version.version_id, BIG);
    assert_eq!(first.text.as_ref().unwrap().text, "abc");
    assert_eq!(pager.total_count(), Some(3));
    assert_eq!(m.seen().len(), 1);
    assert_eq!(pager.next().await.unwrap().unwrap().version.version_id, 8);
    assert_eq!(m.seen().len(), 1, "the buffered page is used first");
    let rest = pager.collect_all().await.unwrap();
    assert_eq!(
        rest.iter()
            .map(|r| (r.version.version_id, r.version.superseded))
            .collect::<Vec<_>>(),
        vec![(7, true)]
    );
    let seen = m.seen();
    assert_eq!(seen.len(), 3);
    assert_eq!(
        seen[0].json(),
        json!({"as_of": "2024-06-01", "assertion_cutoff": "2024-05-01", "mode": "timeline",
               "window": {"from": "2024-01-01"}, "include_superseded": true,
               "order": "valid_from_desc", "page": {"limit": 2}, "count": true,
               "text": {"max_bytes_per_row": 3}, "budget": {"max_bytes": 100}})
    );
    assert_eq!(seen[1].json()["page"], json!({"limit": 2, "cursor": "c1"}));
    assert_eq!(seen[2].json()["page"], json!({"limit": 2, "cursor": "c2"}));

    let bad = db
        .scan(ScanRequest::in_force().assertion_cutoff(Some("2024-5-1")))
        .collect_all()
        .await
        .unwrap_err();
    assert_eq!(bad.code(), "invalid_request");
}

#[tokio::test]
async fn scan_pager_stops_on_a_repeated_cursor() {
    let m = Mock::start(|_| ok(scan_page(vec![scan_row(1, false)], json!("same")))).await;
    let rows = m
        .client()
        .database("d")
        .scan(ScanRequest::in_force())
        .collect_all()
        .await
        .unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(m.seen().len(), 2);
}

#[tokio::test]
async fn edge_and_mention_scans_carry_the_target() {
    let m = Mock::start(|s| {
        let b = s.json();
        let source = json!({"uri": "https://example.org", "producer": "alice"});
        let mut page = scan_page(vec![], Value::Null);
        page["target"] = b["target"].clone();
        if b["target"] == "edges" {
            page["edges"] = json!([{"edge": {"edge_id": BIG, "kind": "amends",
                "src_node": 2, "dst_node": null, "dst_mention": 5, "severity": 0,
                "evidence": null, "target_span": null, "attrs": {}, "source": source,
                "created_tx": 3, "state": {"valid_from": "2020-01-01", "valid_to": null,
                "asserted_at": null, "end_asserted_at": null, "lifecycle": "proposed",
                "tier": "machine", "flags": []}}, "src": node_json("/s", 2), "dst": null}]);
        } else {
            page["mentions"] = json!([{"mention": {"mention_id": 5,
                "span": {"version_id": 7, "byte_start": 0, "byte_len": 4}, "surface": "wage",
                "expected_kind": null, "source": source, "created_tx": 3,
                "state": {"node_id": 2, "lifecycle": "proposed", "confidence": 9000}},
                "node": node_json("/s", 2)}]);
        }
        ok(page)
    })
    .await;
    let db = m.client().database("d");
    let edges = db
        .at()
        .lifecycle([Lifecycle::Proposed])
        .scan_edges(
            ScanRequest::default()
                .src_uris(["/a", "/b"])
                .dst_uris(["/c"]),
        )
        .collect_all()
        .await
        .unwrap();
    assert_eq!(edges[0].edge.edge_id, BIG);
    assert_eq!(edges[0].edge.dst_mention, Some(5));
    assert!(edges[0].dst.is_none());
    let mentions = db
        .scan_mentions(ScanRequest::in_force().target(ScanTarget::Edges))
        .collect_all()
        .await
        .unwrap();
    assert_eq!(mentions[0].mention.state.confidence, 9000);
    db.scan_edges(
        ScanRequest::default()
            .src_uri_prefix("/us/")
            .dst_uri_prefix("/eu/"),
    )
    .collect_all()
    .await
    .unwrap();
    let seen = m.seen();
    assert_eq!(
        seen[2].json(),
        json!({"target": "edges", "filter": {"src_uri_prefix": "/us/", "dst_uri_prefix": "/eu/"}})
    );
    assert_eq!(
        seen[0].json(),
        json!({"lifecycle": ["proposed"], "target": "edges",
            "filter": {"src_uris": ["/a", "/b"], "dst_uris": ["/c"]}})
    );
    assert_eq!(
        seen[1].json(),
        json!({"target": "mentions"}),
        "the pager's target wins"
    );
}

fn change_row(tx: u64) -> Value {
    json!({"tx": tx, "seq": 0, "op": "correct", "entity": "version", "id": 5, "uri": null,
        "batch_id": "b", "cause": "request"})
}

#[tokio::test]
async fn changes_pager_runs_until_caught_up_or_to_tx() {
    let m = Mock::start(|s| match s.query.as_deref() {
        Some("from_tx=2") => ok(json!({"changes": [change_row(3)], "next_from_tx": 3,
            "head_tx": 5})),
        Some("from_tx=3") => ok(json!({"changes": [change_row(4), change_row(5)],
            "next_from_tx": 5, "head_tx": 5})),
        _ => ok(json!({"changes": [], "next_from_tx": 5, "head_tx": 5})),
    })
    .await;
    let db = m.client().database("d");
    let rows = db.changes(2, None).collect_all().await.unwrap();
    assert_eq!(rows.iter().map(|r| r.tx).collect::<Vec<_>>(), vec![3, 4, 5]);
    assert_eq!(rows[0].op, "correct");
    assert_eq!(m.seen().len(), 2, "stops at the head without an empty page");
    assert_eq!(m.seen()[0].path, "/v1/db/d/changes");
    assert_eq!(m.seen()[0].method, "GET");

    let bounded = db.changes(2, Some(4)).collect_all().await.unwrap();
    assert_eq!(
        bounded.iter().map(|r| r.tx).collect::<Vec<_>>(),
        vec![3, 4],
        "to_tx is inclusive and filters the last page"
    );
    assert_eq!(m.seen().len(), 4);
    assert!(db
        .changes(4, Some(4))
        .collect_all()
        .await
        .unwrap()
        .is_empty());
    assert_eq!(m.seen().len(), 4, "an empty range sends nothing");
    let tail = db.changes(5, None).collect_all().await.unwrap();
    assert!(tail.is_empty());
    assert_eq!(m.seen().len(), 5);
}

#[tokio::test]
async fn changes_pager_asks_for_created_by_only_when_set() {
    let m = Mock::start(|s| match s.query.as_deref() {
        Some("from_tx=0&include_created_by=true") => {
            let mut row = change_row(1);
            row["created_by"] = json!("alice");
            ok(json!({"changes": [row], "next_from_tx": 1, "head_tx": 1}))
        }
        _ => ok(json!({"changes": [change_row(1)], "next_from_tx": 1, "head_tx": 1})),
    })
    .await;
    let db = m.client().database("d");
    let plain = db.changes(0, None).collect_all().await.unwrap();
    assert_eq!(plain[0].created_by, None);
    let rows = db
        .changes(0, None)
        .include_created_by(true)
        .collect_all()
        .await
        .unwrap();
    assert_eq!(rows[0].created_by.as_deref(), Some("alice"));
    assert_eq!(m.seen()[0].query.as_deref(), Some("from_tx=0"));
}

#[test]
fn batch_ids_of_keyed_writes_match_the_shared_vectors() {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../conformance/http-contract/batch-ids.json");
    let v: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    for c in v["idempotency"].as_array().unwrap() {
        assert_eq!(
            normadb_client::idempotency_batch_id(
                c["principal"].as_str().unwrap(),
                c["key"].as_str().unwrap()
            ),
            c["batch_id"].as_str().unwrap()
        );
    }
    for c in v["sync"].as_array().unwrap() {
        assert_eq!(
            normadb_client::sync_batch_id(c["key"].as_str().unwrap()),
            c["batch_id"].as_str().unwrap()
        );
    }
}
