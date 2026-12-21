//! HTTP reads over edges: traverse attrs and source opt-ins, `created_tx`,
//! traverse byte budgets, and endpoint URI, URI list and URI prefix
//! filters.
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use common::*;
use serde_json::{json, Value};

async fn seed(anon: &Client) -> (u64, u64, u64, u64) {
    create_legal(anon, "law", None).await;
    let a = seed_amendment(anon).await;
    let alice = anon.as_("alice-token");
    let st = committed(
        &alice,
        "law",
        &[(
            "edges",
            vec![
                json!({
                    "ref": "e3", "kind": "special_rule_of", "src": TS1, "dst": TS3,
                    "attrs": {"weight": "high", "note": "ratio"},
                    "source": source("https://example.org/edges/interprets"),
                    "state": {"valid_from": "2020-01-01", "asserted_at": "2019-12-01",
                              "tier": "machine"}
                }),
                json!({
                    "ref": "e4", "kind": "special_rule_of", "src": TS3, "dst": TS1,
                    "source": source("https://example.org/edges/amends"),
                    "state": {"valid_from": "2020-01-01", "asserted_at": "2019-12-01",
                              "tier": "machine"}
                }),
            ],
        )],
    )
    .await;
    let id = |r: &str| st["assigned"]["edges"][r].as_u64().unwrap();
    (a.e1, a.e2, id("e3"), id("e4"))
}

fn edge_ids(page: &Value) -> Vec<u64> {
    page["edges"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["edge"]["edge_id"].as_u64().unwrap())
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn traverse_attrs_are_opt_in() {
    let server = start(static_config(standard_tokens())).await;
    let anon = Client::new(server.addr(), None);
    let reader = anon.as_("reader-token");
    let (_, _, e3, _) = seed(&anon).await;
    let base = json!({
        "as_of": "2024-03-01", "lifecycle": ["proposed", "verified"],
        "node": TS1, "direction": "out", "edge_kinds": ["special_rule_of"]
    });
    let omitted = reader.post("/v1/db/law/traverse", &base).await.ok(200);
    assert_eq!(omitted["entries"].as_array().unwrap().len(), 1, "{omitted}");
    assert_eq!(omitted["entries"][0]["edge_id"], e3);
    assert!(
        omitted["entries"][0].get("attrs").is_none(),
        "attrs are opt-in: {omitted}"
    );
    let mut false_body = base.clone();
    false_body["include_attrs"] = json!(false);
    let explicit_false = reader
        .post("/v1/db/law/traverse", &false_body)
        .await
        .ok(200);
    assert_eq!(omitted, explicit_false);
    let mut true_body = base;
    true_body["include_attrs"] = json!(true);
    let with = reader.post("/v1/db/law/traverse", &true_body).await.ok(200);
    assert_eq!(
        with["entries"][0]["attrs"],
        json!({"note": "ratio", "weight": "high"})
    );
    assert_eq!(with["node"], omitted["node"]);
    assert_eq!(with["next_cursor"], omitted["next_cursor"]);
    let mut keys_body = true_body.clone();
    keys_body["include_attrs"] = json!(["weight", "absent"]);
    let keys = reader.post("/v1/db/law/traverse", &keys_body).await.ok(200);
    assert_eq!(keys["entries"][0]["attrs"], json!({"weight": "high"}));
    keys_body["include_attrs"] = json!("weight");
    let r = reader.post("/v1/db/law/traverse", &keys_body).await;
    assert_eq!((r.status, r.code().as_str()), (400, "invalid_request"));
}

#[tokio::test(flavor = "multi_thread")]
async fn edge_scans_filter_by_src_and_dst_uri() {
    let server = start(static_config(standard_tokens())).await;
    let anon = Client::new(server.addr(), None);
    let reader = anon.as_("reader-token");
    let (e1, e2, e3, e4) = seed(&anon).await;
    let mut body = json!({
        "target": "edges", "mode": "timeline", "as_of": "2024-03-01",
        "lifecycle": ["proposed", "verified"], "count": true,
        "filter": {"src_uri": TS1}
    });
    let r = reader.post("/v1/db/law/scan", &body).await.ok(200);
    assert_eq!(edge_ids(&r), vec![e3], "{r}");
    assert_eq!(r["total_count"], 1);

    let mut src_ts3 = vec![e2, e4];
    src_ts3.sort_unstable();
    body["filter"] = json!({"src_uri": TS3});
    let r = reader.post("/v1/db/law/scan", &body).await.ok(200);
    assert_eq!(edge_ids(&r), src_ts3, "{r}");
    assert_eq!(r["total_count"], 2);

    let mut dst_ts1 = vec![e1, e4];
    dst_ts1.sort_unstable();
    body["filter"] = json!({"dst_uri": TS1});
    let r = reader.post("/v1/db/law/scan", &body).await.ok(200);
    assert_eq!(edge_ids(&r), dst_ts1, "{r}");

    body["filter"] = json!({"src_uri": TS1, "dst_uri": TS3});
    let r = reader.post("/v1/db/law/scan", &body).await.ok(200);
    assert_eq!(edge_ids(&r), vec![e3], "{r}");

    body["filter"] = json!({"src_uri": TS3, "kinds": ["special_rule_of"]});
    let r = reader.post("/v1/db/law/scan", &body).await.ok(200);
    assert_eq!(edge_ids(&r), vec![e4], "{r}");

    body["filter"] = json!({"src_uri": TS3});
    body["count"] = json!(false);
    body["page"] = json!({"limit": 1});
    let first = reader.post("/v1/db/law/scan", &body).await.ok(200);
    let cursor = first["next_cursor"].as_str().unwrap().to_owned();
    body["page"] = json!({"limit": 1, "cursor": cursor});
    let second = reader.post("/v1/db/law/scan", &body).await.ok(200);
    let mut all = edge_ids(&first);
    all.extend(edge_ids(&second));
    assert_eq!(all, src_ts3);
    assert!(second["next_cursor"].is_null(), "{second}");

    body["page"] = json!({});
    body["count"] = json!(true);
    body["filter"] = json!({"src_uri": "/no/such/node"});
    let r = reader.post("/v1/db/law/scan", &body).await.ok(200);
    assert!(edge_ids(&r).is_empty() && r["total_count"] == 0, "{r}");

    for (target, filter) in [
        ("versions", json!({"src_uri": TS1})),
        ("mentions", json!({"dst_uri": TS1})),
    ] {
        let bad = json!({"target": target, "as_of": "2024-03-01", "filter": filter});
        let r = reader.post("/v1/db/law/scan", &bad).await;
        assert_eq!((r.status, r.code().as_str()), (400, "invalid_request"));
    }
    let q = json!({"query": {"text": "wages"}, "as_of": "2024-03-01",
                   "filter": {"src_uri": TS1}});
    let r = reader.post("/v1/db/law/query", &q).await;
    assert_eq!((r.status, r.code().as_str()), (400, "invalid_request"));
}

#[tokio::test(flavor = "multi_thread")]
async fn traverse_source_is_opt_in_and_entries_carry_created_tx() {
    let server = start(static_config(standard_tokens())).await;
    let anon = Client::new(server.addr(), None);
    let reader = anon.as_("reader-token");
    let (_, _, e3, _) = seed(&anon).await;
    let scan = json!({
        "target": "edges", "as_of": "2024-03-01", "lifecycle": ["proposed", "verified"],
        "filter": {"src_uri": TS1}
    });
    let row = reader.post("/v1/db/law/scan", &scan).await.ok(200);
    let edge = &row["edges"][0]["edge"];
    assert_eq!(edge["edge_id"], e3);
    let base = json!({
        "as_of": "2024-03-01", "lifecycle": ["proposed", "verified"],
        "node": TS1, "direction": "out", "edge_kinds": ["special_rule_of"]
    });
    let plain = reader.post("/v1/db/law/traverse", &base).await.ok(200);
    let entry = &plain["entries"][0];
    assert_eq!(entry["created_tx"], edge["created_tx"], "{plain}");
    assert!(entry["created_tx"].as_u64().is_some_and(|t| t > 0));
    assert!(entry.get("source").is_none(), "source is opt-in: {plain}");
    let mut off = base.clone();
    off["include_source"] = json!(false);
    assert_eq!(
        reader.post("/v1/db/law/traverse", &off).await.ok(200),
        plain
    );
    let mut on = base;
    on["include_source"] = json!(true);
    let with = reader.post("/v1/db/law/traverse", &on).await.ok(200);
    assert_eq!(with["entries"][0]["source"], edge["source"]);
    assert_eq!(
        with["entries"][0]["source"]["uri"],
        "https://example.org/edges/interprets"
    );
    assert!(with["entries"][0].get("attrs").is_none());
    assert_eq!(with["node"], plain["node"]);
    assert_eq!(with["next_cursor"], plain["next_cursor"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn edge_scans_filter_by_uri_lists() {
    let server = start(static_config(standard_tokens())).await;
    let anon = Client::new(server.addr(), None);
    let reader = anon.as_("reader-token");
    let (e1, e2, e3, e4) = seed(&anon).await;
    let sorted = |mut v: Vec<u64>| {
        v.sort_unstable();
        v
    };
    let body = |filter: Value| {
        json!({
            "target": "edges", "mode": "timeline", "as_of": "2024-03-01",
            "lifecycle": ["proposed", "verified"], "count": true, "filter": filter
        })
    };
    for (filter, want) in [
        (json!({"src_uris": [TS1, TS3]}), sorted(vec![e2, e3, e4])),
        (json!({"dst_uris": [TS1, TS2]}), sorted(vec![e1, e2, e4])),
        (
            json!({"src_uris": [TS2, TS3], "dst_uris": [TS1]}),
            sorted(vec![e1, e4]),
        ),
        (
            json!({"src_uri": TS3, "dst_uris": [TS1, TS2]}),
            sorted(vec![e2, e4]),
        ),
        (json!({"src_uris": [TS1, "/no/such/node"]}), vec![e3]),
        (json!({"src_uris": ["/no/such/node"]}), vec![]),
    ] {
        let r = reader
            .post("/v1/db/law/scan", &body(filter.clone()))
            .await
            .ok(200);
        assert_eq!(edge_ids(&r), want, "{filter}");
        assert_eq!(r["total_count"], want.len(), "{filter}");
    }
    let one = reader
        .post("/v1/db/law/scan", &body(json!({"src_uri": TS1})))
        .await
        .ok(200);
    let list = reader
        .post("/v1/db/law/scan", &body(json!({"src_uris": [TS1]})))
        .await
        .ok(200);
    assert_eq!(one["edges"], list["edges"]);

    let at_max: Vec<String> = (0..100).map(|i| format!("/no/such/{i}")).collect();
    let r = reader
        .post("/v1/db/law/scan", &body(json!({"src_uris": at_max})))
        .await
        .ok(200);
    assert_eq!(r["total_count"], 0);
    let too_many: Vec<String> = (0..101).map(|i| format!("/no/such/{i}")).collect();
    for filter in [
        json!({"src_uris": too_many}),
        json!({"dst_uris": too_many}),
        json!({"src_uri": TS1, "src_uris": [TS2]}),
        json!({"dst_uri": TS1, "dst_uris": [TS2]}),
    ] {
        let r = reader.post("/v1/db/law/scan", &body(filter.clone())).await;
        assert_eq!(
            (r.status, r.code().as_str()),
            (400, "invalid_request"),
            "{filter}"
        );
    }
    for (target, filter) in [
        ("versions", json!({"src_uris": [TS1]})),
        ("mentions", json!({"dst_uris": [TS1]})),
    ] {
        let bad = json!({"target": target, "as_of": "2024-03-01", "filter": filter});
        let r = reader.post("/v1/db/law/scan", &bad).await;
        assert_eq!((r.status, r.code().as_str()), (400, "invalid_request"));
    }
    let q = json!({"query": {"text": "wages"}, "as_of": "2024-03-01",
                   "filter": {"dst_uris": [TS1]}});
    let r = reader.post("/v1/db/law/query", &q).await;
    assert_eq!((r.status, r.code().as_str()), (400, "invalid_request"));
}

#[tokio::test(flavor = "multi_thread")]
async fn edge_reads_return_reviews_author_commit_time_and_the_keyed_batch() {
    let server = start(static_config(standard_tokens())).await;
    let anon = Client::new(server.addr(), None);
    create_legal(&anon, "law", None).await;
    seed_amendment(&anon).await;
    let writer = anon.as_("writer-token");
    let key = "import/edge-0001";
    let body = json!({
        "edges": [{
            "ref": "e", "kind": "special_rule_of", "src": TS1, "dst": TS3,
            "attrs": {"weight": "high"},
            "source": source("https://example.org/edges/keyed"),
            "state": {"valid_from": "2020-01-01", "asserted_at": "2019-12-01",
                      "tier": "machine"}
        }]
    });
    let out = writer
        .post_keyed("/v1/db/law/mutate", &body, key)
        .await
        .ok(200);
    let e = out["assigned"]["edges"]["e"].as_u64().unwrap();
    let tx = out["tx"].as_u64().unwrap();
    anon.as_("bob-token")
        .post(
            "/v1/db/law/reviews",
            &json!({"reviews": [{"target": {"type": "edge", "id": e},
                                 "verdict": "approve", "note": "bob checked"}]}),
        )
        .await
        .ok(200);
    let alice = anon.as_("alice-token");
    let manifest = |t: u64| {
        let alice = alice.clone();
        async move {
            alice
                .get(&format!("/v1/db/law/manifests/{t}"))
                .await
                .ok(200)["committed_at"]
                .as_i64()
                .unwrap()
        }
    };
    let committed_at = manifest(tx).await;
    let batch_id = normadb_protocol::idempotency_batch_id("writer", key);
    let reader = anon.as_("reader-token");
    let flags = json!({
        "include_reviews": true, "include_created_by": true,
        "include_committed_at": true, "include_batch_id": true
    });
    let mut scan = json!({
        "target": "edges", "as_of": "2024-03-01",
        "lifecycle": ["proposed", "verified"], "filter": {"src_uri": TS1, "dst_uri": TS3}
    });
    let plain = reader.post("/v1/db/law/scan", &scan).await.ok(200);
    let plain_edge = &plain["edges"][0]["edge"];
    for k in ["reviews", "created_by", "committed_at", "batch_id"] {
        assert!(plain_edge.get(k).is_none(), "{k}: {plain_edge}");
    }
    scan.as_object_mut()
        .unwrap()
        .extend(flags.as_object().unwrap().clone());
    let full = reader.post("/v1/db/law/scan", &scan).await.ok(200);
    let edge = full["edges"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| &r["edge"])
        .find(|r| r["edge_id"] == json!(e))
        .unwrap()
        .clone();
    assert_eq!(edge["created_by"], "writer");
    assert_eq!(edge["batch_id"], json!(batch_id));
    assert_eq!(edge["committed_at"], json!(committed_at));
    assert_eq!(edge["attrs"], json!({"weight": "high"}));
    for (keys, want) in [
        (json!(["weight", "absent"]), json!({"weight": "high"})),
        (json!(["absent"]), json!({})),
    ] {
        let mut narrowed = scan.clone();
        narrowed["include_attrs"] = keys;
        let r = reader.post("/v1/db/law/scan", &narrowed).await.ok(200);
        let row = r["edges"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| &r["edge"])
            .find(|r| r["edge_id"] == json!(e))
            .unwrap();
        assert_eq!(row["attrs"], want);
    }
    let review = &edge["reviews"][0];
    assert_eq!(review["principal"], "bob");
    assert_eq!(
        review["committed_at"],
        json!(manifest(review["tx"].as_u64().unwrap()).await)
    );
    let mut hop = json!({
        "as_of": "2024-03-01", "lifecycle": ["proposed", "verified"],
        "node": TS1, "direction": "out", "edge_kinds": ["special_rule_of"]
    });
    hop.as_object_mut()
        .unwrap()
        .extend(flags.as_object().unwrap().clone());
    let t = reader.post("/v1/db/law/traverse", &hop).await.ok(200);
    let entry = t["entries"]
        .as_array()
        .unwrap()
        .iter()
        .find(|x| x["edge_id"] == json!(e))
        .unwrap();
    for k in ["reviews", "created_by", "committed_at", "batch_id"] {
        assert_eq!(entry[k], edge[k], "{k}");
    }
    assert!(entry.get("attrs").is_none(), "traverse attrs stay opt-in");
    let mut facets = hop.clone();
    facets["include_facets"] = json!(true);
    let r = reader.post("/v1/db/law/traverse", &facets).await;
    assert_eq!((r.status, r.code().as_str()), (400, "invalid_request"));
    let changes = reader
        .get(&format!(
            "/v1/db/law/changes?from_tx={}&include_created_by=true",
            tx - 1
        ))
        .await
        .ok(200);
    let add = changes["changes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["op"] == "add" && c["entity"] == "edge" && c["id"] == json!(e))
        .unwrap();
    assert_eq!(add["batch_id"], json!(batch_id));
    assert_eq!(add["created_by"], "writer");
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn edge_scans_filter_by_uri_prefixes() {
    let server = start(static_config(standard_tokens())).await;
    let anon = Client::new(server.addr(), None);
    let reader = anon.as_("reader-token");
    let (e1, e2, e3, e4) = seed(&anon).await;
    let sorted = |mut v: Vec<u64>| {
        v.sort_unstable();
        v
    };
    let body = |filter: Value| {
        json!({
            "target": "edges", "mode": "timeline", "as_of": "2024-03-01",
            "lifecycle": ["proposed", "verified"], "count": true, "filter": filter
        })
    };
    for (filter, want) in [
        (
            json!({"src_uri_prefix": "/us/ny/lab/s20"}),
            sorted(vec![e1, e2, e3, e4]),
        ),
        (json!({"src_uri_prefix": TS3}), sorted(vec![e2, e4])),
        (
            json!({"src_uri_prefix": "/us/", "dst_uri_prefix": TS1}),
            sorted(vec![e1, e4]),
        ),
        (
            json!({"src_uri_prefix": "/us/ny/lab/", "dst_uris": [TS1, TS2]}),
            sorted(vec![e1, e2, e4]),
        ),
        (json!({"dst_uri_prefix": "/no/such/"}), vec![]),
    ] {
        let r = reader
            .post("/v1/db/law/scan", &body(filter.clone()))
            .await
            .ok(200);
        assert_eq!(edge_ids(&r), want, "{filter}");
        assert_eq!(r["total_count"], want.len(), "{filter}");
    }
    for filter in [
        json!({"src_uri_prefix": ""}),
        json!({"src_uri": TS1, "src_uri_prefix": "/us/"}),
        json!({"dst_uris": [TS1], "dst_uri_prefix": "/us/"}),
        json!({"dst_uri_prefix": "/us /"}),
    ] {
        let r = reader.post("/v1/db/law/scan", &body(filter.clone())).await;
        assert_eq!(
            (r.status, r.code().as_str()),
            (400, "invalid_request"),
            "{filter}"
        );
    }
    let bad = json!({"target": "mentions", "as_of": "2024-03-01",
                     "filter": {"src_uri_prefix": "/us/"}});
    let r = reader.post("/v1/db/law/scan", &bad).await;
    assert_eq!((r.status, r.code().as_str()), (400, "invalid_request"));
    let q = json!({"query": {"text": "wages"}, "as_of": "2024-03-01",
                   "filter": {"dst_uri_prefix": "/us/"}});
    let r = reader.post("/v1/db/law/query", &q).await;
    assert_eq!((r.status, r.code().as_str()), (400, "invalid_request"));
}

#[tokio::test(flavor = "multi_thread")]
async fn traverse_pages_charge_attrs_to_the_byte_budget() {
    let server = start(static_config(standard_tokens())).await;
    let anon = Client::new(server.addr(), None);
    let reader = anon.as_("reader-token");
    let (_, _, e3, _) = seed(&anon).await;
    let st = committed(
        &anon.as_("alice-token"),
        "law",
        &[(
            "edges",
            vec![json!({
                "ref": "big", "kind": "special_rule_of", "src": TS1, "dst": TS2,
                "attrs": {"blob": "x".repeat(3_000)},
                "source": source("https://example.org/edges/big"),
                "state": {"valid_from": "2020-01-01", "asserted_at": "2019-12-01",
                          "tier": "machine"}
            })],
        )],
    )
    .await;
    let big = st["assigned"]["edges"]["big"].as_u64().unwrap();
    let base = json!({
        "as_of": "2024-03-01", "lifecycle": ["proposed", "verified"],
        "node": TS1, "direction": "out", "edge_kinds": ["special_rule_of"]
    });
    let traverse = |extra: Value| {
        let mut body = base.clone();
        for (k, v) in extra.as_object().unwrap() {
            body[k] = v.clone();
        }
        let reader = reader.clone();
        async move { reader.post("/v1/db/law/traverse", &body).await.ok(200) }
    };
    let entries = |page: &Value| page["entries"].as_array().unwrap().clone();
    let size = |e: &Value| serde_json::to_vec(e).unwrap().len();
    let bare = traverse(json!({})).await;
    let full = traverse(json!({"include_attrs": true})).await;
    let ids: Vec<Value> = entries(&full)
        .iter()
        .map(|e| e["edge_id"].clone())
        .collect();
    assert_eq!(ids.len(), 2, "{full}");
    assert!(
        ids.contains(&json!(e3)) && ids.contains(&json!(big)),
        "{full}"
    );
    assert!(full["next_cursor"].is_null(), "{full}");

    let budget: usize = entries(&bare).iter().map(size).sum();
    let fits = traverse(json!({"budget": {"max_bytes": budget}})).await;
    assert_eq!(entries(&fits), entries(&bare), "{fits}");
    assert!(fits["next_cursor"].is_null(), "{fits}");

    let first = traverse(json!({"include_attrs": true, "budget": {"max_bytes": budget}})).await;
    assert_eq!(
        entries(&first).len(),
        1,
        "attrs count toward the budget: {first}"
    );
    let cursor = first["next_cursor"].as_str().unwrap().to_owned();
    let rest = traverse(json!({
        "include_attrs": true, "budget": {"max_bytes": budget}, "cursor": cursor
    }))
    .await;
    let mut paged = entries(&first);
    paged.extend(entries(&rest));
    assert_eq!(paged, entries(&full), "{rest}");
    assert!(rest["next_cursor"].is_null(), "{rest}");

    let one = traverse(json!({"include_attrs": true, "budget": {"max_bytes": 1}})).await;
    assert_eq!(entries(&one).len(), 1, "a page always holds one entry");

    let mut zero = base.clone();
    zero["budget"] = json!({"max_bytes": 0});
    let r = reader.post("/v1/db/law/traverse", &zero).await;
    assert_eq!((r.status, r.code().as_str()), (400, "invalid_request"));
}
