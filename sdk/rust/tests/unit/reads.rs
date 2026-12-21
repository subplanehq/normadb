use normadb_client::{
    AuditRecord, ClosureRef, Direction, EffectiveInterval, ErrorKind, Lifecycle, LookupVersion,
    PatchField, QueryRequest, Span, Verdict,
};
use serde_json::{json, Value};

use crate::{ctx, node_json, not_found, offline, ok, pack_json, version_json, Mock, BIG};

#[tokio::test]
async fn query_parses_pack_explain_and_u64_ids() {
    let m = Mock::start(|_| {
        let mut p = pack_json();
        p["explain"] = json!({"segments_total": 3, "segments_pruned": 1, "eligible_versions": 2,
            "eligible_passages": 2, "candidates_per_channel": {"lexical": 2}, "lists_probed": 0,
            "graph_entries_read": 4, "hint_pruned_nodes": 0});
        ok(p)
    })
    .await;
    let db = m.client().database("law");
    let pack = db
        .at()
        .as_of("2024-05-01")
        .assertion_cutoff("2024-05-01")
        .lifecycle([Lifecycle::Proposed, Lifecycle::Verified])
        .query("notice")
        .nodes(["/s"])
        .explain(true)
        .await
        .unwrap();
    assert_eq!(pack.context.tx, BIG, "IDs above 2^53 are exact");
    assert_eq!(pack.context.assertion_cutoff.as_deref(), Some("2024-05-01"));
    assert_eq!(pack.omitted.undated_versions, 2);
    assert_eq!(pack.explain().unwrap().segments_total, Some(3));
    let it = &pack.items[0];
    assert_eq!(it.scores.final_score, -5);
    assert_eq!(it.treatment[0].asserted_at.as_deref(), Some("2024-09-01"));
    assert_eq!(it.treatment[0].end_asserted_at, None);
    assert_eq!(it.version.effective_to, None);
    assert_eq!(
        m.seen()[0].json(),
        json!({"as_of": "2024-05-01", "assertion_cutoff": "2024-05-01",
        "lifecycle": ["proposed", "verified"], "query": {"text": "notice"},
        "filter": {"nodes": ["/s"]}, "explain": true})
    );
    assert_eq!(pack.request().query.text.as_deref(), Some("notice"));

    let rec = pack.audit_record();
    assert_eq!(
        rec.request.read.tx,
        Some(BIG),
        "the record pins the served tx"
    );
    assert_eq!(rec.request.read.as_of.as_deref(), Some("2024-05-01"));
    assert_eq!(rec.token, "tok");
    assert_eq!(rec.expect_result_sha256, "res");
    let rt: AuditRecord = serde_json::from_str(&serde_json::to_string(&rec).unwrap()).unwrap();
    assert_eq!(rt, rec, "audit records round-trip through JSON");
}

#[tokio::test]
async fn query_builders_cover_vectors_closure_and_budget() {
    let m = Mock::start(|_| ok(pack_json())).await;
    let db = m.client().database("d");
    db.query("x")
        .vector_in("dense", vec![0.5])
        .lang("en")
        .scope("us/ny")
        .kinds(["statute_section"])
        .variants(["en"])
        .top_k(5)
        .closure("default")
        .max_tokens(1000)
        .include_attrs(true)
        .send()
        .await
        .unwrap();
    db.query_vector("dense", vec![1.0])
        .no_closure()
        .max_bytes(2048)
        .await
        .unwrap();
    db.query("y").vector(vec![0.25]).await.unwrap();
    db.query("z")
        .include_attr_keys(["title", "lang", "title"])
        .await
        .unwrap();
    let seen = m.seen();
    assert_eq!(seen[3].json()["include_attrs"], json!(["lang", "title"]));
    let first = seen[0].json();
    assert_eq!(first["query"]["text"], "x");
    assert_eq!(first["query"]["lang"], "en");
    assert_eq!(first["query"]["vectors"]["dense"], json!([0.5]));
    assert_eq!(first["closure"], "default");
    assert_eq!(first["retrieval"]["top_k"], 5);
    assert_eq!(first["budget"]["max_tokens"], 1000);
    assert_eq!(first["filter"]["scope"], json!(["us/ny"]));
    assert_eq!(first["include_attrs"], true);
    assert_eq!(first["filter"]["kinds"], json!(["statute_section"]));
    let second = seen[1].json();
    assert!(second["query"].get("text").is_none());
    assert_eq!(second["closure"], Value::Null, "no_closure sends null");
    assert_eq!(second["budget"]["max_bytes"], 2048);
    let third = seen[2].json();
    assert_eq!(
        third["query"]["vectors"],
        json!({"default": [0.25]}),
        "vector() is the default space"
    );
}

#[tokio::test]
async fn version_projections_round_trip() {
    let details = json!({
        "attrs": {"population": "100"},
        "facets": {"regulator": "fda"},
        "created_by": "alice",
        "created_tx": BIG + 2,
        "reviews": [{"review_id": BIG, "principal": "bob", "principal_class": "human",
            "verdict": "approve", "tier": "reviewed", "note": "checked", "tx": BIG + 1}]
    });
    let m = Mock::start(move |s| match s.path.as_str() {
        "/v1/db/d/query" => {
            let mut p = pack_json();
            for (k, v) in details.as_object().unwrap() {
                p["items"][0]["version"][k] = v.clone();
            }
            ok(p)
        }
        "/v1/db/d/lookup" => {
            let mut v = version_json(
                1,
                json!({"effective_from": "2020-01-01", "effective_to": null}),
            );
            for (k, x) in details.as_object().unwrap() {
                v[k] = x.clone();
            }
            ok(json!({"context": ctx(Value::Null),
                "results": [{"node": node_json("/s", 7), "versions": [v]}]}))
        }
        _ => not_found(),
    })
    .await;
    let db = m.client().database("d");
    let pack = db
        .query("x")
        .include_attrs(true)
        .include_facets(true)
        .include_reviews(true)
        .include_created_by(true)
        .include_created_tx(true)
        .await
        .unwrap();
    let qv = &pack.items[0].version;
    assert_eq!(qv.details.created_tx, Some(BIG + 2));
    assert_eq!(qv.details.attrs.as_ref().unwrap()["population"], "100");
    assert_eq!(qv.details.facets.as_ref().unwrap()["regulator"], "fda");
    assert_eq!(qv.details.created_by.as_deref(), Some("alice"));
    let re = &qv.details.reviews.as_ref().unwrap()[0];
    assert_eq!(re.review_id, BIG);
    assert_eq!(re.verdict, Verdict::Approve);
    assert_eq!(re.tx, BIG + 1);
    let sent = m.seen()[0].json();
    for key in [
        "include_attrs",
        "include_facets",
        "include_reviews",
        "include_created_by",
        "include_created_tx",
    ] {
        assert_eq!(sent[key], json!(true), "{key}");
    }
    let got = db
        .get("/s")
        .include_created_by(true)
        .include_created_tx(true)
        .await
        .unwrap()
        .unwrap();
    let lv = &got.versions[0].as_current().unwrap().version;
    assert_eq!(lv.details.created_by.as_deref(), Some("alice"));
    assert_eq!(lv.details.created_tx, Some(BIG + 2));
    assert_eq!(m.seen()[1].json()["include_created_by"], true);
    assert_eq!(m.seen()[1].json()["include_created_tx"], true);
}

#[tokio::test]
async fn query_needs_text_or_vectors_and_valid_cutoff() {
    let db = offline().database("d");
    let e = db
        .query_vector("dense", vec![1.0])
        .vectors(Default::default())
        .await
        .unwrap_err();
    assert_eq!(e.kind(), ErrorKind::Validation, "{e}");
    let e = db
        .at()
        .assertion_cutoff("2024-5-1")
        .query("x")
        .await
        .unwrap_err();
    assert_eq!(e.kind(), ErrorKind::Validation, "{e}");
    assert_eq!(e.code(), "invalid_request");
    let e = db
        .at()
        .assertion_cutoff("2024-5-1")
        .get("/s")
        .await
        .unwrap_err();
    assert_eq!(e.kind(), ErrorKind::Validation, "{e}");
}

#[tokio::test]
async fn query_phrase_sends_phrase_and_is_exclusive_with_text() {
    let m = Mock::start(|_| ok(pack_json())).await;
    let db = m.client().database("d");
    db.query_phrase("pay workers").lang("en").await.unwrap();
    let sent = m.seen()[0].json();
    assert_eq!(sent["query"]["phrase"], "pay workers");
    assert!(sent["query"].get("text").is_none());
    let offline = offline().database("d");
    let e = offline.query("x").phrase("x y").await.unwrap_err();
    assert_eq!(e.kind(), ErrorKind::Validation, "{e}");
    assert_eq!(e.param(), Some("query.phrase"));
    let e = offline.query_phrase("").await.unwrap_err();
    assert_eq!(e.kind(), ErrorKind::Validation, "{e}");
}

#[test]
fn closure_patch_field_on_query() {
    let mut q = QueryRequest::text("t");
    assert!(!serde_json::to_value(&q)
        .unwrap()
        .as_object()
        .unwrap()
        .contains_key("closure"));
    q.closure = PatchField::Null;
    assert_eq!(serde_json::to_value(&q).unwrap()["closure"], Value::Null);
    q.closure = PatchField::Set(ClosureRef::Name("default".into()));
    assert_eq!(
        serde_json::to_value(&q).unwrap()["closure"],
        json!("default")
    );
    let back: QueryRequest =
        serde_json::from_value(json!({"query": {"text": "t"}, "closure": null})).unwrap();
    assert_eq!(back.closure, PatchField::Null);
}

#[tokio::test]
async fn replay_sends_the_record_and_reads_the_match_flag() {
    let m = Mock::start(|s| {
        if s.path.ends_with("/query") {
            return ok(pack_json());
        }
        let mut p = pack_json();
        p["match"] = json!(true);
        ok(p)
    })
    .await;
    let db = m.client().database("law");
    let pack = db.at().as_of("2024-05-01").query("x").await.unwrap();
    let r = db.replay(&pack.audit_record()).await.unwrap();
    assert_eq!(r.matches, Some(true));
    assert_eq!(r.pack.result_sha256, "res");
    let sent = m.seen()[1].json();
    assert_eq!(m.seen()[1].path, "/v1/db/law/replay");
    assert_eq!(sent["expect_result_sha256"], "res");
    assert_eq!(sent["token"], "tok");
    assert_eq!(sent["request"]["as_of"], "2024-05-01");
    assert_eq!(sent["request"]["tx"], json!(BIG));
}

#[tokio::test]
async fn get_and_lookup_parse_current_and_history() {
    let m = Mock::start(|s| {
        let body = s.json();
        let node = node_json("/s", 7);
        if body["history"] == json!(true) {
            ok(json!({"context": ctx(Value::Null), "results": [
                {"node": node, "versions": [
                    version_json(1, json!({"void": false,
                        "effective": [{"from": "2020-01-01", "to": "2024-01-01"}]})),
                    version_json(2, json!({"void": true, "valid_from": "2024-01-01",
                        "effective": [{"from": "2024-01-01", "to": null}]})),
                ]}, null]}))
        } else if body["uris"] == json!(["/none"]) {
            ok(json!({"context": ctx(Value::Null), "results": [null]}))
        } else {
            ok(json!({"context": ctx(Value::Null), "results": [
                {"node": node, "versions": [version_json(1, json!({"effective_from": "2020-01-01",
                    "effective_to": null, "text": "hello", "state_hash": "ab"}))]}]}))
        }
    })
    .await;
    let db = m.client().database("d");
    let view = db.at().as_of("2024-05-01");

    let one = view.get("/s").include_text(true).await.unwrap().unwrap();
    let v = &one.versions[0];
    assert!(!v.is_history());
    assert_eq!(v.text(), Some("hello"));
    assert_eq!(v.state_hash(), Some("ab"));
    assert_eq!(v.version_id(), 1);
    assert!(view.get("/none").await.unwrap().is_none());

    let hist = view
        .lookup(["/s", "/none"])
        .history(true)
        .node_ids([7])
        .await
        .unwrap();
    assert!(hist.results[1].is_none());
    let hv = &hist.results[0].as_ref().unwrap().versions;
    assert!(hv.iter().all(LookupVersion::is_history));
    let h0 = hv[0].as_history().unwrap();
    assert_eq!(
        h0.effective,
        vec![EffectiveInterval::new(
            Some("2020-01-01"),
            Some("2024-01-01")
        )]
    );
    assert!(hv[1].as_history().unwrap().void);

    let bodies: Vec<Value> = m.seen().iter().map(crate::Seen::json).collect();
    assert_eq!(
        bodies[0],
        json!({"as_of": "2024-05-01", "uris": ["/s"], "include_text": true})
    );
    assert_eq!(bodies[2]["history"], json!(true));
    assert_eq!(bodies[2]["node_ids"], json!([7]));
}

#[tokio::test]
async fn traverse_returns_one_page_with_its_cursor() {
    let m = Mock::start(|s| {
        let entry = |id: u64| {
            json!({"edge_id": id, "kind": "cites", "severity": 0,
            "far": node_json("/f", 2),
            "state": {"valid_from": null, "valid_to": "2024-10-01", "asserted_at": "2024-09-01",
                      "end_asserted_at": "2025-02-01", "lifecycle": "verified", "tier": null,
                      "flags": []},
            "evidence": null, "created_tx": BIG,
            "source": {"uri": "https://example.org/e", "producer": "p"}})
        };
        if s.json().get("cursor").is_none() {
            ok(
                json!({"context": ctx(Value::Null), "node": null, "entries": [entry(1)],
                "next_cursor": "c1"}),
            )
        } else {
            ok(
                json!({"context": ctx(Value::Null), "node": null, "entries": [entry(2)],
                "next_cursor": null}),
            )
        }
    })
    .await;
    let db = m.client().database("d");
    let page = db
        .traverse("/s", Direction::In)
        .kinds(["cites"])
        .limit(1)
        .await
        .unwrap();
    assert_eq!(page.entries[0].edge_id, 1);
    assert_eq!(
        page.entries[0].state.end_asserted_at.as_deref(),
        Some("2025-02-01")
    );
    let next = page.next_cursor.clone().unwrap();
    let page = db
        .traverse("/s", Direction::In)
        .cursor(next)
        .include_attrs(true)
        .include_source(true)
        .await
        .unwrap();
    assert_eq!(page.entries[0].edge_id, 2);
    assert_eq!(page.entries[0].created_tx, BIG);
    assert_eq!(
        page.entries[0].source.as_ref().map(|s| s.uri.as_str()),
        Some("https://example.org/e")
    );
    assert!(page.next_cursor.is_none());
    let seen = m.seen();
    assert_eq!(
        seen[0].json(),
        json!({"node": "/s", "direction": "in", "edge_kinds": ["cites"], "limit": 1})
    );
    assert_eq!(seen[1].json()["cursor"], "c1");
    assert_eq!(seen[1].json()["include_source"], true);
    assert_eq!(seen[1].json()["include_attrs"], true);
}

#[tokio::test]
async fn edge_reads_send_and_parse_the_edge_metadata_projection() {
    let review = json!({"review_id": BIG, "principal": "bob", "principal_class": "human",
        "verdict": "approve", "tier": null, "note": null, "tx": BIG + 1,
        "committed_at": 1_700_000_000_000_001_i64});
    let entry = json!({"edge_id": BIG, "kind": "cites", "severity": 0,
        "far": node_json("/t", 8), "state": {"lifecycle": "verified"}, "evidence": null,
        "created_tx": BIG, "reviews": [review], "created_by": "alice",
        "committed_at": 1_700_000_000_000_000_i64, "batch_id": "01ARZ3NDEKTSV4RRFFQ69G5FAV"});
    let m = Mock::start(move |_| {
        ok(
            json!({"context": ctx(Value::Null), "node": node_json("/s", 7),
            "entries": [entry.clone()], "next_cursor": null}),
        )
    })
    .await;
    let db = m.client().database("d");
    let page = db
        .traverse("/s", Direction::Out)
        .include_reviews(true)
        .include_created_by(true)
        .include_committed_at(true)
        .include_batch_id(true)
        .await
        .unwrap();
    let d = &page.entries[0].details;
    assert_eq!(d.created_by.as_deref(), Some("alice"));
    assert_eq!(d.committed_at, Some(1_700_000_000_000_000));
    assert_eq!(d.batch_id.as_deref(), Some("01ARZ3NDEKTSV4RRFFQ69G5FAV"));
    let r = &d.reviews.as_ref().unwrap()[0];
    assert_eq!(
        (r.review_id, r.committed_at),
        (BIG, Some(1_700_000_000_000_001))
    );
    let sent = m.seen()[0].json();
    for key in [
        "include_reviews",
        "include_created_by",
        "include_committed_at",
        "include_batch_id",
    ] {
        assert_eq!(sent[key], json!(true), "{key}");
    }
    assert!(sent.get("include_attrs").is_none());
    let err = db
        .traverse("/s", Direction::Out)
        .include_facets(true)
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Validation);
    assert_eq!(m.seen().len(), 1, "rejected before sending");
}

#[tokio::test]
async fn text_sends_spans_with_the_view_context() {
    let m = Mock::start(|_| {
        ok(
            json!({"context": ctx(Value::Null), "spans": [{"span": {"version_id": BIG,
            "byte_start": 0, "byte_len": 5}, "text": "hello"}, null]}),
        )
    })
    .await;
    let db = m.client().database("d");
    let r = db.at().tx(41).text([Span::new(BIG, 0, 5)]).await.unwrap();
    assert_eq!(r.spans[0].as_ref().unwrap().text, "hello");
    assert_eq!(
        m.seen()[0].json(),
        json!({"tx": 41, "spans": [{"version_id": BIG, "byte_start": 0, "byte_len": 5}]})
    );
}

async fn first_error<T>(mut pager: normadb_client::Pager<T>) -> normadb_client::NormaError {
    pager.next().await.map(|_| ()).unwrap_err()
}

#[track_caller]
fn refused(e: normadb_client::NormaError, param: &str) {
    assert_eq!(
        (e.kind(), e.code(), e.param()),
        (ErrorKind::Validation, "invalid_request", Some(param)),
        "{e}"
    );
}

#[tokio::test]
async fn local_read_refusals_name_the_wire_member() {
    use normadb_client::wire::ValidFromRange;
    use normadb_client::ScanRequest;
    let db = offline().database("d");
    refused(db.lookup(Vec::<String>::new()).await.unwrap_err(), "uris");
    for limit in [0, 1001] {
        let e = db.traverse("/s", Direction::Out).limit(limit).await;
        refused(e.unwrap_err(), "limit");
    }
    refused(db.query("").await.unwrap_err(), "query.text");
    for k in [0, 101] {
        refused(db.query("x").top_k(k).await.unwrap_err(), "retrieval.top_k");
    }
    refused(
        db.at().as_of("2024-5-1").get("/s").await.unwrap_err(),
        "as_of",
    );
    refused(
        db.at().assertion_cutoff("x").query("x").await.unwrap_err(),
        "assertion_cutoff",
    );
    let lower_twice = ValidFromRange {
        gte: Some("2020-01-01".into()),
        gt: Some("2020-01-01".into()),
        ..ValidFromRange::default()
    };
    for (req, param) in [
        (ScanRequest::in_force().limit(0), "page.limit"),
        (ScanRequest::in_force().limit(1001), "page.limit"),
        (ScanRequest::in_force().include_superseded(true), "mode"),
        (
            ScanRequest::timeline(Some("2024-01-01"), Some("2023-01-01")),
            "window",
        ),
        (
            ScanRequest::timeline(Some("2024-1-01"), None),
            "window.from",
        ),
        (
            ScanRequest::in_force().valid_from(lower_twice),
            "valid_from",
        ),
        (ScanRequest::in_force().text(0), "text.max_bytes_per_row"),
        (ScanRequest::in_force().max_bytes(0), "budget.max_bytes"),
        (ScanRequest::in_force().src_uri("/a"), "filter"),
    ] {
        refused(first_error(db.scan(req)).await, param);
    }
    refused(
        first_error(db.scan_edges(ScanRequest::in_force().text(64))).await,
        "target",
    );
    refused(
        first_error(db.scan_mentions(ScanRequest::timeline(None::<String>, None))).await,
        "target",
    );
    refused(
        first_error(db.scan_edges(ScanRequest::in_force().src_uri("/a").src_uris(["/b"]))).await,
        "filter.src_uris",
    );
    let many = (0..101).map(|i| format!("/n{i}"));
    refused(
        first_error(db.scan_edges(ScanRequest::in_force().dst_uris(many))).await,
        "filter.dst_uris",
    );
    refused(
        first_error(db.scan_edges(ScanRequest::in_force().src_uri("/a").src_uri_prefix("/b")))
            .await,
        "filter.src_uri_prefix",
    );
    refused(
        first_error(
            db.scan_edges(
                ScanRequest::in_force()
                    .dst_uris(["/a"])
                    .dst_uri_prefix("/b"),
            ),
        )
        .await,
        "filter.dst_uri_prefix",
    );
    refused(
        first_error(db.scan_edges(ScanRequest::in_force().src_uri_prefix(""))).await,
        "filter.src_uri_prefix",
    );
    refused(
        first_error(db.scan(ScanRequest::in_force().dst_uri_prefix("/a"))).await,
        "filter",
    );
    let keys: Vec<String> = (0..101).map(|i| format!("k{i}")).collect();
    refused(
        first_error(db.scan(ScanRequest::in_force().include_attr_keys(keys.clone()))).await,
        "include_attrs",
    );
}
