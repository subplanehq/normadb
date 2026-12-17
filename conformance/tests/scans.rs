//! Scan conformance (spec 06 §10.1): every golden scan returns its
//! published `result_sha256`, pages concatenate to the single-page answer
//! under any limit or byte budget, cursors are bound to their scan, and
//! the tritemporal golden cases scan to their documented rows.
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

use std::collections::BTreeMap;
use std::sync::Arc;

use normadb_conformance::golden::{self, golden_today, legal, GoldenDb, GoldenKind};
use normadb_conformance::vectors::check_vector_file;
use normadb_query::{QueryEngine, ScanRequest, ScanResponse, ScanRow};
use normadb_store::{CacheConfig, DatabaseStore, TwoTierCache};
use normadb_types::{ErrorCode, Identity};
use serde_json::{json, Value};

const FILE: &str = "golden_scans.json";

struct Case {
    name: &'static str,
    db: GoldenKind,
    labels: &'static [&'static str],
    request: Value,
}

fn cases() -> Vec<Case> {
    let legal_case = |name, labels, request| Case {
        name,
        db: GoldenKind::Legal,
        labels,
        request,
    };
    vec![
        legal_case("legal.scan.in_force_all", &[], json!({"count": true})),
        legal_case(
            "legal.scan.in_force_desc_text",
            &[],
            json!({"order": "valid_from_desc", "text": {"max_bytes_per_row": 32},
                   "page": {"limit": 5}, "count": true}),
        ),
        legal_case(
            "legal.scan.timeline_all",
            &[],
            json!({"mode": "timeline", "count": true}),
        ),
        legal_case(
            "legal.scan.timeline_cutoff",
            &[],
            json!({"mode": "timeline", "assertion_cutoff": "2024-05-01",
                   "filter": {"kinds": ["guidance"]}, "count": true}),
        ),
        legal_case(
            "legal.scan.timeline_superseded",
            &[],
            json!({"mode": "timeline", "window": {"from": "2024-06-01"},
                   "include_superseded": true, "filter": {"kinds": ["guidance"]}}),
        ),
        legal_case(
            "legal.scan.valid_from_range",
            &[],
            json!({"valid_from": {"gte": "2000-01-01", "lt": "2020-01-01"}, "count": true}),
        ),
        legal_case(
            "legal.scan.past_commit",
            &[],
            json!({
                "tx": 4,
                "mode": "timeline",
                "order": "valid_from_desc",
                "lifecycle": ["proposed", "verified"]
            }),
        ),
        legal_case(
            "legal.scan.sealed",
            &["court:sealed"],
            json!({"mode": "timeline", "filter": {"nodes": [legal::HIDDEN]}, "count": true}),
        ),
        Case {
            name: "clinical.scan.in_force_all",
            db: GoldenKind::Clinical,
            labels: &[],
            request: json!({
                "lifecycle": ["proposed", "verified"],
                "count": true,
                "budget": {"max_bytes": 2048}
            }),
        },
    ]
}

fn req(v: &Value) -> ScanRequest {
    serde_json::from_value(v.clone()).unwrap()
}

fn who(labels: &[&str]) -> Identity {
    golden::reader(labels).unwrap()
}

async fn scan(db: &GoldenDb, labels: &[&str], v: &Value) -> ScanResponse {
    db.engine.scan(&who(labels), &req(v)).await.unwrap()
}

async fn scan_err(db: &GoldenDb, labels: &[&str], v: &Value) -> ErrorCode {
    db.engine
        .scan(&who(labels), &req(v))
        .await
        .unwrap_err()
        .code()
}

async fn scan_all(engine: &QueryEngine, labels: &[&str], v: &Value) -> (Vec<ScanRow>, usize) {
    let mut rows = Vec::new();
    let mut body = v.clone();
    let mut pages = 0;
    loop {
        let r = engine.scan(&who(labels), &req(&body)).await.unwrap();
        pages += 1;
        assert!(!r.rows.is_empty() || r.next_cursor.is_none(), "{body}");
        rows.extend(r.rows);
        match r.next_cursor {
            None => return (rows, pages),
            Some(c) => body["page"]["cursor"] = json!(c),
        }
        assert!(pages < 10_000, "{body}");
    }
}

fn with(v: &Value, f: impl FnOnce(&mut Value)) -> Value {
    let mut out = v.clone();
    f(&mut out);
    out
}

fn summary(r: &ScanResponse) -> Vec<(String, u64, bool)> {
    r.rows
        .iter()
        .map(|x| {
            (
                x.node.uri.clone(),
                x.version.version_id.get(),
                x.version.superseded,
            )
        })
        .collect()
}

fn versions(r: &ScanResponse) -> Vec<u64> {
    r.rows.iter().map(|x| x.version.version_id.get()).collect()
}

async fn check_semantics(l: &GoldenDb) {
    let id = |r: &str| l.id(r).unwrap();
    let retro = json!({"filter": {"nodes": [legal::RETRO]}, "count": true});
    let r = scan(l, &[], &retro).await;
    assert_eq!(versions(&r), [id("retro_v2")]);
    assert_eq!(r.total_count, Some(1));
    let r = scan(l, &[], &with(&retro, |v| v["mode"] = json!("timeline"))).await;
    assert_eq!(versions(&r), [id("retro_v1"), id("retro_v2")]);
    assert!(r.rows.iter().all(|x| !x.version.superseded));
    let r = scan(
        l,
        &[],
        &with(&retro, |v| {
            v["mode"] = json!("timeline");
            v["order"] = json!("valid_from_desc");
        }),
    )
    .await;
    assert_eq!(versions(&r), [id("retro_v2"), id("retro_v1")]);
    let r = scan(
        l,
        &[],
        &with(&retro, |v| {
            v["mode"] = json!("timeline");
            v["assertion_cutoff"] = json!("2024-05-01");
        }),
    )
    .await;
    assert_eq!(versions(&r), [id("retro_v1")]);
    let window = with(&retro, |v| {
        v["mode"] = json!("timeline");
        v["window"] = json!({"from": "2024-06-01"});
    });
    let r = scan(l, &[], &window).await;
    assert_eq!(versions(&r), [id("retro_v2")]);
    let r = scan(
        l,
        &[],
        &with(&window, |v| v["include_superseded"] = json!(true)),
    )
    .await;
    assert_eq!(
        r.rows
            .iter()
            .map(|x| (x.version.version_id.get(), x.version.superseded))
            .collect::<Vec<_>>(),
        [(id("retro_v1"), true), (id("retro_v2"), false)]
    );
    let r = scan(
        l,
        &[],
        &with(&retro, |v| {
            v["mode"] = json!("timeline");
            v["window"] = json!({"from": "2019-01-01", "to": "2020-01-01"});
        }),
    )
    .await;
    assert!(r.rows.is_empty() && r.total_count == Some(0));

    let susp = json!({"filter": {"nodes": [legal::SUSPENDED]}, "count": true});
    for body in [
        with(&susp, |v| v["mode"] = json!("timeline")),
        with(&susp, |v| {
            v["mode"] = json!("timeline");
            v["include_superseded"] = json!(true);
        }),
        with(&susp, |v| v["as_of"] = json!("2017-01-01")),
    ] {
        let r = scan(l, &[], &body).await;
        assert!(!versions(&r).contains(&id("susp_void")), "{body}");
    }
    let r = scan(l, &[], &with(&susp, |v| v["as_of"] = json!("2017-01-01"))).await;
    assert!(r.rows.is_empty(), "the void version suspends the circular");
    let r = scan(
        l,
        &[],
        &with(&susp, |v| {
            v["mode"] = json!("timeline");
            v["window"] = json!({"from": "2016-06-01", "to": "2017-06-01"});
        }),
    )
    .await;
    assert!(r.rows.is_empty(), "suspended on the whole window");

    let hidden = json!({"filter": {"nodes": [legal::HIDDEN]}, "count": true});
    let r = scan(l, &[], &hidden).await;
    assert!(r.rows.is_empty() && r.total_count == Some(0), "G-ACL");
    let r = scan(l, &["court:sealed"], &hidden).await;
    assert_eq!(versions(&r), [id("hidden_v2")]);
    let r = scan(l, &[], &with(&hidden, |v| v["mode"] = json!("timeline"))).await;
    assert_eq!(versions(&r), [id("hidden_v1")]);
    assert_eq!(r.total_count, Some(1));
}

async fn check_paging(db: &GoldenDb, c: &Case, single: &ScanResponse) {
    let full = with(&c.request, |v| {
        v["page"] = json!({"limit": 1000});
        v.as_object_mut().unwrap().remove("budget");
    });
    let one = scan(db, c.labels, &full).await;
    assert!(one.next_cursor.is_none(), "{}", c.name);
    assert_eq!(single.total_count.is_some(), one.total_count.is_some());
    if let Some(t) = one.total_count {
        assert_eq!(t, u64::try_from(one.rows.len()).unwrap(), "{}", c.name);
    }
    for (limit, max_bytes) in [(1, None), (2, None), (3, Some(1)), (1000, Some(1500))] {
        let body = with(&full, |v| {
            v["page"] = json!({"limit": limit});
            if let Some(m) = max_bytes {
                v["budget"] = json!({"max_bytes": m});
            }
        });
        let (rows, pages) = scan_all(&db.engine, c.labels, &body).await;
        assert_eq!(
            rows, one.rows,
            "{} limit {limit} budget {max_bytes:?}",
            c.name
        );
        if max_bytes == Some(1) || limit == 1 {
            assert_eq!(pages, rows.len().max(1), "{}", c.name);
        }
    }
}

async fn check_cursors(l: &GoldenDb) {
    let base = json!({"mode": "timeline", "page": {"limit": 2}, "count": true});
    let first = scan(l, &[], &base).await;
    let cursor = first.next_cursor.clone().unwrap();
    let explicit = with(&base, |v| {
        v["tx"] = json!(first.context.tx);
        v["as_of"] = json!(first.context.as_of);
        v["page"]["cursor"] = json!(cursor);
    });
    let implicit = with(&base, |v| v["page"]["cursor"] = json!(cursor));
    let a = scan(l, &[], &explicit).await;
    let b = scan(l, &[], &implicit).await;
    assert_eq!(a, b);
    assert_eq!(a.request_sha256, first.request_sha256);
    assert_ne!(versions(&a), versions(&first));
    for foreign in [
        with(&implicit, |v| v["order"] = json!("valid_from_desc")),
        with(&implicit, |v| v["count"] = json!(false)),
        with(&implicit, |v| v["page"]["limit"] = json!(3)),
        with(&implicit, |v| v["as_of"] = json!("2020-01-01")),
        with(&implicit, |v| v["mode"] = json!("in_force")),
        with(&implicit, |v| {
            v["page"]["cursor"] = json!("bm90LWEtY3Vyc29y");
        }),
        with(&implicit, |v| v["page"]["cursor"] = json!("!")),
    ] {
        assert_eq!(
            scan_err(l, &[], &foreign).await,
            ErrorCode::InvalidRequest,
            "{foreign}"
        );
    }
    assert_eq!(
        scan_err(l, &["court:sealed"], &implicit).await,
        ErrorCode::InvalidRequest,
        "a cursor is bound to its labels"
    );
    let past_base = with(&base, |v| {
        v["lifecycle"] = json!(["proposed", "verified"]);
    });
    let past = with(&past_base, |v| v["tx"] = json!(4));
    let p = scan(l, &[], &past).await;
    let next = with(&past_base, |v| {
        v["page"]["cursor"] = json!(p.next_cursor.clone().unwrap());
    });
    let q = scan(l, &[], &next).await;
    assert_eq!(q.context.tx.get(), 4, "the cursor pins its commit");
}

async fn check_validation(l: &GoldenDb) {
    for bad in [
        json!({"include_superseded": true}),
        json!({"window": {"from": "2020-01-01"}}),
        json!({"mode": "timeline", "window": {"from": "2020-01-01", "to": "2020-01-01"}}),
        json!({"mode": "timeline", "window": {"from": "2021-01-01", "to": "2020-01-01"}}),
        json!({"page": {"limit": 0}}),
        json!({"page": {"limit": 1001}}),
        json!({"text": {"max_bytes_per_row": 0}}),
        json!({"text": {"max_bytes_per_row": 65537}}),
        json!({"budget": {"max_bytes": 0}}),
        json!({"valid_from": {"gte": "2020-01-01", "gt": "2019-01-01"}}),
        json!({"valid_from": {"lte": "2020-01-01", "lt": "2021-01-01"}}),
        json!({"filter": {"kinds": ["no-such-kind"]}}),
        json!({"filter": {"exclude_flags": ["no-such-flag"]}}),
    ] {
        assert_eq!(
            scan_err(l, &[], &bad).await,
            ErrorCode::InvalidRequest,
            "{bad}"
        );
    }
    for bad in [
        json!({"expression": "x"}),
        json!({"filter": {"attrs": {"issuer": "eeoc"}}}),
        json!({"text": {"max_bytes_per_row": null}}),
        json!({"closure": null}),
        json!({"window": {"from": null, "until": "2020-01-01"}, "mode": "timeline"}),
        json!({"valid_from": {"eq": "2020-01-01"}}),
    ] {
        assert!(
            serde_json::from_value::<ScanRequest>(bad.clone()).is_err(),
            "{bad}"
        );
    }
}

fn check_text(r: &ScanResponse, max: usize) {
    for row in &r.rows {
        let t = row.text.as_ref().unwrap();
        assert!(t.text.len() <= max);
    }
}

fn paged_engine(db: &GoldenDb) -> QueryEngine {
    let cache = Arc::new(TwoTierCache::new(CacheConfig {
        small_file_limit: 0,
        ..CacheConfig::default()
    }));
    let store = Arc::new(DatabaseStore::with_cache(db.store.client().clone(), cache));
    QueryEngine::new(store).with_today(golden_today())
}

#[tokio::test(flavor = "multi_thread")]
async fn golden_scans_return_the_published_hashes_and_page_exactly() {
    let mut dbs = BTreeMap::new();
    for kind in [GoldenKind::Legal, GoldenKind::Clinical] {
        dbs.insert(kind, golden::build(kind).await.unwrap());
    }
    let mut published = serde_json::Map::new();
    for c in cases() {
        let db = &dbs[&c.db];
        let r = scan(db, c.labels, &c.request).await;
        let cold = QueryEngine::new(Arc::clone(&db.store)).with_today(golden_today());
        let again = cold.scan(&who(c.labels), &req(&c.request)).await.unwrap();
        assert_eq!(r, again, "{}: a cold engine answers identically", c.name);
        let paged = paged_engine(db)
            .scan(&who(c.labels), &req(&c.request))
            .await
            .unwrap();
        assert_eq!(r, paged, "{}: paged sidecars answer identically", c.name);
        assert!(!r.rows.is_empty(), "{}", c.name);
        if let Some(m) = c.request["text"]["max_bytes_per_row"].as_u64() {
            check_text(&r, usize::try_from(m).unwrap());
        }
        Box::pin(check_paging(db, &c, &r)).await;
        published.insert(
            c.name.to_owned(),
            json!({
                "db": c.db.name(),
                "labels": c.labels,
                "request": c.request,
                "result_sha256": r.result_sha256,
                "request_sha256": r.request_sha256,
                "total_count": r.total_count,
                "more": r.next_cursor.is_some(),
                "rows": summary(&r),
            }),
        );
    }
    check_vector_file(FILE, &Value::Object(published)).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn tritemporal_scans_cursors_and_validation() {
    let l = golden::build(GoldenKind::Legal).await.unwrap();
    Box::pin(check_semantics(&l)).await;
    check_cursors(&l).await;
    check_validation(&l).await;
}
