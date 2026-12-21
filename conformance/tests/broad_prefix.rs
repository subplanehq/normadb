//! Edge scans by a URI prefix too broad to expand: they walk the edges in
//! ID order and test each end against the prefix, so a page examines a
//! bounded number of edges however many URIs the prefix covers, and they
//! list exactly the edges of the narrow, expanded prefixes that cover the
//! same URIs (aliases and redirects included).
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

use std::collections::BTreeSet;
use std::sync::Arc;

use normadb_conformance::golden::{empty_db_with_pack, golden_today, reader, GoldenDb, GoldenKind};
use normadb_query::{QueryEngine, QueryFilter, ScanPage, ScanRequest, ScanResponse, ScanTarget};
use normadb_types::Lifecycle;
use serde_json::json;

const PACK: &str = include_str!("../vectors/oracle.pack.toml");
const NODES: usize = 4_500;
const FILLER_EDGES: usize = 4_200;
const PREFIX_WALK_EDGES: usize = 4_096;
const NARROW: [&str; 6] = ["/h/00", "/h/01", "/h/02", "/h/03", "/h/04", "/h/alias/"];

fn z(i: usize) -> String {
    format!("/z/{i:05}")
}

fn h(i: usize) -> String {
    format!("/h/{i:05}")
}

async fn database() -> GoldenDb {
    let mut db = empty_db_with_pack(GoldenKind::Legal, PACK, false)
        .await
        .unwrap();
    let mut b = db.batch().scope("o");
    for i in 0..NODES {
        b = b
            .node(&z(i), "doc", json!({}))
            .node(&h(i), "doc", json!({}));
    }
    for i in 0..FILLER_EDGES {
        b = b.edge(
            &format!("f{i}"),
            "refs",
            &z(i % 4_000),
            &z((i * 7 + 1) % 4_000),
            json!({}),
        );
    }
    for k in 0..30 {
        b = b.edge(
            &format!("out{k}"),
            "refs",
            &h(k * 137 % NODES),
            &z(k),
            json!({}),
        );
    }
    for k in 0..10 {
        b = b.edge(
            &format!("in{k}"),
            "refs",
            &z(k + 10),
            &h(k * 311 % NODES),
            json!({}),
        );
    }
    for k in 0..5 {
        let node = z(4_400 + k);
        b = b.aliases(&node, "doc", &[&format!("/h/alias/{k}")]).edge(
            &format!("alias{k}"),
            "refs",
            &node,
            &z(k),
            json!({}),
        );
    }
    db.commit(b).await.unwrap();
    let b = db
        .batch()
        .scope("o")
        .redirect(&z(4_450), &h(7))
        .edge("redirected", "refs", &z(4_450), &z(3), json!({}))
        .edge("late", "refs", &h(4_499), &z(4), json!({}));
    db.commit(b).await.unwrap();
    db
}

fn request(filter: QueryFilter, count: bool, cursor: Option<String>) -> ScanRequest {
    ScanRequest {
        target: ScanTarget::Edges,
        lifecycle: Some(vec![
            Lifecycle::Proposed,
            Lifecycle::Verified,
            Lifecycle::Rejected,
            Lifecycle::Retracted,
        ]),
        filter,
        count,
        page: ScanPage {
            limit: Some(7),
            cursor,
        },
        ..ScanRequest::default()
    }
}

async fn page(engine: &QueryEngine, req: &ScanRequest) -> ScanResponse {
    engine.scan(&reader(&[]).unwrap(), req).await.unwrap()
}

/// Every page of a scan: the edge IDs in order and the rows of each page.
async fn pages(engine: &QueryEngine, filter: &QueryFilter) -> (Vec<u64>, Vec<usize>) {
    let mut ids = Vec::new();
    let mut sizes = Vec::new();
    let mut cursor = None;
    loop {
        let resp = page(engine, &request(filter.clone(), false, cursor.take())).await;
        let edges = resp.edges.unwrap_or_default();
        sizes.push(edges.len());
        ids.extend(edges.iter().map(|r| r.edge.edge_id.get()));
        match resp.next_cursor {
            Some(next) => cursor = Some(next),
            None => return (ids, sizes),
        }
    }
}

fn src(prefix: &str) -> QueryFilter {
    QueryFilter {
        src_uri_prefix: Some(prefix.to_owned()),
        ..QueryFilter::default()
    }
}

fn dst(prefix: &str) -> QueryFilter {
    QueryFilter {
        dst_uri_prefix: Some(prefix.to_owned()),
        ..QueryFilter::default()
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_broad_prefix_walks_bounded_pages_and_equals_the_narrow_prefixes() {
    let db = database().await;
    let engine = QueryEngine::new(Arc::clone(&db.store)).with_today(golden_today());
    for (end, make) in [("src", src as fn(&str) -> QueryFilter), ("dst", dst)] {
        let (broad, sizes) = pages(&engine, &make("/h/")).await;
        let mut narrow = BTreeSet::new();
        for p in NARROW {
            let (ids, sizes) = pages(&engine, &make(p)).await;
            assert!(
                sizes.iter().all(|&n| n > 0) || sizes == [0],
                "{end} {p}: an expanded prefix never pages empty: {sizes:?}"
            );
            narrow.extend(ids);
        }
        let want: Vec<u64> = narrow.iter().copied().collect();
        assert_eq!(
            broad, want,
            "{end}: the broad prefix lists the narrow prefixes' edges"
        );
        assert!(!want.is_empty(), "{end}: no edge matched");

        let resp = page(&engine, &request(make("/h/"), true, None)).await;
        assert_eq!(resp.total_count, Some(want.len() as u64), "{end}");
        let first: Vec<u64> = resp
            .edges
            .unwrap_or_default()
            .iter()
            .map(|r| r.edge.edge_id.get())
            .collect();
        assert_eq!(first, want[..7.min(want.len())], "{end}: a counted page");

        if end == "src" {
            assert_eq!(
                sizes.first(),
                Some(&0),
                "the first {PREFIX_WALK_EDGES} edges match no source under /h/, \
                 so the first page stops at its work bound: {sizes:?}"
            );
            let walked = broad.len().div_ceil(7) + FILLER_EDGES / PREFIX_WALK_EDGES;
            assert!(sizes.len() <= walked + 1, "{sizes:?}");
            assert!(want.len() >= 30 + 5 + 2, "{want:?}");
        }
    }
}
