//! Edge and mention scans (spec 06 §10.1, `target`): lifecycle, tier,
//! label, kind and time filters, keyset paging and exact counts, on the
//! index path, the range-read path and the reconstructed overlay path.
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use std::collections::BTreeMap;

use common::*;
use normadb_pack::DomainPack;
use normadb_query::{QueryEngine, ScanRequest, ScanResponse};
use normadb_types::{BatchId, ErrorCode, Identity};
use normadb_write::build::staging::save_built;
use normadb_write::build::SegmentBuilder;
use normadb_write::commit::estimate_ids;
use serde_json::{json, Value};

const S1: &str = "/us/ny/scan/s1";
const S2: &str = "/us/ny/scan/s2";
const S3: &str = "/us/ny/scan/s3";
const G: &str = "/us/ny/scan/g";
const G2: &str = "/us/ny/scan/g2";
const TERM: &str = "/terms/wage";
const EVERY: [&str; 4] = ["proposed", "verified", "rejected", "retracted"];
const SEALED: &str = "court:sealed";

struct Fixture {
    db: Db,
    versions: BTreeMap<&'static str, u64>,
    edges: BTreeMap<&'static str, u64>,
    mentions: BTreeMap<&'static str, u64>,
}

fn state(extra: Value) -> Value {
    let mut s = json!({"valid_from": "2000-01-01", "tier": "machine"});
    if let (Value::Object(a), Value::Object(b)) = (&mut s, extra) {
        a.extend(b);
    }
    json!({ "state": s })
}

fn with_evidence(mut extra: Value, version: &str) -> Value {
    extra["evidence"] = span(version, 0, 7);
    extra
}

fn mention(b: &mut B, r: &str, version: Value, text: &str, needle: &str, extra: Value) {
    let at = text.find(needle).unwrap();
    let mut m = json!({
        "ref": r, "byte_start": at, "byte_len": needle.len(),
        "surface": needle, "source": source("https://example.org/m")
    });
    m["version"] = version;
    if let (Value::Object(a), Value::Object(e)) = (&mut m, extra) {
        a.extend(e);
    }
    b.0.mentions.push(serde_json::from_value(m).unwrap());
}

const GTEXT: &str = "Guidance on the term wage paid monthly.";
const G2TEXT: &str = "Sealed guidance on the wage.";

async fn fixture() -> Fixture {
    let db = db(LEGAL).await;
    let sealed = json!({"acl": {"allow": [SEALED]}});
    let mut b = B::new()
        .node(S1, "statute_section", json!({}))
        .node(S2, "statute_section", json!({}))
        .node(S3, "statute_section", json!({}))
        .node(G, "guidance", json!({}))
        .node(G2, "guidance", json!({}))
        .node(TERM, "defined_term", json!({}))
        .vp("v1", S1, "Section one on wages.", json!({}))
        .vp("v2", S2, "Section two on wages.", json!({}))
        .vp("v3", S3, "Section three on wages.", json!({}))
        .vp("g", G, GTEXT, json!({}))
        .vp("g2", G2, G2TEXT, state(sealed))
        .edge(
            "e1",
            "special_rule_of",
            S1,
            S2,
            state(json!({"lifecycle": "verified"})),
        )
        .approve("edge", "e1")
        .edge("e2", "amends", S2, S3, with_evidence(json!({}), "v2"))
        .edge(
            "e3",
            "amends",
            S1,
            S3,
            with_evidence(state(json!({"acl": {"allow": [SEALED]}})), "v1"),
        )
        .edge(
            "e4",
            "exception_to",
            S3,
            S1,
            with_evidence(state(json!({"valid_from": "2030-01-01"})), "v3"),
        )
        .edge(
            "e5",
            "special_rule_of",
            S3,
            S2,
            state(json!({"tier": "reviewed"})),
        )
        .edge(
            "e6",
            "uses_term",
            G,
            "unused",
            json!({"dst": null, "dst_mention": {"ref": "m1"}}),
        );
    mention(
        &mut b,
        "m1",
        json!({"ref": "g",}),
        GTEXT,
        "wage",
        json!({"expected_kind": "defined_term",
               "resolution": {"node": TERM, "confidence": 9000, "lifecycle": "proposed"}}),
    );
    mention(
        &mut b,
        "m2",
        json!({"ref": "g"}),
        GTEXT,
        "Guidance",
        json!({}),
    );
    mention(
        &mut b,
        "m3",
        json!({"ref": "g2",}),
        G2TEXT,
        "wage",
        json!({"expected_kind": "defined_term",
               "resolution": {"node": TERM, "confidence": 5000, "lifecycle": "proposed"}}),
    );
    mention(
        &mut b,
        "m4",
        json!({"ref": "g",}),
        GTEXT,
        "monthly",
        json!({"resolution": {"node": TERM, "confidence": 7000, "lifecycle": "verified"}}),
    );
    let b = b.approve("mention", "m4");
    let o = db.ok(&b).await;
    let edges = ["e1", "e2", "e3", "e4", "e5", "e6"]
        .into_iter()
        .map(|r| (r, eid(&o, r).get()))
        .collect();
    let versions = ["v1", "v2", "v3", "g", "g2"]
        .into_iter()
        .map(|r| (r, o.assigned.versions[r].get()))
        .collect();
    let mentions = ["m1", "m2", "m3", "m4"]
        .into_iter()
        .map(|r| (r, o.assigned.mentions[r].get()))
        .collect();
    Fixture {
        db,
        versions,
        edges,
        mentions,
    }
}

impl Fixture {
    fn e(&self, refs: &[&str]) -> Vec<u64> {
        let mut v: Vec<u64> = refs.iter().map(|r| self.edges[r]).collect();
        v.sort_unstable();
        v
    }

    fn m(&self, refs: &[&str]) -> Vec<u64> {
        let mut v: Vec<u64> = refs.iter().map(|r| self.mentions[r]).collect();
        v.sort_unstable();
        v
    }
}

fn req(v: &Value) -> ScanRequest {
    serde_json::from_value(v.clone()).unwrap()
}

async fn scan(e: &QueryEngine, who: &Identity, v: &Value) -> ScanResponse {
    e.scan(who, &req(v)).await.unwrap()
}

async fn scan_err(e: &QueryEngine, who: &Identity, v: &Value) -> ErrorCode {
    e.scan(who, &req(v)).await.unwrap_err().code()
}

fn ids(r: &ScanResponse) -> Vec<u64> {
    assert!(r.rows.is_empty(), "an item scan returns no version rows");
    assert!(
        r.edges.is_some() != r.mentions.is_some(),
        "an item scan returns exactly one of edges and mentions"
    );
    let edges = r.edges.iter().flatten().map(|x| x.edge.edge_id.get());
    let mentions = r
        .mentions
        .iter()
        .flatten()
        .map(|x| x.mention.mention_id.get());
    edges.chain(mentions).collect()
}

/// Every page of a scan: the ids in order, the number of pages, and the
/// `total_count` of every page.
async fn all_pages(e: &QueryEngine, who: &Identity, v: &Value) -> (Vec<u64>, usize) {
    let mut body = v.clone();
    let mut out = Vec::new();
    let mut pages = 0;
    let mut counts = Vec::new();
    loop {
        let r = scan(e, who, &body).await;
        pages += 1;
        counts.push(r.total_count);
        let page = ids(&r);
        assert!(!page.is_empty() || r.next_cursor.is_none(), "{body}");
        out.extend(page);
        match r.next_cursor {
            None => break,
            Some(c) => body["page"]["cursor"] = json!(c),
        }
        assert!(pages < 1_000, "{body}");
    }
    assert!(counts.windows(2).all(|w| w[0] == w[1]), "{counts:?}");
    if let Some(Some(t)) = counts.first() {
        assert_eq!(*t, out.len() as u64, "{body}");
    }
    (out, pages)
}

fn sorted(v: &[u64]) -> bool {
    v.windows(2).all(|w| w[0] < w[1])
}

/// Checks a scan on `engine`: the single page, then every limit-1 and
/// one-byte page, all in ID order with the same exact count.
async fn check(engine: &QueryEngine, who: &Identity, v: &Value, want: &[u64]) {
    let mut body = v.clone();
    body["count"] = json!(true);
    let one = scan(engine, who, &body).await;
    let got = ids(&one);
    assert_eq!(got, want, "{body}");
    assert!(sorted(&got), "{body}");
    assert_eq!(one.total_count, Some(want.len() as u64), "{body}");
    assert!(one.next_cursor.is_none(), "{body}");
    for paged in [
        json!({"limit": 1}),
        json!({"limit": 2}),
        json!({"limit": 1000}),
    ] {
        let mut b = body.clone();
        b["page"] = paged;
        let (all, _) = all_pages(engine, who, &b).await;
        assert_eq!(all, want, "{b}");
    }
    let mut b = body.clone();
    b["budget"] = json!({"max_bytes": 1});
    let (all, pages) = all_pages(engine, who, &b).await;
    assert_eq!(all, want, "{b}");
    assert_eq!(pages, want.len().max(1), "{b}");
    let mut b = body.clone();
    b["count"] = json!(false);
    b["page"] = json!({"limit": 1});
    let (all, _) = all_pages(engine, who, &b).await;
    assert_eq!(all, want, "{b}");
}

async fn check_engines(f: &Fixture, who: &Identity, v: &Value, want: &[u64]) {
    check(&f.db.engine, who, v, want).await;
    check(&f.db.ranged, who, v, want).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn edge_scans_filter_page_and_count() {
    let f = fixture().await;
    let public = reader(&[]);
    let sealed = reader(&[SEALED]);
    let proposed_timeline =
        json!({"target": "edges", "mode": "timeline", "lifecycle": ["proposed"]});
    check_engines(
        &f,
        &public,
        &proposed_timeline,
        &f.e(&["e2", "e4", "e5", "e6"]),
    )
    .await;
    check_engines(
        &f,
        &sealed,
        &proposed_timeline,
        &f.e(&["e2", "e3", "e4", "e5", "e6"]),
    )
    .await;
    check_engines(
        &f,
        &public,
        &json!({"target": "edges", "lifecycle": ["proposed"]}),
        &f.e(&["e2", "e5", "e6"]),
    )
    .await;
    check_engines(
        &f,
        &sealed,
        &json!({"target": "edges", "mode": "timeline", "lifecycle": ["proposed"],
                "filter": {"kinds": ["amends"]}}),
        &f.e(&["e2", "e3"]),
    )
    .await;
    check_engines(
        &f,
        &public,
        &json!({"target": "edges", "mode": "timeline", "lifecycle": EVERY,
                "min_tier": "reviewed"}),
        &f.e(&["e5"]),
    )
    .await;
    check_engines(&f, &public, &json!({"target": "edges"}), &f.e(&["e1"])).await;
    check_engines(
        &f,
        &public,
        &json!({"target": "edges", "mode": "timeline", "lifecycle": EVERY,
                "valid_from": {"gte": "2025-01-01"}}),
        &f.e(&["e4"]),
    )
    .await;
    check_engines(
        &f,
        &public,
        &json!({"target": "edges", "mode": "timeline", "lifecycle": EVERY,
                "window": {"from": "2031-01-01"}}),
        &f.e(&["e1", "e2", "e4", "e5", "e6"]),
    )
    .await;
    check_engines(
        &f,
        &sealed,
        &json!({"target": "edges", "mode": "timeline", "lifecycle": EVERY,
                "filter": {"src_uri": S1}}),
        &f.e(&["e1", "e3"]),
    )
    .await;
    check_engines(
        &f,
        &public,
        &json!({"target": "edges", "mode": "timeline", "lifecycle": EVERY,
                "filter": {"src_uri": S1}}),
        &f.e(&["e1"]),
    )
    .await;
    check_engines(
        &f,
        &public,
        &json!({"target": "edges", "mode": "timeline", "lifecycle": EVERY,
                "filter": {"dst_uri": S2}}),
        &f.e(&["e1", "e5"]),
    )
    .await;
    check_engines(
        &f,
        &sealed,
        &json!({"target": "edges", "mode": "timeline", "lifecycle": EVERY,
                "filter": {"src_uri": S1, "dst_uri": S3}}),
        &f.e(&["e3"]),
    )
    .await;
    check_engines(
        &f,
        &sealed,
        &json!({"target": "edges", "mode": "timeline", "lifecycle": EVERY,
                "filter": {"dst_uri": TERM}}),
        &f.e(&["e6"]),
    )
    .await;
    check_engines(
        &f,
        &sealed,
        &json!({"target": "edges", "mode": "timeline", "lifecycle": EVERY,
                "filter": {"src_uri": S1, "kinds": ["amends"]}}),
        &f.e(&["e3"]),
    )
    .await;
    check_engines(
        &f,
        &public,
        &json!({"target": "edges", "mode": "timeline", "lifecycle": EVERY,
                "filter": {"src_uri": "/us/ny/scan/missing"}}),
        &[],
    )
    .await;

    let r = scan(
        &f.db.engine,
        &public,
        &json!({"target": "edges", "mode": "timeline", "lifecycle": ["proposed"],
                "filter": {"kinds": ["uses_term"]}}),
    )
    .await;
    let rows = r.edges.clone().unwrap();
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    assert_eq!(row.edge.kind, "uses_term");
    assert_eq!(row.src.uri, G);
    assert_eq!(
        row.edge.dst_mention.map(|m| m.get()),
        Some(f.mentions["m1"])
    );
    assert_eq!(row.dst.as_ref().map(|n| n.uri.as_str()), Some(TERM));
    assert_eq!(row.edge.state.lifecycle, normadb_types::Lifecycle::Proposed);
    assert_eq!(row.edge.state.tier.as_deref(), Some("machine"));
    assert_eq!(r.target, normadb_query::ScanTarget::Edges);
    let wire = serde_json::to_value(&r).unwrap();
    assert_eq!(wire["target"], "edges");
    assert!(wire.get("mentions").is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn edge_endpoint_lists_match_any_uri_and_intersect_across_ends() {
    let f = fixture().await;
    let public = reader(&[]);
    let sealed = reader(&[SEALED]);
    let body = |filter: Value| json!({"target": "edges", "mode": "timeline", "lifecycle": EVERY, "filter": filter});
    let missing = "/us/ny/scan/missing";
    let cases = [
        (
            &sealed,
            json!({"src_uris": [S1, S2]}),
            f.e(&["e1", "e2", "e3"]),
        ),
        (&public, json!({"src_uris": [S1, S2]}), f.e(&["e1", "e2"])),
        (
            &public,
            json!({"dst_uris": [S1, S2]}),
            f.e(&["e1", "e4", "e5"]),
        ),
        (
            &sealed,
            json!({"src_uris": [S1, S3], "dst_uris": [S2]}),
            f.e(&["e1", "e5"]),
        ),
        (
            &sealed,
            json!({"src_uri": S1, "dst_uris": [S2, S3]}),
            f.e(&["e1", "e3"]),
        ),
        (&public, json!({"src_uris": [S1, missing]}), f.e(&["e1"])),
        (&public, json!({"src_uris": [S1, S1]}), f.e(&["e1"])),
        (&public, json!({"src_uris": [missing]}), Vec::new()),
        (&sealed, json!({"dst_uris": [TERM, missing]}), f.e(&["e6"])),
        (
            &sealed,
            json!({"src_uris": [S1, S2], "kinds": ["amends"]}),
            f.e(&["e2", "e3"]),
        ),
    ];
    for (who, filter, want) in cases {
        check_engines(&f, who, &body(filter), &want).await;
    }
    let one = scan(&f.db.engine, &sealed, &body(json!({"src_uri": S1}))).await;
    let list = scan(&f.db.engine, &sealed, &body(json!({"src_uris": [S1]}))).await;
    assert_eq!(one.edges, list.edges);
    let bound: Vec<String> = (0..100).map(|i| format!("/us/ny/scan/n{i}")).collect();
    let mut at_bound = bound.clone();
    at_bound[99] = S1.to_owned();
    check_engines(
        &f,
        &public,
        &body(json!({"src_uris": at_bound})),
        &f.e(&["e1"]),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn edge_uri_prefixes_scan_like_the_list_of_every_uri_they_start() {
    let f = fixture().await;
    let public = reader(&[]);
    let sealed = reader(&[SEALED]);
    let body = |filter: Value| json!({"target": "edges", "mode": "timeline", "lifecycle": EVERY, "filter": filter});
    let cases = [
        (
            &sealed,
            json!({"src_uri_prefix": "/us/ny/scan/s"}),
            json!({"src_uris": [S1, S2, S3]}),
            f.e(&["e1", "e2", "e3", "e4", "e5"]),
        ),
        (
            &public,
            json!({"src_uri_prefix": "/us/ny/scan/s"}),
            json!({"src_uris": [S1, S2, S3]}),
            f.e(&["e1", "e2", "e4", "e5"]),
        ),
        (
            &sealed,
            json!({"src_uri_prefix": "/us/ny/scan/"}),
            json!({"src_uris": [S1, S2, S3, G, G2]}),
            f.e(&["e1", "e2", "e3", "e4", "e5", "e6"]),
        ),
        (
            &sealed,
            json!({"dst_uri_prefix": "/terms/"}),
            json!({"dst_uris": [TERM]}),
            f.e(&["e6"]),
        ),
        (
            &sealed,
            json!({"src_uri_prefix": "/us/ny/scan/s", "dst_uri_prefix": S2}),
            json!({"src_uris": [S1, S2, S3], "dst_uri": S2}),
            f.e(&["e1", "e5"]),
        ),
        (
            &sealed,
            json!({"src_uri_prefix": S1, "dst_uris": [S2, S3]}),
            json!({"src_uri": S1, "dst_uris": [S2, S3]}),
            f.e(&["e1", "e3"]),
        ),
        (
            &sealed,
            json!({"src_uri_prefix": "/us/ny/scan/s", "kinds": ["amends"]}),
            json!({"src_uris": [S1, S2, S3], "kinds": ["amends"]}),
            f.e(&["e2", "e3"]),
        ),
        (
            &sealed,
            json!({"src_uri_prefix": "/us/ny/scan/s1/"}),
            json!({"src_uris": ["/us/ny/scan/missing"]}),
            Vec::new(),
        ),
        (
            &sealed,
            json!({"dst_uri_prefix": "/zz"}),
            json!({"dst_uris": ["/us/ny/scan/missing"]}),
            Vec::new(),
        ),
    ];
    for (who, prefix, list, want) in cases {
        check_engines(&f, who, &body(prefix.clone()), &want).await;
        let a = scan(&f.db.engine, who, &body(prefix.clone())).await;
        let b = scan(&f.db.engine, who, &body(list)).await;
        assert_eq!(a.edges, b.edges, "{prefix}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn edge_uri_prefixes_match_aliases_and_follow_redirects() {
    let db = db(LEGAL).await;
    let node = |uri: &str, aliases: &[&str]| json!({"uri": uri, "kind": "statute_section", "scope": "us/ny", "attrs": {}, "aliases": aliases});
    let (a1, a2, b1, o) = ("/pfx/a/1", "/pfx/a/2", "/pfx/b/1", "/other/o");
    let b = B::new()
        .node_raw(node(a1, &["/alias/one"]))
        .node_raw(node(a2, &[]))
        .node_raw(node(b1, &[]))
        .node_raw(node(o, &[]))
        .vp("v1", a1, "Section a one.", json!({}))
        .vp("v2", a2, "Section a two.", json!({}))
        .vp("v3", b1, "Section b one.", json!({}))
        .vp("v4", o, "Section other.", json!({}))
        .edge("x1", "special_rule_of", a1, o, json!({}))
        .edge("x2", "special_rule_of", a2, b1, json!({}))
        .edge("x3", "special_rule_of", b1, o, json!({}))
        .edge("x4", "special_rule_of", o, a1, json!({}));
    let out = db.ok(&b).await;
    let x = |refs: &[&str]| {
        let mut v: Vec<u64> = refs.iter().map(|r| eid(&out, r).get()).collect();
        v.sort_unstable();
        v
    };
    let public = reader(&[]);
    let body = |filter: Value| json!({"target": "edges", "mode": "timeline", "lifecycle": EVERY, "filter": filter});
    let before = [
        (json!({"src_uri_prefix": "/pfx/a/"}), x(&["x1", "x2"])),
        (json!({"src_uri_prefix": "/alias/"}), x(&["x1"])),
        (json!({"dst_uri_prefix": "/alias/o"}), x(&["x4"])),
        (json!({"dst_uri_prefix": "/pfx/"}), x(&["x2", "x4"])),
        (
            json!({"src_uri_prefix": "/pfx/", "dst_uri_prefix": "/other/"}),
            x(&["x1", "x3"]),
        ),
        (json!({"src_uri_prefix": "/"}), x(&["x1", "x2", "x3", "x4"])),
    ];
    for engine in [&db.engine, &db.ranged] {
        for (filter, want) in &before {
            check(engine, &public, &body(filter.clone()), want).await;
        }
    }
    db.ok(&B::new().redirect(b1, Some(o))).await;
    let after = [
        (json!({"src_uri_prefix": "/pfx/b/"}), json!({"src_uri": b1})),
        (json!({"src_uri_prefix": "/other/"}), json!({"src_uri": o})),
        (json!({"dst_uri_prefix": "/pfx/b"}), json!({"dst_uri": b1})),
    ];
    for engine in [&db.engine, &db.ranged] {
        check(
            engine,
            &public,
            &body(json!({"src_uri_prefix": "/pfx/b/"})),
            &x(&["x3", "x4"]),
        )
        .await;
        for (prefix, exact) in &after {
            let a = scan(engine, &public, &body(prefix.clone())).await;
            let b = scan(engine, &public, &body(exact.clone())).await;
            assert_eq!(a.edges, b.edges, "{prefix}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn edge_uri_prefixes_match_an_alias_logged_for_an_older_node() {
    use normadb_write::commit::GroupOp;
    let db = db(LEGAL).await;
    let node = |uri: &str, aliases: &[&str]| json!({"uri": uri, "kind": "statute_section", "scope": "us/ny", "attrs": {}, "aliases": aliases});
    let (a, o) = ("/pfx/a", "/other/o");
    let out = db
        .ok(&B::new()
            .node_raw(node(a, &[]))
            .node_raw(node(o, &["/alias/doc/o"]))
            .vp("v1", a, "Section a.", json!({}))
            .vp("v2", o, "Section other.", json!({}))
            .edge("x", "special_rule_of", a, o, json!({})))
        .await;
    for i in 0..3 {
        let (before, after) = (format!("/alias/a/{i}"), format!("/z/{i}"));
        db.ok(&B::new()
            .node_raw(node(&before, &[]))
            .node_raw(node(&after, &[]))
            .vp("b", &before, "Section before.", json!({}))
            .vp("a", &after, "Section after.", json!({})))
            .await;
    }
    db.c.commit_wal_batch(GroupOp::new(
        B::new().node_raw(node(o, &["/alias/late/o"])).0,
        alice(),
    ))
    .await
    .unwrap();
    let public = reader(&[]);
    let body = json!({"target": "edges", "mode": "timeline", "lifecycle": EVERY,
                      "filter": {"dst_uri_prefix": "/alias/late/"}});
    let want = [eid(&out, "x").get()];
    for engine in [&db.engine, &db.ranged] {
        check(engine, &public, &body, &want).await;
    }
    let cold = QueryEngine::new(std::sync::Arc::clone(&db.store));
    check(&cold, &public, &body, &want).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn edge_scans_follow_state_changes() {
    let f = fixture().await;
    let public = reader(&[]);
    let before = f.db.head().await.tx.get();
    f.db.ok(&B::new().change(
        "edge",
        f.edges["e2"],
        json!({"flags_set": ["transitional"]}),
    ))
    .await;
    let unflagged = json!({"target": "edges", "mode": "timeline", "lifecycle": ["proposed"],
                           "filter": {"exclude_flags": ["transitional"]}});
    check_engines(&f, &public, &unflagged, &f.e(&["e4", "e5", "e6"])).await;
    check_engines(
        &f,
        &public,
        &json!({"target": "edges", "mode": "timeline", "lifecycle": ["proposed"]}),
        &f.e(&["e2", "e4", "e5", "e6"]),
    )
    .await;
    let mut old = unflagged.clone();
    old["tx"] = json!(before);
    check_engines(&f, &public, &old, &f.e(&["e2", "e4", "e5", "e6"])).await;
    let r = scan(
        &f.db.engine,
        &public,
        &json!({"target": "edges", "lifecycle": ["proposed"], "filter": {"kinds": ["amends"]}}),
    )
    .await;
    assert_eq!(
        r.edges.unwrap()[0].edge.state.flags,
        vec!["transitional".to_owned()]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn edge_endpoint_filters_follow_redirects() {
    let db = db(LEGAL).await;
    let b = B::new()
        .node(S1, "statute_section", json!({}))
        .node(S2, "statute_section", json!({}))
        .node(S3, "statute_section", json!({}))
        .vp("v1", S1, "Section one on wages.", json!({}))
        .vp("v2", S2, "Section two on wages.", json!({}))
        .vp("v3", S3, "Section three on wages.", json!({}))
        .edge("e1", "special_rule_of", S3, S2, json!({}))
        .edge("e2", "special_rule_of", S1, S2, json!({}));
    let o = db.ok(&b).await;
    let mut want = vec![eid(&o, "e1").get(), eid(&o, "e2").get()];
    want.sort_unstable();
    db.ok(&B::new().redirect(S3, Some(S1))).await;
    let public = reader(&[]);
    for engine in [&db.engine, &db.ranged] {
        check(
            engine,
            &public,
            &json!({"target": "edges", "mode": "timeline", "lifecycle": EVERY,
                    "filter": {"src_uri": S1}}),
            &want,
        )
        .await;
        check(
            engine,
            &public,
            &json!({"target": "edges", "mode": "timeline", "lifecycle": EVERY,
                    "filter": {"src_uri": S3}}),
            &want,
        )
        .await;
        check(
            engine,
            &public,
            &json!({"target": "edges", "mode": "timeline", "lifecycle": EVERY,
                    "filter": {"dst_uri": S2}}),
            &want,
        )
        .await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn mention_scans_filter_page_and_count() {
    let f = fixture().await;
    let public = reader(&[]);
    let sealed = reader(&[SEALED]);
    let proposed = json!({"target": "mentions", "lifecycle": ["proposed"]});
    check_engines(&f, &public, &proposed, &f.m(&["m1", "m2"])).await;
    check_engines(&f, &sealed, &proposed, &f.m(&["m1", "m2", "m3"])).await;
    check_engines(
        &f,
        &sealed,
        &json!({"target": "mentions", "lifecycle": ["proposed"],
                "filter": {"kinds": ["defined_term"]}}),
        &f.m(&["m1", "m3"]),
    )
    .await;
    check_engines(&f, &public, &json!({"target": "mentions"}), &f.m(&["m4"])).await;
    check_engines(
        &f,
        &public,
        &json!({"target": "mentions", "lifecycle": EVERY, "min_tier": "counsel"}),
        &f.m(&["m1", "m2", "m4"]),
    )
    .await;

    let r = scan(&f.db.engine, &public, &proposed).await;
    let rows = r.mentions.unwrap();
    let m1 = rows
        .iter()
        .find(|x| x.mention.mention_id.get() == f.mentions["m1"])
        .unwrap();
    assert_eq!(m1.mention.surface, "wage");
    assert_eq!(m1.mention.expected_kind.as_deref(), Some("defined_term"));
    assert_eq!(m1.mention.state.confidence, 9000);
    assert_eq!(m1.node.as_ref().map(|n| n.uri.as_str()), Some(TERM));
    let m2 = rows
        .iter()
        .find(|x| x.mention.mention_id.get() == f.mentions["m2"])
        .unwrap();
    assert!(m2.node.is_none() && m2.mention.state.node_id.is_none());
}

/// Builds a batch on the head without committing it.
async fn build_overlay(db: &Db, b: &B) -> BatchId {
    let reservation = db.c.reserve_ids(estimate_ids(&b.0)).await.unwrap();
    let head = db.head().await;
    let target = head.tx.checked_next().unwrap();
    let r = SegmentBuilder::new()
        .build_batch(&db.store, &b.0, head.tx, target, reservation, &alice())
        .await
        .unwrap();
    save_built(&db.store, &r).await.unwrap();
    b.id()
}

#[tokio::test(flavor = "multi_thread")]
async fn overlay_item_scans_agree_with_the_reconstructed_path() {
    let f = fixture().await;
    let sealed = reader(&[SEALED]);
    let v2 = json!({"id": f.versions["v2"]});
    let evidence = json!({"version": v2, "byte_start": 0, "byte_len": 7});
    let mut b = B::new().edge("e7", "amends", S2, S1, json!({ "evidence": evidence }));
    mention(
        &mut b,
        "m5",
        json!({"id": f.versions["v1"]}),
        "Section one on wages.",
        "wages",
        json!({"resolution": {"node": TERM, "confidence": 10, "lifecycle": "proposed"}}),
    );
    let batch = build_overlay(&f.db, &b).await;
    for body in [
        json!({"target": "edges", "mode": "timeline", "lifecycle": EVERY}),
        json!({"target": "edges", "lifecycle": ["proposed"], "filter": {"kinds": ["amends"]}}),
        json!({"target": "edges", "mode": "timeline", "lifecycle": EVERY,
                "filter": {"src_uri": S2}}),
        json!({"target": "edges", "mode": "timeline", "lifecycle": EVERY,
                "filter": {"dst_uri": S1}}),
        json!({"target": "edges", "mode": "timeline", "lifecycle": EVERY,
                "filter": {"src_uris": [S1, S2], "dst_uris": [S1, S3]}}),
        json!({"target": "edges", "mode": "timeline", "lifecycle": EVERY,
                "filter": {"src_uri_prefix": "/us/ny/scan/s", "dst_uri_prefix": S1}}),
        json!({"target": "mentions", "lifecycle": EVERY}),
    ] {
        let mut body = body;
        body["overlay"] = json!(batch);
        body["count"] = json!(true);
        let index = scan(&f.db.engine, &sealed, &body).await;
        let snap = scan(&f.db.reconstructed, &sealed, &body).await;
        assert_eq!(ids(&index), ids(&snap), "{body}");
        assert_eq!(index.total_count, snap.total_count, "{body}");
        assert_eq!(index.edges, snap.edges, "{body}");
        assert_eq!(index.mentions, snap.mentions, "{body}");
        let base = {
            let mut b = body.clone();
            b.as_object_mut().unwrap().remove("overlay");
            scan(&f.db.engine, &sealed, &b).await
        };
        assert_eq!(
            index.total_count,
            base.total_count.map(|n| n + 1),
            "the overlay adds one item: {body}"
        );
        let (paged, _) = {
            let mut b = body.clone();
            b["page"] = json!({"limit": 1});
            all_pages(&f.db.reconstructed, &sealed, &b).await
        };
        assert_eq!(paged, ids(&snap), "{body}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn item_scans_reject_version_only_members_and_foreign_cursors() {
    let f = fixture().await;
    let public = reader(&[]);
    let e = &f.db.engine;
    let too_many: Vec<String> = (0..=100).map(|i| format!("/us/ny/scan/n{i}")).collect();
    for bad in [
        json!({"target": "edges", "text": {}}),
        json!({"target": "edges", "order": "valid_from_desc"}),
        json!({"target": "edges", "mode": "timeline", "include_superseded": true}),
        json!({"target": "edges", "filter": {"scope": ["us"]}}),
        json!({"target": "edges", "filter": {"nodes": [S1]}}),
        json!({"target": "edges", "filter": {"kinds": ["statute_section"]}}),
        json!({"target": "mentions", "filter": {"src_uri": S1}}),
        json!({"target": "mentions", "filter": {"src_uris": [S1]}}),
        json!({"target": "mentions", "filter": {"dst_uris": [S1]}}),
        json!({"target": "edges", "filter": {"src_uri": S1, "src_uris": [S2]}}),
        json!({"target": "edges", "filter": {"dst_uri": S1, "dst_uris": [S2]}}),
        json!({"target": "edges", "filter": {"src_uris": too_many.clone()}}),
        json!({"target": "edges", "filter": {"dst_uris": too_many.clone()}}),
        json!({"filter": {"src_uris": [S1]}}),
        json!({"filter": {"dst_uris": [S1]}}),
        json!({"target": "mentions", "filter": {"src_uri_prefix": "/us/"}}),
        json!({"target": "mentions", "filter": {"dst_uri_prefix": "/us/"}}),
        json!({"target": "edges", "filter": {"src_uri": S1, "src_uri_prefix": "/us/"}}),
        json!({"target": "edges", "filter": {"src_uris": [S1], "src_uri_prefix": "/us/"}}),
        json!({"target": "edges", "filter": {"dst_uri": S1, "dst_uri_prefix": "/us/"}}),
        json!({"target": "edges", "filter": {"dst_uris": [S1], "dst_uri_prefix": "/us/"}}),
        json!({"target": "edges", "filter": {"src_uri_prefix": ""}}),
        json!({"target": "edges", "filter": {"dst_uri_prefix": "/us /"}}),
        json!({"target": "edges", "filter": {"src_uri_prefix": "/".repeat(1025)}}),
        json!({"filter": {"src_uri_prefix": "/us/"}}),
        json!({"filter": {"dst_uri_prefix": "/us/"}}),
        json!({"target": "mentions", "mode": "timeline"}),
        json!({"target": "mentions", "valid_from": {"gte": "2000-01-01"}}),
        json!({"target": "mentions", "filter": {"kinds": ["amends"]}}),
        json!({"target": "mentions", "filter": {"exclude_flags": ["reverify_needed"]}}),
    ] {
        assert_eq!(
            scan_err(e, &public, &bad).await,
            ErrorCode::InvalidRequest,
            "{bad}"
        );
    }
    assert!(serde_json::from_value::<ScanRequest>(json!({"target": "nodes"})).is_err());

    let page = |target: &str| json!({"target": target, "mode": "timeline", "lifecycle": EVERY, "page": {"limit": 1}});
    let edges = scan(e, &public, &page("edges")).await;
    let cursor = edges.next_cursor.clone().unwrap();
    let mut other = json!({"target": "mentions", "lifecycle": EVERY, "page": {"limit": 1}});
    other["page"]["cursor"] = json!(cursor);
    assert_eq!(
        scan_err(e, &public, &other).await,
        ErrorCode::InvalidRequest
    );
    let mut versions = json!({"mode": "timeline", "lifecycle": EVERY, "page": {"limit": 1}});
    versions["page"]["cursor"] = json!(cursor);
    assert_eq!(
        scan_err(e, &public, &versions).await,
        ErrorCode::InvalidRequest
    );
    let v = scan(e, &public, &versions_body()).await;
    let mut edges_with_version_cursor = page("edges");
    edges_with_version_cursor["page"]["cursor"] = json!(v.next_cursor.unwrap());
    assert_eq!(
        scan_err(e, &public, &edges_with_version_cursor).await,
        ErrorCode::InvalidRequest
    );
    let mut sealed_cursor = page("edges");
    sealed_cursor["page"]["cursor"] = json!(cursor);
    assert_eq!(
        scan_err(e, &reader(&[SEALED]), &sealed_cursor).await,
        ErrorCode::InvalidRequest
    );

    let wire = serde_json::to_value(req(&json!({"count": true}))).unwrap();
    assert!(wire.get("target").is_none(), "{wire}");
    let v = scan(e, &public, &json!({"mode": "timeline", "lifecycle": EVERY})).await;
    let wire = serde_json::to_value(&v).unwrap();
    assert!(
        wire.get("target").is_none()
            && wire.get("edges").is_none()
            && wire.get("mentions").is_none(),
        "a version scan response is unchanged"
    );
}

fn versions_body() -> Value {
    json!({"mode": "timeline", "lifecycle": EVERY, "page": {"limit": 1}})
}

#[tokio::test(flavor = "multi_thread")]
async fn edge_scans_hide_spans_on_versions_the_caller_cannot_read() {
    let db = db(LEGAL).await;
    let b = B::new()
        .node(S1, "statute_section", json!({}))
        .node(S2, "statute_section", json!({}))
        .node(S3, "statute_section", json!({}))
        .vp("v1", S1, "Section one on wages.", json!({}))
        .vp("v2", S2, "Section two on wages.", json!({}))
        .vp(
            "sealed",
            S3,
            "Sealed section on wages.",
            state(json!({"acl": {"allow": [SEALED]}})),
        )
        .edge(
            "e",
            "amends",
            S1,
            S2,
            json!({"evidence": span("sealed", 0, 6), "target_span": span("sealed", 7, 7)}),
        );
    let o = db.ok(&b).await;
    let sealed_version = o.assigned.versions["sealed"];
    let body = json!({"target": "edges", "mode": "timeline", "lifecycle": EVERY});
    for engine in [&db.engine, &db.ranged] {
        let public = scan(engine, &reader(&[]), &body).await;
        let edges = public.edges.unwrap();
        assert_eq!(edges.len(), 1);
        assert_eq!(edges[0].edge.evidence, None);
        assert_eq!(edges[0].edge.target_span, None);

        let insider = scan(engine, &reader(&[SEALED]), &body).await;
        let edges = insider.edges.unwrap();
        assert_eq!(edges.len(), 1);
        let ev = edges[0].edge.evidence.unwrap();
        let ts = edges[0].edge.target_span.unwrap();
        assert_eq!(
            (ev.version_id, ts.version_id),
            (sealed_version, sealed_version)
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn edge_scans_hide_edges_whose_ends_the_caller_cannot_read() {
    let db = db(LEGAL).await;
    let sealed = json!({"acl": {"allow": [SEALED]}});
    let mut b = B::new()
        .node(S1, "statute_section", json!({}))
        .node(S2, "statute_section", json!({}))
        .node(S3, "statute_section", json!({}))
        .node(G, "guidance", json!({}))
        .node(G2, "guidance", json!({}))
        .node(TERM, "defined_term", json!({}))
        .vp("v1", S1, "Section one on wages.", json!({}))
        .vp("v2", S2, "Section two on wages.", json!({}))
        .vp("v3", S3, "Sealed section on wages.", state(sealed.clone()))
        .vp("g", G, GTEXT, json!({}))
        .vp("g2", G2, G2TEXT, state(sealed))
        .edge("open", "special_rule_of", S1, S2, json!({}))
        .edge("to_hidden", "special_rule_of", S1, S3, json!({}))
        .edge("from_hidden", "special_rule_of", S3, S2, json!({}))
        .edge(
            "via_open",
            "uses_term",
            G,
            "unused",
            json!({"dst": null, "dst_mention": {"ref": "mo"}}),
        )
        .edge(
            "via_sealed",
            "uses_term",
            G,
            "unused",
            json!({"dst": null, "dst_mention": {"ref": "ms"}}),
        );
    let resolved =
        json!({"resolution": {"node": TERM, "confidence": 9000, "lifecycle": "proposed"}});
    mention(
        &mut b,
        "mo",
        json!({"ref": "g"}),
        GTEXT,
        "wage",
        resolved.clone(),
    );
    mention(&mut b, "ms", json!({"ref": "g2"}), G2TEXT, "wage", resolved);
    let o = db.ok(&b).await;
    let e = |refs: &[&str]| {
        let mut v: Vec<u64> = refs.iter().map(|r| eid(&o, r).get()).collect();
        v.sort_unstable();
        v
    };
    let public = reader(&[]);
    let insider = reader(&[SEALED]);
    let all = json!({"target": "edges", "mode": "timeline", "lifecycle": EVERY});
    let from_s1 = json!({"target": "edges", "mode": "timeline", "lifecycle": EVERY,
                         "filter": {"src_uri": S1}});
    let to_s2 = json!({"target": "edges", "mode": "timeline", "lifecycle": EVERY,
                       "filter": {"dst_uri": S2}});
    let from_s3 = json!({"target": "edges", "mode": "timeline", "lifecycle": EVERY,
                         "filter": {"src_uri": S3}});
    let from_any = json!({"target": "edges", "mode": "timeline", "lifecycle": EVERY,
                          "filter": {"src_uris": [S1, S3]}});
    let to_any = json!({"target": "edges", "mode": "timeline", "lifecycle": EVERY,
                        "filter": {"dst_uris": [S2, S3, TERM]}});
    let from_prefix = json!({"target": "edges", "mode": "timeline", "lifecycle": EVERY,
                             "filter": {"src_uri_prefix": "/us/ny/scan/s"}});
    let to_prefix = json!({"target": "edges", "mode": "timeline", "lifecycle": EVERY,
                           "filter": {"dst_uri_prefix": "/"}});
    for engine in [&db.engine, &db.ranged] {
        check(engine, &public, &from_prefix, &e(&["open"])).await;
        check(
            engine,
            &insider,
            &from_prefix,
            &e(&["open", "to_hidden", "from_hidden"]),
        )
        .await;
        check(engine, &public, &to_prefix, &e(&["open", "via_open"])).await;
        check(
            engine,
            &insider,
            &to_prefix,
            &e(&["open", "to_hidden", "from_hidden", "via_open", "via_sealed"]),
        )
        .await;
        check(engine, &public, &from_any, &e(&["open"])).await;
        check(
            engine,
            &insider,
            &from_any,
            &e(&["open", "to_hidden", "from_hidden"]),
        )
        .await;
        check(engine, &public, &to_any, &e(&["open", "via_open"])).await;
        check(
            engine,
            &insider,
            &to_any,
            &e(&["open", "to_hidden", "from_hidden", "via_open", "via_sealed"]),
        )
        .await;
        check(engine, &public, &all, &e(&["open", "via_open"])).await;
        check(
            engine,
            &insider,
            &all,
            &e(&["open", "to_hidden", "from_hidden", "via_open", "via_sealed"]),
        )
        .await;
        check(engine, &public, &from_s1, &e(&["open"])).await;
        check(engine, &insider, &from_s1, &e(&["open", "to_hidden"])).await;
        check(engine, &public, &to_s2, &e(&["open"])).await;
        check(engine, &insider, &to_s2, &e(&["open", "from_hidden"])).await;
        check(engine, &public, &from_s3, &[]).await;
    }

    let overlay = B::new().edge("late", "special_rule_of", S2, S3, json!({}));
    let batch = build_overlay(&db, &overlay).await;
    for who in [&public, &insider] {
        for body in [&all, &from_s1, &to_s2, &from_any, &to_any] {
            let mut body = body.clone();
            body["overlay"] = json!(batch);
            body["count"] = json!(true);
            let index = scan(&db.engine, who, &body).await;
            let snap = scan(&db.reconstructed, who, &body).await;
            assert_eq!(ids(&index), ids(&snap), "{body}");
            assert_eq!(index.total_count, snap.total_count, "{body}");
            assert_eq!(index.edges, snap.edges, "{body}");
        }
    }
    let mut body = all.clone();
    body["overlay"] = json!(batch);
    let snap = scan(&db.reconstructed, &public, &body).await;
    assert_eq!(ids(&snap), e(&["open", "via_open"]));
}

#[tokio::test(flavor = "multi_thread")]
async fn mention_scans_hide_mentions_resolved_to_nodes_the_caller_cannot_read() {
    let db = db(LEGAL).await;
    let sealed = json!({"acl": {"allow": [SEALED]}});
    let mut b = B::new()
        .node(S1, "statute_section", json!({}))
        .node(S2, "statute_section", json!({}))
        .node(S3, "statute_section", json!({}))
        .node(G, "guidance", json!({}))
        .node(G2, "guidance", json!({}))
        .node(TERM, "defined_term", json!({}))
        .vp("v1", S1, "Section one on wages.", json!({}))
        .vp("v2", S2, "Sealed section two.", state(sealed.clone()))
        .vp("v3", S3, "Sealed section three.", state(sealed))
        .vp("g", G, GTEXT, json!({}));
    for (r, needle, node) in [
        ("open", "wage", Some(S1)),
        ("merged", "term", Some(S2)),
        ("hidden", "paid", Some(S3)),
        ("alias", "monthly", Some(G2)),
        ("bare", "on the", Some(TERM)),
        ("unresolved", "Guidance", None),
    ] {
        let extra = node.map_or_else(
            || json!({}),
            |n| json!({"resolution": {"node": n, "confidence": 9000, "lifecycle": "proposed"}}),
        );
        mention(&mut b, r, json!({"ref": "g"}), GTEXT, needle, extra);
    }
    let o = db.ok(&b).await;
    db.ok(&B::new().redirect(S2, Some(S1)).redirect(G2, Some(S3)))
        .await;
    let m = |refs: &[&str]| {
        let mut v: Vec<u64> = refs.iter().map(|r| o.assigned.mentions[*r].get()).collect();
        v.sort_unstable();
        v
    };
    let readable = m(&["open", "merged", "bare", "unresolved"]);
    let every = m(&["open", "merged", "hidden", "alias", "bare", "unresolved"]);
    let public = reader(&[]);
    let insider = reader(&[SEALED]);
    let all = json!({"target": "mentions", "lifecycle": EVERY});
    for engine in [&db.engine, &db.ranged] {
        check(engine, &public, &all, &readable).await;
        check(engine, &insider, &all, &every).await;
    }

    let overlay = B::new().edge("late", "special_rule_of", S1, S2, json!({}));
    let mut body = all;
    body["overlay"] = json!(build_overlay(&db, &overlay).await);
    for (who, want) in [(&public, &readable), (&insider, &every)] {
        check(&db.engine, who, &body, want).await;
        check(&db.reconstructed, who, &body, want).await;
    }
}

/// Compaction drops the row of an erased mention, so a read at an older
/// commit must not list it, or the edge that targets it, even before then.
#[tokio::test(flavor = "multi_thread")]
async fn erased_mentions_and_edges_to_them_leave_scans_at_older_commits() {
    let f = fixture().await;
    let before = f.db.head().await.tx.get();
    let who = reader(&[SEALED]);
    let mentions = json!({"target": "mentions", "lifecycle": EVERY, "tx": before});
    let edges = json!({"target": "edges", "lifecycle": EVERY, "tx": before});
    let every = f.e(&["e1", "e2", "e3", "e5", "e6"]);
    check(
        &f.db.engine,
        &who,
        &mentions,
        &f.m(&["m1", "m2", "m3", "m4"]),
    )
    .await;
    check(&f.db.engine, &who, &edges, &every).await;

    f.db.ok(&B::new().erase("version", f.versions["g"], false))
        .await;
    let left = f.e(&["e1", "e2", "e3", "e5"]);
    for engine in [&f.db.engine, &f.db.ranged] {
        check(engine, &who, &mentions, &f.m(&["m3"])).await;
        check(engine, &who, &edges, &left).await;
        let head = json!({"target": "edges", "lifecycle": EVERY});
        check(engine, &who, &head, &every).await;
    }
}

/// A purge removes the text of a version and of every mention inside it,
/// whichever batch created the mention.
#[tokio::test(flavor = "multi_thread")]
async fn mentions_inside_a_purged_version_lose_their_text_at_older_commits() {
    let f = fixture().await;
    let text = "Later guidance on the wage.";
    let later = B::new().vp(
        "late",
        G2,
        text,
        json!({"variant": "fr", "state": {"valid_from": "2001-01-01", "tier": "machine"}}),
    );
    let o = f.db.ok(&later).await;
    let mut b = B::new();
    mention(
        &mut b,
        "inside",
        json!({"id": vid(&o, "late").get()}),
        text,
        "wage",
        json!({"expected_kind": "defined_term"}),
    );
    let inside = f.db.ok(&b).await.assigned.mentions["inside"].get();
    let before = f.db.head().await.tx.get();
    let who = reader(&[SEALED]);
    let all = json!({"target": "mentions", "lifecycle": EVERY, "tx": before});
    let mut terms = all.clone();
    terms["filter"] = json!({"kinds": ["defined_term"]});
    let row = |r: ScanResponse| {
        let rows = r.mentions.into_iter().flatten();
        let mut rows = rows.filter(|m| m.mention.mention_id.get() == inside);
        rows.next().map(|m| m.mention)
    };
    let shown = row(scan(&f.db.engine, &who, &all).await).unwrap();
    assert_eq!(shown.surface, "wage");
    assert!(row(scan(&f.db.engine, &who, &terms).await).is_some());

    f.db.c
        .commit_rollback(&[later.id()], true, "purge", &alice())
        .await
        .unwrap();
    for engine in [&f.db.engine, &f.db.ranged] {
        let shown = row(scan(engine, &who, &all).await).unwrap();
        assert_eq!((shown.surface.as_str(), shown.expected_kind), ("", None));
        assert!(row(scan(engine, &who, &terms).await).is_none());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn mention_kind_filters_follow_a_pack_that_adds_a_node_kind() {
    let f = fixture().await;
    let terms = json!({"target": "mentions", "lifecycle": EVERY,
                       "filter": {"kinds": ["defined_term"]}});
    let want: Vec<u64> = ["m1"].iter().map(|r| f.mentions[r]).collect();
    check(&f.db.engine, &reader(&[]), &terms, &want).await;
    let first = "[[node_kind]]\n";
    let added = "[[node_kind]]\nname = \"ordinance\"\nclass = \"authority\"\nauthority = 10\n\n";
    let pack = LEGAL.replacen(first, &format!("{added}{first}"), 1);
    let pack = DomainPack::parse(&pack).unwrap();
    f.db.c.commit_pack_change(&pack, None, None).await.unwrap();
    check(&f.db.engine, &reader(&[]), &terms, &want).await;
}

/// With every blocking thread held, a scan that reads no row cannot
/// finish: its walk waits for one of them instead of running on the worker.
#[test]
fn scans_walk_off_the_async_workers() {
    const BLOCKING: usize = 8;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(BLOCKING)
        .build()
        .unwrap();
    let empty = |r: &ScanResponse| {
        r.rows.is_empty()
            && r.edges.iter().flatten().count() == 0
            && r.mentions.iter().flatten().count() == 0
    };
    rt.block_on(async {
        let f = fixture().await;
        let who = reader(&[]);
        let overlay = B::new().edge("late", "special_rule_of", S1, S2, json!({}));
        let overlay = build_overlay(&f.db, &overlay).await;
        let mut bodies = vec![json!({"lifecycle": ["rejected"], "count": true})];
        for body in [
            json!({"target": "mentions", "lifecycle": ["rejected"], "count": true}),
            json!({"target": "edges", "lifecycle": ["rejected"], "count": true}),
            json!({"target": "edges", "lifecycle": ["rejected"], "filter": {"src_uri": S1}}),
        ] {
            bodies.push(body.clone());
            let mut over = body;
            over["overlay"] = json!(overlay);
            bodies.push(over);
        }
        for body in bodies {
            let engine = if body["overlay"].is_null() {
                &f.db.engine
            } else {
                &f.db.reconstructed
            };
            assert!(empty(&scan(engine, &who, &body).await), "{body}");
            let (started, running) = std::sync::mpsc::channel::<()>();
            let mut holds = Vec::new();
            for _ in 0..BLOCKING {
                let started = started.clone();
                let (release, held) = std::sync::mpsc::channel::<()>();
                tokio::task::spawn_blocking(move || {
                    started.send(()).unwrap();
                    held.recv().unwrap_err();
                });
                holds.push(release);
            }
            for _ in 0..BLOCKING {
                running.recv().unwrap();
            }
            let req = req(&body);
            let mut walk = std::pin::pin!(engine.scan(&who, &req));
            for _ in 0..200 {
                assert!(futures::poll!(walk.as_mut()).is_pending(), "{body}");
                tokio::task::yield_now().await;
            }
            drop(holds);
            assert!(empty(&walk.await.unwrap()), "{body}");
        }
    });
}
