//! Wave 5 of the tritemporal refactor: the assertion cutoff through the
//! query engine (spec 06, plan §6). Every scenario runs through the real
//! committer and the engine; eligibility and `omitted.undated_versions` are
//! checked against a brute-force oracle over the canonical state, on
//! indexed (fast, before-segment, straddling, patched), overlay and
//! reconstructed reads.
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use std::collections::BTreeSet;
use std::sync::Arc;

use common::*;
use normadb_pack::DomainPack;
use normadb_query::{
    EffectiveInterval, LookupRequest, LookupResponse, QueryEngine, QueryRequest, QueryResponse,
    ReplayLevel, ReplayRequest, TextRequest, TraverseRequest,
};
use normadb_store::{layout, DatabaseStore};
use normadb_types::{
    brute_force_winner, Assertion, Day, Identity, Lifecycle, TargetType, VersionId, DAY_MAX,
};
use normadb_write::build::staging::{load_built, save_built};
use normadb_write::build::{DatabaseSnapshot, SegmentBuilder, SupersessionPolicy};
use normadb_write::commit::estimate_ids;
use serde_json::{json, Value};

const SEALED: &str = "court:sealed";

fn d(s: &str) -> Day {
    Day::parse_iso(s).unwrap()
}

fn a(s: &str) -> Assertion {
    Assertion::known(d(s))
}

/// A verified version state `[from, to)` asserted on `asserted`.
fn vst(from: &str, to: Option<&str>, asserted: Option<&str>) -> Value {
    let mut s = json!({"valid_from": from, "lifecycle": "verified", "tier": "machine"});
    if let Some(t) = to {
        s["valid_to"] = json!(t);
    }
    if let Some(x) = asserted {
        s["asserted_at"] = json!(x);
    }
    json!({ "state": s })
}

/// `vst` with extra state members merged in.
fn vst_with(from: &str, to: Option<&str>, asserted: Option<&str>, extra: Value) -> Value {
    let mut v = vst(from, to, asserted);
    if let Value::Object(m) = extra {
        for (k, x) in m {
            v["state"][k] = x;
        }
    }
    v
}

/// A void version's extra fields.
fn void(from: &str, to: Option<&str>, asserted: &str) -> Value {
    let mut v = vst(from, to, Some(asserted));
    v["void"] = json!(true);
    v
}

/// A verified edge state.
fn est(from: &str, to: Option<&str>, asserted: Option<&str>, end: Option<&str>) -> Value {
    let mut s = json!({"valid_from": from, "lifecycle": "verified", "tier": "machine"});
    if let Some(t) = to {
        s["valid_to"] = json!(t);
    }
    if let Some(x) = asserted {
        s["asserted_at"] = json!(x);
    }
    if let Some(x) = end {
        s["end_asserted_at"] = json!(x);
    }
    json!({ "state": s })
}

/// A verified section version with one passage, approved.
fn sec(b: B, r: &str, node: &str, text: &str, state: Value) -> B {
    b.vp(r, node, text, state).approve("version", r)
}

/// A query for "rule" that returns every eligible version.
fn q(as_of: &str, cutoff: Option<&str>) -> Value {
    let mut v = json!({
        "query": {"text": "rule"}, "as_of": as_of, "explain": true,
        "retrieval": {"top_k": 100, "candidates": 2000, "collapse_variants": false},
        "budget": {"max_bytes": 1_000_000}
    });
    if let Some(c) = cutoff {
        v["assertion_cutoff"] = json!(c);
    }
    v
}

/// `q` restricted to some nodes.
fn qn(as_of: &str, cutoff: Option<&str>, nodes: &[&str]) -> Value {
    let mut v = q(as_of, cutoff);
    v["filter"] = json!({ "nodes": nodes });
    v
}

fn ids(r: &QueryResponse) -> Vec<VersionId> {
    r.pack.items.iter().map(|i| i.version.version_id).collect()
}

fn lk(v: Value) -> LookupRequest {
    serde_json::from_value(v).unwrap()
}

async fn lookup(db: &Db, who: &Identity, v: Value) -> LookupResponse {
    db.engine.lookup(who, &lk(v)).await.unwrap()
}

fn iv(from: Option<&str>, to: Option<&str>) -> EffectiveInterval {
    EffectiveInterval {
        from: from.map(d),
        to: to.map(d),
    }
}

async fn motivating(db: &Db, single_batch: bool) -> (VersionId, VersionId) {
    let base = sec(
        B::new().node("/s/1", "section", json!({})),
        "v1",
        "/s/1",
        "Original rule text.",
        vst("2020-01-01", None, Some("2019-12-01")),
    );
    let amend = |b: B| {
        sec(
            b,
            "v2",
            "/s/1",
            "Amended rule text.",
            vst("2024-01-01", None, Some("2024-12-01")),
        )
    };
    if single_batch {
        let o = db.ok(&amend(base)).await;
        (vid(&o, "v1"), vid(&o, "v2"))
    } else {
        let o1 = db.ok(&base).await;
        let o2 = db.ok(&amend(B::new())).await;
        (vid(&o1, "v1"), vid(&o2, "v2"))
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_motivating_case() {
    for single in [false, true] {
        let db = db(TT).await;
        let (v1, v2) = motivating(&db, single).await;
        if !single {
            assert!(db.head().await.segments.iter().any(|s| s.patch.is_some()));
        }

        let r = db.query(q("2024-05-01", None)).await;
        assert_eq!(ids(&r), vec![v2], "single={single}");
        let v = &r.pack.items[0].version;
        assert_eq!(v.asserted_at, a("2024-12-01"));
        assert_eq!(v.effective_from, Some(d("2024-01-01")));
        assert_eq!(v.effective_to, None);
        assert_eq!(r.pack.context.assertion_cutoff, None);
        assert_eq!(r.pack.omitted.undated_versions, 0);

        let r = db.query(q("2024-05-01", Some("2024-05-01"))).await;
        assert_eq!(ids(&r), vec![v1]);
        let v = &r.pack.items[0].version;
        assert_eq!(v.valid_to, DAY_MAX);
        assert_eq!(v.asserted_at, a("2019-12-01"));
        assert_eq!(v.effective_from, Some(d("2020-01-01")));
        assert_eq!(v.effective_to, None);
        assert_eq!(r.pack.context.assertion_cutoff, Some(d("2024-05-01")));
        let j = serde_json::to_value(&r.pack).unwrap();
        assert_eq!(j["context"]["assertion_cutoff"], json!("2024-05-01"));
        assert_eq!(j["omitted"]["undated_versions"], json!(0));
        assert_eq!(j["items"][0]["version"]["effective_to"], Value::Null);

        let r = db.query(q("2023-06-01", None)).await;
        assert_eq!(ids(&r), vec![v1]);
        assert_eq!(r.pack.items[0].version.effective_to, Some(d("2024-01-01")));
        let r = db.query(q("2023-06-01", Some("2024-05-01"))).await;
        assert_eq!(r.pack.items[0].version.effective_to, None);

        let who = reader(&[]);
        let lr = lookup(&db, &who, json!({"uris": ["/s/1"], "history": true})).await;
        let res = lr.results[0].as_ref().unwrap();
        let hs: Vec<_> = res
            .versions
            .iter()
            .map(|v| v.as_history().unwrap().clone())
            .collect();
        assert_eq!(
            hs.iter().map(|h| h.version_id).collect::<Vec<_>>(),
            vec![v1, v2]
        );
        assert_eq!(
            hs[0].effective,
            vec![iv(Some("2020-01-01"), Some("2024-01-01"))]
        );
        assert_eq!(hs[1].effective, vec![iv(Some("2024-01-01"), None)]);
        assert!(!hs[0].void && !hs[1].void);
        let j = serde_json::to_value(&res.versions[0]).unwrap();
        assert!(j.get("effective_from").is_none() && j.get("effective_to").is_none());
        assert_eq!(j["void"], json!(false));
        assert_eq!(
            j["effective"],
            json!([{"from": "2020-01-01", "to": "2024-01-01"}])
        );
        assert_eq!(lr.context.assertion_cutoff, None);

        let lr = lookup(
            &db,
            &who,
            json!({"uris": ["/s/1"], "history": true, "assertion_cutoff": "2024-05-01"}),
        )
        .await;
        let res = lr.results[0].as_ref().unwrap();
        assert_eq!(res.versions.len(), 1);
        let h = res.versions[0].as_history().unwrap();
        assert_eq!(h.version_id, v1);
        assert_eq!(h.effective, vec![iv(Some("2020-01-01"), None)]);
        assert_eq!(lr.context.assertion_cutoff, Some(d("2024-05-01")));

        let lr = lookup(
            &db,
            &who,
            json!({"uris": ["/s/1"], "as_of": "2024-05-01", "assertion_cutoff": "2024-05-01"}),
        )
        .await;
        let res = lr.results[0].as_ref().unwrap();
        let c = res.versions[0].as_current().unwrap();
        assert_eq!(c.version.version_id, v1);
        assert_eq!(c.version.effective_to, None);
        let j = serde_json::to_value(&res.versions[0]).unwrap();
        assert!(j.get("effective").is_none() && j.get("void").is_none());
        assert!(j.as_object().unwrap().contains_key("effective_to"));
        let lr = lookup(&db, &who, json!({"uris": ["/s/1"], "as_of": "2023-06-01"})).await;
        let c = lr.results[0].as_ref().unwrap().versions[0]
            .as_current()
            .unwrap()
            .clone();
        assert_eq!(c.version.effective_to, Some(d("2024-01-01")));

        let tr = |cutoff: Option<&str>| -> TextRequest {
            serde_json::from_value(json!({
                "as_of": "2024-05-01", "assertion_cutoff": cutoff,
                "spans": [{"version_id": v2.get(), "byte_start": 0, "byte_len": 7}]
            }))
            .unwrap()
        };
        let t = db.engine.text(&who, &tr(None)).await.unwrap();
        assert_eq!(t.spans[0].as_ref().unwrap().text, "Amended");
        let t = db.engine.text(&who, &tr(Some("2024-05-01"))).await.unwrap();
        assert_eq!(t.spans[0], None);
        assert_eq!(t.context.assertion_cutoff, Some(d("2024-05-01")));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sentinel_cutoff_is_rejected() {
    let db = db(TT).await;
    motivating(&db, true).await;
    assert!(serde_json::from_value::<QueryRequest>(json!({
        "query": {"text": "rule"}, "assertion_cutoff": "not-a-date"
    }))
    .is_err());
    let mut r: QueryRequest = serde_json::from_value(q("2024-05-01", None)).unwrap();
    r.assertion_cutoff = Some(normadb_types::DAY_MAX);
    let e = db.engine.query(&reader(&[]), &r).await.unwrap_err();
    assert_eq!(e.code(), normadb_types::ErrorCode::InvalidRequest);
    r.assertion_cutoff = Some(normadb_types::DAY_MIN);
    let e = db.engine.query(&reader(&[]), &r).await.unwrap_err();
    assert_eq!(e.code(), normadb_types::ErrorCode::InvalidRequest);
}

/// The single item version of a node query, if any.
async fn only(db: &Db, as_of: &str, cutoff: Option<&str>, node: &str) -> Option<VersionId> {
    let r = db.query(qn(as_of, cutoff, &[node])).await;
    assert!(r.pack.items.len() <= 1, "{node} at {as_of}: {:?}", ids(&r));
    r.pack.items.first().map(|i| i.version.version_id)
}

async fn effective_to(
    db: &Db,
    as_of: &str,
    cutoff: Option<&str>,
    node: &str,
) -> (Option<Day>, Option<Day>) {
    let r = db.query(qn(as_of, cutoff, &[node])).await;
    let v = &r.pack.items[0].version;
    (v.effective_from, v.effective_to)
}

async fn history(
    db: &Db,
    node: &str,
    cutoff: Option<&str>,
) -> Vec<(VersionId, bool, Vec<EffectiveInterval>)> {
    let lr = lookup(
        db,
        &reader(&[]),
        json!({"uris": [node], "history": true, "assertion_cutoff": cutoff}),
    )
    .await;
    lr.results[0]
        .as_ref()
        .map(|r| {
            r.versions
                .iter()
                .map(|v| {
                    let h = v.as_history().unwrap();
                    (h.version_id, h.void, h.effective.clone())
                })
                .collect()
        })
        .unwrap_or_default()
}

#[tokio::test(flavor = "multi_thread")]
async fn void_versions_repeal_annul_suspend_and_reenact() {
    let db = db(TT).await;
    let mut b = B::new();
    for n in ["/r/1", "/a/1", "/p/1", "/e/1"] {
        b = b.node(n, "section", json!({}));
        b = sec(
            b,
            &format!("{n}/v1"),
            n,
            "Original rule.",
            vst("2000-01-01", None, Some("1999-12-01")),
        );
    }
    let o1 = db.ok(&b).await;
    let v1 = |n: &str| vid(&o1, &format!("{n}/v1"));
    let o2 = db
        .ok(&B::new()
            .version("rv", "/r/1", "", void("2010-01-01", None, "2009-06-01"))
            .approve("version", "rv")
            .version("av", "/a/1", "", void("2000-01-01", None, "2015-01-01"))
            .approve("version", "av")
            .version(
                "pv",
                "/p/1",
                "",
                void("2010-01-01", Some("2011-01-01"), "2009-12-01"),
            )
            .approve("version", "pv")
            .version("ev", "/e/1", "", void("2010-01-01", None, "2009-06-01"))
            .approve("version", "ev"))
        .await;
    let ev = vid(&o2, "ev");
    let o3 = db
        .ok(&sec(
            B::new().change("version", ev.get(), json!({"tier": "reviewed"})),
            "e3",
            "/e/1",
            "Re-enacted rule.",
            vst("2015-01-01", None, Some("2014-12-01")),
        ))
        .await;
    let e3 = vid(&o3, "e3");
    let head = db.head().await;
    let void_seg = head
        .segments
        .iter()
        .find(|s| {
            s.ids
                .version
                .is_some_and(|[lo, hi]| lo <= ev.get() && ev.get() <= hi)
        })
        .unwrap();
    assert!(void_seg.patch.is_some(), "the void version is overridden");

    assert_eq!(only(&db, "2012-01-01", None, "/r/1").await, None);
    assert_eq!(
        only(&db, "2012-01-01", Some("2009-01-01"), "/r/1").await,
        Some(v1("/r/1"))
    );
    assert_eq!(
        effective_to(&db, "2005-01-01", None, "/r/1").await,
        (Some(d("2000-01-01")), Some(d("2010-01-01")))
    );
    let lr = lookup(
        &db,
        &reader(&[]),
        json!({"uris": ["/r/1"], "as_of": "2012-01-01"}),
    )
    .await;
    assert_eq!(lr.results[0], None, "a repealed text is not returned");
    assert_eq!(
        history(&db, "/r/1", None).await,
        vec![
            (
                v1("/r/1"),
                false,
                vec![iv(Some("2000-01-01"), Some("2010-01-01"))]
            ),
            (vid(&o2, "rv"), true, vec![iv(Some("2010-01-01"), None)]),
        ]
    );

    assert_eq!(only(&db, "2012-01-01", None, "/a/1").await, None);
    assert_eq!(only(&db, "2001-01-01", None, "/a/1").await, None);
    assert_eq!(
        only(&db, "2012-01-01", Some("2014-12-31"), "/a/1").await,
        Some(v1("/a/1"))
    );
    assert_eq!(
        effective_to(&db, "2012-01-01", Some("2014-12-31"), "/a/1").await,
        (Some(d("2000-01-01")), None)
    );
    assert_eq!(
        history(&db, "/a/1", None).await,
        vec![
            (v1("/a/1"), false, vec![]),
            (vid(&o2, "av"), true, vec![iv(Some("2000-01-01"), None)]),
        ]
    );
    assert_eq!(
        history(&db, "/a/1", Some("2014-12-31")).await,
        vec![(v1("/a/1"), false, vec![iv(Some("2000-01-01"), None)])]
    );

    assert_eq!(only(&db, "2010-06-01", None, "/p/1").await, None);
    assert_eq!(
        only(&db, "2011-06-01", None, "/p/1").await,
        Some(v1("/p/1"))
    );
    assert_eq!(
        effective_to(&db, "2011-06-01", None, "/p/1").await,
        (Some(d("2011-01-01")), None)
    );
    assert_eq!(
        effective_to(&db, "2005-06-01", None, "/p/1").await,
        (Some(d("2000-01-01")), Some(d("2010-01-01")))
    );

    assert_eq!(
        only(&db, "2005-01-01", None, "/e/1").await,
        Some(v1("/e/1"))
    );
    assert_eq!(only(&db, "2012-01-01", None, "/e/1").await, None);
    assert_eq!(only(&db, "2016-01-01", None, "/e/1").await, Some(e3));
    assert_eq!(
        only(&db, "2016-01-01", Some("2014-06-01"), "/e/1").await,
        None
    );
    assert_eq!(
        history(&db, "/e/1", None).await,
        vec![
            (
                v1("/e/1"),
                false,
                vec![iv(Some("2000-01-01"), Some("2010-01-01"))]
            ),
            (ev, true, vec![iv(Some("2010-01-01"), Some("2015-01-01"))]),
            (e3, false, vec![iv(Some("2015-01-01"), None)]),
        ]
    );

    for day in ["2001-01-01", "2010-06-01", "2012-01-01", "2016-01-01"] {
        for cutoff in [None, Some("2014-06-01"), Some("2030-01-01")] {
            let r = db
                .query(json!({
                    "query": {"text": "rule"}, "as_of": day, "assertion_cutoff": cutoff,
                    "lifecycle": any_life(),
                    "retrieval": {"top_k": 100, "candidates": 2000, "collapse_variants": false}
                }))
                .await;
            for v in ["rv", "av", "pv", "ev"] {
                assert!(!ids(&r).contains(&vid(&o2, v)));
            }
            let lr = lookup(
                &db,
                &reader(&[]),
                json!({"uris": ["/r/1", "/a/1", "/p/1", "/e/1"], "as_of": day,
                       "assertion_cutoff": cutoff, "lifecycle": any_life()}),
            )
            .await;
            for res in lr.results.iter().flatten() {
                assert!(res.versions.iter().all(|v| v.as_current().is_some()));
                for v in ["rv", "av", "pv", "ev"] {
                    assert!(res.versions.iter().all(|x| x.version_id() != vid(&o2, v)));
                }
            }
        }
    }
    let tr: TextRequest = serde_json::from_value(json!({
        "as_of": "2012-01-01", "spans": [{"version_id": ev.get(), "byte_start": 0, "byte_len": 0}]
    }))
    .unwrap();
    assert_eq!(
        db.engine.text(&reader(&[]), &tr).await.unwrap().spans[0],
        None
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_bitemporal_degenerate_case() {
    let db = db(TT).await;
    let o1 = db
        .ok(&sec(
            sec(
                B::new().node("/b/1", "section", json!({})),
                "v1",
                "/b/1",
                "First rule.",
                vst("2000-01-01", Some("2010-01-01"), None),
            ),
            "v2",
            "/b/1",
            "Second rule.",
            vst("2010-01-01", None, None),
        ))
        .await;
    let o2 = db
        .ok(&sec(
            B::new().change(
                "version",
                vid(&o1, "v2").get(),
                json!({"valid_to": "2020-01-01"}),
            ),
            "v3",
            "/b/1",
            "Third rule.",
            vst("2020-01-01", None, None),
        ))
        .await;
    let (v1, v2, v3) = (vid(&o1, "v1"), vid(&o1, "v2"), vid(&o2, "v3"));
    for (day, want, ef, et) in [
        ("2005-01-01", v1, Some("2000-01-01"), Some("2010-01-01")),
        ("2015-01-01", v2, Some("2010-01-01"), Some("2020-01-01")),
        ("2021-01-01", v3, Some("2020-01-01"), None),
    ] {
        let r = db.query(qn(day, None, &["/b/1"])).await;
        assert_eq!(ids(&r), vec![want]);
        let v = &r.pack.items[0].version;
        assert_eq!(v.asserted_at, Assertion::UNKNOWN);
        assert_eq!((v.effective_from, v.effective_to), (ef.map(d), et.map(d)));
        assert_eq!(r.pack.omitted.undated_versions, 0);
    }
    assert_eq!(
        history(&db, "/b/1", None).await,
        vec![
            (v1, false, vec![iv(Some("2000-01-01"), Some("2010-01-01"))]),
            (v2, false, vec![iv(Some("2010-01-01"), Some("2020-01-01"))]),
            (v3, false, vec![iv(Some("2020-01-01"), None)]),
        ]
    );
    let r = db
        .query(qn("2021-01-01", Some("2030-01-01"), &["/b/1"]))
        .await;
    assert!(r.pack.items.is_empty());
    assert_eq!(r.pack.omitted.undated_versions, 1);
    assert!(history(&db, "/b/1", Some("2030-01-01")).await.is_empty());
}

async fn edge_db() -> (Db, normadb_write::commit::CommitOutcome) {
    let db = db(TT).await;
    let mut b = B::new()
        .node("/s/1", "section", json!({}))
        .node("/s/2", "section", json!({}))
        .node("/s/3", "section", json!({}))
        .node("/s/4", "section", json!({}))
        .node("/c/1", "case", json!({}))
        .node("/c/2", "case", json!({}));
    b = sec(
        b,
        "s1",
        "/s/1",
        "Target rule.",
        vst("2000-01-01", None, Some("1999-01-01")),
    );
    b = sec(
        b,
        "s2",
        "/s/2",
        "Referring rule.",
        vst("2000-01-01", None, Some("1999-01-01")),
    );
    b = sec(
        b,
        "s3",
        "/s/3",
        "Referred clause.",
        vst("2000-01-01", None, Some("1999-01-01")),
    );
    b = sec(
        b,
        "s4",
        "/s/4",
        "Undated target rule.",
        vst("2000-01-01", None, Some("1999-01-01")),
    );
    b = sec(
        b,
        "c1",
        "/c/1",
        "Overruling case.",
        vst("2020-06-01", None, Some("2020-06-01")),
    );
    b = sec(
        b,
        "c2",
        "/c/2",
        "Older case.",
        vst("2000-01-01", None, Some("1999-01-01")),
    );
    let b = b
        .edge(
            "ov1",
            "overrules",
            "/c/1",
            "/s/1",
            est("2020-06-01", None, Some("2021-01-01"), None),
        )
        .approve("edge", "ov1")
        .edge(
            "ov2",
            "overrules",
            "/c/2",
            "/s/4",
            est("2000-01-01", None, None, None),
        )
        .approve("edge", "ov2")
        .edge(
            "rf",
            "refers",
            "/s/2",
            "/s/3",
            est(
                "2000-01-01",
                Some("2015-01-01"),
                Some("2000-01-01"),
                Some("2016-01-01"),
            ),
        )
        .approve("edge", "rf");
    let o = db.ok(&b).await;
    (db, o)
}

fn item<'a>(r: &'a QueryResponse, uri: &str) -> &'a normadb_query::EvidenceItem {
    r.pack.items.iter().find(|i| i.node.uri == uri).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn edges_honour_the_cutoff() {
    let (db, o) = edge_db().await;

    let r = db.query(q("2022-01-01", None)).await;
    let s1 = item(&r, "/s/1");
    assert_eq!(s1.treatment.len(), 1);
    let t = &s1.treatment[0];
    assert_eq!(t.edge_id, eid(&o, "ov1"));
    assert_eq!(t.asserted_at, a("2021-01-01"));
    assert_eq!(t.valid_to, None);
    assert_eq!(t.end_asserted_at, Assertion::UNKNOWN);
    assert_eq!(s1.scores.final_score, s1.scores.base - 4_000_000);
    assert!(s1.reasons.contains(&"negative_treatment".to_owned()));
    assert!(s1.closure.iter().any(|c| c.rule == "overruling"));
    let j = serde_json::to_value(t).unwrap();
    assert_eq!(j["asserted_at"], json!("2021-01-01"));
    assert_eq!(j["end_asserted_at"], Value::Null);
    assert_eq!(j["valid_to"], Value::Null);
    let s4 = item(&r, "/s/4");
    assert_eq!(s4.treatment.len(), 1);
    assert_eq!(s4.treatment[0].asserted_at, Assertion::UNKNOWN);

    let r = db
        .query(qn("2022-01-01", Some("2020-12-31"), &["/s/1"]))
        .await;
    let s1 = item(&r, "/s/1");
    assert!(s1.treatment.is_empty());
    assert_eq!(s1.scores.final_score, s1.scores.base);
    assert!(!s1.closure.iter().any(|c| c.rule == "overruling"));
    assert!(!s1.reasons.contains(&"negative_treatment".to_owned()));
    assert!(r.explain.as_ref().unwrap().hint_pruned_nodes >= 1);

    let r = db.query(q("2022-01-01", Some("2021-06-01"))).await;
    assert_eq!(item(&r, "/s/1").treatment.len(), 1);
    assert!(item(&r, "/s/4").treatment.is_empty());
    assert!(!item(&r, "/s/4")
        .closure
        .iter()
        .any(|c| c.rule == "overruling"));
    let r = db
        .query(qn("2022-01-01", Some("2021-06-01"), &["/s/4"]))
        .await;
    assert!(item(&r, "/s/4").treatment.is_empty());
    assert!(r.explain.as_ref().unwrap().hint_pruned_nodes >= 1);
    let r = db.query(qn("2022-01-01", None, &["/s/4"])).await;
    assert_eq!(item(&r, "/s/4").treatment.len(), 1);
    let pruned_unbounded = r.explain.as_ref().unwrap().hint_pruned_nodes;
    let r = db
        .query(qn("2022-01-01", Some("2021-06-01"), &["/s/4"]))
        .await;
    assert!(r.explain.as_ref().unwrap().hint_pruned_nodes > pruned_unbounded);

    let refs = |r: &QueryResponse| {
        item(r, "/s/2")
            .closure
            .iter()
            .any(|c| c.rule == "references")
    };
    assert!(refs(&db.query(q("2010-01-01", None)).await));
    assert!(!refs(&db.query(q("2020-01-01", None)).await));
    let r = db.query(q("2020-01-01", Some("2015-06-01"))).await;
    assert!(refs(&r), "an end asserted after the cutoff is ignored");
    assert!(r.pack.attached.iter().any(|x| x.node.uri == "/s/3"));
    assert!(!refs(&db.query(q("2020-01-01", Some("2016-06-01"))).await));
    assert!(!refs(&db.query(q("2010-01-01", Some("1999-06-01"))).await));

    let tr =
        |node: &str, dir: &str, kind: &str, as_of: &str, cutoff: Option<&str>| -> TraverseRequest {
            serde_json::from_value(json!({
                "node": node, "direction": dir, "edge_kinds": [kind], "as_of": as_of,
                "assertion_cutoff": cutoff
            }))
            .unwrap()
        };
    let who = reader(&[]);
    let t = db
        .engine
        .traverse(
            &who,
            &tr("/s/2", "out", "refers", "2020-01-01", Some("2015-06-01")),
        )
        .await
        .unwrap();
    assert_eq!(t.entries.len(), 1);
    let st = &t.entries[0].state;
    assert_eq!(st.valid_to, d("2015-01-01"));
    assert_eq!(st.asserted_at, a("2000-01-01"));
    assert_eq!(st.end_asserted_at, a("2016-01-01"));
    assert_eq!(t.context.assertion_cutoff, Some(d("2015-06-01")));
    let t = db
        .engine
        .traverse(&who, &tr("/s/2", "out", "refers", "2020-01-01", None))
        .await
        .unwrap();
    assert!(t.entries.is_empty());
    let t = db
        .engine
        .traverse(
            &who,
            &tr("/s/1", "in", "overrules", "2022-01-01", Some("2020-12-31")),
        )
        .await
        .unwrap();
    assert!(t.entries.is_empty());
    let t = db
        .engine
        .traverse(&who, &tr("/s/1", "in", "overrules", "2022-01-01", None))
        .await
        .unwrap();
    assert_eq!(t.entries.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn edges_agree_on_reconstructed_reads() {
    let (db, _) = edge_db().await;
    db.ok(&sec(
        B::new().node("/z/1", "section", json!({})),
        "z",
        "/z/1",
        "Unrelated rule.",
        vst("2000-01-01", None, Some("1999-01-01")),
    ))
    .await;
    let summary = |r: &QueryResponse| -> Vec<(String, usize, Vec<String>)> {
        let mut v: Vec<_> = r
            .pack
            .items
            .iter()
            .filter(|i| i.node.uri != "/z/1")
            .map(|i| {
                (
                    i.node.uri.clone(),
                    i.treatment.len(),
                    i.closure.iter().map(|c| c.rule.clone()).collect(),
                )
            })
            .collect();
        v.sort();
        v
    };
    let mut cases = Vec::new();
    for (day, cutoff) in [
        ("2022-01-01", None),
        ("2022-01-01", Some("2020-12-31")),
        ("2022-01-01", Some("2021-06-01")),
        ("2020-01-01", Some("2015-06-01")),
        ("2020-01-01", None),
    ] {
        let mut req = q(day, cutoff);
        req["tx"] = json!(1);
        let r = db.query(req.clone()).await;
        assert_eq!(r.pack.replay.level, ReplayLevel::Exact);
        cases.push((req, summary(&r)));
    }
    db.store
        .client()
        .delete(&layout::manifest_path(tx(1)))
        .await
        .unwrap();
    let store = Arc::new(DatabaseStore::new(db.store.client().clone()));
    let engine = QueryEngine::new(store).with_today(today());
    for (req, want) in cases {
        let r: QueryRequest = serde_json::from_value(req.clone()).unwrap();
        let got = engine.query(&reader(&[]), &r).await.unwrap();
        assert_eq!(got.pack.replay.level, ReplayLevel::Reconstructed);
        assert_eq!(summary(&got), want, "{req}");
    }
}

/// Eligible versions and the undated count, by brute force over the
/// canonical state (spec 06 §1, §3): resolution sets through
/// [`brute_force_winner`], not shadow records.
#[derive(Debug, PartialEq, Eq)]
struct Want {
    elig: BTreeSet<VersionId>,
    undated: u64,
}

struct Ctx<'a> {
    as_of: Day,
    cutoff: Option<Day>,
    labels: &'a [&'a str],
    exclude_hide: bool,
    kinds: &'a [&'a str],
}

fn oracle(snap: &DatabaseSnapshot, pack: &DomainPack, c: &Ctx<'_>) -> Want {
    let mut labels: BTreeSet<String> = c.labels.iter().map(|s| (*s).to_owned()).collect();
    labels.insert("public".into());
    let hide = pack.flag_mask("hide").unwrap();
    let mut out = Want {
        elig: BTreeSet::new(),
        undated: 0,
    };
    for (vid, e) in snap.versions() {
        let (Some(row), Some(st)) = (e.row(), e.state()) else {
            continue;
        };
        if row.void || snap.is_erased(TargetType::Version, vid.get()) || snap.version_withdrawn(vid)
        {
            continue;
        }
        let kind = &snap.node(row.node_id).unwrap().row.kind;
        let passes = st.valid_from <= c.as_of
            && c.as_of < st.valid_to
            && st.lifecycle == Lifecycle::Verified
            && snap
                .acl_set(st.acl_set_id)
                .is_some_and(|s| s.satisfies(&labels))
            && (!c.exclude_hide || st.flags.bits() & hide == 0)
            && (c.kinds.is_empty() || c.kinds.contains(&kind.as_str()));
        if !passes {
            continue;
        }
        if c.cutoff.is_some() && st.asserted_at.is_unknown() {
            out.undated += 1;
            continue;
        }
        if !st.asserted_at.passes_cutoff(c.cutoff) {
            continue;
        }
        let effective = if snap.in_resolution_set(vid) {
            let key = snap.version_key(vid).unwrap();
            brute_force_winner(&snap.resolution_members(key), c.as_of, c.cutoff) == Some(vid)
        } else {
            true
        };
        if effective {
            out.elig.insert(vid);
        }
    }
    out
}

fn oracle_query(c: &Ctx<'_>, tx: Option<u64>) -> Value {
    let mut v = json!({
        "query": {"text": "rule"},
        "as_of": c.as_of.to_iso_string().unwrap(),
        "assertion_cutoff": c.cutoff.and_then(Day::to_iso_string),
        "explain": true, "closure": null,
        "retrieval": {"top_k": 100, "candidates": 2000, "collapse_variants": false},
        "budget": {"max_bytes": 1_000_000},
        "filter": {
            "kinds": c.kinds,
            "exclude_flags": if c.exclude_hide { json!(["hide"]) } else { json!([]) }
        }
    });
    if let Some(t) = tx {
        v["tx"] = json!(t);
    }
    v
}

fn got(r: &QueryResponse) -> Want {
    Want {
        elig: r.pack.items.iter().map(|i| i.version.version_id).collect(),
        undated: r.pack.omitted.undated_versions,
    }
}

const DAYS: [&str; 4] = ["2000-06-01", "2015-06-01", "2021-06-01", "2024-06-01"];
const CUTOFFS: [Option<&str>; 6] = [
    None,
    Some("2000-06-01"),
    Some("2021-01-01"),
    Some("2021-09-01"),
    Some("2022-01-01"),
    Some("2030-01-01"),
];

/// Runs every context against `engine` and the oracle over `snap`.
async fn check_all(
    engine: &QueryEngine,
    snap: &DatabaseSnapshot,
    pack: &DomainPack,
    tx: Option<u64>,
    want_level: ReplayLevel,
) -> (usize, u64) {
    let mut nonempty = 0;
    let mut undated_total = 0;
    let label_sets: [&[&str]; 2] = [&[], &[SEALED]];
    let kind_sets: [&[&str]; 2] = [&[], &["section"]];
    for day in DAYS {
        for cutoff in CUTOFFS {
            for labels in label_sets {
                for exclude_hide in [false, true] {
                    for kinds in kind_sets {
                        let c = Ctx {
                            as_of: d(day),
                            cutoff: cutoff.map(d),
                            labels,
                            exclude_hide,
                            kinds,
                        };
                        let want = oracle(snap, pack, &c);
                        let req: QueryRequest =
                            serde_json::from_value(oracle_query(&c, tx)).unwrap();
                        let r = engine.query(&reader(labels), &req).await.unwrap();
                        assert_eq!(r.pack.replay.level, want_level);
                        assert_eq!(
                            got(&r),
                            want,
                            "as_of {day} cutoff {cutoff:?} labels {labels:?} hide {exclude_hide} kinds {kinds:?}"
                        );
                        assert_eq!(
                            r.explain.as_ref().unwrap().eligible_versions,
                            want.elig.len() as u64
                        );
                        if cutoff.is_none() {
                            assert_eq!(r.pack.omitted.undated_versions, 0);
                        }
                        if !exclude_hide && kinds.is_empty() {
                            let mut lq = json!({
                                "uris": snap.uris().keys().collect::<Vec<_>>(),
                                "as_of": day, "assertion_cutoff": cutoff
                            });
                            if let Some(t) = tx {
                                lq["tx"] = json!(t);
                            }
                            let lr = engine.lookup(&reader(labels), &lk(lq)).await.unwrap();
                            let ls: BTreeSet<VersionId> = lr
                                .results
                                .iter()
                                .flatten()
                                .flat_map(|r| r.versions.iter().map(|v| v.version_id()))
                                .collect();
                            assert_eq!(ls, want.elig, "lookup {day} {cutoff:?} {labels:?}");
                        }
                        if !want.elig.is_empty() {
                            nonempty += 1;
                        }
                        undated_total += want.undated;
                    }
                }
            }
        }
    }
    (nonempty, undated_total)
}

async fn policy_snapshot(db: &Db, tx: Option<u64>) -> DatabaseSnapshot {
    let head = db.head().await;
    let policy = SupersessionPolicy::from_pack(&db.pack);
    match tx {
        None => DatabaseSnapshot::load_with_policy(&db.store, &head, policy)
            .await
            .unwrap(),
        Some(t) => DatabaseSnapshot::load_as_of_with_policy(
            &db.store,
            &head,
            normadb_types::Tx::new(t).unwrap(),
            policy,
        )
        .await
        .unwrap(),
    }
}

/// Segments of every in-force path for a bounded cutoff of 2022-01-01:
///
/// 1. only undated versions (before-segment path, empty-known sentinel);
/// 2. dated versions all asserted after the cutoff, and one undated
///    (before-segment path);
/// 3. dated versions all asserted before it, and one undated (fast path);
/// 4. dated versions on both sides, and one undated (straddling path);
/// 5. dated versions all after it and no undated (pruned by the zone map);
/// 6. state changes and an amendment: patch overrides that stay undated,
///    backfill an assertion, or supersede across segments.
async fn undated_dataset(db: &Db) {
    let sealed = json!({"acl": {"allow": [SEALED]}});
    let hide = json!({"flags": ["hide"]});
    let mut b = B::new();
    for n in 1..=7 {
        b = b.node(
            &format!("/u/{n}"),
            if n == 6 { "case" } else { "section" },
            json!({}),
        );
    }
    b = sec(
        b,
        "u1",
        "/u/1",
        "Undated rule one.",
        vst("2000-01-01", None, None),
    );
    b = sec(
        b,
        "u2",
        "/u/2",
        "Undated sealed rule.",
        vst_with("2000-01-01", None, None, sealed.clone()),
    );
    b = sec(
        b,
        "u3",
        "/u/3",
        "Undated hidden rule.",
        vst_with("2000-01-01", None, None, hide.clone()),
    );
    b = b
        .version("u4", "/u/4", "", {
            let mut v = vst("2000-01-01", None, None);
            v["void"] = json!(true);
            v
        })
        .approve("version", "u4");
    b = sec(
        b,
        "u5",
        "/u/5",
        "Undated short rule.",
        vst("2000-01-01", Some("2001-01-01"), None),
    );
    b = sec(
        b,
        "u6",
        "/u/6",
        "Undated case rule.",
        vst("2000-01-01", None, None),
    );
    b = sec(
        b,
        "u7",
        "/u/7",
        "Undated rule to backfill.",
        vst("2000-01-01", None, None),
    );
    db.ok(&b).await;
    let mut b = B::new();
    for n in 1..=3 {
        b = b.node(&format!("/w/{n}"), "section", json!({}));
    }
    b = sec(
        b,
        "w1",
        "/w/1",
        "Late rule.",
        vst("2000-01-01", None, Some("2023-01-01")),
    );
    b = sec(
        b,
        "w2",
        "/w/2",
        "Undated late rule.",
        vst("2000-01-01", None, None),
    );
    b = sec(
        b,
        "w3",
        "/w/3",
        "Late sealed rule.",
        vst_with("2000-01-01", None, Some("2023-02-01"), sealed.clone()),
    );
    db.ok(&b).await;
    let mut b = B::new();
    for n in 1..=3 {
        b = b.node(&format!("/x/{n}"), "section", json!({}));
    }
    b = sec(
        b,
        "x1",
        "/x/1",
        "Early rule.",
        vst("2000-01-01", None, Some("2001-01-01")),
    );
    b = sec(
        b,
        "x1b",
        "/x/1",
        "Early amended rule.",
        vst("2010-01-01", None, Some("2009-01-01")),
    );
    b = sec(
        b,
        "x2",
        "/x/2",
        "Undated early rule.",
        vst("2000-01-01", None, None),
    );
    b = sec(
        b,
        "x3",
        "/x/3",
        "Early hidden rule.",
        vst_with("2000-01-01", None, Some("2001-01-01"), hide.clone()),
    );
    db.ok(&b).await;
    let mut b = B::new();
    for n in 1..=4 {
        b = b.node(&format!("/y/{n}"), "section", json!({}));
    }
    b = sec(
        b,
        "y1",
        "/y/1",
        "Straddling rule.",
        vst("2000-01-01", None, Some("2001-01-01")),
    );
    b = sec(
        b,
        "y2",
        "/y/2",
        "Straddling late rule.",
        vst("2000-01-01", None, Some("2023-01-01")),
    );
    b = sec(
        b,
        "y3",
        "/y/3",
        "Straddling undated rule.",
        vst_with("2000-01-01", None, None, sealed.clone()),
    );
    b = sec(
        b,
        "y4a",
        "/y/4",
        "Straddling original rule.",
        vst("2000-01-01", None, Some("2001-01-01")),
    );
    b = sec(
        b,
        "y4b",
        "/y/4",
        "Straddling amended rule.",
        vst("2010-01-01", None, Some("2021-06-01")),
    );
    db.ok(&b).await;
    let mut b = B::new().node("/z/1", "section", json!({}));
    b = sec(
        b,
        "z1",
        "/z/1",
        "Future rule.",
        vst("2000-01-01", None, Some("2025-01-01")),
    );
    db.ok(&b).await;
    let snap = policy_snapshot(db, None).await;
    let by_uri = |u: &str| -> Vec<VersionId> {
        let n = snap.resolve_uri(u).unwrap();
        let mut v: Vec<_> = snap.versions_of_node(n).collect();
        v.sort();
        v
    };
    let u1 = by_uri("/u/1")[0];
    let u7 = by_uri("/u/7")[0];
    let y2 = by_uri("/y/2")[0];
    let b = B::new()
        .change("version", u1.get(), json!({"tier": "reviewed"}))
        .change("version", u7.get(), json!({"asserted_at": "2001-06-01"}))
        .change("version", y2.get(), json!({"acl": {"allow": [SEALED]}}));
    let b = sec(
        b,
        "y1b",
        "/y/1",
        "Straddling later rule.",
        vst("2015-01-01", None, Some("2021-08-01")),
    );
    db.ok(&b).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn undated_versions_are_excluded_and_counted() {
    let db = db(TT).await;
    undated_dataset(&db).await;
    let head = db.head().await;
    assert!(head.segments.iter().any(|s| s.patch.is_some()));

    let r = db.query(q("2015-06-01", Some("2022-01-01"))).await;
    let public_undated_u1_u3_u6_w2_x2_but_not_sealed_void_ended_or_backfilled = 5;
    assert_eq!(
        r.pack.omitted.undated_versions,
        public_undated_u1_u3_u6_w2_x2_but_not_sealed_void_ended_or_backfilled
    );
    let r = db
        .query_as(&reader(&[SEALED]), q("2015-06-01", Some("2022-01-01")))
        .await
        .unwrap();
    assert_eq!(r.pack.omitted.undated_versions, 7);
    let mut req = q("2015-06-01", Some("2022-01-01"));
    req["filter"] = json!({"exclude_flags": ["hide"], "kinds": ["section"]});
    let r = db.query(req).await;
    assert_eq!(r.pack.omitted.undated_versions, 3);
    let r = db.query(q("2015-06-01", None)).await;
    assert_eq!(r.pack.omitted.undated_versions, 0);
    let pruned = |r: &QueryResponse| r.explain.as_ref().unwrap().segments_pruned.unwrap();
    let bounded = db
        .query_as(&auditor(), q("2015-06-01", Some("2022-01-01")))
        .await
        .unwrap();
    let unbounded = db
        .query_as(&auditor(), q("2015-06-01", None))
        .await
        .unwrap();
    assert!(pruned(&bounded) > pruned(&unbounded));

    let commit = db.engine.cached_commit(head.tx).unwrap();
    let paths: BTreeSet<String> = commit
        .segments
        .iter()
        .map(|s| format!("{:?}", s.temporal.cutoff_path(Some(d("2022-01-01")))))
        .collect();
    for p in ["Before", "Fast", "Straddling"] {
        assert!(paths.contains(p), "{paths:?}");
    }
    assert!(commit.segments.iter().any(|s| !s
        .entry
        .zone
        .may_match_cutoff(Some(d("2022-01-01")), s.entry.patch.is_some())));

    let snap = policy_snapshot(&db, None).await;
    let (nonempty, undated) =
        check_all(&db.engine, &snap, &db.pack, None, ReplayLevel::Exact).await;
    assert!(nonempty > 50, "{nonempty}");
    assert!(undated > 50, "{undated}");
}

#[tokio::test(flavor = "multi_thread")]
async fn supersession_by_a_hidden_version_reveals_nothing_else() {
    let db = db(TT).await;
    let o = db
        .ok(&sec(
            sec(
                B::new().node("/h/1", "section", json!({})),
                "v1",
                "/h/1",
                "Public rule.",
                vst("2000-01-01", None, Some("1999-12-01")),
            ),
            "v2",
            "/h/1",
            "Sealed rule.",
            vst_with(
                "2010-01-01",
                None,
                Some("2009-12-01"),
                json!({"acl": {"allow": [SEALED]}}),
            ),
        ))
        .await;
    let (v1, v2) = (vid(&o, "v1"), vid(&o, "v2"));
    let public = reader(&[]);
    let sealed = reader(&[SEALED]);
    let r = db
        .query_as(&public, qn("2015-01-01", None, &["/h/1"]))
        .await
        .unwrap();
    assert!(r.pack.items.is_empty());
    assert_eq!(r.pack.omitted.undated_versions, 0);
    assert!(r.pack.omitted.items.is_empty());
    let lr = lookup(
        &db,
        &public,
        json!({"uris": ["/h/1"], "as_of": "2015-01-01"}),
    )
    .await;
    assert_eq!(lr.results[0], None);
    let lr = lookup(&db, &public, json!({"uris": ["/h/1"], "history": true})).await;
    let vs = &lr.results[0].as_ref().unwrap().versions;
    assert_eq!(vs.len(), 1);
    assert_eq!(vs[0].version_id(), v1);
    assert_eq!(
        vs[0].as_history().unwrap().effective,
        vec![iv(Some("2000-01-01"), Some("2010-01-01"))]
    );
    let r = db
        .query_as(&public, qn("2005-01-01", None, &["/h/1"]))
        .await
        .unwrap();
    assert_eq!(ids(&r), vec![v1]);
    let r = db
        .query_as(&public, qn("2015-01-01", Some("2009-06-01"), &["/h/1"]))
        .await
        .unwrap();
    assert_eq!(ids(&r), vec![v1]);
    let r = db
        .query_as(&sealed, qn("2015-01-01", None, &["/h/1"]))
        .await
        .unwrap();
    assert_eq!(ids(&r), vec![v2]);
}

#[tokio::test(flavor = "multi_thread")]
async fn replay_normalises_and_honours_the_cutoff() {
    let db = db(TT).await;
    let (v1, _) = motivating(&db, false).await;
    let who = reader(&[]);
    let absent: QueryRequest = serde_json::from_value(q("2024-05-01", None)).unwrap();
    let mut with_null = q("2024-05-01", None);
    with_null["assertion_cutoff"] = Value::Null;
    let null: QueryRequest = serde_json::from_value(with_null).unwrap();
    let a1 = db.engine.query(&who, &absent).await.unwrap().pack;
    let n1 = db.engine.query(&who, &null).await.unwrap().pack;
    assert_eq!(a1.request_sha256, n1.request_sha256);
    assert_eq!(a1.result_sha256, n1.result_sha256);
    assert_eq!(a1.replay.token, n1.replay.token);
    let rr = |req: &QueryRequest, token: &str, expect| -> ReplayRequest {
        ReplayRequest {
            request: req.clone(),
            token: token.to_owned(),
            labels: None,
            expect_result_sha256: Some(expect),
        }
    };
    let rep = db
        .engine
        .replay(&who, &rr(&null, &a1.replay.token, a1.result_sha256))
        .await
        .unwrap();
    assert_eq!(rep.matches, Some(true));

    let bounded: QueryRequest =
        serde_json::from_value(q("2024-05-01", Some("2024-05-01"))).unwrap();
    let b1 = db.engine.query(&who, &bounded).await.unwrap().pack;
    assert_ne!(b1.request_sha256, a1.request_sha256);
    assert_eq!(ids_of(&b1), vec![v1]);
    db.ok(&sec(
        B::new(),
        "v0",
        "/s/1",
        "Interim rule.",
        vst("2022-01-01", None, Some("2022-01-01")),
    ))
    .await;
    let head_now = db.engine.query(&who, &bounded).await.unwrap().pack;
    assert_ne!(ids_of(&head_now), vec![v1]);
    let rep = db
        .engine
        .replay(&who, &rr(&bounded, &b1.replay.token, b1.result_sha256))
        .await
        .unwrap();
    assert_eq!(rep.matches, Some(true));
    assert_eq!(rep.pack.context.assertion_cutoff, Some(d("2024-05-01")));
    let other: QueryRequest = serde_json::from_value(q("2024-05-01", Some("2024-05-02"))).unwrap();
    let e = db
        .engine
        .replay(&who, &rr(&other, &b1.replay.token, b1.result_sha256))
        .await
        .unwrap_err();
    assert_eq!(e.code(), normadb_types::ErrorCode::InvalidRequest);

    db.store
        .client()
        .delete(&layout::manifest_path(b1.context.tx))
        .await
        .unwrap();
    let store = Arc::new(DatabaseStore::new(db.store.client().clone()));
    let engine = QueryEngine::new(store).with_today(today());
    let rep = engine
        .replay(&who, &rr(&bounded, &b1.replay.token, b1.result_sha256))
        .await
        .unwrap();
    assert_eq!(rep.pack.replay.level, ReplayLevel::Reconstructed);
    assert_eq!(ids_of(&rep.pack), vec![v1]);
    assert_eq!(rep.pack.items[0].version.effective_to, None);
}

fn ids_of(p: &normadb_query::EvidencePack) -> Vec<VersionId> {
    p.items.iter().map(|i| i.version.version_id).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn reconstructed_reads_agree_with_the_oracle() {
    let db = db(TT).await;
    undated_dataset(&db).await;
    let head = db.head().await.tx.get();
    let mut snaps = Vec::new();
    for t in 2..=head {
        let snap = policy_snapshot(&db, Some(t)).await;
        check_all(&db.engine, &snap, &db.pack, Some(t), ReplayLevel::Exact).await;
        snaps.push((t, snap));
    }
    for t in 1..head {
        db.store
            .client()
            .delete(&layout::manifest_path(tx(t)))
            .await
            .unwrap();
    }
    let store = Arc::new(DatabaseStore::new(db.store.client().clone()));
    let engine = QueryEngine::new(store).with_today(today());
    for (t, snap) in &snaps {
        let level = if *t == head {
            ReplayLevel::Exact
        } else {
            ReplayLevel::Reconstructed
        };
        check_all(&engine, snap, &db.pack, Some(*t), level).await;
    }
}

/// Builds a batch on the head without committing it.
async fn build_overlay(db: &Db, b: &B) -> normadb_types::BatchId {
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

/// Overlay results over a grid of contexts: `(request without overlay,
/// sealed reader?, result, Stage 1 eligible count)`.
async fn overlay_results(db: &Db, batch: &normadb_types::BatchId) -> Vec<(Value, bool, Want, u64)> {
    let mut out = Vec::new();
    for day in DAYS {
        for cutoff in CUTOFFS {
            for sealed in [false, true] {
                let labels: &[&str] = if sealed { &[SEALED] } else { &[] };
                let c = Ctx {
                    as_of: d(day),
                    cutoff: cutoff.map(d),
                    labels,
                    exclude_hide: false,
                    kinds: &[],
                };
                let mut req = oracle_query(&c, None);
                req["overlay"] = json!(batch.to_string());
                let r = db
                    .overlay_modes_agree(&reader(labels), req.clone())
                    .await
                    .unwrap();
                assert_eq!(r.pack.replay.level, ReplayLevel::Overlay);
                let elig = r.explain.as_ref().unwrap().eligible_versions;
                req.as_object_mut().unwrap().remove("overlay");
                out.push((req, sealed, got(&r), elig));
            }
        }
    }
    out
}

#[tokio::test(flavor = "multi_thread")]
async fn overlays_agree_with_the_committed_batch_and_the_oracle() {
    let db = db(TT).await;
    undated_dataset(&db).await;
    let snap = policy_snapshot(&db, None).await;
    let first = |u: &str| -> VersionId {
        let n = snap.resolve_uri(u).unwrap();
        snap.versions_of_node(n).min().unwrap()
    };
    let ob = B::new()
        .node("/o/1", "section", json!({}))
        .change(
            "version",
            first("/w/2").get(),
            json!({"asserted_at": "2002-01-01"}),
        )
        .change("version", first("/u/6").get(), json!({"tier": "reviewed"}))
        .version("xv", "/x/1", "", void("2012-01-01", None, "2021-03-01"))
        .approve("version", "xv");
    let ob = sec(
        ob,
        "o1",
        "/o/1",
        "Overlay undated rule.",
        vst("2000-01-01", None, None),
    );
    let ob = sec(
        ob,
        "y4c",
        "/y/4",
        "Overlay amended rule.",
        vst("2014-01-01", None, Some("2021-10-01")),
    );
    let batch = build_overlay(&db, &ob).await;
    let results = overlay_results(&db, &batch).await;
    let req = load_built(&db.store, &batch).await.unwrap().unwrap();
    db.c.commit_request(req).await.unwrap();
    let snap = policy_snapshot(&db, None).await;
    let mut nonempty = 0;
    let mut undated = 0;
    for (req, sealed, want_overlay, elig) in results {
        let labels: &[&str] = if sealed { &[SEALED] } else { &[] };
        let r = db.query_as(&reader(labels), req.clone()).await.unwrap();
        assert_eq!(got(&r), want_overlay, "{req} sealed={sealed}");
        assert_eq!(r.explain.as_ref().unwrap().eligible_versions, elig);
        let c = Ctx {
            as_of: d(req["as_of"].as_str().unwrap()),
            cutoff: req["assertion_cutoff"].as_str().map(d),
            labels,
            exclude_hide: false,
            kinds: &[],
        };
        assert_eq!(oracle(&snap, &db.pack, &c), want_overlay, "oracle {req}");
        if !want_overlay.elig.is_empty() {
            nonempty += 1;
        }
        undated += want_overlay.undated;
    }
    assert!(nonempty > 20, "{nonempty}");
    assert!(undated > 10, "{undated}");
}
