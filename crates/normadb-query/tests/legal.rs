//! Query pipeline tests on the legal pack: G-TIME, G-ACL, closure,
//! negative treatment, packing, redirects and explain.

mod common;

use common::*;
use normadb_types::{DbSettings, ErrorCode, HiddenContextMode};
use serde_json::json;

const S1: &str = "/us/ny/lab/s1";
const S2: &str = "/us/ny/lab/s2";
const S3: &str = "/us/ny/lab/s3";

#[tokio::test(flavor = "multi_thread")]
async fn g_time_selects_the_version_in_force() {
    let db = db(LEGAL).await;
    let o = db
        .ok(&B::new()
            .node(S1, "statute_section", json!({}))
            .vp(
                "old",
                S1,
                "Employers shall pay wages monthly.",
                json!({"state": {"valid_from": "2000-01-01", "valid_to": "2010-01-01", "tier": "machine"}}),
            )
            .vp(
                "new",
                S1,
                "Employers shall pay wages weekly.",
                json!({"state": {"valid_from": "2010-01-01", "tier": "machine"}}),
            ))
        .await;
    let q = |as_of: &str| json!({"query": {"text": "employers wages"}, "lifecycle": any_life(), "as_of": as_of});
    let r = db.query(q("2005-06-01")).await;
    assert_eq!(r.pack.items.len(), 1);
    assert_eq!(r.pack.items[0].version.version_id, vid(&o, "old"));
    assert_eq!(
        r.pack.items[0].version.valid_to.to_iso_string().as_deref(),
        Some("2010-01-01")
    );
    let r = db.query(q("2010-01-01")).await;
    assert_eq!(r.pack.items[0].version.version_id, vid(&o, "new"));
    let r = db.query(q("2009-12-31")).await;
    assert_eq!(r.pack.items[0].version.version_id, vid(&o, "old"));
    let r = db.query(q("1999-12-31")).await;
    assert!(r.pack.items.is_empty());
    let r = db
        .query(json!({"query": {"text": "employers wages"}, "as_of": "2020-01-01"}))
        .await;
    assert!(r.pack.items.is_empty());
    let r = db
        .query(json!({"query": {"text": "employers"}, "lifecycle": any_life(), "min_tier": "reviewed"}))
        .await;
    assert!(r.pack.items.is_empty());
    let r = db
        .query(
            json!({"query": {"text": "employers"}, "lifecycle": any_life(), "min_tier": "machine"}),
        )
        .await;
    assert_eq!(r.pack.items.len(), 1);
    let e = db
        .query_as(
            &reader(&[]),
            json!({"query": {"text": "x"}, "min_tier": "bogus"}),
        )
        .await
        .unwrap_err();
    assert_eq!(e.code(), ErrorCode::InvalidRequest);
    let e = db
        .query_as(
            &reader(&[]),
            json!({"query": {"text": "x"}, "lifecycle": []}),
        )
        .await
        .unwrap_err();
    assert_eq!(e.code(), ErrorCode::InvalidRequest);
}

#[tokio::test(flavor = "multi_thread")]
async fn g_time_follows_state_changes_and_erasure() {
    let db = db(LEGAL).await;
    let o = db
        .ok(&B::new()
            .node(S1, "statute_section", json!({}))
            .node(S2, "statute_section", json!({}))
            .vp("a", S1, "Overtime is paid at time and a half.", json!({}))
            .vp("b", S2, "Overtime limits for minors.", json!({})))
        .await;
    let q = json!({"query": {"text": "overtime"}, "lifecycle": any_life()});
    assert_eq!(db.query(q.clone()).await.pack.items.len(), 2);
    db.ok(&B::new().change(
        "version",
        vid(&o, "a").get(),
        json!({"valid_to": "2020-01-01"}),
    ))
    .await;
    let r = db.query(q.clone()).await;
    assert_eq!(uris(&r), vec![S2]);
    let mut q2 = q.clone();
    q2["as_of"] = json!("2019-01-01");
    assert_eq!(db.query(q2).await.pack.items.len(), 2);
    db.c.commit_erase(
        &[(normadb_types::TargetType::Version, vid(&o, "b").get())],
        "test",
        false,
        &alice(),
    )
    .await
    .unwrap();
    let mut q3 = q.clone();
    q3["as_of"] = json!("2019-01-01");
    assert_eq!(uris(&db.query(q3).await), vec![S1]);
}

fn acl_batch() -> B {
    B::new()
        .node(S1, "statute_section", json!({}))
        .node(S2, "statute_section", json!({}))
        .node(S3, "statute_section", json!({}))
        .vp("pub", S1, "Public rule on severance pay.", json!({}))
        .vp(
            "sec",
            S2,
            "Sealed rule on severance pay.",
            json!({"state": {"valid_from": "2000-01-01", "tier": "machine", "acl": {"allow": ["court:sealed"]}}}),
        )
        .vp(
            "exc",
            S3,
            "Sealed exception to the severance rule.",
            json!({"state": {"valid_from": "2000-01-01", "tier": "machine", "acl": {"allow": ["court:sealed"]}}}),
        )
        .edge(
            "x",
            "exception_to",
            S3,
            S1,
            json!({"evidence": span("exc", 0, 6)}),
        )
}

#[tokio::test(flavor = "multi_thread")]
async fn g_acl_hides_versions_and_narrowing_works() {
    let db = db(LEGAL).await;
    let o = db.ok(&acl_batch()).await;
    let q = json!({"query": {"text": "severance"}, "lifecycle": any_life(), "closure": null});
    let r = db.query_as(&reader(&[]), q.clone()).await.unwrap();
    assert_eq!(uris(&r), vec![S1]);
    let r = db
        .query_as(&reader(&["court:sealed"]), q.clone())
        .await
        .unwrap();
    assert_eq!(r.pack.items.len(), 3);
    let mut qn = q.clone();
    qn["labels"] = json!(["public"]);
    let r = db.query_as(&reader(&["court:sealed"]), qn).await.unwrap();
    assert_eq!(uris(&r), vec![S1]);
    let a = db.query_as(&reader(&[]), q.clone()).await.unwrap();
    let b = db
        .query_as(&reader(&["court:sealed"]), q.clone())
        .await
        .unwrap();
    assert_ne!(a.pack.context.labels_sha256, b.pack.context.labels_sha256);
    let mut qw = q.clone();
    qw["labels"] = json!(["court:sealed"]);
    let e = db.query_as(&reader(&[]), qw).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::Forbidden);
    let lk: normadb_query::LookupRequest = serde_json::from_value(
        json!({"uris": [S2], "lifecycle": any_life(), "include_text": true}),
    )
    .unwrap();
    let r = db.engine.lookup(&reader(&[]), &lk).await.unwrap();
    assert_eq!(r.results, vec![None]);
    let r = db
        .engine
        .lookup(&reader(&["court:sealed"]), &lk)
        .await
        .unwrap();
    let res = r.results[0].as_ref().unwrap();
    assert_eq!(
        res.versions[0].text(),
        Some("Sealed rule on severance pay.")
    );
    let tr: normadb_query::TextRequest = serde_json::from_value(json!({
        "lifecycle": any_life(),
        "spans": [{"version_id": vid(&o, "sec").get(), "byte_start": 0, "byte_len": 6}]
    }))
    .unwrap();
    assert_eq!(
        db.engine.text(&reader(&[]), &tr).await.unwrap().spans,
        vec![None]
    );
    let t = db
        .engine
        .text(&reader(&["court:sealed"]), &tr)
        .await
        .unwrap();
    assert_eq!(t.spans[0].as_ref().unwrap().text, "Sealed");
    let nobody = ident("n", &[], &[]);
    let e = db.query_as(&nobody, q).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::Forbidden);
}

#[tokio::test(flavor = "multi_thread")]
async fn hidden_context_silent_then_flag() {
    let db = db(LEGAL).await;
    db.ok(&acl_batch()).await;
    let q =
        json!({"query": {"text": "severance"}, "lifecycle": any_life(), "filter": {"nodes": [S1]}});
    let silent = db.query_as(&reader(&[]), q.clone()).await.unwrap();
    let it = &silent.pack.items[0];
    assert!(it.closure.is_empty());
    assert!(!it.restricted_context_omitted);
    assert!(it.reasons.is_empty());
    assert!(silent.pack.attached.is_empty());
    let full = db
        .query_as(&reader(&["court:sealed"]), q.clone())
        .await
        .unwrap();
    let it = &full.pack.items[0];
    assert_eq!(it.closure.len(), 1);
    assert_eq!(it.closure[0].rule, "exceptions");
    assert!(it.closure[0].required);
    assert_eq!(it.closure[0].reference.as_deref(), Some("a1"));
    assert_eq!(full.pack.attached[0].node.uri, S3);
    assert_eq!(full.pack.attached[0].excerpt.mode, "full");
    assert_eq!(
        full.pack.attached[0].excerpt.text,
        "Sealed exception to the severance rule."
    );
    let settings = DbSettings {
        hidden_context: HiddenContextMode::Flag,
        ..DbSettings::default()
    };
    db.c.commit_settings(settings).await.unwrap();
    let flagged = db.query_as(&reader(&[]), q.clone()).await.unwrap();
    let it = &flagged.pack.items[0];
    assert!(it.restricted_context_omitted);
    assert!(it.closure.is_empty());
    assert!(it.verification_required);
    assert!(it.reasons.contains(&"context_omitted".to_owned()));
    let s = serde_json::to_string(&flagged.pack).unwrap();
    assert!(!s.contains(S3));
    assert!(!s.contains("Sealed"));
}

#[tokio::test(flavor = "multi_thread")]
async fn closure_attaches_definitions_and_exceptions() {
    let db = db(LEGAL).await;
    let def_text = "In this chapter, \"employee\" means any individual employed by an employer.";
    let at = def_text.find("\"employee\"").unwrap();
    let b = B::new()
        .node(S1, "statute_section", json!({}))
        .node(S2, "statute_section", json!({}))
        .node(S3, "statute_section", json!({}))
        .node("/us/ny/lab/s4", "regulation_section", json!({}))
        .node("/terms/employee", "defined_term", json!({}))
        .vp(
            "main",
            S1,
            "An employee shall receive a written wage statement.",
            json!({}),
        )
        .vp("def", S2, def_text, json!({}))
        .vp(
            "exc",
            S3,
            "This section does not apply to domestic employees.",
            json!({}),
        )
        .vp(
            "reg",
            "/us/ny/lab/s4",
            "Regulation implementing the wage statement duty.",
            json!({}),
        )
        .edge("u", "uses_term", S1, "/terms/employee", json!({}))
        .edge(
            "d",
            "defined_by",
            "/terms/employee",
            S2,
            json!({"evidence": span("def", at, 10), "target_span": span("def", at, 40)}),
        )
        .edge(
            "x",
            "exception_to",
            S3,
            S1,
            json!({"evidence": span("exc", 0, 12)}),
        )
        .edge("i", "implements", "/us/ny/lab/s4", S1, json!({}));
    let o = db.ok(&b).await;
    let q = json!({
        "query": {"text": "written wage statement"},
        "lifecycle": any_life(),
        "filter": {"nodes": [S1]}
    });
    let r = db.query(q.clone()).await;
    assert_eq!(uris(&r), vec![S1]);
    let it = &r.pack.items[0];
    let rules: Vec<&str> = it.closure.iter().map(|c| c.rule.as_str()).collect();
    assert_eq!(
        rules,
        vec!["definitions", "exceptions", "implementing_rules"]
    );
    let d = &it.closure[0];
    assert!(d.required);
    assert_eq!(d.via, vec![eid(&o, "u"), eid(&o, "d")]);
    let a1 = r
        .pack
        .attached
        .iter()
        .find(|a| Some(&a.reference) == d.reference.as_ref())
        .unwrap();
    assert_eq!(a1.node.uri, S2);
    assert_eq!(a1.excerpt.mode, "target_span");
    assert_eq!(a1.excerpt.text, &def_text[at..at + 40]);
    assert_eq!(a1.excerpt.span.byte_start as usize, at);
    let x = &it.closure[1];
    let a2 = r
        .pack
        .attached
        .iter()
        .find(|a| Some(&a.reference) == x.reference.as_ref())
        .unwrap();
    assert_eq!(a2.excerpt.mode, "full");
    assert_eq!(
        a2.excerpt.text,
        "This section does not apply to domestic employees."
    );
    let i = &it.closure[2];
    assert!(!i.required);
    let a3 = r
        .pack
        .attached
        .iter()
        .find(|a| Some(&a.reference) == i.reference.as_ref())
        .unwrap();
    assert_eq!(a3.excerpt.mode, "first_passage");
    assert_eq!(r.pack.attached.len(), 3);
    assert_eq!(
        r.pack
            .attached
            .iter()
            .map(|a| a.reference.as_str())
            .collect::<Vec<_>>(),
        vec!["a1", "a2", "a3"]
    );
    let used: usize = it.passages.iter().map(|p| p.text.len()).sum::<usize>()
        + r.pack
            .attached
            .iter()
            .map(|a| a.excerpt.text.len())
            .sum::<usize>();
    assert_eq!(r.pack.budget.used_bytes as usize, used);
    let mut qn = q.clone();
    qn["closure"] = json!(null);
    let r = db.query(qn).await;
    assert!(r.pack.items[0].closure.is_empty());
    assert!(r.pack.attached.is_empty());
    let mut qb = q.clone();
    qb["closure"] = json!({"profile": "nope"});
    let e = db.query_as(&reader(&[]), qb).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::InvalidRequest);
    let r = db
        .query(json!({"query": {"text": "wage statement employee"}, "lifecycle": any_life(), "retrieval": {"top_k": 10}}))
        .await;
    let s1 = r.pack.items.iter().find(|i| i.node.uri == S1).unwrap();
    let defs = s1.closure.iter().find(|c| c.rule == "definitions").unwrap();
    let s2_rank = r
        .pack
        .items
        .iter()
        .find(|i| i.node.uri == S2)
        .map(|i| i.rank);
    if let Some(rank) = s2_rank {
        assert_eq!(defs.reference.as_deref(), Some(format!("s{rank}").as_str()));
        assert!(r.pack.attached.iter().all(|a| a.node.uri != S2));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn closure_respects_max_nodes() {
    let db = db(LEGAL).await;
    let mut b = B::new();
    for s in 0..6 {
        let seed = format!("/us/ny/seed/{s}");
        b = b.node(&seed, "statute_section", json!({})).vp(
            &format!("s{s}"),
            &seed,
            &format!("Seed rule number {s} about leave."),
            json!({}),
        );
        for t in 0..5 {
            let term = format!("/terms/t{s}_{t}");
            let def = format!("/us/ny/def/{s}_{t}");
            b = b
                .node(&term, "defined_term", json!({}))
                .node(&def, "statute_section", json!({}))
                .vp(
                    &format!("d{s}_{t}"),
                    &def,
                    &format!("Definition {s}.{t}."),
                    json!({}),
                )
                .edge(&format!("u{s}_{t}"), "uses_term", &seed, &term, json!({}))
                .edge(
                    &format!("e{s}_{t}"),
                    "defined_by",
                    &term,
                    &def,
                    json!({"evidence": span(&format!("d{s}_{t}"), 0, 5)}),
                );
        }
    }
    db.ok(&b).await;
    let r = db
        .query(json!({
            "query": {"text": "seed leave"}, "lifecycle": any_life(),
            "closure": "statute_only", "retrieval": {"top_k": 6}
        }))
        .await;
    assert_eq!(r.pack.items.len(), 6);
    assert_eq!(r.pack.attached.len(), 20);
    assert_eq!(r.pack.omitted.closure.len(), 10);
    assert!(r
        .pack
        .omitted
        .closure
        .iter()
        .all(|c| c.reason == "max_nodes" && c.required));
    let last = r.pack.items.last().unwrap();
    assert!(last.reasons.contains(&"context_omitted".to_owned()));
    assert!(last.closure.iter().all(|c| c.reference.is_none()));
    let first = &r.pack.items[0];
    assert!(first.reasons.is_empty());
}

fn treated_batch() -> B {
    B::new()
        .node(S1, "statute_section", json!({}))
        .node(S2, "statute_section", json!({}))
        .node("/j/1", "judgment", json!({"decision_date": "2020-03-01"}))
        .vp("s1", S1, "Tipped workers minimum wage rule.", json!({}))
        .vp(
            "s2",
            S2,
            "Tipped workers minimum wage rule, second.",
            json!({}),
        )
        .vp(
            "j1",
            "/j/1",
            "The court holds section 1 unconstitutional.",
            json!({"state": {"valid_from": "2020-03-01", "tier": "machine"}}),
        )
        .edge(
            "inv",
            "invalidates",
            "/j/1",
            S1,
            json!({"evidence": span("j1", 0, 43), "severity": 255,
                   "state": {"valid_from": "2020-03-01", "asserted_at": "2020-03-01",
                             "tier": "machine"}}),
        )
}

#[tokio::test(flavor = "multi_thread")]
async fn negative_treatment_penalises_and_is_reported() {
    let db = db(LEGAL).await;
    let o = db.ok(&treated_batch()).await;
    let q = |as_of: &str| {
        json!({"query": {"text": "tipped workers minimum wage"}, "lifecycle": any_life(),
               "as_of": as_of, "explain": true, "filter": {"kinds": ["statute_section"]}})
    };
    let r = db.query(q("2024-01-01")).await;
    assert_eq!(uris(&r), vec![S2, S1]);
    let s1 = &r.pack.items[1];
    assert_eq!(s1.scores.final_score, s1.scores.base - 4_000_000);
    assert_eq!(s1.treatment.len(), 1);
    let t = &s1.treatment[0];
    assert_eq!(t.edge_id, eid(&o, "inv"));
    assert_eq!(t.kind, "invalidates");
    assert_eq!(t.category, 3);
    assert_eq!(t.severity, 255);
    assert_eq!(t.from.uri, "/j/1");
    assert_eq!(t.from.version_id, Some(vid(&o, "j1")));
    let ex = t.excerpt.as_ref().unwrap();
    assert_eq!(ex.text, "The court holds section 1 unconstitutional.");
    assert_eq!(ex.span.version_id, vid(&o, "j1"));
    assert!(s1.verification_required);
    assert_eq!(s1.reasons, vec!["negative_treatment"]);
    let used: usize = r
        .pack
        .items
        .iter()
        .map(|i| {
            i.passages.iter().map(|p| p.text.len()).sum::<usize>()
                + i.treatment
                    .iter()
                    .filter_map(|t| t.excerpt.as_ref())
                    .map(|e| e.text.len())
                    .sum::<usize>()
        })
        .sum();
    assert_eq!(r.pack.budget.used_bytes as usize, used);

    let r = db.query(q("2015-01-01")).await;
    let s1 = r.pack.items.iter().find(|i| i.node.uri == S1).unwrap();
    assert!(s1.treatment.is_empty());
    assert_eq!(s1.scores.final_score, s1.scores.base);
    assert!(r.explain.as_ref().unwrap().hint_pruned_nodes >= 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn explain_is_the_same_whether_or_not_hidden_treatment_exists() {
    let open = db(LEGAL).await;
    open.ok(&treated_batch()).await;
    let sealed = db(LEGAL).await;
    sealed
        .ok(&treated_batch()
            .node(
                "/j/sealed",
                "judgment",
                json!({"decision_date": "2010-03-01"}),
            )
            .vp(
                "js",
                "/j/sealed",
                "A sealed ruling.",
                json!({"state": {"valid_from": "2010-03-01", "tier": "machine",
                                 "acl": {"allow": ["court:sealed"]}}}),
            )
            .edge(
                "hidden",
                "invalidates",
                "/j/sealed",
                S1,
                json!({"evidence": span("js", 0, 16), "severity": 255,
                       "state": {"valid_from": "2010-03-01", "asserted_at": "2010-03-01",
                                 "tier": "machine"}}),
            ))
        .await;
    for as_of in ["2015-01-01", "2024-01-01"] {
        let q = json!({"query": {"text": "tipped workers minimum wage"}, "lifecycle": any_life(),
                       "as_of": as_of, "explain": true});
        let a = open.query(q.clone()).await;
        let b = sealed.query(q).await;
        assert_eq!(a.explain, b.explain, "as_of {as_of}");
        assert_eq!(uris(&a), uris(&b), "as_of {as_of}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn negative_treatment_needs_a_traversable_edge() {
    let db = db(LEGAL).await;
    let o = db.ok(&treated_batch()).await;
    db.ok(&B::new().change(
        "edge",
        eid(&o, "inv").get(),
        json!({"acl": {"allow": ["court:sealed"]}}),
    ))
    .await;
    let q = json!({"query": {"text": "tipped workers"}, "lifecycle": any_life(),
                   "filter": {"nodes": [S1]}});
    let r = db.query_as(&reader(&[]), q.clone()).await.unwrap();
    assert!(r.pack.items[0].treatment.is_empty());
    let r = db.query_as(&reader(&["court:sealed"]), q).await.unwrap();
    assert_eq!(r.pack.items[0].treatment.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn budget_packing_stops_and_truncates() {
    let db = db(LEGAL).await;
    let long = |c: char| format!("Vacation rule {c}. {}", "x".repeat(200));
    let b = B::new()
        .node(S1, "statute_section", json!({}))
        .node(S2, "regulation_section", json!({}))
        .node(S3, "guidance", json!({}))
        .vp("a", S1, &long('a'), json!({}))
        .vp("b", S2, &long('b'), json!({}))
        .vp("c", S3, &long('c'), json!({}));
    db.ok(&b).await;
    let len = long('a').len();
    let q = |max: usize| {
        json!({"query": {"text": "vacation rule"}, "lifecycle": any_life(),
               "budget": {"max_bytes": max}})
    };
    let r = db.query(q(2 * len + 10)).await;
    assert_eq!(r.pack.items.len(), 2);
    assert_eq!(r.pack.omitted.items.len(), 1);
    assert_eq!(r.pack.omitted.items[0].rank, 3);
    assert_eq!(r.pack.budget.used_bytes as usize, 2 * len);
    assert!(r.pack.items.iter().all(|i| !i.passages[0].truncated));
    assert_eq!(uris(&r), vec![S1, S2]);
    assert_eq!(r.pack.omitted.items[0].uri, S3);
    let r = db.query(q(20)).await;
    assert_eq!(r.pack.items.len(), 1);
    let p = &r.pack.items[0].passages[0];
    assert!(p.truncated);
    assert_eq!(p.text, &long('a')[..20]);
    assert_eq!(r.pack.budget.used_bytes, 20);
    assert_eq!(r.pack.omitted.items.len(), 2);
    let r = db
        .query(
            json!({"query": {"text": "vacation rule"}, "lifecycle": any_life(),
                      "budget": {"max_tokens": 10, "bytes_per_token_milli": 2000}}),
        )
        .await;
    assert_eq!(r.pack.budget.max_bytes, 20);
}

#[tokio::test(flavor = "multi_thread")]
async fn truncation_respects_char_boundaries() {
    let db = db(LEGAL).await;
    let text = "Règle sur les congés payés — été.";
    db.ok(&B::new().node(S1, "statute_section", json!({})).vp(
        "a",
        S1,
        text,
        json!({"variant": "fr"}),
    ))
    .await;
    for max in 0..text.len() {
        let r = db
            .query(
                json!({"query": {"text": "congés", "lang": "fr"}, "lifecycle": any_life(),
                          "budget": {"max_bytes": max}}),
            )
            .await;
        let p = &r.pack.items[0].passages[0];
        assert!(text.starts_with(&p.text));
        assert!(p.text.len() <= max);
        assert!(max - p.text.len() < 4);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn redirects_merge_nodes() {
    let db = db(LEGAL).await;
    db.ok(&B::new()
        .node(S1, "statute_section", json!({}))
        .node(S2, "statute_section", json!({}))
        .vp("a", S1, "Rest periods for drivers.", json!({}))
        .vp(
            "b",
            S2,
            "Rest periods for drivers, consolidated.",
            json!({"variant": "fr", "state": {"valid_from": "2000-01-01", "tier": "machine", "flags": ["translation"]}}),
        ))
        .await;
    db.ok(&B::new().redirect(S1, Some(S2))).await;
    let r = db
        .query(json!({"query": {"text": "rest periods drivers"}, "lifecycle": any_life()}))
        .await;
    assert_eq!(uris(&r), vec![S2]);
    let it = &r.pack.items[0];
    assert_eq!(it.node.redirected_from, vec![S1.to_owned()]);
    assert_eq!(it.version.variant, "en");
    assert_eq!(it.variants.len(), 1);
    assert_eq!(it.variants[0].variant, "fr");
    let r = db
        .query(
            json!({"query": {"text": "rest periods drivers"}, "lifecycle": any_life(),
                      "retrieval": {"collapse_variants": false}}),
        )
        .await;
    assert_eq!(uris(&r), vec![S2, S2]);
    let lk: normadb_query::LookupRequest =
        serde_json::from_value(json!({"uris": [S1], "lifecycle": any_life()})).unwrap();
    let r = db.engine.lookup(&reader(&[]), &lk).await.unwrap();
    let res = r.results[0].as_ref().unwrap();
    assert_eq!(res.node.uri, S2);
    assert_eq!(res.versions.len(), 2);
    let r = db
        .query(json!({"query": {"text": "rest periods"}, "lifecycle": any_life(),
                      "filter": {"exclude_flags": ["translation"]}, "retrieval": {"collapse_variants": false}}))
        .await;
    assert_eq!(r.pack.items.len(), 1);
    assert_eq!(r.pack.items[0].version.variant, "en");
    let r = db
        .query(
            json!({"query": {"text": "rest periods"}, "lifecycle": any_life(),
                      "filter": {"variants": ["fr"]}}),
        )
        .await;
    assert_eq!(r.pack.items[0].version.variant, "fr");
    assert_eq!(r.pack.items[0].version.flags, vec!["translation"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn vector_and_lexical_channels_fuse() {
    let db = db(LEGAL).await;
    let dim = 1024;
    let b = B::new()
        .node(S1, "statute_section", json!({}))
        .node(S2, "statute_section", json!({}))
        .node(S3, "statute_section", json!({}))
        .version("a", S1, "Alpha text on pensions.", json!({}))
        .passage("a", 0, 0, 23, Some(json!({"default": unit(1, dim)})))
        .version("b", S2, "Beta text on pensions.", json!({}))
        .passage("b", 0, 0, 22, Some(json!({"default": mix(2, 1, 0.5, dim)})))
        .version("c", S3, "Gamma text on holidays.", json!({}))
        .passage("c", 0, 0, 23, Some(json!({"default": unit(3, dim)})));
    db.ok(&b).await;
    let r = db
        .query(
            json!({"query": {"vectors": {"default": unit(1, dim)}}, "lifecycle": any_life(),
                      "explain": true, "retrieval": {"vector_mode": "exact"}}),
        )
        .await;
    assert_eq!(uris(&r)[..2], [S1, S2]);
    let ch = &r.pack.items[0].scores.channels;
    assert_eq!(ch["vector:default"].rank, 1);
    let ex = r.explain.unwrap();
    assert_eq!(ex.candidates_per_channel["vector:default"], 3);
    let fused = json!({"query": {"text": "pensions", "vectors": {"default": unit(1, dim)}},
              "lifecycle": any_life(), "explain": true});
    let plain = db.query(fused.clone()).await.explain.unwrap();
    assert_eq!(
        (
            plain.segments_total,
            plain.segments_pruned,
            plain.lists_probed
        ),
        (None, None, None),
        "storage layout is reported to audit or admin callers only"
    );
    let r = db.query_as(&auditor(), fused).await.unwrap();
    assert_eq!(
        r.explain.as_ref().unwrap().candidates_per_channel,
        plain.candidates_per_channel
    );
    assert!(r.explain.as_ref().unwrap().lists_probed.is_some());
    let it = &r.pack.items[0];
    assert_eq!(it.node.uri, S1);
    assert!(it.scores.channels.contains_key("lexical"));
    assert!(it.scores.channels.contains_key("vector:default"));
    let ex = r.explain.unwrap();
    assert_eq!(ex.candidates_per_channel["lexical"], 2);
    assert_eq!(ex.segments_total, Some(1));
    assert_eq!(ex.eligible_versions, 3);
    let e = db
        .query_as(
            &reader(&[]),
            json!({"query": {"vectors": {"default": [1.0, 0.0]}}, "lifecycle": any_life()}),
        )
        .await
        .unwrap_err();
    assert_eq!(e.code(), ErrorCode::InvalidRequest);
    let e = db
        .query_as(&reader(&[]), json!({"query": {"vectors": {"nope": [1.0]}}}))
        .await
        .unwrap_err();
    assert_eq!(e.code(), ErrorCode::InvalidRequest);
}

#[tokio::test(flavor = "multi_thread")]
async fn request_validation() {
    let db = db(LEGAL).await;
    db.ok(&B::new()
        .node(S1, "statute_section", json!({}))
        .vp("a", S1, "Text.", json!({})))
        .await;
    for bad in [
        json!({"query": {}}),
        json!({"query": {"text": "x"}, "retrieval": {"top_k": 0}}),
        json!({"query": {"text": "x"}, "retrieval": {"top_k": 101}}),
        json!({"query": {"text": "x"}, "retrieval": {"top_k": 10, "candidates": 5}}),
        json!({"query": {"text": "x"}, "retrieval": {"candidates": 2001}}),
        json!({"query": {"text": "x"}, "filter": {"kinds": ["nope"]}}),
        json!({"query": {"text": "x"}, "filter": {"exclude_flags": ["nope"]}}),
        json!({"query": {"text": "x"}, "filter": {"facets": {"nope": ["a"]}}}),
        json!({"query": {"text": "x"}, "as_of": "yesterday"}),
    ] {
        let e = db.query_as(&reader(&[]), bad.clone()).await.unwrap_err();
        assert_eq!(e.code(), ErrorCode::InvalidRequest, "{bad}");
    }
    assert!(serde_json::from_value::<normadb_query::QueryRequest>(
        json!({"query": {"text": "x"}, "bogus": true})
    )
    .is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn filters_scope_kinds_facets_and_segments() {
    let db = db(LEGAL).await;
    db.ok(&B::new()
        .node_raw(json!({"uri": "/us/ny/a", "kind": "statute_section", "scope": "us/ny", "attrs": {"issuer": "legislature"}}))
        .node_raw(json!({"uri": "/us/ca/b", "kind": "statute_section", "scope": "us/ca", "attrs": {"issuer": "legislature"}}))
        .node_raw(json!({"uri": "/us/ny/c", "kind": "guidance", "scope": "us/ny", "attrs": {"issuer": "agency"}}))
        .vp("a", "/us/ny/a", "Sick leave accrual.", json!({}))
        .vp("b", "/us/ca/b", "Sick leave accrual.", json!({}))
        .vp("c", "/us/ny/c", "Sick leave accrual guidance.", json!({})))
        .await;
    db.ok(&B::new()
        .node_raw(
            json!({"uri": "/eu/fr/d", "kind": "statute_section", "scope": "eu/fr", "attrs": {}}),
        )
        .vp("d", "/eu/fr/d", "Sick leave accrual in France.", json!({})))
        .await;
    let q = |filter: serde_json::Value| json!({"query": {"text": "sick leave"}, "lifecycle": any_life(), "filter": filter, "explain": true});
    let mut got = uris(&db.query(q(json!({"scope": ["us/ny"]}))).await);
    got.sort();
    assert_eq!(got, vec!["/us/ny/a", "/us/ny/c"]);
    let r = db
        .query_as(&auditor(), q(json!({"scope": ["us"]})))
        .await
        .unwrap();
    assert_eq!(r.pack.items.len(), 3);
    assert!(r.explain.unwrap().segments_pruned >= Some(1));
    assert_eq!(
        uris(&db.query(q(json!({"kinds": ["guidance"]}))).await),
        vec!["/us/ny/c"]
    );
    let mut got = uris(
        &db.query(q(json!({"facets": {"issuer": ["legislature"]}})))
            .await,
    );
    got.sort();
    assert_eq!(got, vec!["/us/ca/b", "/us/ny/a"]);
    assert_eq!(
        uris(
            &db.query(q(
                json!({"scope": ["us/ny"], "facets": {"issuer": ["legislature"]}})
            ))
            .await
        ),
        vec!["/us/ny/a"]
    );
    assert!(db
        .query(q(json!({"nodes": ["/nope"]})))
        .await
        .pack
        .items
        .is_empty());
}
