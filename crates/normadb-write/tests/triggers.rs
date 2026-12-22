//! Commit triggers (spec 05 §7) on the legal, clinical and test packs, and
//! mention re-indexing (spec 04 §6).

mod common;

use common::*;
use normadb_types::{EdgeId, ErrorCode, VersionId, FLAG_REVERIFY_NEEDED};
use normadb_write::build::{load_segment_data, LoadScope};
use serde_json::{json, Value};

fn st(from: &str, lifecycle: &str) -> Value {
    json!({"state": {"valid_from": from, "lifecycle": lifecycle, "tier": "machine"}})
}

fn span(r: &str, start: usize, len: usize) -> Value {
    json!({"version": {"ref": r}, "byte_start": start, "byte_len": len})
}

fn eid(o: &normadb_write::commit::CommitOutcome, r: &str) -> EdgeId {
    o.assigned.edges[r]
}

fn vid(o: &normadb_write::commit::CommitOutcome, r: &str) -> VersionId {
    o.assigned.versions[r]
}

/// Verifies an item with the staged approvals of two reviewers, as
/// segments; the first one changes no state.
#[expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]
async fn verify_staged(db: &Db, ty: &str, id: u64) -> normadb_write::commit::CommitOutcome {
    let approve = B::new().approve_id(ty, id);
    let first = db.c.stage_build_and_commit(&approve.0, &bob()).await;
    assert_eq!(first.unwrap().triggered, 0);
    let verify = B::new()
        .approve_id(ty, id)
        .change(ty, id, json!({"lifecycle": "verified"}));
    db.c.stage_build_and_commit(&verify.0, &carol())
        .await
        .unwrap()
}

#[tokio::test]
async fn legal_verifying_an_amendment_flags_prior_interpretations() {
    let db = db(LEGAL).await;
    let j2_text = "The court construed Section 1 narrowly.";
    let m_at = j2_text.find("Section 1").unwrap();
    let b = B::new()
        .node("/us/x/1", "statute_section", json!({}))
        .node("/us/x/2", "statute_section", json!({}))
        .node("/j/1", "judgment", json!({"decision_date": "1990-01-01"}))
        .node("/j/2", "judgment", json!({"decision_date": "1995-01-01"}))
        .node("/j/3", "judgment", json!({"decision_date": "2005-01-01"}))
        .node("/j/1/h", "holding", json!({}))
        .node("/j/2/h", "holding", json!({}))
        .node("/j/3/h", "holding", json!({}))
        .version("s1", "/us/x/1", "Section 1. Original text.", json!({}))
        .version("s2", "/us/x/2", "Section 2 amends section 1.", json!({}))
        .version("j1", "/j/1", "Judgment one text.", json!({}))
        .version("j2", "/j/2", j2_text, json!({}))
        .version("j3", "/j/3", "Judgment three text.", json!({}))
        .version("h1", "/j/1/h", "Holding one.", json!({"evidence": [span("j1", 0, 8)]}))
        .version("h2", "/j/2/h", "Holding two.", json!({"evidence": [span("j2", 0, 9)]}))
        .version("h3", "/j/3/h", "Holding three.", json!({"evidence": [span("j3", 0, 8)]}))
        .mention(json!({
            "ref": "m", "version": {"ref": "j2"}, "byte_start": m_at, "byte_len": 9,
            "surface": "Section 1", "source": source("https://example.org/j2"),
            "resolution": {"node": "/us/x/1", "confidence": 9000, "lifecycle": "verified"}
        }))
        .approve("mention", "m")
        .edge("i1", "interprets", "/j/1/h", "/us/x/1",
              json!({"evidence": span("h1", 0, 7), "state": {"valid_from": "1990-01-01", "tier": "machine"}}))
        .edge("i2", "interprets", "/j/2/h", "unused",
              json!({"dst": null, "dst_mention": {"ref": "m"}, "evidence": span("h2", 0, 7),
                     "state": {"valid_from": "1995-01-01", "tier": "machine"}}))
        .edge("i3", "interprets", "/j/3/h", "/us/x/1",
              json!({"evidence": span("h3", 0, 7), "state": {"valid_from": "2005-01-01", "tier": "machine"}}))
        .edge("a", "amends", "/us/x/2", "/us/x/1",
              json!({"evidence": span("s2", 0, 9), "state": {"valid_from": "2001-01-01", "tier": "machine"}}));
    let o = db.ok(&b).await;
    let amends = eid(&o, "a").get();

    let r2 = verify_staged(&db, "edge", amends).await;
    assert_eq!(r2.triggered, 2);

    let snap = db.snap().await;
    let flagged = |r: &str| {
        snap.edge_state(eid(&o, r))
            .unwrap()
            .flags
            .contains(FLAG_REVERIFY_NEEDED)
    };
    assert!(flagged("i1"));
    assert!(
        flagged("i2"),
        "edges resolved through a mention are selected too"
    );
    assert!(!flagged("i3"));
    assert_eq!(
        snap.edge_state(eid(&o, "a")).unwrap().lifecycle,
        normadb_types::Lifecycle::Verified
    );
    let i1 = snap.edge_state(eid(&o, "i1")).unwrap();
    assert_eq!(i1.lifecycle, normadb_types::Lifecycle::Proposed);
    assert_eq!(i1.valid_from.to_string(), "1990-01-01");
    assert_eq!(i1.tx, r2.tx);

    let head = db.head().await;
    assert_eq!(head.summary.triggered, 2);
    let new: Vec<_> = head.segments.iter().filter(|s| s.tx_max == r2.tx).collect();
    assert_eq!(new.len(), 2);
    let trig = load_segment_data(&db.store, new[1], LoadScope::All)
        .await
        .unwrap();
    assert_eq!(trig.edge_state.len(), 2);
    assert!(trig.versions.is_empty() && trig.reviews.is_empty());
    assert_eq!(
        head.summary.extra["triggers"][0]["name"],
        "amendment_reopens_interpretations"
    );

    let rows = db.changes(r2.tx).await;
    let cause = "trigger:amendment_reopens_interpretations";
    for r in ["i1", "i2"] {
        assert!(
            rows.iter()
                .any(|c| c.entity == "edge" && c.id == eid(&o, r).get() && c.cause == cause),
            "{rows:?}"
        );
    }
    assert!(rows
        .iter()
        .any(|c| c.entity == "edge" && c.id == amends && c.cause == "request"));
    assert!(rows
        .iter()
        .any(|c| c.op == "review" && c.entity == "edge" && c.id == amends));
}

#[tokio::test]
async fn clinical_closing_a_label_section_flags_supported_claims() {
    let db = db(CLINICAL).await;
    let b = B::new()
        .node("/label/1", "label_section", json!({}))
        .node("/ci/1", "contraindication", json!({}))
        .node("/sub/1", "substance", json!({"inn": "warfarin"}))
        .version("L", "/label/1", "Do not use with aspirin.", st("2010-01-01", "verified"))
        .approve("version", "L")
        .version("C", "/ci/1", "Warfarin with aspirin is contraindicated.", json!({
            "evidence": [span("L", 0, 10)], "state": {"valid_from": "2015-01-01", "tier": "machine"}
        }))
        .edge("sup", "supported_by", "/ci/1", "/label/1",
              json!({"evidence": span("C", 0, 8), "state": {"valid_from": "2015-01-01", "lifecycle": "verified", "tier": "machine"}}))
        .approve("edge", "sup")
        .edge("about", "about_substance", "/ci/1", "/sub/1",
              json!({"state": {"valid_from": "2015-01-01", "lifecycle": "verified", "tier": "machine"}}))
        .approve("edge", "about");
    let o = db.ok(&b).await;
    let c = vid(&o, "C").get();
    verify_staged(&db, "version", c).await;

    let l = vid(&o, "L").get();
    let closed = db
        .ok(&B::new().change("version", l, json!({"valid_to": "2020-01-01"})))
        .await;
    assert_eq!(closed.triggered, 1);
    let snap = db.snap().await;
    let cs = snap.version_state(vid(&o, "C")).unwrap();
    assert!(cs.flags.contains(FLAG_REVERIFY_NEEDED));
    assert_eq!(cs.lifecycle, normadb_types::Lifecycle::Verified);
    assert_eq!(cs.tx, closed.tx);
    let rows = db.changes(closed.tx).await;
    assert!(rows.iter().any(|x| x.entity == "version"
        && x.id == c
        && x.cause == "trigger:label_change_reopens_claims"));
    assert!(rows
        .iter()
        .any(|x| x.entity == "version" && x.id == l && x.cause == "request"));
}

/// A verified section with `n` rules implementing it.
async fn section_with_rules(db: &Db, n: usize) -> normadb_write::commit::CommitOutcome {
    let mut b = B::new()
        .node("/s/1", "section", json!({}))
        .version("s", "/s/1", "Section text.", st("2000-01-01", "verified"))
        .approve("version", "s");
    for i in 0..n {
        let uri = format!("/r/{i}");
        b = b
            .node(&uri, "rule", json!({}))
            .version(&format!("r{i}"), &uri, "Rule text.", json!({}))
            .edge(&format!("e{i}"), "implements", &uri, "/s/1", json!({}));
    }
    db.ok(&b).await
}

#[tokio::test]
async fn max_targets_rejects_the_commit() {
    let db = db(KT).await;
    let o = section_with_rules(&db, 3).await;
    let s = vid(&o, "s").get();
    let before = db.head().await.tx;
    let e = assert_rule(
        db.commit(&B::new().change("version", s, json!({"valid_to": "2020-01-01"})))
            .await,
        ErrorCode::TriggerTooLarge,
        "trigger",
    );
    assert!(e.message().contains("section_closed") || format!("{e:?}").contains("section_closed"));
    assert_eq!(db.head().await.tx, before, "nothing committed");
}

#[tokio::test]
async fn version_ended_flags_edges_with_a_pack_flag() {
    let db = db(KT).await;
    let o = section_with_rules(&db, 2).await;
    let s = vid(&o, "s").get();
    let c = db
        .ok(&B::new().change("version", s, json!({"valid_to": "2020-01-01"})))
        .await;
    assert_eq!(c.triggered, 2);
    let mask = db.pack.flag_mask("disputed").unwrap();
    let snap = db.snap().await;
    for r in ["e0", "e1"] {
        let es = snap.edge_state(eid(&o, r)).unwrap();
        assert!(es.flags.contains(mask));
        assert!(!es.flags.contains(FLAG_REVERIFY_NEEDED));
    }
    let c2 = db
        .ok(&B::new().change("version", s, json!({"flags_set": ["disputed"]})))
        .await;
    assert_eq!(c2.triggered, 0);
    assert_eq!(c2.segments.len(), 1);
}

#[tokio::test]
async fn version_retracted_flags_far_versions() {
    let db = db(KT).await;
    let b = B::new()
        .node("/s/1", "section", json!({}))
        .version("s", "/s/1", "Section text.", st("2000-01-01", "verified"))
        .approve("version", "s")
        .node("/c/1", "case", json!({"date": "2001-01-01"}))
        .version("c", "/c/1", "Case text.", st("2001-01-01", "verified"))
        .approve("version", "c")
        .node("/c/2", "case", json!({"date": "2002-01-01"}))
        .version("c2", "/c/2", "Unverified case.", json!({}))
        .edge("e", "cites", "/c/1", "/s/1", json!({}))
        .edge("e2", "cites", "/c/2", "/s/1", json!({}));
    let o = db.ok(&b).await;
    let r = db
        .ok(&B::new().change(
            "version",
            vid(&o, "s").get(),
            json!({"lifecycle": "retracted"}),
        ))
        .await;
    assert_eq!(r.triggered, 1);
    let snap = db.snap().await;
    assert!(snap
        .version_state(vid(&o, "c"))
        .unwrap()
        .flags
        .contains(FLAG_REVERIFY_NEEDED));
    assert!(!snap
        .version_state(vid(&o, "c2"))
        .unwrap()
        .flags
        .contains(FLAG_REVERIFY_NEEDED));
}

#[tokio::test]
async fn edge_retracted_with_valid_at_event() {
    let db = db(KT).await;
    let b = B::new()
        .node("/s/a", "section", json!({}))
        .node("/s/b", "section", json!({}))
        .version("a", "/s/a", "A text.", json!({}))
        .version("b", "/s/b", "B text.", json!({}))
        .node("/r/1", "rule", json!({}))
        .node("/r/2", "rule", json!({}))
        .version("r1", "/r/1", "Rule.", json!({}))
        .version("r2", "/r/2", "Rule.", json!({}))
        .edge(
            "ref",
            "refines",
            "/s/a",
            "/s/b",
            st("2000-01-01", "verified"),
        )
        .approve("edge", "ref")
        .edge(
            "i1",
            "implements",
            "/r/1",
            "/s/b",
            st("1999-01-01", "proposed"),
        )
        .edge(
            "i2",
            "implements",
            "/r/2",
            "/s/b",
            st("2005-01-01", "proposed"),
        );
    let o = db.ok(&b).await;
    let r = db
        .ok(&B::new().change(
            "edge",
            eid(&o, "ref").get(),
            json!({"lifecycle": "retracted"}),
        ))
        .await;
    assert_eq!(r.triggered, 1);
    let snap = db.snap().await;
    assert!(snap
        .edge_state(eid(&o, "i1"))
        .unwrap()
        .flags
        .contains(FLAG_REVERIFY_NEEDED));
    assert!(!snap
        .edge_state(eid(&o, "i2"))
        .unwrap()
        .flags
        .contains(FLAG_REVERIFY_NEEDED));
}

#[tokio::test]
async fn mention_resolution_change_reindexes_edges() {
    let db = db(KT).await;
    let text = "This rule cites the first section.";
    let at = text.find("first section").unwrap();
    let b = B::new()
        .node("/s/1", "section", json!({}))
        .node("/s/2", "section", json!({}))
        .version("s1", "/s/1", "One.", json!({}))
        .version("s2", "/s/2", "Two.", json!({}))
        .node("/r/1", "rule", json!({}))
        .version("r", "/r/1", text, json!({}))
        .mention(json!({
            "ref": "m", "version": {"ref": "r"}, "byte_start": at, "byte_len": 13,
            "surface": "first section", "source": source("https://example.org/r"),
            "resolution": {"node": "/s/1", "confidence": 5000, "lifecycle": "proposed"}
        }))
        .edge(
            "e",
            "cites",
            "/r/1",
            "unused",
            json!({"dst": null, "dst_mention": {"ref": "m"}}),
        );
    let o = db.ok(&b).await;
    let m = o.assigned.mentions["m"].get();
    let mut b2 = B::new();
    b2.0.resolutions.push(
        serde_json::from_value(json!({"mention": m, "node": "/s/2", "confidence": 9000})).unwrap(),
    );
    let c = db.ok(&b2).await;
    let snap = db.snap().await;
    let e = eid(&o, "e");
    assert_eq!(
        snap.edge_state(e).unwrap().tx,
        c.tx,
        "the edge is re-stamped"
    );
    assert_eq!(
        snap.mention_target(o.assigned.mentions["m"]),
        snap.resolve_uri("/s/2")
    );
    let head = db.head().await;
    let seg = head.segment(c.segments[0]).unwrap();
    let data = load_segment_data(&db.store, seg, LoadScope::All)
        .await
        .unwrap();
    assert_eq!(data.mention_state.len(), 1);
    assert!(data.edge_state.iter().any(|s| s.edge_id == e));
    assert!(head.next.segment_id > c.segments[0].get());
}
