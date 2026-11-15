//! Query pipeline tests on the clinical pack: boxed warnings and
//! contraindications as mandatory closure, negative treatment, vectors.

mod common;

use common::*;
use serde_json::json;

const DOSING: &str = "/label/warfarin/dosing";
const BOXED: &str = "/label/warfarin/boxed";
const WARFARIN: &str = "/substance/warfarin";
const CI: &str = "/ci/warfarin-pregnancy";
const TRIAL: &str = "/trial/1";
const COMM: &str = "/comm/2023-1";

fn clinical_batch() -> B {
    let boxed = "WARNING: BLEEDING RISK. Warfarin can cause major or fatal bleeding.";
    let ci =
        "Warfarin is contraindicated in pregnancy except in women with mechanical heart valves.";
    B::new()
        .node(DOSING, "label_section", json!({}))
        .node(BOXED, "label_section", json!({}))
        .node(WARFARIN, "substance", json!({}))
        .node(CI, "contraindication", json!({}))
        .node(TRIAL, "trial_result", json!({"registry_id": "NCT000001"}))
        .vp(
            "dose",
            DOSING,
            "Individualize warfarin dosing based on INR response.",
            json!({}),
        )
        .vp("boxed", BOXED, boxed, json!({}))
        .vp("ci", CI, ci, json!({"evidence": [span("boxed", 0, 22)]}))
        .vp(
            "trial",
            TRIAL,
            "Trial result on warfarin in pregnancy.",
            json!({"evidence": [span("boxed", 0, 9)]}),
        )
        .edge("d_about", "about_substance", DOSING, WARFARIN, json!({}))
        .edge("b_about", "about_substance", BOXED, WARFARIN, json!({}))
        .edge(
            "bw",
            "boxed_warning_for",
            BOXED,
            WARFARIN,
            json!({"evidence": span("boxed", 0, 22)}),
        )
        .edge("ci_about", "about_substance", CI, WARFARIN, json!({}))
        .edge(
            "ci_with",
            "contraindicated_with",
            CI,
            WARFARIN,
            json!({"evidence": span("ci", 0, 30)}),
        )
        .edge(
            "ci_sup",
            "supported_by",
            CI,
            TRIAL,
            json!({"evidence": span("ci", 0, 8)}),
        )
}

#[tokio::test(flavor = "multi_thread")]
async fn boxed_warnings_and_contraindications_are_mandatory() {
    let db = db(CLINICAL).await;
    let o = db.ok(&clinical_batch()).await;
    let r = db
        .query(
            json!({"query": {"text": "INR dosing"}, "lifecycle": any_life(),
                      "filter": {"nodes": [DOSING]}}),
        )
        .await;
    assert_eq!(uris(&r), vec![DOSING]);
    let it = &r.pack.items[0];
    let rules: Vec<(&str, bool)> = it
        .closure
        .iter()
        .map(|c| (c.rule.as_str(), c.required))
        .collect();
    assert_eq!(
        rules,
        vec![("boxed_warnings", true), ("contraindications", true)]
    );
    let bw = &it.closure[0];
    assert_eq!(bw.via, vec![eid(&o, "d_about"), eid(&o, "bw")]);
    let a = r
        .pack
        .attached
        .iter()
        .find(|a| Some(&a.reference) == bw.reference.as_ref())
        .unwrap();
    assert_eq!(a.node.uri, BOXED);
    assert_eq!(a.excerpt.mode, "full");
    assert!(a.excerpt.text.starts_with("WARNING: BLEEDING RISK."));
    let ci = &it.closure[1];
    let a = r
        .pack
        .attached
        .iter()
        .find(|a| Some(&a.reference) == ci.reference.as_ref())
        .unwrap();
    assert_eq!(a.node.uri, CI);
    assert!(a.excerpt.text.contains("contraindicated in pregnancy"));
    let seed_len = "Individualize warfarin dosing based on INR response.".len();
    let r = db
        .query(
            json!({"query": {"text": "INR dosing"}, "lifecycle": any_life(),
                      "filter": {"nodes": [DOSING]}, "budget": {"max_bytes": 10}}),
        )
        .await;
    let it = &r.pack.items[0];
    assert!(r.pack.budget.used_bytes <= 10);
    assert!(it.reasons.contains(&"context_omitted".to_owned()));
    assert!(!r.pack.omitted.closure.is_empty());
    assert!(r.pack.omitted.closure.iter().all(|c| c.reason == "budget"));
    let _ = seed_len;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_packed_seed_always_carries_its_required_context() {
    let db = db(CLINICAL).await;
    db.ok(&clinical_batch()
        .node("/label/other", "label_section", json!({}))
        .vp(
            "other",
            "/label/other",
            "Individualize dosing of another product by INR.",
            json!({}),
        ))
    .await;
    let q = |max: u32| {
        json!({"query": {"text": "individualize INR dosing"}, "lifecycle": any_life(),
               "filter": {"kinds": ["label_section"]}, "budget": {"max_bytes": max},
               "retrieval": {"top_k": 2}})
    };
    let full = db.query(q(100_000)).await;
    assert_eq!(full.pack.items.len(), 2);
    let first = &full.pack.items[0];
    let per_seed: Vec<usize> = full
        .pack
        .items
        .iter()
        .map(|i| i.passages.iter().map(|p| p.text.len()).sum())
        .collect();
    let context: usize = full
        .pack
        .attached
        .iter()
        .map(|a| a.excerpt.text.len())
        .sum();
    assert_eq!(
        first.node.uri, DOSING,
        "the label with warfarin context ranks first"
    );
    {
        let need_first = per_seed[0] + context;
        let r = db.query(q(u32::try_from(need_first).unwrap())).await;
        assert_eq!(r.pack.items.len(), 1);
        assert_eq!(r.pack.omitted.items.len(), 1);
        assert_eq!(r.pack.attached.len(), 2);
        assert!(r.pack.items[0].passages.iter().all(|p| !p.truncated));
        assert!(r.pack.attached.iter().all(|a| !a.excerpt.truncated));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn withdrawal_is_negative_treatment() {
    let db = db(CLINICAL).await;
    let o = db
        .ok(&clinical_batch()
            .node(COMM, "safety_communication", json!({}))
            .vp(
                "comm",
                COMM,
                "The dosing section is withdrawn pending relabelling.",
                json!({"state": {"valid_from": "2023-05-01", "tier": "machine"}}),
            )
            .edge(
                "wd",
                "withdraws",
                COMM,
                DOSING,
                json!({"evidence": span("comm", 0, 26), "severity": 200,
                       "state": {"valid_from": "2023-05-01", "tier": "machine"}}),
            ))
        .await;
    let r = db
        .query(
            json!({"query": {"text": "warfarin dosing INR"}, "lifecycle": any_life(),
                      "filter": {"nodes": [DOSING]}}),
        )
        .await;
    let it = &r.pack.items[0];
    assert_eq!(it.treatment.len(), 1);
    let t = &it.treatment[0];
    assert_eq!(t.kind, "withdraws");
    assert_eq!(t.category, 1);
    assert_eq!(t.severity, 200);
    assert_eq!(t.edge_id, eid(&o, "wd"));
    assert_eq!(
        t.excerpt.as_ref().unwrap().text,
        "The dosing section is with"
    );
    assert_eq!(it.reasons[0], "negative_treatment");
    assert_eq!(
        it.scores.final_score,
        it.scores.base - db.pack.definition().rerank.negative.penalty
    );
    let r = db
        .query(
            json!({"query": {"text": "warfarin dosing INR"}, "lifecycle": any_life(),
                      "filter": {"nodes": [DOSING]}, "as_of": "2022-01-01"}),
        )
        .await;
    assert!(r.pack.items[0].treatment.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn clinical_vectors_use_the_pack_dimension() {
    let db = db(CLINICAL).await;
    let dim = 768;
    db.ok(&B::new()
        .node(DOSING, "label_section", json!({}))
        .node(BOXED, "label_section", json!({}))
        .version("a", DOSING, "Dose by INR.", json!({}))
        .passage("a", 0, 0, 12, Some(json!({"default": unit(5, dim)})))
        .version("b", BOXED, "Bleeding risk.", json!({}))
        .passage("b", 0, 0, 14, Some(json!({"default": unit(6, dim)}))))
        .await;
    let space = db.pack.definition().vector_space[0].name.clone();
    let r = db
        .query(
            json!({"query": {"vectors": {space.clone(): unit(6, dim)}}, "lifecycle": any_life(),
                      "closure": null}),
        )
        .await;
    assert_eq!(uris(&r)[0], BOXED);
    assert_eq!(
        r.pack.items[0].scores.channels[&format!("vector:{space}")].rank,
        1
    );
}
