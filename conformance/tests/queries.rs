//! Reader conformance (spec 09 §9 part 2, G-REPLAY): every golden query
//! returns its published `result_sha256`, and replaying its token
//! reproduces the same pack exactly.
#![expect(
    clippy::unwrap_used,
    clippy::panic,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

use std::collections::BTreeMap;
use std::sync::Arc;

use normadb_conformance::golden::{self, clinical, legal, GoldenDb, GoldenKind};
use normadb_conformance::queries::{expected_level, golden_queries, summarize, GoldenQuery};
use normadb_conformance::vectors::check_vector_file;
use normadb_query::{QueryEngine, QueryResponse};
use normadb_store::{CacheConfig, DatabaseStore, TwoTierCache};
use serde_json::{json, Value};

const FILE: &str = "golden_queries.json";

fn uris(r: &QueryResponse) -> Vec<&str> {
    r.pack.items.iter().map(|i| i.node.uri.as_str()).collect()
}

fn find<'a>(all: &'a [(GoldenQuery, QueryResponse)], name: &str) -> &'a QueryResponse {
    &all.iter()
        .find(|(q, _)| q.name == name)
        .unwrap_or_else(|| panic!("no golden query {name}"))
        .1
}

/// Semantic expectations: the hashes pin the bytes, these pin the meaning,
/// so a vector file can never be blessed over a wrong answer unnoticed.
fn check_semantics(dbs: &BTreeMap<GoldenKind, GoldenDb>, all: &[(GoldenQuery, QueryResponse)]) {
    let l = &dbs[&GoldenKind::Legal];
    let c = &dbs[&GoldenKind::Clinical];

    let r = find(all, "legal.hybrid");
    assert_eq!(uris(r).first(), Some(&legal::S703), "{:?}", uris(r));
    assert!(
        r.pack.items[0].scores.channels.len() >= 2,
        "hybrid uses both channels"
    );

    let r = find(all, "legal.lexical_usc_citation");
    assert!(uris(r).contains(&legal::S703));

    let r = find(all, "legal.vector_exact");
    assert_eq!(uris(r).first(), Some(&legal::MERITOR));
    let r = find(all, "legal.vector_auto");
    assert_eq!(uris(r).first(), Some(&legal::REG));

    let r = find(all, "legal.as_of_before_amendment");
    assert_eq!(
        r.pack.items[0].version.version_id.get(),
        l.id("s703_v1").unwrap()
    );
    let r = find(all, "legal.as_of_after_amendment");
    assert_eq!(
        r.pack.items[0].version.version_id.get(),
        l.id("s703_v2").unwrap()
    );
    let r = find(all, "legal.past_commit");
    assert_eq!(r.pack.context.tx.get(), 4);
    assert_eq!(
        r.pack.items[0].version.version_id.get(),
        l.id("s703_v1").unwrap()
    );
    let r = find(all, "legal.as_of_before_amendment");
    let rules: Vec<&str> = r.pack.items[0]
        .closure
        .iter()
        .map(|c| c.rule.as_str())
        .collect();
    assert!(rules.contains(&"definitions"), "{rules:?}");
    assert!(
        !rules.contains(&"pending_amendments"),
        "the amendment is not yet valid"
    );

    let r = find(all, "legal.before_overruling");
    assert_eq!(uris(r), vec![legal::HOLDING]);
    assert!(r.pack.items[0].treatment.is_empty());
    let r = find(all, "legal.after_overruling");
    let t: Vec<(&str, u8)> = r.pack.items[0]
        .treatment
        .iter()
        .map(|t| (t.kind.as_str(), t.severity))
        .collect();
    assert_eq!(t, vec![("overrules", 255), ("questions", 150)]);
    assert_eq!(r.pack.items[0].reasons[0], "negative_treatment");

    let r = find(all, "legal.verified_only");
    assert_eq!(uris(r), vec![legal::S703]);
    assert_eq!(
        r.pack.items[0].version.version_id.get(),
        l.id("s703_v2").unwrap()
    );

    let public = find(all, "legal.acl_public");
    let sealed = find(all, "legal.acl_sealed");
    assert!(!uris(public).contains(&legal::SEALED));
    assert!(uris(sealed).contains(&legal::SEALED));
    assert_ne!(public.pack.result_sha256, sealed.pack.result_sha256);
    assert_ne!(
        public.pack.context.labels_sha256,
        sealed.pack.context.labels_sha256
    );

    let r = find(all, "legal.ethical_wall");
    assert!(!uris(r).contains(&legal::WALL));
    assert!(!uris(r).contains(&legal::EXEMPT));
    assert!(uris(public).contains(&legal::WALL));

    let r = find(all, "legal.closure_definitions");
    let rules: Vec<&str> = r.pack.items[0]
        .closure
        .iter()
        .map(|c| c.rule.as_str())
        .collect();
    assert!(rules.contains(&"definitions"), "{rules:?}");
    assert!(rules.contains(&"exceptions"), "{rules:?}");
    let def = r.pack.items[0]
        .closure
        .iter()
        .find(|c| c.rule == "definitions")
        .unwrap();
    assert_eq!(def.via.len(), 2, "two hops");
    let a = r
        .pack
        .attached
        .iter()
        .find(|a| Some(&a.reference) == def.reference.as_ref())
        .unwrap();
    assert_eq!(a.node.uri, legal::DEFS);
    assert_eq!(a.excerpt.mode, "target_span");
    assert!(a.excerpt.text.starts_with("(b) The term employer means"));

    let r = find(all, "legal.budget_truncation");
    assert!(r.pack.budget.used_bytes <= 160);
    assert_eq!(r.pack.budget.max_bytes, 160);
    assert!(
        r.pack.items[0].passages.iter().any(|p| p.truncated) || !r.pack.omitted.closure.is_empty()
    );

    let r = find(all, "legal.redirect");
    assert!(uris(r).iter().all(|u| *u == legal::S703), "{:?}", uris(r));
    assert!(!r.pack.items.is_empty());

    assert_eq!(find(all, "legal.variant_collapse").pack.items.len(), 1);
    assert_eq!(find(all, "legal.variant_expand").pack.items.len(), 2);
    let r = find(all, "legal.french");
    assert!(r.pack.items.iter().any(|i| i.version.variant == "fr"));
    let r = find(all, "legal.arabic");
    assert_eq!(r.pack.items[0].node.uri, legal::SA);
    assert_eq!(r.pack.items[0].version.variant, "ar");
    let r = find(all, "legal.multi_block");
    assert_eq!(uris(r), vec![legal::ENFORCE]);
    let r = find(all, "legal.min_tier");
    let mut got = uris(r);
    got.sort_unstable();
    assert_eq!(got, vec![legal::REG, legal::S703]);
    let r = find(all, "legal.facet_kind_filter");
    assert!(!r.pack.items.is_empty());
    assert!(r
        .pack
        .items
        .iter()
        .all(|i| i.node.kind == "judgment" || i.node.kind == "holding"));

    let day = |s: &str| normadb_types::Day::parse_iso(s).unwrap();
    let vid = |r: &QueryResponse| r.pack.items.first().map(|i| i.version.version_id.get());
    let r = find(all, "legal.tritemporal.amendment_no_cutoff");
    assert_eq!(vid(r), Some(l.id("retro_v2").unwrap()));
    assert_eq!(r.pack.context.assertion_cutoff, None);
    let r = find(all, "legal.tritemporal.amendment_cutoff");
    assert_eq!(vid(r), Some(l.id("retro_v1").unwrap()));
    assert_eq!(r.pack.items[0].version.effective_to, None);
    assert_eq!(r.pack.context.assertion_cutoff, Some(day("2024-05-01")));
    let r = find(all, "legal.tritemporal.before_amendment");
    assert_eq!(vid(r), Some(l.id("retro_v1").unwrap()));
    assert_eq!(
        r.pack.items[0].version.effective_to,
        Some(day("2024-01-01"))
    );
    assert!(find(all, "legal.tritemporal.suspended")
        .pack
        .items
        .is_empty());
    let r = find(all, "legal.tritemporal.resumed");
    assert_eq!(vid(r), Some(l.id("susp_v1").unwrap()));
    let r = find(all, "legal.tritemporal.treatment_cutoff");
    assert_eq!(uris(r), vec![legal::HOLDING]);
    let t: Vec<&str> = r.pack.items[0]
        .treatment
        .iter()
        .map(|t| t.kind.as_str())
        .collect();
    assert_eq!(t, vec!["overrules"]);
    let r = find(
        all,
        "legal.tritemporal.treatment_before_overruling_asserted",
    );
    assert_eq!(uris(r), vec![legal::HOLDING]);
    assert!(r.pack.items[0].treatment.is_empty());
    let r = find(all, "legal.tritemporal.undated_omitted");
    assert!(r.pack.omitted.undated_versions > 0);
    assert!(r
        .pack
        .items
        .iter()
        .all(|i| i.version.asserted_at.as_day().is_some()));
    assert!(find(all, "legal.tritemporal.hidden_successor_public")
        .pack
        .items
        .is_empty());
    let r = find(all, "legal.tritemporal.hidden_successor_sealed");
    assert_eq!(vid(r), Some(l.id("hidden_v2").unwrap()));
    for (q, r) in all {
        if q.request.get("assertion_cutoff").is_none() {
            assert_eq!(r.pack.omitted.undated_versions, 0, "{}", q.name);
        }
    }

    let r = find(all, "clinical.boxed_warnings");
    let rules: Vec<(&str, bool)> = r.pack.items[0]
        .closure
        .iter()
        .map(|x| (x.rule.as_str(), x.required))
        .collect();
    assert!(rules.contains(&("boxed_warnings", true)), "{rules:?}");
    assert!(rules.contains(&("contraindications", true)), "{rules:?}");
    assert!(r
        .pack
        .attached
        .iter()
        .any(|a| a.node.uri == clinical::BOXED));
    assert!(r.pack.attached.iter().any(|a| a.node.uri == clinical::CI));

    let r = find(all, "clinical.withdrawal");
    let t = &r.pack.items[0].treatment;
    assert_eq!(t.len(), 1);
    assert_eq!((t[0].kind.as_str(), t[0].severity), ("withdraws", 220));
    assert_eq!(t[0].edge_id.get(), c.id("e_withdraws").unwrap());
    let r = find(all, "clinical.before_label_change");
    assert_eq!(
        r.pack.items[0].version.version_id.get(),
        c.id("dosing_v1").unwrap()
    );
    assert!(r.pack.items[0].treatment.is_empty());
    let r = find(all, "clinical.dose_atomic");
    assert!(!r.pack.items.is_empty());
    let r = find(all, "clinical.trial_id");
    assert_eq!(uris(r).first(), Some(&clinical::TRIAL2));
    assert_eq!(r.pack.items[0].treatment[0].kind, "contradicts");
    let r = find(all, "clinical.vector_exact");
    assert_eq!(uris(r).first(), Some(&clinical::BOXED));
    let r = find(all, "clinical.clinician_acl");
    assert!(uris(r).contains(&clinical::PAEDIATRIC));
    assert!(uris(r).contains(&clinical::FORMULARY));
    let r = find(all, "clinical.student_wall");
    assert!(uris(r).contains(&clinical::PAEDIATRIC));
    assert!(!uris(r).contains(&clinical::FORMULARY));
    let r = find(all, "clinical.french_label");
    assert_eq!(r.pack.items.len(), 2);
}

fn paged_engine(db: &GoldenDb) -> QueryEngine {
    let cache = Arc::new(TwoTierCache::new(CacheConfig {
        small_file_limit: 0,
        ..CacheConfig::default()
    }));
    let store = Arc::new(DatabaseStore::with_cache(db.store.client().clone(), cache));
    QueryEngine::new(store).with_today(golden::golden_today())
}

#[tokio::test(flavor = "multi_thread")]
async fn golden_queries_return_the_published_hashes_and_replay_exactly() {
    let mut dbs = BTreeMap::new();
    for kind in GoldenKind::ALL {
        dbs.insert(kind, golden::build(kind).await.unwrap());
    }
    let queries = golden_queries();
    assert!(queries.len() >= 12);
    let mut all = Vec::new();
    let mut published = serde_json::Map::new();
    for q in queries {
        let db = &dbs[&q.db];
        let r = match q.run(db).await {
            Ok(r) => r,
            Err(e) => panic!("{}: {e:?}", q.name),
        };
        let level = expected_level(db, r.pack.context.tx).await.unwrap();
        assert_eq!(r.pack.replay.level, level, "{}", q.name);
        let rp = q.replay(db, &r).await.unwrap();
        assert_eq!(rp.matches, Some(true), "{}", q.name);
        assert_eq!(rp.pack, r.pack, "{}: replay differs", q.name);
        let cold = QueryEngine::new(Arc::clone(&db.store)).with_today(golden::golden_today());
        let again = cold
            .query(&golden::reader(&q.labels).unwrap(), &q.parsed().unwrap())
            .await
            .unwrap();
        assert_eq!(again.pack.result_sha256, r.pack.result_sha256, "{}", q.name);
        let paged = paged_engine(db)
            .query(&golden::reader(&q.labels).unwrap(), &q.parsed().unwrap())
            .await
            .unwrap();
        assert_eq!(
            paged.pack, r.pack,
            "{}: paged sidecars answer identically",
            q.name
        );
        assert_eq!(
            normadb_query::result_sha256(&r.pack).unwrap(),
            r.pack.result_sha256,
            "{}: the hash covers the pack",
            q.name
        );
        let mut entry = summarize(&r);
        entry["db"] = json!(q.db.name());
        entry["labels"] = json!(q.labels);
        entry["covers"] = json!(q.covers);
        entry["request"] = q.request.clone();
        published.insert(q.name.to_owned(), entry);
        all.push((q, r));
    }
    check_semantics(&dbs, &all);
    check_vector_file(FILE, &Value::Object(published)).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_tampered_replay_is_detected() {
    let db = golden::build(GoldenKind::Legal).await.unwrap();
    let q = golden_queries().into_iter().next().unwrap();
    let r = q.run(&db).await.unwrap();
    let mut req = normadb_query::ReplayRequest {
        request: q.parsed().unwrap(),
        token: r.pack.replay.token.clone(),
        labels: None,
        expect_result_sha256: Some(normadb_types::Sha256::digest(b"not the pack")),
    };
    let rp = db
        .engine
        .replay(&golden::reader(&[]).unwrap(), &req)
        .await
        .unwrap();
    assert_eq!(rp.matches, Some(false));
    req.request.retrieval.top_k += 1;
    assert!(db
        .engine
        .replay(&golden::reader(&[]).unwrap(), &req)
        .await
        .is_err());
    req.request.retrieval.top_k -= 1;
    let other = golden::reader(&["court:sealed"]).unwrap();
    assert!(db.engine.replay(&other, &req).await.is_err());
}
