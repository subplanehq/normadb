//! Phrase queries (`query.phrase`): only the passages where the analysed
//! phrase occurs at consecutive positions of a lexical field with
//! positions match, scored by BM25 over the phrase terms. Range-read
//! (paged) sidecars answer like resident ones, damaged positions are
//! `corrupt`, and a phrase never falls back to fields without positions.
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use std::collections::BTreeSet;
use std::sync::Arc;

use common::*;
use normadb_query::{QueryEngine, QueryRequest, QueryResponse};
use normadb_sidecar::NrmxLayout;
use normadb_store::{CacheConfig, DatabaseStore, TwoTierCache};
use normadb_types::{ErrorCode, Result};
use serde_json::{json, Value};

const BODY: &str = "name = \"body\"\nsource = \"passage\"\nanalyzer = \"exact\"\nboost = 100";
const S1: &str = "/us/ny/phrase/s1";
const S2: &str = "/us/ny/phrase/s2";
const S3: &str = "/us/ny/phrase/s3";

fn positions_pack() -> String {
    let text = LEGAL.replace(BODY, &format!("{BODY}\npositions = true"));
    assert_ne!(text, LEGAL);
    text
}

fn data() -> B {
    let texts = [
        (
            S1,
            "s1",
            "Tipped workers earn the minimum wage under this rule.",
        ),
        (S2, "s2", "The wage floor is a minimum for tipped workers."),
        (S3, "s3", "Minimum wage minimum wage: tipped workers again."),
    ];
    let mut b = B::new();
    for (uri, r, t) in texts {
        b = b
            .node(uri, "statute_section", json!({}))
            .version(r, uri, t, json!({}))
            .passage(r, 0, 0, t.len(), None);
    }
    b
}

fn engine_with(db: &Db, config: CacheConfig) -> QueryEngine {
    let cache = Arc::new(TwoTierCache::new(config));
    let store = Arc::new(DatabaseStore::with_cache(db.store.client().clone(), cache));
    QueryEngine::new(store).with_today(today())
}

fn request(query: &Value) -> QueryRequest {
    serde_json::from_value(json!({
        "query": query, "lifecycle": any_life(), "closure": null, "explain": true,
        "retrieval": {"top_k": 100}
    }))
    .unwrap()
}

async fn run(engine: &QueryEngine, req: &QueryRequest) -> Result<QueryResponse> {
    engine.query(&reader(&[]), req).await
}

fn uris(r: &QueryResponse) -> BTreeSet<String> {
    r.pack.items.iter().map(|i| i.node.uri.clone()).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn phrases_match_consecutive_tokens_and_page_like_resident_reads() {
    let db = db(&positions_pack()).await;
    db.ok(&data()).await;
    let resident = engine_with(&db, CacheConfig::default());
    let paged = engine_with(
        &db,
        CacheConfig {
            small_file_limit: 0,
            ..CacheConfig::default()
        },
    );
    let cases: [(&str, &[&str]); 6] = [
        ("minimum wage", &[S1, S3]),
        ("Tipped Workers", &[S1, S2, S3]),
        ("wage minimum", &[S3]),
        ("wage floor minimum", &[]),
        ("workers earn the minimum wage", &[S1]),
        ("absent words", &[]),
    ];
    for (phrase, want) in cases {
        let req = request(&json!({"phrase": phrase}));
        let got = run(&resident, &req).await.unwrap();
        let want: BTreeSet<String> = want.iter().map(|s| (*s).to_owned()).collect();
        assert_eq!(uris(&got), want, "{phrase}");
        assert_eq!(
            serde_json::to_value(run(&paged, &req).await.unwrap()).unwrap(),
            serde_json::to_value(&got).unwrap(),
            "{phrase}"
        );
    }
    let terms = run(&resident, &request(&json!({"text": "minimum wage"})))
        .await
        .unwrap();
    let phrase = run(&resident, &request(&json!({"phrase": "minimum wage"})))
        .await
        .unwrap();
    assert!(uris(&phrase).is_subset(&uris(&terms)));
    assert!(uris(&terms).contains(S2));
}

#[tokio::test(flavor = "multi_thread")]
async fn phrase_errors_name_the_rule_and_param() {
    let plain = db(LEGAL).await;
    plain.ok(&data()).await;
    let e = run(&plain.engine, &request(&json!({"phrase": "minimum wage"})))
        .await
        .unwrap_err();
    assert_eq!(e.code(), ErrorCode::InvalidRequest);
    assert_eq!(e.param(), Some("query.phrase"));
    assert_eq!(e.details()[0].rule.as_deref(), Some("phrase_positions"));

    let db = db(&positions_pack()).await;
    db.ok(&data()).await;
    let e = run(
        &db.engine,
        &request(&json!({"text": "wage", "phrase": "minimum wage"})),
    )
    .await
    .unwrap_err();
    assert_eq!(e.code(), ErrorCode::InvalidRequest);
    assert_eq!(e.param(), Some("query.phrase"));
    assert_eq!(e.details()[0].rule.as_deref(), Some("phrase_with_text"));
    assert!(run(&db.engine, &request(&json!({"phrase": ""})))
        .await
        .is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn damaged_positions_are_corrupt() {
    let db = db(&positions_pack()).await;
    db.ok(&data()).await;
    let head = db.head().await;
    let f = head.segments[0]
        .index
        .iter()
        .find(|f| f.name == "lexical.body")
        .unwrap();
    let mut bytes = db.store.client().get(&f.path).await.unwrap().to_vec();
    let r = NrmxLayout::parse(&bytes)
        .unwrap()
        .section_range("pos")
        .unwrap();
    bytes[usize::try_from(r.start).unwrap()] ^= 0x01;
    db.store
        .client()
        .put_overwrite(&f.path, bytes.into())
        .await
        .unwrap();
    let engine = engine_with(
        &db,
        CacheConfig {
            small_file_limit: 0,
            ..CacheConfig::default()
        },
    );
    let e = run(&engine, &request(&json!({"phrase": "minimum wage"})))
        .await
        .unwrap_err();
    assert_eq!(e.code(), ErrorCode::Corrupt, "{e:?}");
}
