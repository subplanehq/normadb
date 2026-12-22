//! Opt-in token positions: turning `positions` on in a pack rebuilds the
//! field's lexical sidecars at kind version 3, verify rebuild checks them,
//! phrase queries match, and turning it off writes kind version 2 again.
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use std::collections::BTreeSet;

use common::*;
use normadb_maint::{apply_pack_change, verify, VerifyCheck};
use normadb_pack::{classify_pack_change, DomainPack, PackChangeResult};
use normadb_sidecar::container::{LEXICAL_KIND_VERSION, LEXICAL_POSITIONS_KIND_VERSION};
use normadb_sidecar::{LazyLexicalSidecar, NrmxLayout};
use normadb_types::ErrorCode;
use serde_json::{json, Value};

const BODY: &str = "name = \"body\"\nsource = \"passage\"\nanalyzer = \"exact\"\nboost = 100";

fn pack(version: &str, positions: bool) -> DomainPack {
    let body = if positions {
        format!("{BODY}\npositions = true")
    } else {
        BODY.to_owned()
    };
    let text = LEGAL
        .replace(r#"version = "1.0.0""#, &format!("version = \"{version}\""))
        .replace(BODY, &body);
    DomainPack::parse(&text).unwrap()
}

async fn lexical_versions(db: &Db) -> Vec<(String, u32)> {
    let mut out = Vec::new();
    for seg in &db.head().await.segments {
        for f in seg.index.iter().filter(|f| f.name.starts_with("lexical.")) {
            let bytes = db.store.client().get(&f.path).await.unwrap();
            let header = NrmxLayout::parse_header(&bytes).unwrap();
            if f.name == "lexical.body" && header.kind_version == LEXICAL_POSITIONS_KIND_VERSION {
                assert!(LazyLexicalSidecar::open(bytes).unwrap().has_positions());
            }
            out.push((f.name.clone(), header.kind_version));
        }
    }
    out
}

fn uris(r: &normadb_query::QueryResponse) -> BTreeSet<String> {
    r.pack.items.iter().map(|i| i.node.uri.clone()).collect()
}

fn phrase(p: &str) -> Value {
    json!({"query": {"phrase": p}, "lifecycle": any_life(), "closure": null,
           "retrieval": {"top_k": 100}})
}

#[tokio::test(flavor = "multi_thread")]
async fn positions_pack_upgrade_rebuilds_lexical_sidecars_at_kind_version_three() {
    let db = db(LEGAL).await;
    rich_dataset(&db).await;
    assert!(lexical_versions(&db)
        .await
        .iter()
        .all(|(_, v)| *v == LEXICAL_KIND_VERSION));
    let e = db
        .query_as(&reader(&[]), phrase("wages and hours"))
        .await
        .unwrap_err();
    assert_eq!(e.code(), ErrorCode::InvalidRequest);
    assert_eq!(e.param(), Some("query.phrase"));
    assert!(e
        .details()
        .iter()
        .any(|d| d.rule.as_deref() == Some("phrase_positions")));

    let on = pack("1.1.0", true);
    match classify_pack_change(&db.pack, &on).unwrap() {
        PackChangeResult::Layout { affected_sidecars } => {
            assert_eq!(
                affected_sidecars.lexical_fields,
                BTreeSet::from(["body".to_owned()])
            );
        }
        PackChangeResult::Online => panic!("turning positions on is a layout change"),
    }
    apply_pack_change(&db.c, &on).await.unwrap();
    let versions = lexical_versions(&db).await;
    assert!(!versions.is_empty());
    for (name, v) in &versions {
        let want = if name == "lexical.body" {
            LEXICAL_POSITIONS_KIND_VERSION
        } else {
            LEXICAL_KIND_VERSION
        };
        assert_eq!(*v, want, "{name}");
    }
    let report = verify(&db.store, &[VerifyCheck::Rebuild]).await.unwrap();
    assert!(report.passed, "{report:#?}");

    let matched = db.query(phrase("wages and hours")).await;
    let terms = db
        .query(
            json!({"query": {"text": "wages and hours"}, "lifecycle": any_life(),
                      "closure": null, "retrieval": {"top_k": 100}}),
        )
        .await;
    assert!(!uris(&matched).is_empty());
    assert!(uris(&matched).is_subset(&uris(&terms)));
    assert!(uris(&db.query(phrase("hours and wages")).await).is_empty());
    assert!(uris(&db.query(phrase("as amended")).await).contains("/s/0"));
    let both = db
        .query_as(
            &reader(&[]),
            json!({"query": {"text": "wages", "phrase": "wages and"}}),
        )
        .await
        .unwrap_err();
    assert!(both
        .details()
        .iter()
        .any(|d| d.rule.as_deref() == Some("phrase_with_text")));

    let off = pack("1.2.0", false);
    apply_pack_change(&db.c, &off).await.unwrap();
    assert!(lexical_versions(&db)
        .await
        .iter()
        .all(|(_, v)| *v == LEXICAL_KIND_VERSION));
    let report = verify(&db.store, &[VerifyCheck::Rebuild]).await.unwrap();
    assert!(report.passed, "{report:#?}");
}
