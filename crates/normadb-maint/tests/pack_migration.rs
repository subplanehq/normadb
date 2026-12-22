//! Atomic layout-epoch pack changes (spec 05 §11).
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use common::*;
use normadb_maint::{apply_pack_change, gc_plan, gc_sweep, verify, VerifyCheck};
use normadb_pack::{classify_pack_change, DomainPack, PackChangeResult};
use normadb_store::is_missing_object;
use normadb_types::{ErrorCode, TimestampUs};
use serde_json::json;

const OLD_PRIORITY: &str = r#"priority = ["verified_first", "negative_first", "severity_desc",
            "authority_desc", "valid_from_desc"]"#;
const NEW_PRIORITY: &str = r#"priority = ["negative_first", "verified_first", "severity_desc",
            "authority_desc", "valid_from_asc"]"#;

fn layout_pack() -> DomainPack {
    let text = LEGAL
        .replace(r#"version = "1.0.0""#, r#"version = "1.1.0""#)
        .replace(OLD_PRIORITY, NEW_PRIORITY)
        .replace(r#"clip = "auto""#, "clip = 0.08")
        .replace(
            r#"filters = ["nfkc_v1", "lowercase_v1", "en_porter2_v1"]"#,
            r#"filters = ["lowercase_v1", "en_porter2_v1"]"#,
        );
    assert_ne!(text, LEGAL);
    DomainPack::parse(&text).unwrap()
}

fn lookups(fp: &[String]) -> Vec<String> {
    fp.iter()
        .filter(|l| l.starts_with("lookup"))
        .cloned()
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn layout_change_rebuilds_every_sidecar_under_a_new_epoch() {
    let db = db(LEGAL).await;
    let uris = rich_dataset(&db).await;
    let old = db.head().await;
    assert_eq!(old.layout_epoch.get(), 1);
    let before = read_fingerprint(&fresh_engine(&db), &uris).await;

    let new_pack = layout_pack();
    match classify_pack_change(&db.pack, &new_pack).unwrap() {
        PackChangeResult::Layout { affected_sidecars } => {
            assert!(affected_sidecars.graph);
            assert!(!affected_sidecars.vector_spaces.is_empty());
            assert!(!affected_sidecars.lexical_fields.is_empty());
        }
        PackChangeResult::Online => panic!("expected a layout change"),
    }
    let (m, _) = apply_pack_change(&db.c, &new_pack).await.unwrap();
    let head = db.head().await;
    assert_eq!(head.tx, m.tx);
    assert_eq!(head.layout_epoch.get(), 2);
    assert_eq!(head.pack.version, "1.1.0");
    assert_eq!(head.pack.sha256, new_pack.hash());
    assert_eq!(head.segments.len(), old.segments.len());
    for (a, b) in old.segments.iter().zip(&head.segments) {
        assert_eq!(a.id, b.id);
        assert_eq!(a.canonical, b.canonical, "canonical files are unchanged");
        assert_eq!(a.index.len(), b.index.len());
        for f in &b.index {
            assert!(f.path.contains("/index/e2/"), "{}", f.path);
        }
        for f in &a.index {
            assert!(f.path.contains("/index/e1/"));
            let bytes = db.store.client().get(&f.path).await.unwrap();
            assert_eq!(normadb_types::Sha256::digest(&bytes), f.sha256);
        }
        if let Some(p) = &b.patch {
            assert_eq!(p.tx, head.tx, "patches are rewritten for the new epoch");
        }
    }
    assert!(!head.lexical_stats.is_empty());
    let q: normadb_query::QueryRequest = serde_json::from_value(json!({
        "tx": old.tx.get(), "query": {"text": "wages hours"}, "lifecycle": any_life()
    }))
    .unwrap();
    let r = fresh_engine(&db).query(&reader(&[]), &q).await.unwrap();
    assert_eq!(r.pack.replay.level, normadb_query::ReplayLevel::Exact);
    assert!(!r.pack.items.is_empty());

    let after = read_fingerprint(&fresh_engine(&db), &uris).await;
    assert_eq!(lookups(&before), lookups(&after));
    assert!(after
        .iter()
        .any(|l| l.starts_with("query") && l.contains("/s/0")));

    let report = verify(&db.store, &VerifyCheck::ALL).await.unwrap();
    assert!(report.passed, "{report:#?}");

    let far = TimestampUs(
        TimestampUs::now().0
            + i64::try_from(head.settings.retention_secs + 10).unwrap() * 1_000_000,
    );
    let plan = gc_plan(&db.store, far).await.unwrap();
    assert!(plan.plan.files.iter().any(|f| f.contains("/index/e1/")));
    assert!(!plan.plan.files.iter().any(|f| f.contains("/index/e2/")));
    let swept = gc_sweep(&db.store, far, true).await.unwrap();
    assert!(swept.deleted.iter().any(|f| f.contains("/index/e1/")));
    for f in &old.segments[0].index {
        assert!(is_missing_object(
            &db.store.client().head(&f.path).await.unwrap_err()
        ));
    }
    let report = verify(&db.store, &VerifyCheck::ALL).await.unwrap();
    assert!(report.passed, "{report:#?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn online_and_forbidden_changes() {
    let db = db(LEGAL).await;
    rich_dataset(&db).await;
    let old = db.head().await;

    let online = DomainPack::parse(
        &LEGAL
            .replace(r#"version = "1.0.0""#, r#"version = "1.0.1""#)
            .replace(
                "[[flag]]\nname = \"translation\"",
                "[[flag]]\nname = \"disputed\"\nbit = 20\n\n[[flag]]\nname = \"translation\"",
            ),
    )
    .unwrap();
    assert_eq!(
        classify_pack_change(&db.pack, &online).unwrap(),
        PackChangeResult::Online
    );
    apply_pack_change(&db.c, &online).await.unwrap();
    let head = db.head().await;
    assert_eq!(head.layout_epoch, old.layout_epoch);
    assert_eq!(head.pack.version, "1.0.1");
    for (a, b) in old.segments.iter().zip(&head.segments) {
        assert_eq!(a.index, b.index);
    }

    let forbidden = DomainPack::parse(
        &LEGAL
            .replace(r#"version = "1.0.0""#, r#"version = "2.0.0""#)
            .replace("name = \"cites\"\nid = 16", "name = \"cites\"\nid = 17"),
    )
    .unwrap();
    let e = apply_pack_change(&db.c, &forbidden).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::PackChangeForbidden, "{e:?}");
    assert_eq!(db.head().await.tx, head.tx);
}

#[tokio::test(flavor = "multi_thread")]
async fn boost_change_keeps_every_sidecar_and_rescores_only_the_new_head() {
    let db = db(LEGAL).await;
    db.ok(&B::new()
        .node("/s/title", "statute_section", json!({}))
        .vp(
            "t",
            "/s/title",
            "Rules on wages.",
            json!({"title": "Overtime"}),
        )
        .node("/s/body", "statute_section", json!({}))
        .vp("b", "/s/body", "Overtime", json!({"title": "Wages"})))
        .await;
    let old = db.head().await;
    let request =
        |tx: Option<u64>| json!({"tx": tx, "query": {"text": "overtime"}, "lifecycle": any_life()});
    assert_eq!(
        uris(&db.query(request(None)).await),
        ["/s/body", "/s/title"]
    );

    let boosted = DomainPack::parse(
        &LEGAL
            .replace(r#"version = "1.0.0""#, r#"version = "1.0.1""#)
            .replace("boost = 150", "boost = 1000"),
    )
    .unwrap();
    let sidecars = db.store.client().list_prefix("segments").await.unwrap();
    apply_pack_change(&db.c, &boosted).await.unwrap();

    let head = db.head().await;
    assert_eq!(head.pack.sha256, boosted.hash());
    assert_eq!(head.layout_epoch, old.layout_epoch);
    assert_eq!(head.segments, old.segments);
    assert_eq!(
        db.store.client().list_prefix("segments").await.unwrap(),
        sidecars,
        "no sidecar is written"
    );
    let fresh = fresh_engine(&db);
    for engine in [&db.engine, &fresh] {
        for (tx, ranked) in [
            (None, ["/s/title", "/s/body"]),
            (Some(old.tx.get()), ["/s/body", "/s/title"]),
        ] {
            let q = serde_json::from_value(request(tx)).unwrap();
            let r = engine.query(&reader(&[]), &q).await.unwrap();
            assert_eq!(uris(&r), ranked, "at {tx:?}");
        }
    }
    let report = verify(&db.store, &VerifyCheck::ALL).await.unwrap();
    assert!(report.passed, "{report:#?}");
}
