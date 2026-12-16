//! Validation of a database's whole live state (`validate_database_state`):
//! violations already in the data, as found after activating a stricter
//! pack online (spec 05 §6), and violations no commit could introduce.
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use std::collections::BTreeSet;

use common::*;
use normadb_pack::DomainPack;
use normadb_types::{ErrorCode, ErrorDetail};
use normadb_write::build::{load_segment_data, DatabaseSnapshot, LoadScope, SegmentData};
use normadb_write::commit::{validate_database_state, validate_snapshot_invariants};
use serde_json::json;

fn rules(errors: &[ErrorDetail]) -> BTreeSet<String> {
    errors.iter().filter_map(|d| d.rule.clone()).collect()
}

/// KT plus a `required_attr` on sections and a `unique_attr` on sections.
fn stricter() -> DomainPack {
    let extra = r#"
[[invariant]]
type = "required_attr"
node_kind = "section"
keys = ["code"]

[[invariant]]
type = "unique_attr"
node_kind = "section"
key = "num"
within = "database"
"#;
    let toml = KT.replace("version = \"1.0.0\"", "version = \"1.1.0\"") + extra;
    DomainPack::parse(&toml).unwrap()
}

#[tokio::test]
async fn a_stricter_pack_reveals_existing_violations() {
    let db = db(KT).await;
    let o = db
        .ok(&B::new()
            .node("/s/1", "section", json!({"num": "1"}))
            .node("/s/2", "section", json!({"num": "1"}))
            .node("/s/3", "section", json!({"num": "3", "code": "c3"}))
            .version("v1", "/s/1", "Section one.", json!({}))
            .version(
                "v2",
                "/s/2",
                "Section two.",
                json!({"attrs": {"code": "c2"}}),
            )
            .version("v3", "/s/3", "Section three.", json!({})))
        .await;

    let head = db.head().await;
    let snap = db.c.snapshot().await.unwrap();
    let errors = validate_database_state(&db.store, &head, &db.pack, &*snap)
        .await
        .unwrap();
    assert!(
        errors.is_empty(),
        "valid under the original pack: {errors:?}"
    );

    let pack2 = stricter();
    db.c.commit_pack_change(&pack2, None, None).await.unwrap();
    let head = db.head().await;
    let snap = db.c.snapshot().await.unwrap();
    let errors = validate_database_state(&db.store, &head, &pack2, &*snap)
        .await
        .unwrap();
    assert_eq!(
        rules(&errors),
        BTreeSet::from(["required_attr".to_owned(), "unique_attr".to_owned()]),
        "{errors:?}"
    );
    let v1 = o.assigned.versions["v1"].get();
    let required: Vec<_> = errors
        .iter()
        .filter(|d| d.rule.as_deref() == Some("required_attr"))
        .collect();
    assert_eq!(
        required.len(),
        1,
        "v2 has the key on the version, v3 on its node"
    );
    assert_eq!(
        required[0].target,
        Some(json!({"type": "version", "id": v1}))
    );

    let e = db
        .commit(
            &B::new()
                .node("/s/4", "section", json!({"num": "4"}))
                .version("v4", "/s/4", "Section four.", json!({})),
        )
        .await
        .unwrap_err();
    assert_eq!(e.code(), ErrorCode::InvariantViolation);
    assert_eq!(
        rules(e.details()),
        BTreeSet::from(["required_attr".to_owned()])
    );

    let stale = DatabaseSnapshot::empty(Some(tx(1)));
    assert!(validate_database_state(&db.store, &head, &pack2, &stale)
        .await
        .is_err());
}

#[tokio::test]
async fn raw_rows_across_segments_are_checked() {
    let db = db(KT).await;
    db.ok(&B::new().node("/s/1", "section", json!({})).version(
        "v1",
        "/s/1",
        "Section one.",
        json!({}),
    ))
    .await;
    let head = db.head().await;
    let mut segs: Vec<(normadb_types::SegmentId, SegmentData)> = Vec::new();
    for s in &head.segments {
        segs.push((
            s.id,
            load_segment_data(&db.store, s, LoadScope::All)
                .await
                .unwrap(),
        ));
    }
    let snap = DatabaseSnapshot::from_segments(Some(head.tx), segs.iter().map(|(i, d)| (*i, d)));
    let rows: Vec<&SegmentData> = segs.iter().map(|(_, d)| d).collect();
    let ok = validate_snapshot_invariants(&db.pack, &head.next, &snap, &rows);
    assert!(ok.is_ok(), "{:?}", ok.errors);
    assert!(ok.checked > 0);

    let mut copy = segs[0].1.clone();
    copy.nodes[0].node_id = normadb_types::NodeId::new(900).unwrap();
    copy.versions[0].text_len += 1;
    let rows: Vec<&SegmentData> = vec![&segs[0].1, &copy];
    let bad = validate_snapshot_invariants(&db.pack, &head.next, &snap, &rows);
    let r = rules(&bad.errors);
    for want in ["K1", "K2", "K4"] {
        assert!(r.contains(want), "missing {want}: {:?}", bad.errors);
    }
}
