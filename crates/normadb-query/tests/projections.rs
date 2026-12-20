//! Opt-in version projections in the query engine.
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use common::*;
use normadb_query::{LookupRequest, ScanRequest};
use normadb_types::Verdict;
use normadb_write::build::staging::save_built;
use normadb_write::build::SegmentBuilder;
use normadb_write::commit::estimate_ids;
use serde_json::{json, Value};

const URI: &str = "/us/ny/lab/proj1";
const TEXT: &str = "Wages are paid weekly to every employee.";

fn lookup_req(v: Value) -> LookupRequest {
    serde_json::from_value(v).unwrap()
}

fn scan_req(v: Value) -> ScanRequest {
    serde_json::from_value(v).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn projections_are_opt_in_across_query_lookup_and_scan() {
    let db = db(LEGAL).await;
    let o = db
        .ok(&B::new()
            .node(
                URI,
                "statute_section",
                json!({"issuer": "legislature", "court": "scotus"}),
            )
            .vp(
                "v1",
                URI,
                TEXT,
                json!({"attrs": {"subject": "wages", "population": "100"}}),
            )
            .approve("version", "v1"))
        .await;
    let commit_tx = o.tx;
    let q = json!({"query": {"text": "wages weekly"}, "lifecycle": any_life()});
    let default = db.query_as(&reader(&[]), q.clone()).await.unwrap();
    let explicit_off = db
        .query_as(
            &reader(&[]),
            json!({
                "query": {"text": "wages weekly"},
                "lifecycle": any_life(),
                "include_attrs": false,
                "include_facets": false,
                "include_reviews": false,
                "include_created_by": false
            }),
        )
        .await
        .unwrap();
    assert_eq!(
        default.pack.request_sha256,
        explicit_off.pack.request_sha256
    );
    assert_eq!(default.pack.result_sha256, explicit_off.pack.result_sha256);
    assert_eq!(
        serde_json::to_value(&default).unwrap(),
        serde_json::to_value(&explicit_off).unwrap()
    );
    let v = &default.pack.items[0].version;
    assert_eq!(v.details, Default::default());

    let projected = db
        .query_as(
            &reader(&[]),
            json!({
                "query": {"text": "wages weekly"},
                "lifecycle": any_life(),
                "include_attrs": true,
                "include_facets": true,
                "include_reviews": true,
                "include_created_by": true
            }),
        )
        .await
        .unwrap();
    assert_ne!(projected.pack.request_sha256, default.pack.request_sha256);
    assert_ne!(projected.pack.result_sha256, default.pack.result_sha256);
    let pv = &projected.pack.items[0].version;
    assert_eq!(
        pv.details.attrs,
        Some(
            [
                ("population".to_owned(), "100".to_owned()),
                ("subject".to_owned(), "wages".to_owned())
            ]
            .into_iter()
            .collect()
        )
    );
    assert_eq!(
        pv.details.facets,
        Some(
            [
                ("court".to_owned(), "scotus".to_owned()),
                ("issuer".to_owned(), "legislature".to_owned())
            ]
            .into_iter()
            .collect()
        )
    );
    assert_eq!(pv.details.created_by.as_deref(), Some("alice"));
    let reviews = pv.details.reviews.as_ref().unwrap();
    assert_eq!(reviews.len(), 1);
    assert_eq!(reviews[0].principal, "alice");
    assert_eq!(reviews[0].principal_class, "human");
    assert_eq!(reviews[0].verdict, Verdict::Approve);
    assert_eq!(reviews[0].tier, None);
    assert_eq!(reviews[0].note, None);
    assert_eq!(reviews[0].tx, commit_tx);

    let lk_default = db
        .engine
        .lookup(
            &reader(&[]),
            &lookup_req(json!({"uris": [URI], "lifecycle": any_life()})),
        )
        .await
        .unwrap();
    let lk_off = db
        .engine
        .lookup(
            &reader(&[]),
            &lookup_req(json!({
                "uris": [URI],
                "lifecycle": any_life(),
                "include_attrs": false,
                "include_facets": false,
                "include_reviews": false,
                "include_created_by": false
            })),
        )
        .await
        .unwrap();
    assert_eq!(
        serde_json::to_value(&lk_default).unwrap(),
        serde_json::to_value(&lk_off).unwrap()
    );
    for history in [false, true] {
        let req = lookup_req(json!({
            "uris": [URI],
            "history": history,
            "lifecycle": any_life(),
            "include_attrs": true,
            "include_facets": true,
            "include_reviews": true,
            "include_created_by": true
        }));
        let r = db.engine.lookup(&reader(&[]), &req).await.unwrap();
        let versions = &r.results[0].as_ref().unwrap().versions;
        assert_eq!(versions.len(), 1);
        let details = if history {
            &versions[0].as_history().unwrap().details
        } else {
            &versions[0].as_current().unwrap().version.details
        };
        assert_eq!(details.created_by.as_deref(), Some("alice"));
        assert_eq!(details.attrs.as_ref().unwrap()["subject"], "wages");
        assert_eq!(details.facets.as_ref().unwrap()["issuer"], "legislature");
        assert_eq!(details.reviews.as_ref().unwrap().len(), 1);
    }

    let sc = json!({"lifecycle": any_life()});
    let s_default = db
        .engine
        .scan(&reader(&[]), &scan_req(sc.clone()))
        .await
        .unwrap();
    let s_off = db
        .engine
        .scan(
            &reader(&[]),
            &scan_req(json!({
                "lifecycle": any_life(),
                "include_attrs": false,
                "include_facets": false,
                "include_reviews": false,
                "include_created_by": false
            })),
        )
        .await
        .unwrap();
    assert_eq!(s_default.request_sha256, s_off.request_sha256);
    assert_eq!(s_default.result_sha256, s_off.result_sha256);
    assert_eq!(
        serde_json::to_value(&s_default).unwrap(),
        serde_json::to_value(&s_off).unwrap()
    );
    let s_projected = db
        .engine
        .scan(
            &reader(&[]),
            &scan_req(json!({
                "lifecycle": any_life(),
                "include_attrs": true,
                "include_facets": true,
                "include_reviews": true,
                "include_created_by": true
            })),
        )
        .await
        .unwrap();
    assert_ne!(s_projected.request_sha256, s_default.request_sha256);
    assert_ne!(s_projected.result_sha256, s_default.result_sha256);
    assert!(!s_projected.rows.is_empty());
    let sv = &s_projected.rows[0].version;
    assert_eq!(sv.details.created_by.as_deref(), Some("alice"));
    assert_eq!(sv.details.attrs.as_ref().unwrap()["population"], "100");
    assert_eq!(sv.details.facets.as_ref().unwrap()["court"], "scotus");
    assert_eq!(sv.details.reviews.as_ref().unwrap()[0].principal, "alice");
}

#[tokio::test(flavor = "multi_thread")]
async fn overlays_project_identically_in_index_and_reconstructed_modes() {
    let db = db(LEGAL).await;
    let o = db
        .ok(&B::new()
            .node(
                URI,
                "statute_section",
                json!({"issuer": "legislature", "court": "scotus"}),
            )
            .vp(
                "v1",
                URI,
                TEXT,
                json!({"attrs": {"subject": "wages", "population": "100"}}),
            ))
        .await;
    let version_id = vid(&o, "v1").get();
    let b = B::new().approve_id("version", version_id);
    let reservation = db.c.reserve_ids(estimate_ids(&b.0)).await.unwrap();
    let head = db.head().await;
    let target = head.tx.checked_next().unwrap();
    let r = SegmentBuilder::new()
        .build_batch(&db.store, &b.0, head.tx, target, reservation, &alice())
        .await
        .unwrap();
    save_built(&db.store, &r).await.unwrap();
    let q = json!({
        "query": {"text": "wages weekly"},
        "lifecycle": any_life(),
        "overlay": b.id().to_string(),
        "include_attrs": true,
        "include_facets": true,
        "include_reviews": true,
        "include_created_by": true
    });
    let r = db.overlay_modes_agree(&reader(&[]), q).await.unwrap();
    let v = &r.pack.items[0].version;
    assert_eq!(v.details.created_by.as_deref(), Some("alice"));
    assert_eq!(v.details.attrs.as_ref().unwrap()["subject"], "wages");
    assert_eq!(v.details.facets.as_ref().unwrap()["issuer"], "legislature");
    assert_eq!(v.details.reviews.as_ref().unwrap().len(), 1);
}

fn editor(i: usize) -> normadb_types::Identity {
    ident(
        &format!("editor-{i}"),
        &[],
        &[
            normadb_types::Permission::Read,
            normadb_types::Permission::Write,
            normadb_types::Permission::Review,
        ],
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn reviews_spread_over_many_segments_are_read_only_for_wanted_versions() {
    let db = db(LEGAL).await;
    let mut uris = Vec::new();
    let mut versions = Vec::new();
    for i in 0..8usize {
        let un = u64::try_from(i).unwrap();
        let uri = format!("/us/ny/lab/proj/{i}");
        let text = format!("{TEXT} Rule number {i}.");
        let mut b = B::new()
            .node(
                &uri,
                "statute_section",
                json!({"issuer": format!("issuer-{i}")}),
            )
            .vp(
                &format!("v{i}"),
                &uri,
                &text,
                json!({"attrs": {"population": (100 + un).to_string()}}),
            )
            .approve("version", &format!("v{i}"));
        if i > 0 {
            b = b.approve_id("version", versions[0]);
        }
        if i > 1 {
            b = b.approve_id("version", versions[i - 1]);
        }
        let o = db.c.stage_build_and_commit(&b.0, &editor(i)).await.unwrap();
        let vid_i = vid(&o, &format!("v{i}"));
        versions.push(vid_i.get());
        uris.push(uri);
    }

    let scan = db
        .engine
        .scan(
            &reader(&[]),
            &scan_req(json!({
                "lifecycle": any_life(),
                "filter": {"nodes": [uris[0], uris[3], uris[5]]},
                "include_attrs": true,
                "include_facets": true,
                "include_reviews": true,
                "include_created_by": true
            })),
        )
        .await
        .unwrap();
    assert_eq!(scan.rows.len(), 3);
    let by_vid: std::collections::BTreeMap<u64, _> = scan
        .rows
        .iter()
        .map(|r| (r.version.version_id.get(), &r.version))
        .collect();
    for (index, expected_reviews) in [(0usize, 8usize), (3, 2), (5, 2)] {
        let row = by_vid[&versions[index]];
        assert_eq!(
            row.details.reviews.as_ref().unwrap().len(),
            expected_reviews,
            "version {index}"
        );
        assert_eq!(
            row.details.facets.as_ref().unwrap()["issuer"],
            format!("issuer-{index}")
        );
        assert_eq!(
            row.details.attrs.as_ref().unwrap()["population"],
            (100 + index).to_string()
        );
        assert_eq!(
            row.details.created_by.as_deref(),
            Some(editor(index).principal.as_str())
        );
    }

    let lookup = db
        .engine
        .lookup(
            &reader(&[]),
            &lookup_req(json!({
                "uris": [uris[6], uris[7]],
                "lifecycle": any_life(),
                "include_facets": true,
                "include_reviews": true
            })),
        )
        .await
        .unwrap();
    for (result_index, (version_index, expected_reviews)) in
        [(6usize, 2usize), (7, 1)].iter().enumerate()
    {
        let version = lookup.results[result_index].as_ref().unwrap().versions[0]
            .as_current()
            .unwrap();
        assert_eq!(version.version.version_id.get(), versions[*version_index]);
        assert_eq!(
            version.version.details.reviews.as_ref().unwrap().len(),
            *expected_reviews
        );
        assert_eq!(
            version.version.details.facets.as_ref().unwrap()["issuer"],
            format!("issuer-{version_index}")
        );
    }

    let query = db
        .query_as(
            &reader(&[]),
            json!({
                "query": {"text": "wages weekly"},
                "lifecycle": any_life(),
                "filter": {"nodes": [uris[6], uris[7]]},
                "include_facets": true,
                "include_reviews": true
            }),
        )
        .await
        .unwrap();
    assert_eq!(query.pack.items.len(), 2);
    let q_by_vid: std::collections::BTreeMap<u64, _> = query
        .pack
        .items
        .iter()
        .map(|i| (i.version.version_id.get(), &i.version))
        .collect();
    assert_eq!(
        q_by_vid[&versions[6]]
            .details
            .reviews
            .as_ref()
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        q_by_vid[&versions[7]]
            .details
            .reviews
            .as_ref()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        q_by_vid[&versions[6]].details.facets.as_ref().unwrap()["issuer"],
        "issuer-6"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn created_by_falls_back_to_the_source_producer_for_legacy_rows() {
    let db = db(TT).await;
    let b = B::new()
        .node("/s/1", "section", json!({}))
        .vp("s", "/s/1", "Section text.", json!({}));
    let req = db
        .tampered(&b, |data| {
            for row in &mut data.versions {
                row.created_by = None;
            }
        })
        .await;
    let o = db.c.commit_request(req).await.unwrap();
    assert_eq!(o.assigned.versions["s"].get(), 1);
    let lk = lookup_req(json!({
        "uris": ["/s/1"],
        "include_created_by": true,
        "lifecycle": any_life()
    }));
    let r = db.engine.lookup(&reader(&[]), &lk).await.unwrap();
    let version = r.results[0].as_ref().unwrap().versions[0]
        .as_current()
        .unwrap();
    assert_eq!(
        version.version.details.created_by.as_deref(),
        Some(PRODUCER)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn created_tx_is_opt_in_and_names_the_creating_commit() {
    let db = db(LEGAL).await;
    let sealed_uri = "/us/ny/lab/proj-sealed";
    let o = db
        .ok(&B::new()
            .node(URI, "statute_section", json!({}))
            .node(sealed_uri, "statute_section", json!({}))
            .vp("v1", URI, TEXT, json!({}))
            .vp(
                "s1",
                sealed_uri,
                "Sealed wages are paid weekly.",
                json!({"state": {"valid_from": "2000-01-01", "tier": "machine",
                                 "acl": {"allow": ["court:sealed"]}}}),
            ))
        .await;
    let created = o.tx;
    db.ok(&B::new().approve_id("version", vid(&o, "v1").get()))
        .await;
    let public = reader(&[]);
    let insider = reader(&["court:sealed"]);
    let on = |mut v: Value| {
        v["include_created_tx"] = json!(true);
        v
    };

    let q = json!({"query": {"text": "wages weekly"}, "lifecycle": any_life()});
    let plain = db.query_as(&public, q.clone()).await.unwrap();
    let mut off = q.clone();
    off["include_created_tx"] = json!(false);
    let off = db.query_as(&public, off).await.unwrap();
    assert_eq!(plain.pack.request_sha256, off.pack.request_sha256);
    assert_eq!(plain.pack.result_sha256, off.pack.result_sha256);
    assert!(plain.pack.items[0].version.details.created_tx.is_none());
    let projected = db.query_as(&public, on(q.clone())).await.unwrap();
    assert_ne!(projected.pack.request_sha256, plain.pack.request_sha256);
    assert_eq!(uris(&projected), uris(&plain));
    assert_eq!(uris(&projected), vec![URI.to_owned()]);
    for item in &projected.pack.items {
        assert_eq!(item.version.details.created_tx, Some(created));
    }
    let wire = serde_json::to_value(&projected.pack.items[0].version).unwrap();
    assert_eq!(wire["created_tx"], json!(created.get()));
    let insider_q = db.query_as(&insider, on(q)).await.unwrap();
    assert_eq!(insider_q.pack.items.len(), 2);

    for history in [false, true] {
        let req = lookup_req(on(json!({
            "uris": [URI, sealed_uri], "history": history, "lifecycle": any_life()
        })));
        let r = db.engine.lookup(&public, &req).await.unwrap();
        assert!(r.results[1].is_none(), "a sealed node stays hidden");
        let v = &r.results[0].as_ref().unwrap().versions[0];
        let details = if history {
            &v.as_history().unwrap().details
        } else {
            &v.as_current().unwrap().version.details
        };
        assert_eq!(details.created_tx, Some(created));
        let r = db.engine.lookup(&insider, &req).await.unwrap();
        assert!(r.results.iter().all(Option::is_some));
    }

    let sc = json!({"lifecycle": any_life(), "count": true});
    let plain = db
        .engine
        .scan(&public, &scan_req(sc.clone()))
        .await
        .unwrap();
    let projected = db
        .engine
        .scan(&public, &scan_req(on(sc.clone())))
        .await
        .unwrap();
    assert_eq!(projected.total_count, plain.total_count);
    assert_eq!(projected.total_count, Some(1));
    assert_eq!(projected.rows[0].version.details.created_tx, Some(created));
    assert!(plain.rows[0].version.details.created_tx.is_none());
    let insider_scan = db.engine.scan(&insider, &scan_req(on(sc))).await.unwrap();
    assert_eq!(insider_scan.total_count, Some(2));

    let edges = db
        .engine
        .scan(&public, &scan_req(on(json!({"target": "edges"}))))
        .await
        .unwrap();
    assert_eq!(edges.edges.map(|e| e.len()), Some(0));
    let err = db
        .engine
        .scan(&public, &scan_req(on(json!({"target": "mentions"}))))
        .await
        .unwrap_err();
    assert_eq!(err.code(), normadb_types::ErrorCode::InvalidRequest);
}
