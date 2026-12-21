//! Canonical oracle: eligibility computed directly from the canonical
//! state tables (G-TIME, G-ACL) must equal what the indexed query path and
//! lookup return, over many read contexts and after state patches,
//! reviews and erasures.
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use std::collections::BTreeSet;

use common::*;
use normadb_query::ReplayLevel;
use normadb_store::Manifest;
use normadb_types::{Day, Lifecycle, Permission, TargetType, VersionId};
use normadb_write::build::snapshot::parse_target_type;
use normadb_write::build::{removal_reaches, DatabaseSnapshot, Removed};
use normadb_write::commit::{ReviewSubmission, ReviewsRequest};
use serde_json::json;

const TIERS: [&str; 2] = ["machine", "reviewed"];

fn acl(i: usize) -> serde_json::Value {
    match i % 4 {
        0 => json!({"allow": ["public"]}),
        1 => json!({"allow": ["court:sealed"]}),
        2 => json!({"allow": ["court:juv"]}),
        _ => json!({"allow": ["court:sealed"], "deny": ["court:juv"]}),
    }
}

/// Builds 20 nodes with one or two versions each, varied in time, tier,
/// ACL and flags; then patches, reviews and erases some.
async fn dataset(db: &Db) -> Vec<VersionId> {
    let mut b = B::new();
    for i in 0..20 {
        let uri = format!("/o/{i}");
        b = b.node(&uri, "statute_section", json!({}));
        let y1 = 1990 + i;
        let state1 = json!({
            "valid_from": format!("{y1}-01-01"),
            "valid_to": if i % 3 == 0 { json!(format!("{}-06-01", y1 + 10)) } else { json!(null) },
            "tier": TIERS[i % 2],
            "acl": acl(i),
            "flags": if i % 5 == 0 { json!(["transitional"]) } else { json!([]) },
        });
        b = b.vp(
            &format!("v{i}a"),
            &uri,
            &format!("Clause {i} first."),
            json!({"state": state1}),
        );
        if i % 3 == 0 {
            let state2 = json!({
                "valid_from": format!("{}-06-01", y1 + 10),
                "tier": TIERS[(i + 1) % 2],
                "acl": acl(i + 1),
            });
            b = b.vp(
                &format!("v{i}b"),
                &uri,
                &format!("Clause {i} second."),
                json!({"state": state2}),
            );
        }
    }
    let o = db.ok(&b).await;
    let mut ids: Vec<VersionId> = o.assigned.versions.values().copied().collect();
    ids.sort();
    db.ok(&B::new()
        .change("version", ids[1].get(), json!({"valid_to": "2005-01-01"}))
        .change(
            "version",
            ids[4].get(),
            json!({"acl": {"allow": ["court:juv"]}}),
        )
        .change("version", ids[7].get(), json!({"tier": "reviewed"})))
        .await;
    for v in [ids[2], ids[5]] {
        for who in ["bob", "carol"] {
            let id = ident(who, &[], &[Permission::Read, Permission::Review]);
            db.c.submit_reviews(
                ReviewsRequest {
                    reviews: vec![ReviewSubmission {
                        target_type: TargetType::Version,
                        target_id: v.get(),
                        verdict: "approve".into(),
                        tier: Some("reviewed".into()),
                        note: None,
                    }],
                    apply: true,
                },
                &id,
            )
            .await
            .unwrap();
        }
    }
    db.c.commit_erase(
        &[(TargetType::Version, ids[9].get())],
        "test",
        false,
        &alice(),
    )
    .await
    .unwrap();
    ids
}

fn oracle(
    snap: &DatabaseSnapshot,
    pack: &normadb_pack::DomainPack,
    as_of: Day,
    labels: &BTreeSet<String>,
    lifecycle: &[Lifecycle],
    min_tier: Option<&str>,
) -> BTreeSet<VersionId> {
    let min_rank = min_tier.map_or(0, |t| pack.tier_by_name(t).unwrap());
    let mut out = BTreeSet::new();
    for (vid, e) in snap.versions() {
        let (Some(_), Some(st)) = (e.row(), e.state()) else {
            continue;
        };
        if snap.is_erased(TargetType::Version, vid.get()) {
            continue;
        }
        let ok = st.valid_from <= as_of
            && as_of < st.valid_to
            && lifecycle.contains(&st.lifecycle)
            && pack.tier_by_name(&st.tier).unwrap_or(0) >= min_rank
            && snap
                .acl_set(st.acl_set_id)
                .is_some_and(|s| s.satisfies(labels));
        if ok {
            out.insert(vid);
        }
    }
    out
}

#[tokio::test(flavor = "multi_thread")]
async fn indexed_reads_match_the_canonical_oracle() {
    let db = db(LEGAL).await;
    Box::pin(dataset(&db)).await;
    let head = db.head().await;
    let snap = DatabaseSnapshot::load(&db.store, &head).await.unwrap();
    let verified = snap
        .versions()
        .filter(|(_, e)| {
            e.state()
                .is_some_and(|s| s.lifecycle == Lifecycle::Verified)
        })
        .count();
    assert_eq!(verified, 2, "the dataset must hold verified versions");
    let label_sets: [&[&str]; 4] = [
        &[],
        &["court:sealed"],
        &["court:juv"],
        &["court:sealed", "court:juv"],
    ];
    let lifecycles: [&[Lifecycle]; 3] = [
        &[Lifecycle::Proposed],
        &[Lifecycle::Verified],
        &[Lifecycle::Proposed, Lifecycle::Verified],
    ];
    let mut checked = 0;
    let mut nonempty = 0;
    for as_of in [
        "1995-06-01",
        "2000-06-01",
        "2004-12-31",
        "2005-01-01",
        "2010-06-01",
        "2024-01-01",
    ] {
        let day = Day::parse_iso(as_of).unwrap();
        for labels in label_sets {
            let who = reader(labels);
            let mut lset: BTreeSet<String> = labels.iter().map(|s| (*s).to_owned()).collect();
            lset.insert("public".into());
            for life in lifecycles {
                for min_tier in [None, Some("reviewed")] {
                    let want = oracle(&snap, &db.pack, day, &lset, life, min_tier);
                    let mut q = json!({
                        "query": {"text": "clause"}, "as_of": as_of, "lifecycle": life,
                        "retrieval": {"top_k": 100, "candidates": 2000, "collapse_variants": false},
                        "closure": null, "budget": {"max_bytes": 1_000_000}
                    });
                    if let Some(t) = min_tier {
                        q["min_tier"] = json!(t);
                    }
                    let r = db.query_as(&who, q.clone()).await.unwrap();
                    let got: BTreeSet<VersionId> =
                        r.pack.items.iter().map(|i| i.version.version_id).collect();
                    assert_eq!(got, want, "query {q} labels {labels:?}");
                    assert!(r.pack.omitted.items.is_empty());
                    let lk: normadb_query::LookupRequest = serde_json::from_value(json!({
                        "uris": (0..20).map(|i| format!("/o/{i}")).collect::<Vec<_>>(),
                        "as_of": as_of, "lifecycle": life, "min_tier": min_tier
                    }))
                    .unwrap();
                    let lr = db.engine.lookup(&who, &lk).await.unwrap();
                    let got: BTreeSet<VersionId> = lr
                        .results
                        .iter()
                        .flatten()
                        .flat_map(|r| r.versions.iter().map(|v| v.version_id()))
                        .collect();
                    assert_eq!(got, want, "lookup {q}");
                    checked += 1;
                    if !want.is_empty() {
                        nonempty += 1;
                    }
                }
            }
        }
    }
    assert_eq!(checked, 6 * 4 * 3 * 2);
    assert!(
        nonempty > 40,
        "the oracle should exercise non-empty sets ({nonempty})"
    );
}

/// The level of a read at commit `t` while its files are retained:
/// `Exact` unless a removal up to `head` reaches content `t` holds, which
/// logical erasure hides from the removing commit on.
async fn exact_level(db: &Db, head: &Manifest, t: u64) -> ReplayLevel {
    let snap = DatabaseSnapshot::load_without_shadows(&db.store, head)
        .await
        .unwrap();
    let erasures: Vec<_> = snap.erasures().collect();
    let purges: Vec<_> = snap.withdrawals().filter(|w| w.purge).collect();
    let removed = erasures
        .iter()
        .filter_map(|e| {
            parse_target_type(&e.target_type).map(|k| Removed::Item(k, e.target_id, e.tx))
        })
        .chain(purges.iter().map(|w| Removed::Batch(&w.batch_id, w.tx)));
    let (m, _) = db.store.read_manifest(tx(t)).await.unwrap();
    if removal_reaches(&db.store, &m, removed).await.unwrap() {
        ReplayLevel::Reconstructed
    } else {
        ReplayLevel::Exact
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn exact_and_reconstructed_paths_agree_on_eligibility() {
    let db = db(LEGAL).await;
    Box::pin(dataset(&db)).await;
    let head = db.head().await;
    let txs: Vec<u64> = (2..=head.tx.get()).collect();
    let mut exact = Vec::new();
    for &t in &txs {
        let r = db
            .query_as(
                &reader(&["court:sealed"]),
                json!({"tx": t, "query": {"text": "clause"}, "as_of": "2004-12-31",
                       "lifecycle": any_life(), "closure": null,
                       "retrieval": {"top_k": 100, "candidates": 2000, "collapse_variants": false},
                       "budget": {"max_bytes": 1_000_000}}),
            )
            .await
            .unwrap();
        assert_eq!(
            r.pack.replay.level,
            exact_level(&db, &head, t).await,
            "tx {t}"
        );
        exact.push(
            r.pack
                .items
                .iter()
                .map(|i| i.version.version_id)
                .collect::<BTreeSet<_>>(),
        );
    }
    for &t in &txs[..txs.len() - 1] {
        db.store
            .client()
            .delete(&normadb_store::layout::manifest_path(tx(t)))
            .await
            .unwrap();
    }
    let store = std::sync::Arc::new(normadb_store::DatabaseStore::new(db.store.client().clone()));
    let engine = normadb_query::QueryEngine::new(store).with_today(today());
    for (k, &t) in txs.iter().enumerate() {
        let q: normadb_query::QueryRequest = serde_json::from_value(
            json!({"tx": t, "query": {"text": "clause"}, "as_of": "2004-12-31",
                   "lifecycle": any_life(), "closure": null,
                   "retrieval": {"top_k": 100, "candidates": 2000, "collapse_variants": false},
                   "budget": {"max_bytes": 1_000_000}}),
        )
        .unwrap();
        let r = engine.query(&reader(&["court:sealed"]), &q).await.unwrap();
        let got: BTreeSet<_> = r.pack.items.iter().map(|i| i.version.version_id).collect();
        assert_eq!(got, exact[k], "tx {t}");
        let want_level = if t == head.tx.get() {
            normadb_query::ReplayLevel::Exact
        } else {
            normadb_query::ReplayLevel::Reconstructed
        };
        assert_eq!(r.pack.replay.level, want_level);
    }
}
