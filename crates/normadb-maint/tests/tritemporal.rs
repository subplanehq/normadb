//! Wave 6a of the tritemporal refactor: maintenance under assertion time
//! (spec 07 §2, §7; plan §6).
//!
//! * Compaction is logically neutral at every sampled `(D, A)`: eligible
//!   rows and `omitted.undated_versions` are unchanged, with unbounded and
//!   bounded cutoffs, retroactive amendments, void repeals, annulments,
//!   suspensions and re-enactments, and agree with a brute-force oracle.
//! * `state_history` pruning is decided per version key, so a non-input
//!   segment built against an intermediate state of a sibling stays
//!   rebuildable byte for byte (G-REBUILD).
//! * `patch_pressure` counts shadow-only overrides.
//! * `verify` rebuilds every sidecar and every patch, before and after
//!   compaction, and detects a tampered, stale or missing patch.
#![expect(
    clippy::unwrap_used,
    clippy::panic,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use std::collections::BTreeSet;

use bytes::Bytes;
use common::*;
use normadb_maint::{
    compact_all, compact_segments, execute_compaction, select_compaction_plan, verify,
    CompactionReason, VerifyCheck, VerifyReport,
};
use normadb_query::{LookupRequest, QueryEngine, QueryRequest};
use normadb_sidecar::PatchSidecar;
use normadb_store::layout;
use normadb_types::{
    brute_force_winner, Day, DbSettings, Identity, Lifecycle, SegmentId, StateHistoryPolicy,
    TargetType, TimestampUs, VersionId,
};
use normadb_write::build::DatabaseSnapshot;
use serde_json::{json, Value};

const SEALED: &str = "court:sealed";

fn d(s: &str) -> Day {
    Day::parse_iso(s).unwrap()
}

fn assert_passed(r: &VerifyReport) {
    for c in &r.checks {
        assert!(c.passed, "{:?} failed: {:#?}", c.check, c.issues);
        assert!(c.checked > 0, "{:?} checked nothing", c.check);
    }
    assert!(r.passed);
}

fn assert_same(before: &[String], after: &[String]) {
    assert_eq!(before.len(), after.len());
    for (a, b) in before.iter().zip(after) {
        assert_eq!(a, b);
    }
}

/// A version state `[from, to)` asserted on `asserted` (unknown if `None`).
fn st(from: &str, to: Option<&str>, asserted: Option<&str>, life: &str) -> Value {
    let mut s = json!({"valid_from": from, "lifecycle": life, "tier": "machine"});
    if let Some(t) = to {
        s["valid_to"] = json!(t);
    }
    if let Some(x) = asserted {
        s["asserted_at"] = json!(x);
    }
    json!({ "state": s })
}

/// A verified version state.
fn vst(from: &str, to: Option<&str>, asserted: Option<&str>) -> Value {
    st(from, to, asserted, "verified")
}

/// A verified section version with one passage, approved.
fn sec(b: B, r: &str, node: &str, text: &str, state: Value) -> B {
    b.vp(r, node, text, state).approve("version", r)
}

/// A verified void version (no text, no passage), approved.
fn void(b: B, r: &str, node: &str, from: &str, to: Option<&str>, asserted: &str) -> B {
    let mut s = vst(from, to, Some(asserted));
    s["void"] = json!(true);
    b.version(r, node, "", s).approve("version", r)
}

/// Sections with a retroactive amendment, a void repeal and re-enactment,
/// an annulment from the start, a suspension window, a backfilled and
/// undated versions (one sealed, one proposed), and a kind without
/// supersession; over many commits so that older segments carry
/// shadow-only patch overrides.
async fn dataset(db: &Db) -> Vec<String> {
    let mut b = B::new();
    for n in ["/a", "/b", "/c", "/d", "/u", "/s", "/p"] {
        b = b.node(n, "section", json!({}));
    }
    b = sec(
        b,
        "a1",
        "/a",
        "Original rule a.",
        vst("2020-01-01", None, Some("2019-12-01")),
    );
    b = sec(
        b,
        "b1",
        "/b",
        "Original rule b.",
        vst("2010-01-01", None, Some("2009-06-01")),
    );
    b = sec(
        b,
        "c1",
        "/c",
        "Original rule c.",
        vst("2012-01-01", None, Some("2011-12-01")),
    );
    b = sec(
        b,
        "d1",
        "/d",
        "Original rule d.",
        vst("2005-01-01", None, Some("2004-06-01")),
    );
    b = sec(
        b,
        "u1",
        "/u",
        "Undated rule u.",
        vst("2000-01-01", None, None),
    );
    b = sec(
        b,
        "s1",
        "/s",
        "Sealed rule s.",
        json!({"state": {"valid_from": "2003-01-01", "lifecycle": "verified", "tier": "machine",
                         "acl": {"allow": [SEALED]}}}),
    );
    b = b.vp(
        "p1",
        "/p",
        "Proposed rule p.",
        st("2001-01-01", None, None, "proposed"),
    );
    b = b.node("/k", "case", json!({}));
    b = sec(
        b,
        "k1",
        "/k",
        "Case rule one.",
        vst("2000-01-01", None, Some("2001-01-01")),
    );
    b = sec(
        b,
        "k2",
        "/k",
        "Case rule two.",
        vst("2002-01-01", None, Some("2003-01-01")),
    );
    let o1 = db.ok(&b).await;

    db.ok(&sec(
        B::new(),
        "a2",
        "/a",
        "Amended rule a.",
        vst("2024-01-01", None, Some("2024-12-01")),
    ))
    .await;
    db.ok(&void(
        B::new(),
        "b2",
        "/b",
        "2015-01-01",
        None,
        "2015-01-01",
    ))
    .await;
    db.ok(&sec(
        B::new(),
        "b3",
        "/b",
        "Re-enacted rule b.",
        vst("2018-01-01", None, Some("2018-01-01")),
    ))
    .await;
    db.ok(&void(
        B::new(),
        "c2",
        "/c",
        "2012-01-01",
        None,
        "2013-05-01",
    ))
    .await;
    db.ok(&void(
        B::new(),
        "d2",
        "/d",
        "2016-01-01",
        Some("2017-01-01"),
        "2016-01-01",
    ))
    .await;
    db.ok(&B::new()
        .change(
            "version",
            vid(&o1, "u1").get(),
            json!({"asserted_at": "1999-12-01"}),
        )
        .change("version", vid(&o1, "a1").get(), json!({"tier": "reviewed"})))
        .await;
    db.ok(&sec(
        B::new().node("/v", "section", json!({})),
        "v1",
        "/v",
        "Late undated rule v.",
        vst("2006-01-01", None, None),
    ))
    .await;
    ["/a", "/b", "/c", "/d", "/u", "/s", "/p", "/k", "/v"]
        .iter()
        .map(|s| (*s).to_owned())
        .collect()
}

const DAYS: [&str; 12] = [
    "1999-06-01",
    "2000-06-01",
    "2005-06-01",
    "2012-06-01",
    "2014-06-01",
    "2015-06-01",
    "2016-06-01",
    "2017-06-01",
    "2019-06-01",
    "2023-06-01",
    "2024-05-01",
    "2025-06-01",
];

const CUTOFFS: [Option<&str>; 10] = [
    None,
    Some("1999-01-01"),
    Some("2004-01-01"),
    Some("2010-01-01"),
    Some("2013-01-01"),
    Some("2015-06-01"),
    Some("2016-06-01"),
    Some("2018-06-01"),
    Some("2024-05-01"),
    Some("2025-01-01"),
];

fn lifecycles() -> [Vec<Lifecycle>; 2] {
    [
        vec![Lifecycle::Verified],
        vec![Lifecycle::Proposed, Lifecycle::Verified],
    ]
}

/// The eligible versions and undated count of a brute-force evaluation
/// over the canonical state (spec 06 §3).
fn brute_force(
    snap: &DatabaseSnapshot,
    day: Day,
    cutoff: Option<Day>,
    life: &[Lifecycle],
    labels: &[&str],
) -> (BTreeSet<VersionId>, u64) {
    let mut eligible = BTreeSet::new();
    let mut undated = 0;
    for (v, e) in snap.versions() {
        let (Some(row), Some(s)) = (e.row(), e.state()) else {
            continue;
        };
        let acl = snap.acl_set(s.acl_set_id).unwrap();
        let acl_ok = acl
            .allow()
            .iter()
            .any(|l| l == normadb_types::model::PUBLIC_LABEL || labels.contains(&l.as_str()))
            && !acl.deny().iter().any(|l| labels.contains(&l.as_str()));
        let passes = !snap.is_erased(TargetType::Version, v.get())
            && !snap.version_withdrawn(v)
            && !row.void
            && s.valid_from <= day
            && day < s.valid_to
            && life.contains(&s.lifecycle)
            && acl_ok;
        if !passes {
            continue;
        }
        if cutoff.is_some() && s.asserted_at.is_unknown() {
            undated += 1;
            continue;
        }
        let effective = if snap.in_resolution_set(v) {
            let key = snap.version_key(v).unwrap();
            brute_force_winner(&snap.resolution_members(key), day, cutoff) == Some(v)
        } else {
            s.asserted_at.passes_cutoff(cutoff)
        };
        if effective {
            eligible.insert(v);
        }
    }
    (eligible, undated)
}

/// Everything a tritemporal read can observe at the sampled contexts:
/// eligible versions per node (lookup), query items, the undated count and
/// lookup history under the cutoff. Each context is also checked against
/// the brute-force oracle over `snap`.
async fn fingerprint(
    engine: &QueryEngine,
    snap: &DatabaseSnapshot,
    uris: &[String],
) -> Vec<String> {
    let mut out = Vec::new();
    let label_sets: [&[&str]; 2] = [&[], &[SEALED]];
    for as_of in DAYS {
        for cutoff in CUTOFFS {
            for labels in label_sets {
                let who: Identity = reader(labels);
                for life in lifecycles() {
                    let mut lk = json!({"uris": uris, "as_of": as_of, "lifecycle": life});
                    let mut q = json!({
                        "query": {"text": "rule"}, "as_of": as_of, "lifecycle": life,
                        "closure": null,
                        "retrieval": {"top_k": 100, "candidates": 2000, "collapse_variants": false},
                        "budget": {"max_bytes": 1_000_000}
                    });
                    if let Some(c) = cutoff {
                        lk["assertion_cutoff"] = json!(c);
                        q["assertion_cutoff"] = json!(c);
                    }
                    let lk: LookupRequest = serde_json::from_value(lk).unwrap();
                    let r = engine.lookup(&who, &lk).await.unwrap();
                    let per: Vec<(String, Vec<u64>)> = r
                        .results
                        .iter()
                        .flatten()
                        .map(|x| {
                            (
                                x.node.uri.clone(),
                                x.versions.iter().map(|v| v.version_id().get()).collect(),
                            )
                        })
                        .collect();
                    let got: BTreeSet<VersionId> = r
                        .results
                        .iter()
                        .flatten()
                        .flat_map(|x| x.versions.iter().map(|v| v.version_id()))
                        .collect();
                    let q: QueryRequest = serde_json::from_value(q).unwrap();
                    let qr = engine.query(&who, &q).await.unwrap();
                    let items: BTreeSet<u64> = qr
                        .pack
                        .items
                        .iter()
                        .map(|i| i.version.version_id.get())
                        .collect();
                    let undated = qr.pack.omitted.undated_versions;

                    let (want, want_undated) =
                        brute_force(snap, d(as_of), cutoff.map(d), &life, labels);
                    let ctx = format!("{as_of} cutoff {cutoff:?} {labels:?} {life:?}");
                    assert_eq!(got, want, "lookup vs oracle at {ctx}");
                    assert_eq!(undated, want_undated, "undated vs oracle at {ctx}");
                    let want_ids: BTreeSet<u64> = want.iter().map(|v| v.get()).collect();
                    assert_eq!(items, want_ids, "query vs oracle at {ctx}");
                    out.push(format!(
                        "{ctx}: lookup {per:?} query {items:?} undated {undated}"
                    ));
                }
            }
            let mut h = json!({"uris": uris, "as_of": as_of, "history": true,
                               "lifecycle": ["proposed", "verified"]});
            if let Some(c) = cutoff {
                h["assertion_cutoff"] = json!(c);
            }
            let h: LookupRequest = serde_json::from_value(h).unwrap();
            let r = engine.lookup(&reader(&[SEALED]), &h).await.unwrap();
            out.push(format!(
                "history {as_of} {cutoff:?}: {}",
                serde_json::to_string(&r.results).unwrap()
            ));
        }
    }
    out
}

/// The single eligible version of `uri` in the public, verified lookup
/// line of a fingerprint.
fn vid_of(fp: &[String], uri: &str, as_of: &str, cutoff: Option<&str>) -> String {
    let prefix = format!("{as_of} cutoff {cutoff:?} [] [Verified]:");
    let line = fp.iter().find(|l| l.starts_with(&prefix)).unwrap();
    let key = format!("(\"{uri}\", [");
    let i = line
        .find(&key)
        .unwrap_or_else(|| panic!("{uri} not in {line}"))
        + key.len();
    line[i..i + line[i..].find(']').unwrap()].to_owned()
}

async fn snapshot_and_fingerprint(db: &Db, uris: &[String]) -> Vec<String> {
    let snap = policy_snapshot(db).await;
    fingerprint(&fresh_engine(db), &snap, uris).await
}

#[tokio::test(flavor = "multi_thread")]
async fn compaction_keeps_eligibility_and_undated_counts_at_every_cutoff() {
    let db = db(TT).await;
    let uris = dataset(&db).await;
    let head = db.head().await;
    assert!(head.segments.len() >= 7, "{} segments", head.segments.len());
    assert!(head.segments.iter().any(|s| s.patch.is_some()));
    assert_passed(&verify(&db.store, &VerifyCheck::ALL).await.unwrap());

    let before = snapshot_and_fingerprint(&db, &uris).await;
    let at = |as_of: &str, cutoff: Option<&str>, life: &str| {
        let prefix = format!("{as_of} cutoff {cutoff:?} [] {life}:");
        before
            .iter()
            .find(|l| l.starts_with(&prefix))
            .unwrap_or_else(|| panic!("no context {prefix}"))
            .clone()
    };
    let v = "[Verified]";
    let pv = "[Proposed, Verified]";
    let a1 = vid_of(&before, "/a", "2023-06-01", None);
    assert_ne!(vid_of(&before, "/a", "2024-05-01", None), a1);
    assert_eq!(vid_of(&before, "/a", "2024-05-01", Some("2024-05-01")), a1);
    assert!(!at("2016-06-01", None, v).contains("\"/b\""));
    assert!(at("2019-06-01", None, v).contains("\"/b\""));
    assert!(at("2016-06-01", Some("2013-01-01"), v).contains("\"/b\""));
    assert!(!at("2014-06-01", None, v).contains("\"/c\""));
    assert!(at("2012-06-01", Some("2013-01-01"), v).contains("\"/c\""));
    assert!(!at("2016-06-01", None, v).contains("\"/d\""));
    assert!(at("2017-06-01", None, v).contains("\"/d\""));
    assert!(at("2005-06-01", Some("2004-01-01"), pv).contains("undated 1"));
    assert!(at("2005-06-01", None, pv).contains("undated 0"));
    assert!(at("2019-06-01", Some("2025-01-01"), pv).contains("undated 2"));

    let ids: Vec<SegmentId> = head.segments.iter().map(|s| s.id).take(2).collect();
    let out = execute_compaction(&db.c, &compact_segments(&head, &ids).unwrap())
        .await
        .unwrap();
    let mid = db.head().await;
    let merged = mid.segment(out.added.unwrap()).unwrap();
    assert_eq!(merged.zone.min_asserted_at, Some(d("2001-01-01")));
    assert!(merged.zone.has_undated);
    for s in &head.segments[2..] {
        assert_eq!(
            mid.segment(s.id).unwrap().index,
            s.index,
            "non-input sidecars kept"
        );
    }
    assert_same(&before, &snapshot_and_fingerprint(&db, &uris).await);
    assert_passed(&verify(&db.store, &VerifyCheck::ALL).await.unwrap());

    let out = execute_compaction(&db.c, &compact_all(&db.head().await).unwrap())
        .await
        .unwrap();
    let after = db.head().await;
    assert_eq!(after.segments.len(), 1);
    let seg = &after.segments[0];
    assert_eq!(Some(seg.id), out.added);
    assert!(
        seg.patch.is_none(),
        "every override is folded into the sidecars"
    );
    assert_eq!(seg.zone.min_asserted_at, Some(d("1999-12-01")));
    assert!(seg.zone.has_undated);
    assert_same(&before, &snapshot_and_fingerprint(&db, &uris).await);
    let snap = policy_snapshot(&db).await;
    assert_same(&before, &fingerprint(&db.engine, &snap, &uris).await);
    assert_passed(&verify(&db.store, &VerifyCheck::ALL).await.unwrap());

    db.ok(&sec(
        B::new(),
        "a3",
        "/a",
        "Amended again rule a.",
        vst("2025-01-01", None, Some("2025-03-01")),
    ))
    .await;
    let h = db.head().await;
    assert!(h.segment(seg.id).unwrap().patch.is_some());
    let snap = policy_snapshot(&db).await;
    fingerprint(&fresh_engine(&db), &snap, &uris).await;
    assert_passed(&verify(&db.store, &VerifyCheck::ALL).await.unwrap());
}

#[tokio::test(flavor = "multi_thread")]
async fn state_history_pruning_protects_whole_version_keys() {
    let db = db(TT).await;
    let o1 = db
        .ok(&sec(
            sec(
                B::new()
                    .node("/g", "section", json!({}))
                    .node("/h", "section", json!({})),
                "v1",
                "/g",
                "Rule g one.",
                vst("2000-01-01", None, Some("1999-01-01")),
            ),
            "w",
            "/h",
            "Rule h.",
            vst("2000-01-01", None, Some("1999-01-01")),
        ))
        .await;
    let w = vid(&o1, "w");
    let o2 = db
        .ok(&sec(
            B::new(),
            "v2",
            "/g",
            "Rule g two.",
            vst("2010-01-01", None, Some("2009-01-01")),
        ))
        .await;
    let v2 = vid(&o2, "v2");
    db.ok(&B::new()
        .correct(
            "version",
            v2.get(),
            json!({"valid_to": "2014-01-01"}),
            "end was 2014",
        )
        .change("version", w.get(), json!({"tier": "reviewed"})))
        .await;
    db.ok(&B::new()
        .correct(
            "version",
            v2.get(),
            json!({"valid_to": "2013-01-01"}),
            "end was 2013",
        )
        .change("version", v2.get(), json!({"tier": "reviewed"}))
        .change("version", w.get(), json!({"tier": "machine"})))
        .await;
    let o5 = db
        .ok(&sec(
            B::new(),
            "v3",
            "/g",
            "Rule g three.",
            vst("2008-01-01", None, Some("2005-01-01")),
        ))
        .await;
    let v3 = vid(&o5, "v3");
    db.ok(&B::new()
        .correct(
            "version",
            v2.get(),
            json!({"valid_to": "2016-01-01"}),
            "end was 2016",
        )
        .change("version", w.get(), json!({"tier": "reviewed"})))
        .await;
    let head = db.head().await;
    assert_eq!(head.segments.len(), 6);
    let s5 = head.segments[4].clone();
    let snap = policy_snapshot(&db).await;
    assert_eq!(snap.version(v3).unwrap().segment(), Some(s5.id));
    assert_eq!(snap.version(v2).unwrap().states.len(), 4);
    assert!(s5.patch.is_some(), "v3 is overridden by key activity");
    assert_eq!(snap.shadows_for(v3).len(), 1);
    assert_eq!(snap.shadows_for(v3)[0].to, d("2016-01-01"));
    assert_passed(&verify(&db.store, &VerifyCheck::ALL).await.unwrap());

    tokio::time::sleep(std::time::Duration::from_millis(1600)).await;
    let settings = DbSettings {
        state_history: StateHistoryPolicy::Seconds(1),
        ..db.head().await.settings
    };
    db.c.commit_settings(settings).await.unwrap();
    let uris = vec!["/g".to_owned(), "/h".to_owned()];
    let before = snapshot_and_fingerprint(&db, &uris).await;

    let head = db.head().await;
    let inputs: Vec<SegmentId> = head
        .segments
        .iter()
        .map(|s| s.id)
        .filter(|id| *id != s5.id)
        .collect();
    let out = execute_compaction(&db.c, &compact_segments(&head, &inputs).unwrap())
        .await
        .unwrap();
    assert_eq!(out.pruned_state_rows, 2, "{out:?}");
    let after = db.head().await;
    assert_eq!(after.segments.len(), 2);
    let kept = after.segment(s5.id).unwrap();
    assert_eq!(kept.index, s5.index, "S5's sidecars are untouched");
    let snap = policy_snapshot(&db).await;
    assert_eq!(snap.version(v2).unwrap().states.len(), 4);
    assert_eq!(snap.version(w).unwrap().states.len(), 2);
    assert_passed(&verify(&db.store, &VerifyCheck::ALL).await.unwrap());
    assert_same(&before, &snapshot_and_fingerprint(&db, &uris).await);

    let out = execute_compaction(&db.c, &compact_all(&db.head().await).unwrap())
        .await
        .unwrap();
    assert_eq!(out.pruned_state_rows, 2, "{out:?}");
    let snap = policy_snapshot(&db).await;
    assert_eq!(snap.version(v2).unwrap().states.len(), 2);
    assert_passed(&verify(&db.store, &VerifyCheck::ALL).await.unwrap());
    assert_same(&before, &snapshot_and_fingerprint(&db, &uris).await);
}

#[tokio::test(flavor = "multi_thread")]
async fn patch_pressure_counts_shadow_only_overrides() {
    let db = db(TT).await;
    let mut b = B::new();
    for i in 0..10 {
        let n = format!("/n/{i}");
        b = sec(
            b.node(&n, "section", json!({})),
            &format!("o{i}"),
            &n,
            &format!("Original rule {i}."),
            vst("2000-01-01", None, Some("1999-01-01")),
        );
    }
    db.ok(&b).await;
    let mut b = B::new();
    for i in 0..3 {
        b = sec(
            b,
            &format!("a{i}"),
            &format!("/n/{i}"),
            &format!("Amended rule {i}."),
            vst("2004-01-01", None, Some("2005-01-01")),
        );
    }
    db.ok(&b).await;
    let head = db.head().await;
    let s1 = head.segments[0].clone();
    let snap = policy_snapshot(&db).await;
    for (_, e) in snap.versions().filter(|(_, e)| e.segment() == Some(s1.id)) {
        assert!(e.states.iter().all(|st| st.row.tx <= s1.tx_max));
    }
    let p = s1.patch.as_ref().expect("shadow-only patch");
    let bytes = db.store.client().get(&p.path).await.unwrap();
    assert_eq!(PatchSidecar::open(bytes).unwrap().override_count(), 3);

    assert!(select_compaction_plan(&head, &snap, TimestampUs::now()).is_none());
    db.c.commit_settings(head.settings.clone()).await.unwrap();
    let head = db.head().await;
    let plan = select_compaction_plan(&head, &snap, TimestampUs::now()).unwrap();
    assert_eq!(plan.reason, CompactionReason::PatchRatio, "{plan:?}");
    assert_eq!(plan.inputs, vec![s1.id]);
    assert!(plan.detail.contains("3 of 10"), "{}", plan.detail);

    let uris: Vec<String> = (0..10).map(|i| format!("/n/{i}")).collect();
    let before = snapshot_and_fingerprint(&db, &uris).await;
    let out = execute_compaction(&db.c, &plan).await.unwrap();
    let head = db.head().await;
    let rewritten = head.segment(out.added.unwrap()).unwrap();
    assert!(rewritten.patch.is_none(), "the shadows are folded in");
    let snap = policy_snapshot(&db).await;
    assert!(select_compaction_plan(&head, &snap, TimestampUs::now()).is_none());
    assert_same(&before, &snapshot_and_fingerprint(&db, &uris).await);
    assert_passed(&verify(&db.store, &VerifyCheck::ALL).await.unwrap());

    let db = db_with_one_amendment().await;
    db.c.commit_settings(db.head().await.settings.clone())
        .await
        .unwrap();
    let head = db.head().await;
    let snap = policy_snapshot(&db).await;
    assert!(head.segments[0].patch.is_some());
    assert!(select_compaction_plan(&head, &snap, TimestampUs::now()).is_none());
    let mut settings = head.settings.clone();
    settings.compaction.max_patch_ratio_milli = 50;
    db.c.commit_settings(settings).await.unwrap();
    let head = db.head().await;
    let plan = select_compaction_plan(&head, &snap, TimestampUs::now()).unwrap();
    assert_eq!(plan.reason, CompactionReason::PatchRatio, "{plan:?}");
}

async fn db_with_one_amendment() -> Db {
    let db = db(TT).await;
    let mut b = B::new();
    for i in 0..10 {
        let n = format!("/n/{i}");
        b = sec(
            b.node(&n, "section", json!({})),
            &format!("o{i}"),
            &n,
            &format!("Original rule {i}."),
            vst("2000-01-01", None, Some("1999-01-01")),
        );
    }
    db.ok(&b).await;
    db.ok(&sec(
        B::new(),
        "a0",
        "/n/0",
        "Amended rule 0.",
        vst("2004-01-01", None, Some("2005-01-01")),
    ))
    .await;
    db
}

#[tokio::test(flavor = "multi_thread")]
async fn verify_rebuilds_every_sidecar_and_patch_and_detects_tampering() {
    let db = db(TT).await;
    dataset(&db).await;
    let head = db.head().await;
    let sidecars: u64 = head.segments.iter().map(|s| s.index.len() as u64).sum();
    let segments = head.segments.len() as u64;
    let patches = head.segments.iter().filter(|s| s.patch.is_some()).count();
    assert!(patches >= 2, "{patches} patches");
    let r = verify(&db.store, &[VerifyCheck::Rebuild]).await.unwrap();
    assert_passed(&r);
    assert_eq!(
        r.check(VerifyCheck::Rebuild).unwrap().checked,
        sidecars + 3 * segments + 1
    );

    execute_compaction(&db.c, &compact_all(&head).unwrap())
        .await
        .unwrap();
    assert_passed(&verify(&db.store, &VerifyCheck::ALL).await.unwrap());
    let snap = policy_snapshot(&db).await;
    let a = snap.resolve_uri("/a").unwrap();
    let latest = snap.versions_of_node(a).max().unwrap();
    db.ok(&B::new().change("version", latest.get(), json!({"tier": "reviewed"})))
        .await;
    db.ok(&void(
        B::new(),
        "rep",
        "/a",
        "2026-01-01",
        None,
        "2026-01-01",
    ))
    .await;
    let head = db.head().await;
    assert!(head.segments[0].patch.is_some());
    assert_passed(&verify(&db.store, &VerifyCheck::ALL).await.unwrap());

    let target = head.segments[0].patch.clone().unwrap();
    let original = db.store.client().get(&target.path).await.unwrap();
    let mut bytes = original.to_vec();
    let last = bytes.len() - 1;
    bytes[last] ^= 0x01;
    db.store
        .client()
        .put_overwrite(&target.path, Bytes::from(bytes))
        .await
        .unwrap();
    let r = verify(&db.store, &VerifyCheck::ALL).await.unwrap();
    assert!(!r.passed);
    assert!(!r.check(VerifyCheck::Files).unwrap().passed);
    let rb = r.check(VerifyCheck::Rebuild).unwrap();
    assert!(!rb.passed);
    assert!(
        rb.issues
            .iter()
            .any(|i| i.rule == "patch" && i.target.as_deref() == Some(target.path.as_str())),
        "{rb:#?}"
    );
    db.store
        .client()
        .put_overwrite(&target.path, original)
        .await
        .unwrap();
    assert_passed(&verify(&db.store, &VerifyCheck::ALL).await.unwrap());

    let path = layout::manifest_path(head.tx);
    let raw = db.store.client().get(&path).await.unwrap();
    let mut doc: Value = serde_json::from_slice(&raw).unwrap();
    doc["segments"][0]["patch"] = Value::Null;
    db.store
        .client()
        .put_overwrite(&path, Bytes::from(serde_json::to_vec(&doc).unwrap()))
        .await
        .unwrap();
    let r = verify(&db.store, &[VerifyCheck::Chain, VerifyCheck::Rebuild])
        .await
        .unwrap();
    assert!(r.check(VerifyCheck::Chain).unwrap().passed);
    let rb = r.check(VerifyCheck::Rebuild).unwrap();
    assert!(
        rb.issues
            .iter()
            .any(|i| i.rule == "patch" && i.message.contains("has no state patch")),
        "{rb:#?}"
    );
}
