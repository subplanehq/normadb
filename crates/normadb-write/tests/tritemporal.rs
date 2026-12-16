//! Wave 4 of the tritemporal refactor: K8 (`assertion = "required"`), K9
//! (resolution sets), K13–K15, `edge_valid_within` over the effective hull,
//! shadow-only state patch overrides, `version_ended` and `far_versions`.
#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use common::*;
use normadb_pack::DomainPack;
use normadb_sidecar::{PatchOverride, PatchSidecar};
use normadb_types::{
    Assertion, Day, EdgeId, ErrorCode, ShadowRecord, TargetType, VersionId, DAY_MAX,
    FLAG_REVERIFY_NEEDED,
};
use normadb_write::build::SegmentData;
use normadb_write::commit::{rebuild_segment_patch, rows_sidecar, CommitOutcome};
use serde_json::{json, Value};

const IV: ErrorCode = ErrorCode::InvariantViolation;

fn d(s: &str) -> Day {
    Day::parse_iso(s).unwrap()
}

fn a(s: &str) -> Assertion {
    Assertion::known(d(s))
}

/// A verified version state `[from, to)` asserted on `asserted`.
fn vst(from: &str, to: Option<&str>, asserted: Option<&str>) -> Value {
    let mut s = json!({"valid_from": from, "lifecycle": "verified", "tier": "machine"});
    if let Some(t) = to {
        s["valid_to"] = json!(t);
    }
    if let Some(x) = asserted {
        s["asserted_at"] = json!(x);
    }
    json!({ "state": s })
}

/// A void version's extra fields.
fn void(from: &str, asserted: &str) -> Value {
    let mut v = vst(from, None, Some(asserted));
    v["void"] = json!(true);
    v
}

fn vid(o: &CommitOutcome, r: &str) -> VersionId {
    o.assigned.versions[r]
}

fn eid(o: &CommitOutcome, r: &str) -> EdgeId {
    o.assigned.edges[r]
}

fn rec(from: &str, to: Option<&str>, at: &str) -> ShadowRecord {
    ShadowRecord {
        from: d(from),
        to: to.map_or(DAY_MAX, d),
        a: d(at),
    }
}

/// A section with one verified version `[2000-01-01, ∞)` asserted
/// 2000-01-01 (ref `v1`).
async fn section(db: &Db) -> CommitOutcome {
    db.ok(&B::new()
        .node("/s/1", "section", json!({}))
        .version(
            "v1",
            "/s/1",
            "Original text.",
            vst("2000-01-01", None, Some("2000-01-01")),
        )
        .approve("version", "v1"))
        .await
}

/// A verified amendment of `/s/1` from `from`, asserted `asserted`.
fn amendment(r: &str, from: &str, asserted: Option<&str>) -> B {
    B::new()
        .version(r, "/s/1", "Amended text.", vst(from, None, asserted))
        .approve("version", r)
}

/// The override of `v` in the live patch of the segment holding it.
async fn patch_override(db: &Db, v: VersionId) -> Option<PatchOverride> {
    let snap = db.snap().await;
    let seg_id = snap.version(v).unwrap().segment().unwrap();
    let head = db.head().await;
    let seg = head.segment(seg_id).unwrap();
    let p = seg.patch.as_ref()?;
    let bytes = db.store.client().get(&p.path).await.unwrap();
    let patch = PatchSidecar::open(bytes).unwrap();
    let rows = rows_sidecar(&db.store, seg).await.unwrap();
    patch.get(rows.find_version_ord(v).unwrap())
}

/// The patch tx of the segment holding `v`.
async fn patch_tx(db: &Db, v: VersionId) -> Option<normadb_types::Tx> {
    let snap = db.snap().await;
    let seg_id = snap.version(v).unwrap().segment().unwrap();
    db.head()
        .await
        .segment(seg_id)
        .unwrap()
        .patch
        .as_ref()
        .map(|p| p.tx)
}

/// Every live patch equals [`rebuild_segment_patch`] over the head state at
/// the patch's own tx, byte for byte, and every segment without a patch
/// rebuilds to none: the committer rewrote exactly the patches whose
/// content changed.
///
/// The whole database also passes [`validate_database_state`] (K9, K12,
/// K14, K15 and the effective-hull `edge_valid_within` included).
async fn assert_patches_rebuild(db: &Db) {
    let head = db.head().await;
    let snap = db.loaded(&head).await;
    let errors = normadb_write::commit::validate_database_state(&db.store, &head, &db.pack, &snap)
        .await
        .unwrap();
    assert!(errors.is_empty(), "{errors:?}");
    for seg in &head.segments {
        let rows = rows_sidecar(&db.store, seg).await.unwrap();
        match &seg.patch {
            Some(p) => {
                let stored = db.store.client().get(&p.path).await.unwrap();
                let rebuilt =
                    rebuild_segment_patch(&db.pack, head.layout_epoch, &snap, seg, &rows, p.tx)
                        .unwrap()
                        .expect("a patch is rebuilt");
                assert_eq!(&stored[..], &rebuilt[..], "patch of segment {}", seg.id);
            }
            None => {
                let rebuilt =
                    rebuild_segment_patch(&db.pack, head.layout_epoch, &snap, seg, &rows, head.tx)
                        .unwrap();
                assert!(rebuilt.is_none(), "segment {} needs a patch", seg.id);
            }
        }
    }
    assert_shadow_paths_agree(db, &head, &snap).await;
}

/// The fast paths (shadow records read from a snapshot that derives them
/// under the pack's policy) agree with the fallback (recomputed from the
/// primary rows of a snapshot without resolution sets): every version's
/// shadow records, and every segment's rebuilt patch, byte for byte.
async fn assert_shadow_paths_agree(
    db: &Db,
    head: &normadb_store::Manifest,
    snap: &normadb_write::build::DatabaseSnapshot,
) {
    use normadb_write::build::resolution::{is_resolution_member, resolution_member};
    let bare = normadb_write::build::DatabaseSnapshot::load_without_shadows(&db.store, head)
        .await
        .unwrap();
    assert!(!bare.derives_resolution());
    for (v, _) in bare.versions() {
        let Some(key) = bare.version_key(v) else {
            continue;
        };
        let supersedes = bare
            .node(key.node_id)
            .is_none_or(|n| db.pack.supersession(&n.row.kind).unwrap_or(true));
        let members: Vec<_> = if supersedes {
            bare.versions_of_key(key)
                .filter_map(|x| {
                    let e = bare.version(x)?;
                    let st = e.state()?;
                    is_resolution_member(st, bare.version_withdrawn(x))
                        .then(|| resolution_member(e.row().unwrap(), st))
                })
                .collect()
        } else {
            Vec::new()
        };
        let computed = members
            .iter()
            .find(|m| m.version_id == v)
            .map_or_else(Vec::new, |me| {
                normadb_types::compute_member_shadows(me, &members)
            });
        assert_eq!(snap.shadows_for(v), &computed[..], "shadows of {v}");
    }
    for seg in &head.segments {
        let rows = rows_sidecar(&db.store, seg).await.unwrap();
        let tx = seg.patch.as_ref().map_or(head.tx, |p| p.tx);
        let fast =
            rebuild_segment_patch(&db.pack, head.layout_epoch, snap, seg, &rows, tx).unwrap();
        let slow =
            rebuild_segment_patch(&db.pack, head.layout_epoch, &bare, seg, &rows, tx).unwrap();
        assert_eq!(fast, slow, "fallback patch of segment {}", seg.id);
    }
}

/// One commit that touches the resolution sets of several older segments
/// rewrites their patches in parallel, each byte-identical to the
/// single-segment [`rebuild_segment_patch`].
#[tokio::test]
async fn multi_segment_patches_match_single_segment_rebuild() {
    let db = db(KT).await;
    let n = 6;
    for i in 0..n {
        let uri = format!("/s/{i}");
        db.ok(&B::new()
            .node(&uri, "section", json!({}))
            .version(
                "v1",
                &uri,
                "Original text.",
                vst("2000-01-01", None, Some("2000-01-01")),
            )
            .approve("version", "v1"))
            .await;
    }
    let before = db.head().await;
    let mut b = B::new();
    for i in 0..n {
        let r = format!("a{i}");
        b = b
            .version(
                &r,
                &format!("/s/{i}"),
                "Amended text.",
                vst("2010-01-01", None, Some("2009-06-01")),
            )
            .approve("version", &r);
    }
    let o = db.ok(&b).await;
    let head = db.head().await;
    let patched = head
        .segments
        .iter()
        .filter(|s| before.segment(s.id).is_some())
        .filter(|s| s.patch.as_ref().is_some_and(|p| p.tx == o.tx))
        .count();
    assert_eq!(patched, n, "every older section segment is patched");
    assert_patches_rebuild(&db).await;
}

#[tokio::test]
async fn k8_required_assertion_on_new_versions_and_edges() {
    let db = db(KT).await;
    let b = B::new().node("/st/1", "statute", json!({})).version(
        "v",
        "/st/1",
        "Statute text.",
        json!({}),
    );
    let e = assert_rule(db.commit(&b).await, IV, "K8");
    assert!(format!("{e:?}").contains("requires a known asserted_at"));
    db.ok(&B::new().node("/st/1", "statute", json!({})).version(
        "v",
        "/st/1",
        "Statute text.",
        json!({"state": {"valid_from": "2000-01-01", "asserted_at": "2000-01-01", "tier": "machine"}}),
    ))
    .await;

    let cases = B::new()
        .node("/c/1", "case", json!({"date": "2001-01-01"}))
        .node("/c/2", "case", json!({"date": "2002-01-01"}));
    db.ok(&cases).await;
    let undated = B::new().edge("o", "overrules", "/c/2", "/c/1", json!({}));
    assert_rule(db.commit(&undated).await, IV, "K8");
    let dated = B::new().edge(
        "o",
        "overrules",
        "/c/2",
        "/c/1",
        json!({"state": {"valid_from": "2002-01-01", "asserted_at": "2002-01-01", "tier": "machine"}}),
    );
    db.ok(&dated).await;
}

#[tokio::test]
async fn k8_checks_only_changed_assertions_and_skips_rollbacks() {
    let loose = KT.replacen(
        "authority = 70\nassertion = \"required\"",
        "authority = 70\nassertion = \"optional\"",
        1,
    );
    let db = db(&loose).await;
    let o = db
        .ok(&B::new().node("/st/1", "statute", json!({})).version(
            "v",
            "/st/1",
            "Statute text.",
            json!({}),
        ))
        .await;
    let v = vid(&o, "v").get();
    let strict = DomainPack::parse(KT).unwrap();
    db.c.commit_pack_change(&strict, None, None).await.unwrap();
    assert!(strict.is_node_assertion_required("statute"));

    db.ok(&B::new().change("version", v, json!({"flags_set": ["disputed"]})))
        .await;
    let backfill = B::new().change("version", v, json!({"asserted_at": "2001-05-01"}));
    db.ok(&backfill).await;
    let clear = B::new().change_raw(json!({
        "target": {"type": "version", "id": v},
        "set": {"asserted_at": null},
        "correction": "date was wrong"
    }));
    assert_rule(db.commit(&clear).await, IV, "K8");
    db.c.commit_rollback(&[backfill.id()], false, "undo", &alice())
        .await
        .unwrap();
    let snap = db.snap().await;
    let s = snap.version_state(VersionId::new(v).unwrap()).unwrap();
    assert!(s.asserted_at.is_unknown());
}

#[tokio::test]
async fn k9_overlapping_members_need_distinct_known_days() {
    let db = db(KT).await;
    section(&db).await;
    let e = assert_rule(
        db.commit(&amendment("v2", "2010-01-01", Some("2000-01-01")))
            .await,
        IV,
        "K9",
    );
    assert!(format!("{e:?}").contains("same day"), "{e:?}");
    let e = assert_rule(
        db.commit(&amendment("v2", "2010-01-01", None)).await,
        IV,
        "K9",
    );
    assert!(format!("{e:?}").contains("undated"), "{e:?}");
    let o = db
        .ok(&amendment("v2", "2010-01-01", Some("2009-06-01")))
        .await;
    let snap = db.snap().await;
    let v1 = snap
        .versions_of_node(snap.resolve_uri("/s/1").unwrap())
        .find(|v| *v != vid(&o, "v2"))
        .unwrap();
    assert_eq!(
        snap.shadows_for(v1),
        &[rec("2010-01-01", None, "2009-06-01")]
    );
    assert!(snap.shadows_for(vid(&o, "v2")).is_empty());
    db.ok(&B::new().version(
        "p",
        "/s/1",
        "Draft.",
        json!({"state": {"valid_from": "2012-01-01", "tier": "machine"}}),
    ))
    .await;
    assert_patches_rebuild(&db).await;
}

#[tokio::test]
async fn k9_an_erased_member_still_blocks_its_interval_but_a_retracted_one_does_not() {
    let db = db(KT).await;
    section(&db).await;
    let o2 = db
        .ok(&amendment("v2", "2010-01-01", Some("2009-06-01")))
        .await;
    let v2 = vid(&o2, "v2");
    db.c.commit_erase(&[(TargetType::Version, v2.get())], "gdpr", false, &alice())
        .await
        .unwrap();
    assert_rule(
        db.commit(&amendment("v3", "2010-01-01", Some("2009-06-01")))
            .await,
        IV,
        "K9",
    );

    let db = db_with_section_and_amendment().await;
    let (db, v2) = db;
    db.ok(&B::new().change("version", v2.get(), json!({"lifecycle": "retracted"})))
        .await;
    db.ok(&amendment("v3", "2010-01-01", Some("2009-06-01")))
        .await;
}

async fn db_with_section_and_amendment() -> (Db, VersionId) {
    let db = db(KT).await;
    section(&db).await;
    let o2 = db
        .ok(&amendment("v2", "2010-01-01", Some("2009-06-01")))
        .await;
    (db, vid(&o2, "v2"))
}

#[tokio::test]
async fn k9_caps_a_resolution_set_at_4096_members() {
    let db = db(KT).await;
    let mut b = B::new().node("/s/big", "section", json!({}));
    let start = d("2000-01-01");
    for i in 0..4097 {
        let from = start.checked_add_days(i).unwrap();
        let to = from.checked_add_days(1).unwrap();
        b = b.version(
            &format!("v{i}"),
            "/s/big",
            "x",
            json!({"state": {
                "valid_from": from.to_iso_string().unwrap(),
                "valid_to": to.to_iso_string().unwrap(),
                "lifecycle": "verified", "tier": "machine"
            }}),
        );
    }
    let e = assert_rule(db.commit(&b).await, IV, "K9");
    assert!(format!("{e:?}").contains("4096"), "{e:?}");
}

#[tokio::test]
async fn k13_dated_versions_need_a_correction_note() {
    let db = db(KT).await;
    let o = section(&db).await;
    let v1 = vid(&o, "v1").get();
    let moved = B::new().change("version", v1, json!({"valid_to": "2010-01-01"}));
    let e = assert_rule(db.commit(&moved).await, IV, "K13");
    assert!(format!("{e:?}").contains("correction"));
    let redate = B::new().change("version", v1, json!({"asserted_at": "2001-01-01"}));
    assert_rule(db.commit(&redate).await, IV, "K13");
    let blank = B::new().change_raw(json!({
        "target": {"type": "version", "id": v1},
        "set": {"valid_to": "2010-01-01"},
        "correction": "   "
    }));
    assert_rule(db.commit(&blank).await, IV, "K13");
    let fixed = B::new().change_raw(json!({
        "target": {"type": "version", "id": v1},
        "set": {"valid_to": "2010-01-01"},
        "correction": "typo in the consolidation"
    }));
    let c = db.ok(&fixed).await;
    let rows = db.changes(c.tx).await;
    assert!(rows
        .iter()
        .any(|r| r.op == "correct" && r.entity == "version" && r.id == v1));
    let flag = db
        .ok(&B::new().change("version", v1, json!({"flags_set": ["disputed"]})))
        .await;
    let rows = db.changes(flag.tx).await;
    assert!(rows.iter().any(|r| r.op == "state" && r.id == v1));
    assert!(!rows.iter().any(|r| r.op == "correct"));
}

#[tokio::test]
async fn k13_is_skipped_on_rollback() {
    let db = db(KT).await;
    let o = section(&db).await;
    let v1 = vid(&o, "v1");
    let fixed = B::new().change_raw(json!({
        "target": {"type": "version", "id": v1.get()},
        "set": {"valid_to": "2010-01-01"},
        "correction": "consolidation error"
    }));
    db.ok(&fixed).await;
    let rb =
        db.c.commit_rollback(&[fixed.id()], false, "undo", &alice())
            .await
            .unwrap();
    let snap = db.snap().await;
    let s = snap.version_state(v1).unwrap();
    assert_eq!(s.valid_to, DAY_MAX);
    assert_eq!(s.asserted_at, a("2000-01-01"));
    assert_eq!(s.correction, None);
    let rows = db.changes(rb.tx).await;
    assert!(rows
        .iter()
        .any(|r| r.op == "state" && r.entity == "version" && r.id == v1.get()));
}

#[tokio::test]
async fn k13_undated_items_change_freely() {
    let db = db(KT).await;
    let o = db
        .ok(&B::new()
            .node("/s/1", "section", json!({}))
            .version("v", "/s/1", "Text.", vst("2000-01-01", None, None))
            .approve("version", "v"))
        .await;
    let v = vid(&o, "v").get();
    db.ok(&B::new().change("version", v, json!({"valid_to": "2010-01-01"})))
        .await;
    let c = db
        .ok(&B::new().change("version", v, json!({"asserted_at": "2001-01-01"})))
        .await;
    let rows = db.changes(c.tx).await;
    assert!(rows.iter().any(|r| r.op == "state" && r.id == v));
}

/// Two sections and a dated, open `refines` edge between them.
async fn dated_edge(db: &Db) -> EdgeId {
    let o = db
        .ok(&B::new()
            .node("/s/1", "section", json!({}))
            .node("/s/2", "section", json!({}))
            .version("v1", "/s/1", "One.", json!({}))
            .version("v2", "/s/2", "Two.", json!({}))
            .edge(
                "e",
                "refines",
                "/s/1",
                "/s/2",
                json!({"state": {"valid_from": "2000-01-01", "asserted_at": "2000-01-01", "tier": "machine"}}),
            ))
        .await;
    eid(&o, "e")
}

#[tokio::test]
async fn k13_an_open_edge_may_be_closed_once_without_a_note() {
    let db = db(KT).await;
    let e = dated_edge(&db).await;
    let id = e.get();
    assert_rule(
        db.commit(&B::new().change("edge", id, json!({"valid_to": "2010-01-01"})))
            .await,
        IV,
        "K13",
    );
    let close = B::new().change(
        "edge",
        id,
        json!({"valid_to": "2010-01-01", "end_asserted_at": "2010-02-01"}),
    );
    let c = db.ok(&close).await;
    let rows = db.changes(c.tx).await;
    assert!(rows.iter().any(|r| r.op == "state" && r.id == id));
    let again = B::new().change("edge", id, json!({"valid_to": "2011-01-01"}));
    assert_rule(db.commit(&again).await, IV, "K13");
    let noted = B::new().change_raw(json!({
        "target": {"type": "edge", "id": id},
        "set": {"valid_to": "2011-01-01"},
        "correction": "the end was misreported"
    }));
    let c = db.ok(&noted).await;
    let rows = db.changes(c.tx).await;
    assert!(rows
        .iter()
        .any(|r| r.op == "correct" && r.entity == "edge" && r.id == id));
    let snap = db.snap().await;
    let s = snap.edge_state(e).unwrap();
    assert_eq!(s.valid_to, d("2011-01-01"));
    assert_eq!(s.end_asserted_at, a("2010-02-01"));
}

#[tokio::test]
async fn k14_end_asserted_at_is_absent_while_open_and_not_before_asserted_at() {
    let db = db(KT).await;
    let b = B::new()
        .node("/s/1", "section", json!({}))
        .node("/s/2", "section", json!({}))
        .version("v1", "/s/1", "One.", json!({}))
        .version("v2", "/s/2", "Two.", json!({}))
        .edge(
            "e",
            "refines",
            "/s/1",
            "/s/2",
            json!({"state": {"valid_from": "2000-01-01", "valid_to": "2010-01-01",
                             "asserted_at": "2000-01-01", "end_asserted_at": "2010-01-01",
                             "tier": "machine"}}),
        );
    let req = db
        .tampered(&b, |d: &mut SegmentData| {
            d.edge_state[0].valid_to = DAY_MAX;
        })
        .await;
    assert_rule(db.c.commit_request(req).await, IV, "K14");
    let req = db
        .tampered(&b, |d: &mut SegmentData| {
            d.edge_state[0].end_asserted_at = a("1999-01-01");
        })
        .await;
    assert_rule(db.c.commit_request(req).await, IV, "K14");
    db.ok(&b).await;
}

#[tokio::test]
async fn k15_void_versions_have_no_content_and_need_supersession() {
    let db = db(KT).await;
    section(&db).await;
    let b = B::new().version("r", "/s/1", "Some text.", void("2010-01-01", "2009-06-01"));
    let e = assert_rule(db.commit(&b).await, IV, "K15");
    assert!(format!("{e:?}").contains("text_len"), "{e:?}");
    let b = B::new()
        .node("/c/1", "case", json!({"date": "2001-01-01"}))
        .version("r", "/c/1", "", void("2010-01-01", "2009-06-01"));
    let e = assert_rule(db.commit(&b).await, IV, "K15");
    assert!(format!("{e:?}").contains("supersession = false"), "{e:?}");
    let b = B::new()
        .version("r", "/s/1", "", void("2010-01-01", "2009-06-01"))
        .approve("version", "r");
    let req = db
        .tampered(&b, |d: &mut SegmentData| {
            let v = d.versions[0].version_id;
            d.passages.push(normadb_canonical::PassageRow {
                version_id: v,
                seq: 0,
                byte_start: 0,
                byte_len: 0,
            });
        })
        .await;
    assert_rule(db.c.commit_request(req).await, IV, "K15");
    db.ok(&b).await;
}

#[tokio::test]
async fn k15_a_void_claim_is_exempt_from_k12() {
    let db = db(KT).await;
    let claim =
        B::new()
            .node("/h/1", "holding", json!({}))
            .version("h", "/h/1", "A holding.", json!({}));
    assert_rule(db.commit(&claim).await, IV, "K12");
    let voided = B::new().node("/h/1", "holding", json!({})).version(
        "h",
        "/h/1",
        "",
        json!({"void": true, "state": {"valid_from": "2000-01-01", "asserted_at": "2000-01-01", "tier": "machine"}}),
    );
    db.ok(&voided).await;
    let head = db.head().await;
    let snap = db.loaded(&head).await;
    let errors = normadb_write::commit::validate_database_state(&db.store, &head, &db.pack, &snap)
        .await
        .unwrap();
    assert!(errors.is_empty(), "{errors:?}");
}

#[tokio::test]
async fn edge_valid_within_uses_the_effective_hull() {
    let db = db(KT).await;
    section(&db).await;
    db.ok(&B::new()
        .version("r", "/s/1", "", void("2010-01-01", "2009-06-01"))
        .approve("version", "r"))
        .await;
    db.ok(&B::new().node("/c/1", "case", json!({"date": "2005-01-01"})))
        .await;
    let cite = |to: Option<&str>| {
        let mut st =
            json!({"valid_from": "2005-01-01", "lifecycle": "verified", "tier": "machine"});
        if let Some(t) = to {
            st["valid_to"] = json!(t);
        }
        B::new()
            .edge("c", "cites", "/c/1", "/s/1", json!({ "state": st }))
            .approve("edge", "c")
    };
    let e = assert_rule(db.commit(&cite(None)).await, IV, "edge_valid_within");
    assert!(format!("{e:?}").contains("2010-01-01"), "{e:?}");
    db.ok(&cite(Some("2009-01-01"))).await;
    assert_patches_rebuild(&db).await;
}

#[tokio::test]
async fn an_amendment_writes_a_shadow_only_override_for_its_predecessor() {
    let db = db(KT).await;
    let o1 = section(&db).await;
    let v1 = vid(&o1, "v1");
    assert!(patch_override(&db, v1).await.is_none());
    db.ok(&amendment("v2", "2010-01-01", Some("2009-06-01")))
        .await;
    let ov = patch_override(&db, v1).await.expect("an override of v1");
    assert_eq!(ov.state.valid_to, DAY_MAX);
    assert_eq!(ov.state.asserted_at, a("2000-01-01"));
    assert!(!ov.state.gone);
    assert_eq!(ov.shadows, vec![rec("2010-01-01", None, "2009-06-01")]);
    assert_patches_rebuild(&db).await;
}

#[tokio::test]
async fn repeal_and_reenactment_update_every_shadow_list() {
    let db = db(KT).await;
    let o1 = section(&db).await;
    let v1 = vid(&o1, "v1");
    let o2 = db
        .ok(&amendment("v2", "2010-01-01", Some("2009-06-01")))
        .await;
    let v2 = vid(&o2, "v2");
    let o3 = db
        .ok(&B::new()
            .version("r", "/s/1", "", void("2015-01-01", "2014-06-01"))
            .approve("version", "r"))
        .await;
    let r = vid(&o3, "r");
    let o4 = db
        .ok(&amendment("v4", "2020-01-01", Some("2019-06-01")))
        .await;
    let v4 = vid(&o4, "v4");
    let snap = db.snap().await;
    assert_eq!(
        snap.shadows_for(v1),
        &[rec("2010-01-01", None, "2009-06-01")]
    );
    assert_eq!(
        snap.shadows_for(v2),
        &[rec("2015-01-01", None, "2014-06-01")]
    );
    assert_eq!(
        snap.shadows_for(r),
        &[rec("2020-01-01", None, "2019-06-01")]
    );
    assert!(snap.shadows_for(v4).is_empty());
    assert_eq!(
        patch_override(&db, v2).await.unwrap().shadows,
        vec![rec("2015-01-01", None, "2014-06-01")]
    );
    assert_eq!(
        patch_override(&db, r).await.unwrap().shadows,
        vec![rec("2020-01-01", None, "2019-06-01")]
    );
    assert_patches_rebuild(&db).await;
}

#[tokio::test]
async fn rollback_restores_the_predecessor_but_erasure_does_not() {
    let db = db(KT).await;
    let o1 = section(&db).await;
    let v1 = vid(&o1, "v1");
    let b2 = amendment("v2", "2010-01-01", Some("2009-06-01"));
    let o2 = db.ok(&b2).await;
    let v2 = vid(&o2, "v2");
    db.c.commit_rollback(&[b2.id()], false, "undo", &alice())
        .await
        .unwrap();
    let ov = patch_override(&db, v1).await.expect("an override of v1");
    assert!(ov.shadows.is_empty(), "the predecessor is effective again");
    let ov2 = patch_override(&db, v2).await.expect("an override of v2");
    assert!(ov2.state.gone);
    assert!(ov2.shadows.is_empty());
    assert!(db.snap().await.shadows_for(v1).is_empty());
    assert_patches_rebuild(&db).await;

    let db = db_erasure_case().await;
    let (db, v1, v2) = db;
    let before = patch_tx(&db, v1).await;
    db.c.commit_erase(&[(TargetType::Version, v2.get())], "gdpr", false, &alice())
        .await
        .unwrap();
    assert_eq!(patch_tx(&db, v1).await, before, "sibling patch untouched");
    let ov = patch_override(&db, v1).await.unwrap();
    assert_eq!(ov.shadows, vec![rec("2010-01-01", None, "2009-06-01")]);
    let ov2 = patch_override(&db, v2).await.expect("an override of v2");
    assert!(ov2.state.gone);
    assert!(ov2.shadows.is_empty());
    assert_eq!(
        db.snap().await.shadows_for(v1),
        &[rec("2010-01-01", None, "2009-06-01")]
    );
    assert_patches_rebuild(&db).await;
}

async fn db_erasure_case() -> (Db, VersionId, VersionId) {
    let db = db(KT).await;
    let o1 = section(&db).await;
    let o2 = db
        .ok(&amendment("v2", "2010-01-01", Some("2009-06-01")))
        .await;
    db.ok(&B::new().node("/s/other", "section", json!({})))
        .await;
    (db, vid(&o1, "v1"), vid(&o2, "v2"))
}

#[tokio::test]
async fn retraction_restores_the_predecessor() {
    let (db, v2) = db_with_section_and_amendment().await;
    let snap = db.snap().await;
    let v1 = snap
        .versions_of_node(snap.resolve_uri("/s/1").unwrap())
        .find(|v| *v != v2)
        .unwrap();
    db.ok(&B::new().change("version", v2.get(), json!({"lifecycle": "retracted"})))
        .await;
    let ov = patch_override(&db, v1).await.unwrap();
    assert!(ov.shadows.is_empty());
    assert!(db.snap().await.shadows_for(v1).is_empty());
    assert_patches_rebuild(&db).await;
}

/// `/s/1` (one verified version asserted 2000) with two rules implementing
/// it (edges `e0`, `e1`).
async fn section_with_two_rules(db: &Db) -> CommitOutcome {
    let mut b = B::new()
        .node("/s/1", "section", json!({}))
        .version(
            "v1",
            "/s/1",
            "Original.",
            vst("2000-01-01", None, Some("2000-01-01")),
        )
        .approve("version", "v1");
    for i in 0..2 {
        let uri = format!("/r/{i}");
        b = b
            .node(&uri, "rule", json!({}))
            .version(&format!("r{i}"), &uri, "Rule text.", json!({}))
            .edge(&format!("e{i}"), "implements", &uri, "/s/1", json!({}));
    }
    db.ok(&b).await
}

#[tokio::test]
async fn version_ended_fires_when_a_later_version_supersedes() {
    let db = db(KT).await;
    let o = section_with_two_rules(&db).await;
    let c = db
        .ok(&amendment("v2", "2010-01-01", Some("2009-06-01")))
        .await;
    assert_eq!(c.triggered, 2);
    let mask = db.pack.flag_mask("disputed").unwrap();
    let snap = db.snap().await;
    for r in ["e0", "e1"] {
        assert!(snap.edge_state(eid(&o, r)).unwrap().flags.contains(mask));
    }
}

#[tokio::test]
async fn superseding_a_void_version_does_not_fire_version_ended() {
    let db = db(KT).await;
    section_with_two_rules(&db).await;
    let c = db
        .ok(&B::new()
            .version("r", "/s/1", "", void("2010-01-01", "2009-06-01"))
            .approve("version", "r"))
        .await;
    assert_eq!(c.triggered, 2);
    let snap = db.snap().await;
    let mut clear = B::new();
    for (e, _) in snap.edges() {
        clear = clear.change("edge", e.get(), json!({"flags_clear": ["disputed"]}));
    }
    db.ok(&clear).await;
    let c = db
        .ok(&amendment("v3", "2015-01-01", Some("2014-06-01")))
        .await;
    assert_eq!(c.triggered, 0);
}

#[tokio::test]
async fn far_versions_always_targets_versions_still_effective_at_the_end() {
    let db = db(KT).await;
    let o = db
        .ok(&B::new()
            .node("/s/1", "section", json!({}))
            .version("s", "/s/1", "Section.", vst("2000-01-01", None, None))
            .approve("version", "s")
            .node("/r/1", "rule", json!({}))
            .version(
                "old",
                "/r/1",
                "Old rule.",
                vst("2000-01-01", None, Some("2000-01-01")),
            )
            .approve("version", "old")
            .version(
                "new",
                "/r/1",
                "New rule.",
                vst("2010-01-01", None, Some("2009-06-01")),
            )
            .approve("version", "new")
            .edge("c", "cites", "/r/1", "/s/1", json!({})))
        .await;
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
        .version_state(vid(&o, "new"))
        .unwrap()
        .flags
        .contains(FLAG_REVERIFY_NEEDED));
    assert!(!snap
        .version_state(vid(&o, "old"))
        .unwrap()
        .flags
        .contains(FLAG_REVERIFY_NEEDED));
}
