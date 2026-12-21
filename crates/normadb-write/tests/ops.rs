//! State patches, rollback, erasure, pack changes and compaction.
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use std::collections::BTreeMap;

use common::*;
use normadb_pack::DomainPack;
use normadb_sidecar::{PatchSidecar, RowsSidecar};
use normadb_store::{layout, SegmentEntry};
use normadb_types::{BatchId, CommitKind, ErrorCode, Lifecycle, SegmentId, TargetType, VersionId};
use normadb_write::build::{
    build_all_sidecars, load_segment_data, sort_segment_data, write_segment_to_store,
    DatabaseSnapshot, LoadScope, ReservationRequest, SegmentData, SidecarBuildContext,
};
use normadb_write::commit::LexicalStatsDelta;
use serde_json::json;

async fn patch_of(db: &Db, seg: &SegmentEntry) -> Option<PatchSidecar> {
    let p = seg.patch.as_ref()?;
    let bytes = db.store.client().get(&p.path).await.unwrap();
    Some(PatchSidecar::open(bytes).unwrap())
}

async fn rows_of(db: &Db, seg: &SegmentEntry) -> RowsSidecar {
    let f = seg.index.iter().find(|f| f.name == "rows").unwrap();
    let bytes = db.store.client().get(&f.path).await.unwrap();
    RowsSidecar::open(bytes).unwrap()
}

async fn three_sections(db: &Db) -> normadb_write::commit::CommitOutcome {
    db.ok(&B::new()
        .node("/s/1", "section", json!({}))
        .node("/s/2", "section", json!({}))
        .node("/r/1", "rule", json!({}))
        .version("v1", "/s/1", "One.", json!({}))
        .version("v2", "/s/2", "Two.", json!({}))
        .version("r", "/r/1", "Rule.", json!({}))
        .edge("e", "implements", "/r/1", "/s/1", json!({})))
        .await
}

fn v(o: &normadb_write::commit::CommitOutcome, r: &str) -> u64 {
    o.assigned.versions[r].get()
}

#[tokio::test]
async fn state_patches_accumulate() {
    let db = db(KT).await;
    let o = three_sections(&db).await;
    let seg_id = o.segments[0];
    let mask = db.pack.flag_mask("disputed").unwrap();

    let c1 = db
        .ok(&B::new().change("version", v(&o, "v1"), json!({"flags_set": ["disputed"]})))
        .await;
    let head = db.head().await;
    let seg = head.segment(seg_id).unwrap().clone();
    let p = seg.patch.as_ref().expect("patch after the first change");
    assert_eq!(p.tx, c1.tx);
    assert_eq!(p.path, layout::patch_path(seg_id, c1.tx));
    let patch = patch_of(&db, &seg).await.unwrap();
    assert_eq!(patch.tx(), c1.tx);
    assert_eq!(patch.override_count(), 1);
    let rows = rows_of(&db, &seg).await;
    let ord1 = rows
        .find_version_ord(VersionId::new(v(&o, "v1")).unwrap())
        .unwrap();
    let ord2 = rows
        .find_version_ord(VersionId::new(v(&o, "v2")).unwrap())
        .unwrap();
    assert_eq!(patch.get_override(ord1).unwrap().flags & mask, mask);

    let c2 = db
        .ok(&B::new().change("version", v(&o, "v2"), json!({"valid_to": "2020-01-01"})))
        .await;
    let head = db.head().await;
    let seg = head.segment(seg_id).unwrap().clone();
    assert_eq!(
        seg.patch.as_ref().unwrap().path,
        layout::patch_path(seg_id, c2.tx)
    );
    let patch = patch_of(&db, &seg).await.unwrap();
    assert_eq!(patch.override_count(), 2);
    assert_eq!(patch.get_override(ord1).unwrap().flags & mask, mask);
    let o2 = patch.get_override(ord2).unwrap();
    assert_eq!(o2.valid_to.to_string(), "2020-01-01");
    assert!(!o2.gone);

    let e = o.assigned.edges["e"];
    db.ok(&B::new().change("edge", e.get(), json!({"flags_set": ["disputed"]})))
        .await;
    let head = db.head().await;
    let seg = head.segment(seg_id).unwrap().clone();
    let patch = patch_of(&db, &seg).await.unwrap();
    let eord = rows.find_edge_ord(e).unwrap();
    assert!(patch.is_edge_tombstoned(eord));
    assert_eq!(patch.override_count(), 2);

    let other = db
        .ok(&B::new()
            .node("/s/9", "section", json!({}))
            .version("x", "/s/9", "Nine.", json!({})))
        .await;
    let head2 = db.head().await;
    assert_eq!(
        head2.segment(seg_id).unwrap().patch,
        head.segment(seg_id).unwrap().patch
    );
    assert!(head2.segment(other.segments[0]).unwrap().patch.is_none());
}

#[tokio::test]
async fn rollback_restores_and_withdraws() {
    let db = db(KT).await;
    let a = B::new()
        .node("/s/1", "section", json!({}))
        .version("v", "/s/1", "One.", json!({}));
    let oa = db.ok(&a).await;
    let vid = VersionId::new(v(&oa, "v")).unwrap();
    let b = B::new().change(
        "version",
        vid.get(),
        json!({"flags_set": ["disputed"], "valid_to": "2030-01-01"}),
    );
    db.ok(&b).await;
    let before = db.snap().await.version_state(vid).unwrap().clone();
    assert_eq!(before.valid_to.to_string(), "2030-01-01");

    let rb =
        db.c.commit_rollback(&[b.id()], false, "bad batch", &alice())
            .await
            .unwrap();
    assert_eq!(rb.kind, CommitKind::Rollback);
    let snap = db.snap().await;
    let s = snap.version_state(vid).unwrap();
    assert_eq!(s.tx, rb.tx);
    assert_eq!(s.flags.bits(), 0);
    assert_eq!(s.valid_to, normadb_types::DAY_MAX);
    assert!(snap.is_withdrawn(b.id().as_str()));
    let w = snap.withdrawal(b.id().as_str()).unwrap();
    assert_eq!(
        (w.reason.as_str(), w.purge, w.principal.as_str()),
        ("bad batch", false, "alice")
    );
    let head = db.head().await;
    assert_eq!(head.summary.extra["withdrawn"][0], b.id().as_str());
    let rows = db.changes(rb.tx).await;
    assert!(rows.iter().any(|r| r.op == "state"
        && r.entity == "version"
        && r.id == vid.get()
        && r.cause == "rollback"));
    assert!(
        rows.iter()
            .any(|r| r.op == "withdraw" && r.cause == "rollback")
            || rows.iter().all(|r| r.op != "add")
    );

    let ra =
        db.c.commit_rollback(&[a.id()], true, "wrong source", &alice())
            .await
            .unwrap();
    let snap = db.snap().await;
    assert!(snap.is_withdrawn(a.id().as_str()));
    assert!(snap.withdrawal(a.id().as_str()).unwrap().purge);
    let rows = db.changes(ra.tx).await;
    assert!(rows
        .iter()
        .any(|r| r.op == "withdraw" && r.entity == "version" && r.id == vid.get()));
    assert!(rows
        .iter()
        .any(|r| r.op == "withdraw" && r.entity == "node" && r.uri.as_deref() == Some("/s/1")));

    let e =
        db.c.commit_rollback(&[a.id()], false, "again", &alice())
            .await
            .unwrap_err();
    assert_eq!(e.code(), ErrorCode::InvalidRequest);
    let e =
        db.c.commit_rollback(&[BatchId::generate()], false, "?", &alice())
            .await
            .unwrap_err();
    assert_eq!(e.code(), ErrorCode::NotFound);
}

#[tokio::test]
async fn rollback_conflicts_with_later_batches() {
    let db = db(KT).await;
    let a = B::new()
        .node("/s/1", "section", json!({}))
        .version("v", "/s/1", "One.", json!({}));
    let oa = db.ok(&a).await;
    let vid = v(&oa, "v");
    let b = B::new().change("version", vid, json!({"flags_set": ["disputed"]}));
    db.ok(&b).await;
    let c = B::new().change("version", vid, json!({"valid_to": "2030-01-01"}));
    db.ok(&c).await;

    let head = db.head().await.tx;
    assert_rule(
        db.c.commit_rollback(&[b.id()], false, "x", &alice()).await,
        ErrorCode::Conflict,
        "rollback_conflict",
    );
    assert_rule(
        db.c.commit_rollback(&[a.id()], false, "x", &alice()).await,
        ErrorCode::Conflict,
        "rollback_conflict",
    );
    assert_eq!(db.head().await.tx, head, "nothing committed");
    db.c.commit_rollback(&[b.id(), c.id()], false, "x", &alice())
        .await
        .unwrap();
    let s = db
        .snap()
        .await
        .version_state(VersionId::new(vid).unwrap())
        .unwrap()
        .clone();
    assert_eq!(s.flags.bits(), 0);
    assert_eq!(s.valid_to, normadb_types::DAY_MAX);
}

#[tokio::test]
async fn erase_is_immediately_gone_in_the_patch() {
    let db = db(KT).await;
    let text = "Rule mentioning a section.";
    let o = db
        .ok(&B::new()
            .node("/s/1", "section", json!({}))
            .node("/r/1", "rule", json!({}))
            .version("s", "/s/1", "Section.", json!({}))
            .version("r", "/r/1", text, json!({}))
            .mention(json!({
                "ref": "m", "version": {"ref": "r"}, "byte_start": 18, "byte_len": 7,
                "surface": "section", "source": source("https://example.org/r")
            })))
        .await;
    let r = VersionId::new(v(&o, "r")).unwrap();
    let m = o.assigned.mentions["m"].get();

    let e =
        db.c.commit_erase(&[(TargetType::Version, r.get())], "x", true, &bob())
            .await
            .unwrap_err();
    assert_eq!(e.code(), ErrorCode::Forbidden);

    let er =
        db.c.commit_erase(
            &[(TargetType::Version, r.get())],
            "court order",
            true,
            &alice(),
        )
        .await
        .unwrap();
    assert_eq!(er.kind, CommitKind::Erase);
    let head = db.head().await;
    let imm = head.summary.extra["immediate_erasures"].as_array().unwrap();
    assert!(imm
        .iter()
        .any(|x| x["type"] == "version" && x["id"] == r.get()));
    assert!(
        imm.iter().any(|x| x["type"] == "mention" && x["id"] == m),
        "anchored mentions go too"
    );

    let snap = db.snap().await;
    assert!(snap.is_erased(TargetType::Version, r.get()));
    assert!(snap.is_erased(TargetType::Mention, m));
    assert!(!snap.is_erased(TargetType::Version, v(&o, "s")));

    let seg = head.segment(o.segments[0]).unwrap().clone();
    assert_eq!(seg.patch.as_ref().unwrap().tx, er.tx);
    let patch = patch_of(&db, &seg).await.unwrap();
    let rows = rows_of(&db, &seg).await;
    let ord = rows.find_version_ord(r).unwrap();
    assert!(patch.get_override(ord).unwrap().gone);

    let log = db.changes(er.tx).await;
    assert!(log
        .iter()
        .any(|c| c.op == "erase" && c.entity == "version" && c.id == r.get()));
    assert!(log
        .iter()
        .any(|c| c.op == "erase" && c.entity == "mention" && c.id == m));

    let e =
        db.c.commit_erase(&[(TargetType::Version, r.get())], "x", false, &alice())
            .await
            .unwrap_err();
    assert_eq!(e.code(), ErrorCode::InvalidRequest);
}

#[tokio::test]
async fn erase_through_a_batch_reports_immediate_erasures() {
    let db = db(KT).await;
    let o = three_sections(&db).await;
    let c = db.ok(&B::new().erase("version", v(&o, "v2"), true)).await;
    let head = db.head().await;
    assert_eq!(head.tx, c.tx);
    assert_eq!(
        head.summary.extra["immediate_erasures"][0]["id"],
        v(&o, "v2")
    );
    let seg = head.segment(o.segments[0]).unwrap().clone();
    let rows = rows_of(&db, &seg).await;
    let ord = rows
        .find_version_ord(VersionId::new(v(&o, "v2")).unwrap())
        .unwrap();
    assert!(
        patch_of(&db, &seg)
            .await
            .unwrap()
            .get_override(ord)
            .unwrap()
            .gone
    );
}

fn variant(edit: impl Fn(&str) -> String) -> DomainPack {
    DomainPack::parse(&edit(KT)).unwrap()
}

#[tokio::test]
async fn online_and_forbidden_pack_changes() {
    let db = db(KT).await;
    three_sections(&db).await;
    let online = variant(|s| {
        s.replace("Committer test pack", "Committer test pack, v2")
            .replace("1.0.0", "1.1.0")
    });
    let before = db.head().await;
    let (m, _) = db.c.commit_pack_change(&online, None, None).await.unwrap();
    assert_eq!(m.kind, CommitKind::Pack);
    assert_eq!(m.pack.sha256, online.hash());
    assert_eq!(m.pack.version, "1.1.0");
    assert_eq!(m.layout_epoch, before.layout_epoch);
    assert_eq!(
        db.store.read_pack(&m.pack).await.unwrap().hash(),
        online.hash()
    );
    assert!(!db.has_changes(m.tx).await);

    let forbidden = variant(|s| s.replace("id = \"kt\"", "id = \"kt2\""));
    let e =
        db.c.commit_pack_change(&forbidden, None, None)
            .await
            .unwrap_err();
    assert_eq!(e.code(), ErrorCode::PackChangeForbidden);

    let b = B::new()
        .node("/s/7", "section", json!({}))
        .version("x", "/s/7", "Seven.", json!({}));
    let req = db.tampered(&b, |_| {}).await;
    db.c.commit_pack_change(&variant(|s| s.replace("1.0.0", "1.2.0")), None, None)
        .await
        .unwrap();
    let e = db.c.commit_request(req).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::Conflict);
    assert!(normadb_write::commit::is_retryable_conflict(&e));
}

/// Rebuilds every live segment's sidecars for `pack` at `epoch`.
async fn rebuild_all(
    db: &Db,
    pack: &DomainPack,
    epoch: normadb_types::LayoutEpoch,
) -> Vec<SegmentEntry> {
    let head = db.head().await;
    let mut all: Vec<(SegmentId, SegmentData)> = Vec::new();
    for s in &head.segments {
        all.push((
            s.id,
            load_segment_data(&db.store, s, LoadScope::All)
                .await
                .unwrap(),
        ));
    }
    let mut out = Vec::new();
    for (i, s) in head.segments.iter().enumerate() {
        let others = DatabaseSnapshot::from_segments(
            Some(head.tx),
            head.segments
                .iter()
                .zip(&all)
                .filter(|(o, _)| o.tx_max < s.tx_max)
                .map(|(_, (id, d))| (*id, d)),
        );
        let mut data = all[i].1.clone();
        let ctx = SidecarBuildContext::derive(&data, &others).unwrap();
        sort_segment_data(&mut data, &ctx.valid_from_map()).unwrap();
        let sc = build_all_sidecars(&data, &ctx, pack, epoch, s.id).unwrap();
        out.push(
            write_segment_to_store(
                &db.store, head.db_id, s.level, s.tx_min, s.tx_max, s.id, epoch, &data, &sc, pack,
            )
            .await
            .unwrap(),
        );
    }
    out
}

#[tokio::test]
async fn layout_pack_change_swaps_sidecars_and_bumps_the_epoch() {
    let db = db(KT).await;
    let o = three_sections(&db).await;
    db.ok(&B::new().change("version", v(&o, "v1"), json!({"flags_set": ["disputed"]})))
        .await;
    let layout_pack = variant(|s| {
        s.replace(
            "name = \"rule\"\nclass = \"authority\"\nauthority = 40",
            "name = \"rule\"\nclass = \"authority\"\nauthority = 45",
        )
    });
    assert!(matches!(
        normadb_pack::classify_pack_change(&db.pack, &layout_pack).unwrap(),
        normadb_pack::PackChangeResult::Layout { .. }
    ));
    let e =
        db.c.commit_pack_change(&layout_pack, None, None)
            .await
            .unwrap_err();
    assert_eq!(e.code(), ErrorCode::InvalidRequest);

    let before = db.head().await;
    let next_epoch = before.layout_epoch.checked_next().unwrap();
    let rebuilt = rebuild_all(&db, &layout_pack, next_epoch).await;
    let (m, _) =
        db.c.commit_pack_change(&layout_pack, Some(rebuilt.clone()), Some(BTreeMap::new()))
            .await
            .unwrap();
    assert_eq!(m.layout_epoch, next_epoch);
    assert_eq!(m.pack.sha256, layout_pack.hash());
    assert!(m.lexical_stats.is_empty());
    for (s, r) in m.segments.iter().zip(&rebuilt) {
        assert_eq!(s.index, r.index);
    }
    let seg = m.segment(o.segments[0]).unwrap();
    assert_eq!(seg.patch.as_ref().unwrap().tx, m.tx);
    assert_eq!(patch_of(&db, seg).await.unwrap().override_count(), 1);

    db.ok(&B::new()
        .node("/s/8", "section", json!({}))
        .version("x", "/s/8", "Eight.", json!({})))
        .await;
}

#[tokio::test]
async fn compaction_swaps_segments() {
    let db = db(KT).await;
    let o1 = db
        .ok(&B::new()
            .node("/s/1", "section", json!({}))
            .version("a", "/s/1", "One.", json!({})))
        .await;
    let o2 = db
        .ok(&B::new()
            .node("/s/2", "section", json!({}))
            .version("b", "/s/2", "Two.", json!({})))
        .await;
    let head = db.head().await;
    let s1 = head.segment(o1.segments[0]).unwrap().clone();
    let s2 = head.segment(o2.segments[0]).unwrap().clone();

    let r =
        db.c.reserve_ids(ReservationRequest {
            node_id: 0,
            version_id: 0,
            edge_id: 0,
            mention_id: 0,
            review_id: 0,
            acl_set_id: 0,
            segment_id: 1,
        })
        .await
        .unwrap();
    let id = SegmentId::new(r.segment_id.start).unwrap();
    let mut merged = load_segment_data(&db.store, &s1, LoadScope::All)
        .await
        .unwrap();
    let d2 = load_segment_data(&db.store, &s2, LoadScope::All)
        .await
        .unwrap();
    merged.nodes.extend(d2.nodes);
    merged.versions.extend(d2.versions);
    merged.text_blocks.extend(d2.text_blocks);
    merged.version_state.extend(d2.version_state);
    merged.acl_sets.extend(d2.acl_sets);
    merged.passages.extend(d2.passages);
    let empty = DatabaseSnapshot::from_segments(None, std::iter::empty());
    let ctx = SidecarBuildContext::derive(&merged, &empty).unwrap();
    sort_segment_data(&mut merged, &ctx.valid_from_map()).unwrap();
    let sc = build_all_sidecars(&merged, &ctx, &db.pack, head.layout_epoch, id).unwrap();
    let entry = write_segment_to_store(
        &db.store,
        head.db_id,
        1,
        s1.tx_min,
        s2.tx_max,
        id,
        head.layout_epoch,
        &merged,
        &sc,
        &db.pack,
    )
    .await
    .unwrap();

    let same = LexicalStatsDelta::default();
    let (older, _) = db.store.read_manifest(s1.tx_max).await.unwrap();
    let ghost = SegmentId::new(999_999).unwrap();
    assert_eq!(
        db.c.commit_compaction(&head, &[ghost], vec![entry.clone()], &same)
            .await
            .unwrap_err()
            .code(),
        ErrorCode::Conflict
    );
    let mut unreserved = entry.clone();
    unreserved.id = SegmentId::new(db.head().await.next.segment_id + 5).unwrap();
    assert_eq!(
        db.c.commit_compaction(&head, &[s1.id], vec![unreserved], &same)
            .await
            .unwrap_err()
            .code(),
        ErrorCode::InvalidRequest
    );
    assert_eq!(
        db.c.commit_compaction(&older, &[s1.id, s2.id], vec![entry.clone()], &same)
            .await
            .unwrap_err()
            .code(),
        ErrorCode::Conflict,
        "s2 is newer than base_tx"
    );

    let (m, _) =
        db.c.commit_compaction(&head, &[s1.id, s2.id], vec![entry], &same)
            .await
            .unwrap();
    assert_eq!(m.kind, CommitKind::Compaction);
    assert_eq!(m.segments.len(), 1);
    assert_eq!(m.segments[0].id, id);
    assert!(!db.has_changes(m.tx).await);
    let snap = db.snap().await;
    assert!(snap.resolve_uri("/s/1").is_some() && snap.resolve_uri("/s/2").is_some());
    assert_eq!(
        snap.version_state(VersionId::new(v(&o2, "b")).unwrap())
            .unwrap()
            .lifecycle,
        Lifecycle::Proposed
    );
    db.ok(&B::new().change("version", v(&o1, "a"), json!({"flags_set": ["disputed"]})))
        .await;
}
