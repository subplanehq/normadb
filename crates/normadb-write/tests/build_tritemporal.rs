//! Tritemporal builds: shadow records baked into temporal sidecars (intra-
//! batch and cross-segment), void versions, assertion days in every
//! sidecar, zone maps, state-change completion and incremental snapshot
//! maintenance of resolution sets.

#![expect(
    clippy::cast_possible_truncation,
    clippy::needless_pass_by_value,
    reason = "test fixtures: small literal counts and by-value builders"
)]
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

#[path = "build_common/mod.rs"]
mod common;

use std::collections::BTreeMap;

use common::*;
use normadb_canonical::{
    EdgeStateRow, ErasureRow, NodeRow, VersionRow, VersionStateRow, WithdrawalRow,
    EMPTY_TEXT_SHA256,
};
use normadb_sidecar::{
    BitmapsSidecar, FetchedRanges, LazyGraphSidecar, RowsSidecar, TemporalSidecar,
};
use normadb_store::{DatabaseStore, Manifest, NextIds};
use normadb_types::{
    compute_shadows, AclSetId, Assertion, BatchId, Day, EdgeId, Flags, Lifecycle, NodeId,
    ResolutionMember, SegmentId, Sha256, ShadowRecord, VersionId, VersionKey, DAY_MAX,
};
use normadb_write::build::*;
use serde_json::{json, Value};

const B_LAW: &str = "01JFBATCH0000000000000AAW1";
const B_AMEND: &str = "01JFBATCH0000000000000AAW2";

fn d(s: &str) -> Day {
    Day::parse_iso(s).unwrap()
}

fn a(s: &str) -> Assertion {
    Assertion::known(d(s))
}

fn meta(id: &str) -> BatchMetadata {
    BatchMetadata::new(BatchId::parse(id).unwrap(), "test-extractor")
}

fn node(uri: &str, kind: &str) -> InputNode {
    serde_json::from_value(json!({"uri": uri, "kind": kind, "scope": "us"})).unwrap()
}

/// A version of `node` (variant `en`); `state` is merged into a default
/// verified/machine state.
fn version(r: &str, node: &str, text: &str, state: Value) -> InputVersion {
    let mut st = json!({"lifecycle": "verified", "tier": "machine"});
    for (k, v) in state.as_object().unwrap() {
        st[k] = v.clone();
    }
    serde_json::from_value(json!({
        "ref": r, "node": node, "variant": "en", "text": text,
        "source": {"uri": format!("urn:src:{r}"), "producer": "p"},
        "state": st,
    }))
    .unwrap()
}

fn void_version(r: &str, node: &str, state: Value) -> InputVersion {
    let mut v = version(r, node, "", state);
    v.void = true;
    v
}

fn edge(r: &str, src: &str, dst: &str, state: Value) -> InputEdge {
    let mut st = json!({"lifecycle": "verified", "tier": "machine"});
    for (k, v) in state.as_object().unwrap() {
        st[k] = v.clone();
    }
    serde_json::from_value(json!({
        "ref": r, "kind": "cites", "src": src, "dst": dst,
        "source": {"uri": format!("urn:src:{r}"), "producer": "p"},
        "state": st,
    }))
    .unwrap()
}

/// One statute with an original text, two overlapping amendments, a
/// proposed draft and a void repeal, all in one batch; plus a judgment
/// (`supersession = false`) with two overlapping dated versions.
fn law_batch() -> StagedBatch {
    let mut b = StagedBatch::new(meta(B_LAW));
    b.nodes = vec![
        node("/us/act/1", "statute_section"),
        node("/us/act/2", "statute_section"),
        node("/us/court/j", "judgment"),
    ];
    b.versions = vec![
        version(
            "orig",
            "/us/act/1",
            "Original text.",
            json!({"valid_from": "2000-01-01", "asserted_at": "1999-12-01"}),
        ),
        version(
            "am1",
            "/us/act/1",
            "First amendment.",
            json!({"valid_from": "2010-01-01", "asserted_at": "2009-06-01"}),
        ),
        version(
            "am2",
            "/us/act/1",
            "Temporary amendment.",
            json!({"valid_from": "2015-01-01", "valid_to": "2020-01-01",
                   "asserted_at": "2014-01-01"}),
        ),
        version(
            "draft",
            "/us/act/1",
            "A draft that was never enacted.",
            json!({"valid_from": "2016-01-01", "asserted_at": "2016-01-01",
                   "lifecycle": "proposed"}),
        ),
        void_version(
            "repeal",
            "/us/act/1",
            json!({"valid_from": "2022-01-01", "asserted_at": "2021-11-01"}),
        ),
        version("other", "/us/act/2", "Undated text.", json!({})),
        version(
            "j1",
            "/us/court/j",
            "Judgment.",
            json!({"valid_from": "2001-01-01", "asserted_at": "2001-01-01"}),
        ),
        version(
            "j2",
            "/us/court/j",
            "Judgment, corrected print.",
            json!({"valid_from": "2002-01-01", "asserted_at": "2002-01-01"}),
        ),
    ];
    b.edges = vec![
        edge(
            "cite_dated",
            "/us/act/2",
            "/us/act/1",
            json!({"valid_from": "2003-01-01", "valid_to": "2008-01-01",
                   "asserted_at": "1998-05-05", "end_asserted_at": "2007-12-01"}),
        ),
        edge("cite_undated", "/us/act/1", "/us/act/2", json!({})),
    ];
    b
}

struct Db {
    store: DatabaseStore,
    m2: Manifest,
    req: CommitRequest,
    side: BuiltSidecars,
}

async fn build_law() -> Db {
    let (store, m1) = create_db().await;
    let (res, next) = reserve(&m1);
    let (req, side) = SegmentBuilder::new()
        .build_batch(
            &store,
            &law_batch(),
            res,
            &writer(),
            &loaded(&store, &m1).await,
        )
        .await
        .unwrap();
    let m2 = commit(&store, &m1, &req, next).await;
    Db {
        store,
        m2,
        req,
        side,
    }
}

fn shadow(from: &str, to: Option<&str>, at: &str) -> ShadowRecord {
    ShadowRecord {
        from: d(from),
        to: to.map_or(DAY_MAX, d),
        a: d(at),
    }
}

/// The shadow records the temporal sidecar of `side` holds for `vid`.
fn sidecar_shadows(side: &BuiltSidecars, vid: VersionId) -> Vec<ShadowRecord> {
    let rows = RowsSidecar::open(bytes::Bytes::from(side.files["rows"].clone())).unwrap();
    let temporal =
        TemporalSidecar::open(bytes::Bytes::from(side.files["temporal"].clone())).unwrap();
    let ord = rows.find_version_ord(vid).unwrap();
    temporal.shadows(ord.get())
}

#[tokio::test]
async fn intra_batch_supersession_is_baked_into_the_temporal_sidecar() {
    let db = build_law().await;
    let v = |r: &str| db.req.assigned.versions[r];

    assert_eq!(
        sidecar_shadows(&db.side, v("orig")),
        [shadow("2010-01-01", None, "2009-06-01")]
    );
    assert_eq!(
        sidecar_shadows(&db.side, v("am1")),
        [
            shadow("2015-01-01", Some("2020-01-01"), "2014-01-01"),
            shadow("2022-01-01", None, "2021-11-01"),
        ]
    );
    assert!(sidecar_shadows(&db.side, v("am2")).is_empty());
    assert!(sidecar_shadows(&db.side, v("repeal")).is_empty());
    assert!(sidecar_shadows(&db.side, v("draft")).is_empty());
    assert!(sidecar_shadows(&db.side, v("other")).is_empty());
    assert!(sidecar_shadows(&db.side, v("j1")).is_empty());
    assert!(sidecar_shadows(&db.side, v("j2")).is_empty());

    let rows = RowsSidecar::open(bytes::Bytes::from(db.side.files["rows"].clone())).unwrap();
    let temporal =
        TemporalSidecar::open(bytes::Bytes::from(db.side.files["temporal"].clone())).unwrap();
    let ord = |r: &str| rows.find_version_ord(v(r)).unwrap().get();
    let on_2023 = temporal.in_force(d("2023-01-01"), None).unwrap();
    assert!(on_2023.contains(ord("repeal")) && !on_2023.contains(ord("am1")));
    let on_2023_before = temporal
        .in_force(d("2023-01-01"), Some(d("2021-01-01")))
        .unwrap();
    assert!(on_2023_before.contains(ord("am1")));
    assert!(!on_2023_before.contains(ord("repeal")));
    assert_eq!(temporal.asserted_at(ord("orig")), a("1999-12-01"));
    assert!(temporal.asserted_at(ord("other")).is_unknown());
}

#[tokio::test]
async fn void_and_assertion_reach_bitmaps_graph_and_rows() {
    let db = build_law().await;
    let v = |r: &str| db.req.assigned.versions[r];
    let data = load_segment_data(&db.store, &db.req.segment, LoadScope::All)
        .await
        .unwrap();

    let repeal = data
        .versions
        .iter()
        .find(|r| r.version_id == v("repeal"))
        .unwrap();
    assert!(repeal.void);
    assert_eq!(repeal.text_len, 0);
    assert_eq!(repeal.text_sha256, EMPTY_TEXT_SHA256);
    assert!(!data.text_blocks.iter().any(|b| b.version_id == v("repeal")));
    let st = data
        .version_state
        .iter()
        .find(|s| s.version_id == v("repeal"))
        .unwrap();
    assert_eq!(st.asserted_at, a("2021-11-01"));
    assert_eq!(st.correction, None);

    let rows = RowsSidecar::open(bytes::Bytes::from(db.side.files["rows"].clone())).unwrap();
    let bitmaps =
        BitmapsSidecar::open(bytes::Bytes::from(db.side.files["bitmaps"].clone())).unwrap();
    let ord = |r: &str| rows.find_version_ord(v(r)).unwrap().get();
    let void = bitmaps.void_versions().unwrap();
    assert_eq!(void.iter().collect::<Vec<_>>(), [ord("repeal")]);
    let undated = bitmaps.assertion_unknown().unwrap();
    assert_eq!(undated.iter().collect::<Vec<_>>(), [ord("other")]);

    let e = |r: &str| db.req.assigned.edges[r];
    let es =
        |id: EdgeId| -> &EdgeStateRow { data.edge_state.iter().find(|s| s.edge_id == id).unwrap() };
    assert_eq!(es(e("cite_dated")).asserted_at, a("1998-05-05"));
    assert_eq!(es(e("cite_dated")).end_asserted_at, a("2007-12-01"));
    assert!(es(e("cite_undated")).asserted_at.is_unknown());
    assert!(es(e("cite_undated")).end_asserted_at.is_unknown());
    let out =
        LazyGraphSidecar::open(bytes::Bytes::from(db.side.files["graph.out"].clone())).unwrap();
    let src = db.req.assigned.nodes["/us/act/2"];
    let entries = out
        .node_entries(src, &[], 0..usize::MAX, &FetchedRanges::new())
        .unwrap();
    assert_eq!(entries.len(), 1);
    assert!(!entries[0].covers(d("2010-01-01"), None));
    assert!(entries[0].covers(d("2010-01-01"), Some(d("2007-01-01"))));
    assert!(!entries[0].covers(d("2004-01-01"), Some(d("1998-01-01"))));
}

#[tokio::test]
async fn same_batch_base_and_ids_give_identical_bytes() {
    let x = build_law().await;
    let y = build_law().await;
    assert_eq!(x.side, y.side);
    assert_eq!(x.req, y.req);
    let hashes = |m: &Manifest| -> BTreeMap<String, Sha256> {
        m.segments[0]
            .index
            .iter()
            .chain(std::iter::empty())
            .map(|f| (f.name.clone(), f.sha256))
            .chain(
                m.segments[0]
                    .canonical
                    .iter()
                    .map(|f| (f.table.clone(), f.sha256)),
            )
            .collect()
    };
    assert_eq!(hashes(&x.m2), hashes(&y.m2));

    let rebuilt = rebuild_segment_sidecars_from_canonical(
        &x.store,
        &x.m2,
        &legal_pack(),
        x.req.segment.id,
        epoch(),
    )
    .await
    .unwrap();
    assert_eq!(rebuilt, x.side);
}

#[tokio::test]
async fn cross_segment_supersession_uses_the_base_snapshot() {
    let db = build_law().await;
    let v1 = &db.req.assigned.versions;
    let mut b = StagedBatch::new(meta(B_AMEND));
    b.versions = vec![version(
        "older",
        "/us/act/1",
        "A consolidation published in 1990.",
        json!({"valid_from": "1990-01-01", "asserted_at": "1989-01-01"}),
    )];
    b.state_changes = vec![serde_json::from_value(json!({
        "target": {"type": "version", "id": v1["draft"].get()},
        "set": {"lifecycle": "verified"},
    }))
    .unwrap()];
    let (res, next) = reserve(&db.m2);
    let (req2, side2) = SegmentBuilder::new()
        .build_batch(
            &db.store,
            &b,
            res,
            &writer(),
            &loaded(&db.store, &db.m2).await,
        )
        .await
        .unwrap();
    let older = req2.assigned.versions["older"];
    assert_eq!(
        sidecar_shadows(&side2, older),
        [shadow("2000-01-01", None, "1999-12-01")]
    );

    let m3 = commit(&db.store, &db.m2, &req2, next).await;
    for (seg, side) in [(db.req.segment.id, &db.side), (req2.segment.id, &side2)] {
        let rebuilt =
            rebuild_segment_sidecars_from_canonical(&db.store, &m3, &legal_pack(), seg, epoch())
                .await
                .unwrap();
        assert_eq!(&rebuilt, side, "segment {seg}");
    }

    let snap = DatabaseSnapshot::load(&db.store, &m3)
        .await
        .unwrap()
        .with_supersession_policy(SupersessionPolicy::from_pack(&legal_pack()));
    assert_eq!(snap.shadows_for(older), sidecar_shadows(&side2, older));
    assert_eq!(
        snap.shadows_for(v1["am1"]),
        [
            shadow("2015-01-01", Some("2020-01-01"), "2014-01-01"),
            shadow("2020-01-01", None, "2016-01-01"),
        ]
    );
    let key = snap.version_key(older).unwrap().clone();
    assert_eq!(snap.resolution_set(&key).len(), 6);
    assert_eq!(snap.versions_for_key(&key).len(), 6);
    let judgment = snap.version_key(v1["j1"]).unwrap().clone();
    assert!(snap.resolution_set(&judgment).is_empty());
    assert_eq!(snap.versions_for_key(&judgment).len(), 2);
}

#[tokio::test]
async fn zone_map_tracks_assertion_days() {
    let pack = legal_pack();
    let plan_zone = |b: &StagedBatch| {
        let (res, _) = IdReservation::from_next(&NextIds::default(), &generous_request()).unwrap();
        let snap = DatabaseSnapshot::empty(Some(tx(1)));
        let plan = plan_batch(b, &pack, &snap, tx(2), res, &writer()).unwrap();
        let mut data = plan.data;
        let ctx = SidecarBuildContext::derive(&data, &snap).unwrap();
        sort_segment_data(&mut data, &ctx.valid_from_map()).unwrap();
        build_all_sidecars(&data, &ctx, &pack, epoch(), plan.segment_id)
            .unwrap()
            .zone
    };
    let base = || {
        let mut b = StagedBatch::new(meta(B_LAW));
        b.nodes = vec![
            node("/us/act/1", "statute_section"),
            node("/us/act/2", "statute_section"),
        ];
        b
    };

    let mut dated = base();
    dated.versions = vec![
        version("x", "/us/act/1", "x", json!({"asserted_at": "2005-05-05"})),
        version("y", "/us/act/2", "y", json!({"asserted_at": "2003-03-03"})),
    ];
    dated.edges = vec![edge(
        "e",
        "/us/act/1",
        "/us/act/2",
        json!({"asserted_at": "2001-01-01"}),
    )];
    let z = plan_zone(&dated);
    assert_eq!(z.min_asserted_at, Some(d("2001-01-01")));
    assert!(!z.has_undated);
    assert!(!z.may_match_cutoff(Some(d("2000-12-31")), false));
    assert!(z.may_match_cutoff(Some(d("2001-01-01")), false));

    let mut mixed = dated;
    mixed.edges[0] = edge("e", "/us/act/1", "/us/act/2", json!({}));
    let z = plan_zone(&mixed);
    assert_eq!(z.min_asserted_at, Some(d("2003-03-03")));
    assert!(z.has_undated);
    assert!(z.may_match_cutoff(Some(d("1900-01-01")), false));

    let mut undated = base();
    undated.versions = vec![version("x", "/us/act/1", "x", json!({}))];
    let z = plan_zone(&undated);
    assert_eq!(z.min_asserted_at, None);
    assert!(z.has_undated);

    let z = plan_zone(&base());
    assert_eq!(z.min_asserted_at, None);
    assert!(!z.has_undated);
}

#[test]
fn void_versions_keep_any_content_for_k15() {
    let pack = legal_pack();
    let mut b = StagedBatch::new(meta(B_LAW));
    b.nodes = vec![node("/us/act/1", "statute_section")];
    let mut bad = version("bad", "/us/act/1", "Text on a void version.", json!({}));
    bad.void = true;
    bad.evidence = vec![serde_json::from_value(
        json!({"version": {"ref": "bad"}, "byte_start": 0, "byte_len": 4}),
    )
    .unwrap()];
    b.versions = vec![bad, void_version("ok", "/us/act/1", json!({}))];
    b.passages = vec![serde_json::from_value(
        json!({"version": {"ref": "bad"}, "seq": 0, "byte_start": 0, "byte_len": 4}),
    )
    .unwrap()];
    let (res, _) = IdReservation::from_next(&NextIds::default(), &generous_request()).unwrap();
    let plan = plan_batch(
        &b,
        &pack,
        &DatabaseSnapshot::empty(Some(tx(1))),
        tx(2),
        res,
        &writer(),
    )
    .unwrap();
    let bad = plan.assigned.versions["bad"];
    let ok = plan.assigned.versions["ok"];
    let row = |id: VersionId| {
        plan.data
            .versions
            .iter()
            .find(|v| v.version_id == id)
            .unwrap()
    };
    assert!(row(bad).void && row(ok).void);
    assert_eq!(row(bad).text_len, 23);
    assert_eq!(row(bad).evidence.len(), 1);
    assert!(
        row(bad).check_void_shape().is_err(),
        "the committer sees K15"
    );
    assert!(plan.data.text_blocks.iter().any(|t| t.version_id == bad));
    assert_eq!(plan.data.passages.len(), 1);
    assert_eq!(row(ok).text_len, 0);
    assert_eq!(row(ok).text_sha256, EMPTY_TEXT_SHA256);
    assert!(row(ok).check_void_shape().is_ok());
    assert!(!plan.data.text_blocks.iter().any(|t| t.version_id == ok));
}

#[test]
fn state_changes_complete_assertion_days_and_carry_corrections() {
    let pack = legal_pack();
    let empty = DatabaseSnapshot::empty(Some(tx(1)));
    let (res1, next1) = IdReservation::from_next(&NextIds::default(), &generous_request()).unwrap();
    let mut b1 = StagedBatch::new(meta(B_LAW));
    b1.nodes = vec![
        node("/us/act/1", "statute_section"),
        node("/us/act/2", "statute_section"),
    ];
    b1.versions = (0..4)
        .map(|i| {
            version(
                &format!("v{i}"),
                "/us/act/1",
                "t",
                json!({"asserted_at": "2001-01-01", "valid_from": format!("200{i}-01-01")}),
            )
        })
        .collect();
    b1.edges = vec![edge(
        "e",
        "/us/act/1",
        "/us/act/2",
        json!({"asserted_at": "2001-01-01"}),
    )];
    let p1 = plan_batch(&b1, &pack, &empty, tx(2), res1, &writer()).unwrap();
    let seg1 = p1.segment_id;
    let mut snap = DatabaseSnapshot::from_segments(Some(tx(2)), [(seg1, &p1.data)]);
    snap.advance_as_of(tx(2)).unwrap();

    let v = |i: usize| p1.assigned.versions[&format!("v{i}")].get();
    let e = p1.assigned.edges["e"].get();
    let (res2, _) = IdReservation::from_next(&next1, &generous_request()).unwrap();
    let mut b2 = StagedBatch::new(meta(B_AMEND));
    let sc = |j: Value| -> InputStateChange { serde_json::from_value(j).unwrap() };
    b2.state_changes = vec![
        sc(json!({"target": {"type": "version", "id": v(0)}, "set": {"tier": "reviewed"}})),
        sc(json!({"target": {"type": "version", "id": v(1)},
                  "set": {"asserted_at": null}, "correction": "date was wrong"})),
        sc(json!({"target": {"type": "version", "id": v(2)},
                  "set": {"asserted_at": "2002-02-02"}, "correction": "republished"})),
        sc(json!({"target": {"type": "version", "id": v(3)},
                  "set": {"valid_to": "2010-01-01"}, "correction": "ended early"})),
        sc(json!({"target": {"type": "version", "id": v(3)}, "set": {"tier": "reviewed"}})),
        sc(json!({"target": {"type": "edge", "id": e},
                  "set": {"valid_to": "2009-01-01", "end_asserted_at": "2008-12-01"}})),
    ];
    let p2 = plan_batch(&b2, &pack, &snap, tx(3), res2, &writer()).unwrap();
    let vs = |i: usize| -> &VersionStateRow {
        p2.data
            .version_state
            .iter()
            .find(|s| s.version_id.get() == v(i))
            .unwrap()
    };
    assert_eq!(vs(0).asserted_at, a("2001-01-01"));
    assert_eq!(vs(0).tier, "reviewed");
    assert_eq!(vs(0).correction, None);
    assert!(vs(1).asserted_at.is_unknown());
    assert_eq!(vs(1).correction.as_deref(), Some("date was wrong"));
    assert_eq!(vs(2).asserted_at, a("2002-02-02"));
    assert_eq!(vs(2).correction.as_deref(), Some("republished"));
    assert_eq!(vs(3).valid_to, d("2010-01-01"));
    assert_eq!(vs(3).tier, "reviewed");
    assert_eq!(vs(3).correction.as_deref(), Some("ended early"));
    let es = &p2.data.edge_state[0];
    assert_eq!(es.asserted_at, a("2001-01-01"));
    assert_eq!(es.end_asserted_at, a("2008-12-01"));
    assert_eq!(es.valid_to, d("2009-01-01"));
    assert_eq!(es.correction, None);

    let snap3 =
        DatabaseSnapshot::from_segments(Some(tx(3)), [(seg1, &p1.data), (p2.segment_id, &p2.data)]);
    let (res3, _) = IdReservation::from_next(
        &NextIds::default(),
        &ReservationRequest {
            segment_id: 1,
            ..ReservationRequest::default()
        },
    )
    .unwrap();
    let mut b3 = StagedBatch::new(meta("01JFBATCH0000000000000AAW3"));
    b3.state_changes = vec![sc(
        json!({"target": {"type": "version", "id": v(1)}, "set": {"tier": "counsel"}}),
    )];
    let p3 = plan_batch(&b3, &pack, &snap3, tx(4), res3, &writer()).unwrap();
    assert_eq!(p3.data.version_state[0].correction, None);
    assert!(p3.data.version_state[0].asserted_at.is_unknown());

    let mut b4 = StagedBatch::new(meta("01JFBATCH0000000000000AAW4"));
    b4.state_changes = vec![sc(json!({"target": {"type": "version", "id": v(0)},
                                      "set": {"end_asserted_at": "2001-01-01"}}))];
    let (res4, _) = IdReservation::from_next(
        &NextIds::default(),
        &ReservationRequest {
            segment_id: 1,
            ..ReservationRequest::default()
        },
    )
    .unwrap();
    let err = plan_batch(&b4, &pack, &snap3, tx(4), res4, &writer()).unwrap_err();
    assert!(format!("{err:?}").contains("edges only"), "{err:?}");
}

const SEG_TX: [u64; 8] = [2, 3, 4, 5, 6, 7, 8, 9];

fn nid(n: u32) -> NodeId {
    NodeId::new(n).unwrap()
}
fn vid(n: u64) -> VersionId {
    VersionId::new(n).unwrap()
}
fn src() -> normadb_types::Source {
    source("urn:s")
}

fn node_row(id: u32, kind: &str, t: u64) -> NodeRow {
    NodeRow {
        node_id: nid(id),
        uri: format!("/n/{id}"),
        kind: kind.into(),
        scope: "us".into(),
        attrs: BTreeMap::new(),
        created_tx: tx(t),
    }
}

fn vrow(id: u64, node: u32, void: bool, t: u64) -> VersionRow {
    VersionRow {
        version_id: vid(id),
        node_id: nid(node),
        variant: "en".into(),
        title: None,
        text_len: 0,
        text_sha256: EMPTY_TEXT_SHA256,
        attrs: BTreeMap::new(),
        evidence: Vec::new(),
        source: src(),
        void,
        created_tx: tx(t),
        created_by: None,
    }
}

fn vstate(
    id: u64,
    t: u64,
    batch: &str,
    from: &str,
    to: Option<&str>,
    asserted: Option<&str>,
    lc: Lifecycle,
) -> VersionStateRow {
    VersionStateRow {
        version_id: vid(id),
        tx: tx(t),
        valid_from: d(from),
        valid_to: to.map_or(DAY_MAX, d),
        asserted_at: asserted.map_or(Assertion::UNKNOWN, a),
        lifecycle: lc,
        tier: "machine".into(),
        flags: Flags(0),
        acl_set_id: AclSetId::new(1).unwrap(),
        correction: None,
        batch_id: batch.into(),
        state_note: None,
    }
}

/// Brute-force shadows of every member of every key, from the rows alone.
fn brute_force(
    snap: &DatabaseSnapshot,
    policy: &SupersessionPolicy,
) -> BTreeMap<VersionId, Vec<ShadowRecord>> {
    let mut by_key: BTreeMap<VersionKey, Vec<ResolutionMember>> = BTreeMap::new();
    for (id, e) in snap.versions() {
        let (Some(row), Some(st)) = (e.row(), e.state()) else {
            continue;
        };
        let kind = snap.node(row.node_id).map(|n| n.row.kind.as_str());
        if kind.is_some_and(|k| !policy.applies(k)) {
            continue;
        }
        let created = e
            .states
            .iter()
            .find(|s| s.row.tx == row.created_tx)
            .map(|s| s.row.batch_id.as_str());
        let withdrawn = created.is_some_and(|b| snap.is_withdrawn(b));
        if st.lifecycle != Lifecycle::Verified || withdrawn {
            continue;
        }
        by_key
            .entry(VersionKey::new(row.node_id, row.variant.clone()))
            .or_default()
            .push(ResolutionMember {
                version_id: id,
                valid_from: st.valid_from,
                valid_to: st.valid_to,
                asserted_at: st.asserted_at,
                void: row.void,
            });
    }
    by_key
        .values()
        .flat_map(|m| compute_shadows(m))
        .filter(|(_, s)| !s.is_empty())
        .collect()
}

/// The reference for [`SidecarBuildContext::shadows`]: one
/// `compute_member_shadows` sweep per version of the segment.
fn per_member_shadows(
    c: &SidecarBuildContext,
    policy: &SupersessionPolicy,
) -> BTreeMap<VersionId, Vec<ShadowRecord>> {
    let mut out = BTreeMap::new();
    for (vid, key) in &c.version_keys {
        if !policy.applies(&c.nodes[&key.node_id].kind) {
            continue;
        }
        let Some(members) = c.resolution_sets.get(key) else {
            continue;
        };
        let Some(me) = members.iter().find(|m| m.version_id == *vid) else {
            continue;
        };
        let sh = normadb_types::compute_member_shadows(me, members);
        if !sh.is_empty() {
            out.insert(*vid, sh);
        }
    }
    out
}

#[test]
fn batched_context_shadows_match_member_sweeps() {
    let policy = SupersessionPolicy::all();
    let v = Lifecycle::Verified;
    let year = |y: u32| format!("{y}-01-01");
    let mut base = SegmentData {
        nodes: vec![
            node_row(1, "statute_section", 2),
            node_row(2, "statute_section", 2),
        ],
        ..Default::default()
    };
    for i in 0..40u64 {
        base.versions.push(vrow(100 + i, 2, i % 7 == 3, 2));
        let (f, t, at) = (
            year(1950 + i as u32),
            year(1960 + i as u32),
            year(1949 + i as u32),
        );
        base.version_state
            .push(vstate(100 + i, 2, "b1", &f, Some(&t), Some(&at), v));
    }
    let base_seg = SegmentId::new(1).unwrap();
    let others = DatabaseSnapshot::from_segments(Some(tx(2)), [(base_seg, &base)]);
    let mut seg = SegmentData::default();
    for i in 0..25u64 {
        seg.versions.push(vrow(i + 1, 1, i % 5 == 4, 3));
        let (f, t, at) = (
            year(1990 + (i as u32 * 3) % 20),
            year(2000 + i as u32),
            year(1980 + (i as u32 * 7) % 30),
        );
        seg.version_state
            .push(vstate(i + 1, 3, "b2", &f, Some(&t), Some(&at), v));
    }
    seg.versions.push(vrow(500, 2, false, 3));
    seg.version_state.push(vstate(
        500,
        3,
        "b2",
        "1970-01-01",
        Some("1995-01-01"),
        Some("1940-01-01"),
        v,
    ));
    let ctx = SidecarBuildContext::derive(&seg, &others).unwrap();
    let got = ctx.shadows(&policy).unwrap();
    assert_eq!(got, per_member_shadows(&ctx, &policy));
    assert!(
        got.contains_key(&vid(500)),
        "the single version is shadowed"
    );
    assert!(
        got.keys().any(|k| k.get() <= 25),
        "the bulk key has shadows"
    );
    let mut after = others;
    after.advance_as_of(tx(3)).unwrap();
    after.apply_segment_data(SegmentId::new(2).unwrap(), &seg);
    for (id, sh) in &got {
        assert_eq!(after.shadows_for(*id), sh.as_slice(), "version {id}");
    }
    for vr in &seg.versions {
        assert_eq!(
            got.get(&vr.version_id).map_or(&[][..], Vec::as_slice),
            after.shadows_for(vr.version_id)
        );
    }
}

#[test]
fn snapshot_shadows_match_a_from_scratch_recompute_after_every_delta() {
    let policy = SupersessionPolicy::from_pack(&legal_pack());
    let v = Lifecycle::Verified;
    let segs: Vec<SegmentData> = vec![
        SegmentData {
            nodes: vec![node_row(1, "statute_section", 2)],
            versions: vec![
                vrow(1, 1, false, 2),
                vrow(2, 1, false, 2),
                vrow(3, 1, false, 2),
            ],
            version_state: vec![
                vstate(1, 2, "b1", "2000-01-01", None, Some("1999-01-01"), v),
                vstate(2, 2, "b1", "2010-01-01", None, Some("2009-01-01"), v),
                vstate(
                    3,
                    2,
                    "b1",
                    "2012-01-01",
                    Some("2014-01-01"),
                    Some("2011-01-01"),
                    Lifecycle::Proposed,
                ),
            ],
            ..Default::default()
        },
        SegmentData {
            versions: vec![vrow(4, 1, true, 3)],
            version_state: vec![
                vstate(4, 3, "b2", "2020-01-01", None, Some("2019-06-01"), v),
                vstate(
                    3,
                    3,
                    "b2",
                    "2012-01-01",
                    Some("2014-01-01"),
                    Some("2011-01-01"),
                    v,
                ),
            ],
            ..Default::default()
        },
        SegmentData {
            version_state: vec![vstate(
                2,
                4,
                "b3",
                "2010-01-01",
                None,
                Some("2008-01-01"),
                v,
            )],
            ..Default::default()
        },
        SegmentData {
            erasures: vec![ErasureRow {
                target_type: "version".into(),
                target_id: 2,
                reason: "privacy".into(),
                principal: "p".into(),
                tx: tx(5),
            }],
            ..Default::default()
        },
        SegmentData {
            withdrawals: vec![WithdrawalRow {
                batch_id: "b2".into(),
                tx: tx(6),
                principal: "p".into(),
                reason: "rollback".into(),
                purge: false,
            }],
            ..Default::default()
        },
        SegmentData {
            version_state: vec![vstate(
                3,
                7,
                "b6",
                "2012-01-01",
                Some("2014-01-01"),
                Some("2011-01-01"),
                Lifecycle::Retracted,
            )],
            ..Default::default()
        },
        SegmentData {
            versions: vec![vrow(10, 2, false, 8), vrow(11, 2, false, 8)],
            version_state: vec![
                vstate(10, 8, "b7", "2001-01-01", None, Some("2001-01-01"), v),
                vstate(11, 8, "b7", "2002-01-01", None, Some("2002-01-01"), v),
            ],
            ..Default::default()
        },
        SegmentData {
            nodes: vec![node_row(2, "judgment", 9)],
            ..Default::default()
        },
    ];
    let seg_ids: Vec<SegmentId> = (1..=segs.len() as u64)
        .map(|i| SegmentId::new(i).unwrap())
        .collect();

    let mut snap = DatabaseSnapshot::empty_with_policy(Some(tx(1)), policy.clone());
    let mut history = Vec::new();
    for (i, data) in segs.iter().enumerate() {
        let t = tx(SEG_TX[i]);
        let ctx = SidecarBuildContext::derive(data, &snap).ok();
        snap.advance_as_of(t).unwrap();
        snap.apply_segment_data(seg_ids[i], data);
        if let Some(c) = &ctx {
            assert_eq!(
                c.shadows(&policy).unwrap(),
                per_member_shadows(c, &policy),
                "segment {} batched shadows",
                i + 1
            );
        }
        let ctx_shadows = ctx.map(|c| c.shadows(&policy).unwrap());
        for vr in ctx_shadows.iter().flat_map(|_| &data.versions) {
            let ctx_shadows = ctx_shadows.as_ref().unwrap();
            assert_eq!(
                ctx_shadows
                    .get(&vr.version_id)
                    .map_or(&[][..], Vec::as_slice),
                snap.shadows_for(vr.version_id),
                "segment {} version {}",
                i + 1,
                vr.version_id
            );
        }

        let mut fresh = snap.clone();
        fresh.recompute_derived();
        assert_eq!(
            snap,
            fresh,
            "incremental == recompute after segment {}",
            i + 1
        );
        let loaded = DatabaseSnapshot::from_segments(
            Some(t),
            seg_ids.iter().copied().zip(segs.iter()).take(i + 1),
        )
        .with_supersession_policy(policy.clone());
        assert_eq!(snap, loaded, "incremental == from_segments after {}", i + 1);
        let direct = DatabaseSnapshot::from_segments_with_policy(
            Some(t),
            seg_ids.iter().copied().zip(segs.iter()).take(i + 1),
            policy.clone(),
        );
        assert_eq!(direct, loaded, "from_segments_with_policy after {}", i + 1);
        for (j, sid) in seg_ids.iter().enumerate().take(i + 1) {
            let scan: std::collections::BTreeSet<VersionId> = snap
                .versions()
                .filter(|(_, e)| e.segment() == Some(*sid))
                .map(|(id, _)| id)
                .collect();
            assert_eq!(
                snap.segment_versions(*sid),
                &scan,
                "segment {} versions",
                j + 1
            );
        }
        assert_eq!(
            snap.shadows(),
            &brute_force(&snap, &policy),
            "brute force after {}",
            i + 1
        );
        history.push(snap.clone());
    }

    let key = VersionKey::new(nid(1), "en");
    let sh = |s: &DatabaseSnapshot, id: u64| s.shadows_for(vid(id)).to_vec();
    assert_eq!(
        sh(&history[0], 1),
        [shadow("2010-01-01", None, "2009-01-01")]
    );
    assert!(sh(&history[0], 2).is_empty());
    assert_eq!(history[0].resolution_set(&key).len(), 2);
    assert_eq!(
        sh(&history[1], 2),
        [
            shadow("2012-01-01", Some("2014-01-01"), "2011-01-01"),
            shadow("2020-01-01", None, "2019-06-01"),
        ]
    );
    assert_eq!(
        sh(&history[2], 1),
        [shadow("2010-01-01", None, "2008-01-01")]
    );
    assert_eq!(history[3].shadows(), history[2].shadows());
    assert!(history[3].in_resolution_set(vid(2)));
    assert!(!history[4].in_resolution_set(vid(4)));
    assert!(history[4].version_withdrawn(vid(4)));
    assert!(history[4].in_resolution_set(vid(3)));
    assert_eq!(
        sh(&history[4], 2),
        [shadow("2012-01-01", Some("2014-01-01"), "2011-01-01")]
    );
    assert!(sh(&history[5], 2).is_empty());
    assert_eq!(history[5].versions_for_key(&key).len(), 4);
    assert_eq!(history[5].resolution_set(&key).len(), 2);
    let jkey = VersionKey::new(nid(2), "en");
    assert_eq!(
        sh(&history[6], 10),
        [shadow("2002-01-01", None, "2002-01-01")]
    );
    assert!(history[7].resolution_set(&jkey).is_empty());
    assert!(sh(&history[7], 10).is_empty());
    assert_eq!(history[7].versions_for_key(&jkey).len(), 2);

    let all = history[7]
        .clone()
        .with_supersession_policy(SupersessionPolicy::all());
    assert_eq!(
        all.shadows_for(vid(10)),
        [shadow("2002-01-01", None, "2002-01-01")]
    );
    let mut back = all.with_supersession_policy(policy);
    assert_eq!(back, history[7]);
    back.recompute_derived();
    assert_eq!(back, history[7]);
}
