//! Commit scenarios (spec 09 §9 part 5, Full conformance): batches with
//! expected outcomes, accepted or rejected with specific error codes and
//! violation rules. The outcome table is published in
//! `vectors/commit_scenarios.json`.
//!
//! Covered: kernel invariants K1–K15 (spec 01 §12), the seven pack
//! invariant types (spec 05 §6), the four trigger events (`version_ended`
//! included) and `max_targets` (spec 05 §7), review rules (spec 05 §8),
//! withdrawals of one's own proposals and rejections of others' items,
//! two-committer writer fencing (spec 03 §12), rollback success and
//! conflict (spec 03 §10), erasure overriding pins (D28, spec 07 §5), and
//! the tritemporal scenarios 1–8 of the refactor plan §6 (`T1`–`T8`):
//! retroactive amendment with and without a cutoff, void versions, K9
//! under supersession, the bitemporal degenerate case, K13 corrections,
//! edges under a cutoff, undated rows and `omitted.undated_versions`, and
//! supersession by a hidden successor.
//!
//! Scenarios on the reference packs use them directly; the invariant types,
//! trigger events and review features the reference packs cannot express
//! use `vectors/scenario.pack.toml`.
#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

use std::collections::BTreeMap;
use std::fmt::Debug;
use std::sync::Arc;

use normadb_canonical::{
    batches_to_rows, CanonicalFormat, ChangeRow, NodeRow, NodeStateRow, ParquetFormat,
};
use normadb_conformance::golden::{
    empty_db_with_pack, golden_vector, reader, reviewer, writer, GoldenBatch, GoldenDb, GoldenKind,
    CLINICAL_PACK, LEGAL_PACK, PRODUCER,
};
use normadb_conformance::oracle::CanonicalOracle;
use normadb_conformance::sidecars::{manifest_sidecar_hashes, rebuilt_sidecar_hashes};
use normadb_conformance::vectors::check_vector_file;
use normadb_query::{LookupRequest, LookupVersion, QueryRequest, QueryResponse};
use normadb_store::layout;
use normadb_types::{
    Day, EdgeId, ErrorCode, Identity, Lifecycle, NodeId, Permission, Result, SegmentId, TargetType,
    Tx, VersionId, FLAG_REVERIFY_NEEDED,
};
use normadb_write::build::{
    build_all_sidecars, load_segment_data, sort_segment_data, write_segment_to_store,
    CommitRequest, DatabaseSnapshot, InputVector, LoadScope, SegmentBuilder, SegmentData,
    SidecarBuildContext, SnapshotView, REJECT_NEEDS_REVIEW_RULE,
};
use normadb_write::commit::{estimate_ids, Committer, ReviewSubmission, ReviewsRequest};
use serde_json::{json, Value};

const SCENARIO_PACK: &str = include_str!("../vectors/scenario.pack.toml");
const FILE: &str = "commit_scenarios.json";
const IV: ErrorCode = ErrorCode::InvariantViolation;

#[derive(Default)]
struct Rec {
    table: BTreeMap<String, Value>,
    failures: Vec<String>,
}

fn code_name(c: ErrorCode) -> String {
    serde_json::to_value(c)
        .ok()
        .and_then(|v| v.as_str().map(str::to_owned))
        .unwrap_or_else(|| format!("{c:?}"))
}

impl Rec {
    fn accepted<T: Debug>(&mut self, name: &str, r: Result<T>) -> Option<T> {
        match r {
            Ok(v) => {
                self.table
                    .insert(name.to_owned(), json!({"outcome": "accepted"}));
                Some(v)
            }
            Err(e) => {
                self.failures
                    .push(format!("{name}: expected acceptance, got {e:?}"));
                None
            }
        }
    }

    fn rejected<T: Debug>(&mut self, name: &str, r: Result<T>, code: ErrorCode, rule: &str) {
        match r {
            Ok(v) => self
                .failures
                .push(format!("{name}: expected {code:?}/{rule}, got Ok({v:?})")),
            Err(e) => {
                let rules: Vec<String> =
                    e.details().iter().filter_map(|d| d.rule.clone()).collect();
                if e.code() != code || !rules.iter().any(|r| r == rule) {
                    self.failures.push(format!(
                        "{name}: expected {code:?}/{rule}, got {:?}/{rules:?}: {}",
                        e.code(),
                        e.message()
                    ));
                } else {
                    self.table.insert(
                        name.to_owned(),
                        json!({"outcome": "rejected", "code": code_name(code), "rule": rule}),
                    );
                }
            }
        }
    }

    fn check(&mut self, name: &str, ok: bool, what: &str) {
        if ok {
            self.table
                .entry(name.to_owned())
                .or_insert_with(|| json!({"outcome": "accepted"}))
                .as_object_mut()
                .map(|o| o.insert("effect".to_owned(), json!(what)));
        } else {
            self.failures.push(format!("{name}: {what} does not hold"));
        }
    }
}

async fn scenario_db(pack: &str) -> GoldenDb {
    empty_db_with_pack(GoldenKind::Legal, pack, true)
        .await
        .expect("scenario database")
}

fn ident(name: &str, class: &str, perms: &[Permission]) -> Identity {
    Identity::new(
        name,
        class,
        Vec::<String>::new(),
        ["db"],
        perms.iter().copied(),
    )
    .unwrap()
}

fn verified(from: &str, to: Option<&str>) -> Value {
    let mut s = json!({"valid_from": from, "lifecycle": "verified", "tier": "machine"});
    if let Some(t) = to {
        s["valid_to"] = json!(t);
    }
    json!({"state": s})
}

async fn commit(db: &mut GoldenDb, b: GoldenBatch) -> Result<normadb_write::commit::CommitOutcome> {
    db.commit(b).await
}

async fn oracle(db: &GoldenDb) -> CanonicalOracle {
    let (head, _) = db.head().await.unwrap();
    CanonicalOracle::load(&db.store, &head).await.unwrap()
}

/// Builds `b` on the head like the committer would, then lets `f` tamper
/// with the segment's canonical rows and rewrites the segment under a
/// fresh reserved ID: a buggy or malicious builder.
async fn tampered(
    db: &GoldenDb,
    b: &GoldenBatch,
    f: impl FnOnce(&mut SegmentData),
) -> CommitRequest {
    b.check().unwrap();
    let mut want = estimate_ids(&b.staged);
    want.segment_id = 2;
    let reservation = db.committer.reserve_ids(want).await.unwrap();
    let (head, _) = db.head().await.unwrap();
    let target = head.tx.checked_next().unwrap();
    let mut req = SegmentBuilder::new()
        .build_batch(
            &db.store,
            &b.staged,
            head.tx,
            target,
            reservation,
            &writer(),
        )
        .await
        .unwrap();
    let mut data = load_segment_data(&db.store, &req.segment, LoadScope::All)
        .await
        .unwrap();
    f(&mut data);
    let mut others = Vec::new();
    for s in &head.segments {
        others.push((
            s.id,
            load_segment_data(&db.store, s, LoadScope::Metadata)
                .await
                .unwrap(),
        ));
    }
    let pre = DatabaseSnapshot::from_segments(Some(head.tx), others.iter().map(|(i, d)| (*i, d)));
    let id = SegmentId::new(reservation.segment_id.start + 1).unwrap();
    let ctx = SidecarBuildContext::derive(&data, &pre).unwrap();
    sort_segment_data(&mut data, &ctx.valid_from_map()).unwrap();
    let sidecars = build_all_sidecars(&data, &ctx, &db.pack, head.layout_epoch, id).unwrap();
    req.segment = write_segment_to_store(
        &db.store,
        head.db_id,
        0,
        target,
        target,
        id,
        head.layout_epoch,
        &data,
        &sidecars,
        &db.pack,
    )
    .await
    .unwrap();
    req.lexical_stats_delta = sidecars.lexical_stats;
    req
}

/// The scenario pack's base: two sections with proposed versions.
async fn kernel_base() -> GoldenDb {
    let mut db = scenario_db(SCENARIO_PACK).await;
    let b = db
        .batch()
        .scope("x")
        .node("/s/1", "section", json!({}))
        .node("/s/2", "section", json!({}))
        .version("v1", "/s/1", "Section one.", json!({}))
        .version("v2", "/s/2", "Section two.", json!({}));
    db.commit(b).await.unwrap();
    db
}

fn fresh(db: &mut GoldenDb, uri: &str) -> GoldenBatch {
    db.batch()
        .scope("x")
        .node(uri, "section", json!({}))
        .version(&format!("n{uri}"), uri, "New text.", json!({}))
}

#[expect(
    clippy::too_many_lines,
    reason = "one scenario per function keeps the published sequence readable"
)]
async fn kernel(rec: &mut Rec) {
    let mut db = kernel_base().await;
    let b = fresh(&mut db, "/s/new");
    let req = tampered(&db, &b, |d| d.nodes[0].uri = "/s/1".into()).await;
    rec.rejected(
        "K1.uri_taken",
        db.committer.commit_request(req).await,
        IV,
        "K1",
    );
    let b = fresh(&mut db, "/s/new2");
    let req = tampered(&db, &b, |d| d.nodes[0].uri = "not a uri".into()).await;
    rec.rejected(
        "K1.invalid_uri",
        db.committer.commit_request(req).await,
        IV,
        "K1",
    );

    let b = fresh(&mut db, "/s/new3");
    let req = tampered(&db, &b, |d| {
        let mut s = d.version_state[0].clone();
        s.version_id = VersionId::new(999_999).unwrap();
        d.version_state.push(s);
    })
    .await;
    rec.rejected(
        "K2.unknown_reference",
        db.committer.commit_request(req).await,
        IV,
        "K2",
    );
    let (head, _) = db.head().await.unwrap();
    let b = fresh(&mut db, "/s/new4");
    let req = tampered(&db, &b, |d| {
        d.nodes[0].node_id = NodeId::new(head.next.node_id + 10_000).unwrap();
        d.versions[0].node_id = d.nodes[0].node_id;
    })
    .await;
    rec.rejected(
        "K2.outside_reservation",
        db.committer.commit_request(req).await,
        IV,
        "K2",
    );

    let existing = oracle(&db).await.node_by_uri("/s/1").unwrap();
    let b = fresh(&mut db, "/s/new5");
    let req = tampered(&db, &b, |d| {
        d.nodes.push(NodeRow {
            node_id: existing,
            uri: "/s/rewritten".into(),
            ..d.nodes[0].clone()
        });
    })
    .await;
    rec.rejected(
        "K3.immutable_rows",
        db.committer.commit_request(req).await,
        IV,
        "K3",
    );

    let b = fresh(&mut db, "/s/new6");
    let req = tampered(&db, &b, |d| {
        d.versions[0].text_sha256 = normadb_types::Sha256::digest(b"x");
    })
    .await;
    rec.rejected(
        "K4.text_hash",
        db.committer.commit_request(req).await,
        IV,
        "K4",
    );
    let v1 = db.id("v1").unwrap();
    let b = db
        .batch()
        .scope("x")
        .node("/h/1", "holding", json!({}))
        .version(
            "h",
            "/h/1",
            "Holding.",
            json!({"evidence": [{"version": {"id": v1}, "byte_start": 0, "byte_len": 7}]}),
        );
    let req = tampered(&db, &b, |d| {
        d.versions[0].evidence[0] =
            normadb_types::Span::new(VersionId::new(v1).unwrap(), 5, 10_000);
    })
    .await;
    rec.rejected(
        "K4.span_out_of_bounds",
        db.committer.commit_request(req).await,
        IV,
        "K4",
    );

    let b = db
        .batch()
        .change("version", "v1", json!({"flags_set": ["disputed"]}));
    let req = tampered(&db, &b, |d| {
        d.version_state[0].valid_to = d.version_state[0].valid_from;
    })
    .await;
    rec.rejected(
        "K5.empty_interval",
        db.committer.commit_request(req).await,
        IV,
        "K5",
    );
    let b = db
        .batch()
        .change("version", "v1", json!({"flags_set": ["disputed"]}));
    let req = tampered(&db, &b, |d| d.version_state[0].tx = Tx::MIN).await;
    rec.rejected(
        "K6.wrong_tx",
        db.committer.commit_request(req).await,
        IV,
        "K6",
    );

    let b = db.batch().scope("x").node("/r/1", "rule", json!({})).version(
        "r",
        "/r/1",
        "Rule.",
        json!({"state": {"valid_from": "2000-01-01", "lifecycle": "verified", "tier": "machine"}}),
    );
    rec.rejected(
        "K7.verified_without_review",
        commit(&mut db, b.clone()).await,
        ErrorCode::ReviewRequired,
        "K7",
    );
    let b = db.batch().scope("x").node("/r/1", "rule", json!({})).version(
        "r",
        "/r/1",
        "Rule.",
        json!({"state": {"valid_from": "2000-01-01", "lifecycle": "verified", "tier": "machine"}}),
    );
    rec.accepted(
        "K7.verified_with_review",
        commit(&mut db, b.approve_local("version", "r")).await,
    );
    let b = db
        .batch()
        .change("version", "v2", json!({"lifecycle": "retracted"}));
    rec.rejected(
        "K7.proposed_to_retracted",
        commit(&mut db, b).await,
        IV,
        "K7",
    );
    let b = db
        .batch()
        .change("version", "v2", json!({"lifecycle": "rejected"}));
    rec.accepted("K7.proposed_to_rejected", commit(&mut db, b).await);
    let b = db
        .batch()
        .change("version", "v2", json!({"lifecycle": "verified"}))
        .approve("version", "v2", None);
    rec.rejected(
        "K7.rejected_is_terminal",
        commit(&mut db, b).await,
        IV,
        "K7",
    );

    let b = db
        .batch()
        .change("version", "v1", json!({"flags_set": ["disputed"]}));
    let req = tampered(&db, &b, |d| d.version_state[0].tier = "bogus".into()).await;
    rec.rejected(
        "K8.unknown_tier",
        db.committer.commit_request(req).await,
        IV,
        "K8",
    );
    let b = db
        .batch()
        .scope("x")
        .node("/c/1", "case", json!({"date": "2001-01-01"}))
        .version("c", "/c/1", "Case.", json!({}))
        .edge("e", "implements", "/c/1", "/s/1", json!({}));
    match commit(&mut db, b).await {
        Err(e) if e.code() == ErrorCode::InvalidRequest => {
            rec.table.insert(
                "K8.edge_endpoint_kind".into(),
                json!({"outcome": "rejected", "code": "invalid_request", "rule": "K8"}),
            );
        }
        r => rec.rejected("K8.edge_endpoint_kind", r, IV, "K8"),
    }

    let mut db9 = scenario_db(SCENARIO_PACK).await;
    let b = db9
        .batch()
        .scope("x")
        .node("/s/1", "section", json!({}))
        .version("old", "/s/1", "Old text.", verified("2000-01-01", None))
        .approve_local("version", "old");
    db9.commit(b).await.unwrap();
    let b = db9
        .batch()
        .version("new", "/s/1", "New text.", verified("2010-01-01", None))
        .approve_local("version", "new");
    rec.rejected(
        "K9.overlapping_verified",
        commit(&mut db9, b).await,
        IV,
        "K9",
    );
    let b = db9
        .batch()
        .change("version", "old", json!({"valid_to": "2010-01-01"}))
        .version("new2", "/s/1", "New text.", verified("2010-01-01", None))
        .approve_local("version", "new2");
    rec.accepted("K9.amendment_in_one_commit", commit(&mut db9, b).await);
    let b = db9
        .batch()
        .scope("x")
        .node("/c/9", "case", json!({"date": "2001-01-01"}))
        .version("ca", "/c/9", "Case text.", verified("2000-01-01", None))
        .approve_local("version", "ca")
        .version("cb", "/c/9", "Case again.", verified("2005-01-01", None))
        .approve_local("version", "cb");
    rec.accepted("K9.supersession_false_kind", commit(&mut db9, b).await);

    let b = db
        .batch()
        .scope("x")
        .node("/s/v", "section", json!({}))
        .version("vv", "/s/v", "Vector text.", json!({}))
        .passage_at("vv", 0, 0, 6, Some((3, 8)));
    let req = tampered(&db, &b, |d| {
        for r in d.vectors.get_mut("default").unwrap() {
            for x in &mut r.vector {
                *x *= 3.0;
            }
        }
    })
    .await;
    rec.rejected(
        "K10.non_unit_vector",
        db.committer.commit_request(req).await,
        IV,
        "K10",
    );

    let b = db
        .batch()
        .scope("x")
        .node("/s/late", "section", json!({}))
        .version("vl", "/s/late", "Late vector text.", json!({}))
        .passage_at("vl", 0, 0, 4, None);
    rec.accepted("K2.passage_without_vector", commit(&mut db, b).await);
    let late = db.id("vl").unwrap();
    let added = |db: &mut GoldenDb, seq: u32, seed: u64| {
        let mut b = db.batch();
        b.staged.vectors.push(InputVector {
            version: late,
            seq,
            space: "default".into(),
            vector: golden_vector(seed, 8),
        });
        b
    };
    let b = added(&mut db, 0, 4);
    rec.accepted(
        "K2.vector_added_to_existing_passage",
        commit(&mut db, b).await,
    );
    let b = added(&mut db, 0, 5);
    rec.rejected("K2.vector_replaced", commit(&mut db, b).await, IV, "K2");
    let b = added(&mut db, 7, 6);
    rec.rejected(
        "K2.added_vector_without_passage",
        commit(&mut db, b).await,
        IV,
        "K2",
    );

    let b = db.batch().redirect("/s/1", "/s/2");
    rec.accepted("K11.redirect", commit(&mut db, b).await);
    let o = oracle(&db).await;
    let (s1, s2) = (
        o.node_by_uri("/s/1").unwrap(),
        o.node_by_uri("/s/2").unwrap(),
    );
    let b = fresh(&mut db, "/s/other");
    let req = tampered(&db, &b, |d| {
        d.node_state.push(NodeStateRow {
            node_id: s2,
            tx: d.nodes[0].created_tx,
            redirect_to: Some(s1),
            batch_id: d.version_state[0].batch_id.clone(),
        });
    })
    .await;
    rec.rejected(
        "K11.redirect_cycle",
        db.committer.commit_request(req).await,
        IV,
        "K11",
    );

    let b = db
        .batch()
        .scope("x")
        .node("/h/2", "holding", json!({}))
        .version("h2", "/h/2", "A claim.", json!({}));
    rec.rejected(
        "K12.claim_without_evidence",
        commit(&mut db, b).await,
        IV,
        "K12",
    );
    let b = db
        .batch()
        .scope("x")
        .node("/h/3", "holding", json!({}))
        .version(
            "h3",
            "/h/3",
            "A claim.",
            json!({"evidence": [{"version": {"id": v1}, "byte_start": 0, "byte_len": 7}]}),
        );
    rec.accepted("K12.claim_with_evidence", commit(&mut db, b).await);

    let b = db
        .batch()
        .scope("x")
        .change("version", "v1", json!({"flags_set": ["disputed"]}))
        .node("/h/4", "holding", json!({}))
        .version("h4", "/h/4", "A claim.", json!({}));
    let req = tampered(&db, &b, |d| {
        for s in &mut d.version_state {
            s.tx = Tx::MIN;
        }
    })
    .await;
    match db.committer.commit_request(req).await {
        Ok(_) => rec.failures.push("K.all_reported: accepted".into()),
        Err(e) => {
            let rules: Vec<String> = e.details().iter().filter_map(|d| d.rule.clone()).collect();
            rec.check(
                "K.every_violation_reported",
                rules.iter().any(|r| r == "K6") && rules.iter().any(|r| r == "K12"),
                "K6 and K12 both reported",
            );
        }
    }
}

#[expect(
    clippy::too_many_lines,
    reason = "one scenario per function keeps the published sequence readable"
)]
async fn pack_invariants(rec: &mut Rec) {
    let mut db = scenario_db(LEGAL_PACK).await;
    let b = db
        .batch()
        .node("/i/1", "instrument", json!({}))
        .node("/i/2", "instrument", json!({}))
        .edge("p12", "part_of", "/i/1", "/i/2", json!({}));
    rec.accepted("legal.acyclic.ok", db.commit(b).await);
    let b = db.batch().edge("p21", "part_of", "/i/2", "/i/1", json!({}));
    rec.rejected("legal.acyclic.cycle", db.commit(b).await, IV, "acyclic");

    let b = db
        .batch()
        .node("/s/1", "statute_section", json!({}))
        .version("s1", "/s/1", "Section text.", json!({}))
        .node("/i/3", "instrument", json!({}))
        .node("/i/4", "instrument", json!({}))
        .node("/i/5", "instrument", json!({}))
        .edge(
            "pa",
            "part_of",
            "/s/1",
            "/i/3",
            verified("2000-01-01", Some("2010-01-01")),
        )
        .approve_local("edge", "pa");
    rec.accepted("legal.cardinality_any_day.first", db.commit(b).await);
    let b = db
        .batch()
        .edge(
            "pb",
            "part_of",
            "/s/1",
            "/i/4",
            verified("2005-01-01", None),
        )
        .approve_local("edge", "pb");
    rec.rejected(
        "legal.cardinality_any_day.overlap",
        db.commit(b).await,
        IV,
        "cardinality",
    );
    let b = db
        .batch()
        .edge(
            "pc",
            "part_of",
            "/s/1",
            "/i/5",
            verified("2010-01-01", None),
        )
        .approve_local("edge", "pc");
    rec.accepted("legal.cardinality_any_day.disjoint", db.commit(b).await);

    let s1 = db.id("s1").unwrap();
    let ev = json!({"evidence": [{"version": {"id": s1}, "byte_start": 0, "byte_len": 7}]});
    let b = db
        .batch()
        .node("/h/1", "holding", json!({}))
        .version("h", "/h/1", "Holding.", ev.clone())
        .node("/j/1", "judgment", json!({"decision_date": "2001-01-01"}))
        .node("/j/2", "judgment", json!({"decision_date": "2002-01-01"}))
        .version("j1", "/j/1", "Judgment one.", json!({}))
        .version("j2", "/j/2", "Judgment two.", json!({}))
        .edge(
            "d1",
            "decided_in",
            "/h/1",
            "/j/1",
            json!({"evidence": {"version": {"ref": "h"}, "byte_start": 0, "byte_len": 7},
                     "state": {"valid_from": "2000-01-01", "valid_to": "2001-01-01",
                               "lifecycle": "verified", "tier": "machine"}}),
        )
        .approve_local("edge", "d1");
    rec.accepted("legal.cardinality_ever.first", db.commit(b).await);
    let h = db.id("h").unwrap();
    let b = db
        .batch()
        .edge("d2", "decided_in", "/h/1", "/j/2",
              json!({"evidence": {"version": {"id": h}, "byte_start": 0, "byte_len": 7},
                     "state": {"valid_from": "2005-01-01", "lifecycle": "verified", "tier": "machine"}}))
        .approve_local("edge", "d2");
    rec.rejected(
        "legal.cardinality_ever.disjoint_still_counts",
        db.commit(b).await,
        IV,
        "cardinality",
    );
    let b = db.batch().edge(
        "d3",
        "decided_in",
        "/h/1",
        "/j/2",
        json!({"evidence": {"version": {"id": h}, "byte_start": 0, "byte_len": 7}}),
    );
    rec.accepted(
        "legal.cardinality_ever.proposed_does_not_count",
        db.commit(b).await,
    );

    let holding = |b: GoldenBatch| {
        b.node("/h/9", "holding", json!({}))
            .version(
                "h9",
                "/h/9",
                "Holding nine.",
                json!({"evidence": [{"version": {"id": s1}, "byte_start": 0, "byte_len": 7}],
                       "state": {"valid_from": "2000-01-01", "lifecycle": "verified", "tier": "machine"}}),
            )
            .approve_local("version", "h9")
            .node("/j/9", "judgment", json!({"decision_date": "2001-01-01"}))
            .version("j9", "/j/9", "Judgment nine.", json!({}))
    };
    let b = holding(db.batch());
    rec.rejected(
        "legal.required_edge.missing",
        db.commit(b).await,
        IV,
        "required_edge",
    );
    let b = holding(db.batch()).edge(
        "d9",
        "decided_in",
        "/h/9",
        "/j/9",
        json!({"evidence": {"version": {"ref": "h9"}, "byte_start": 0, "byte_len": 7}}),
    );
    rec.rejected(
        "legal.required_edge.proposed_edge",
        db.commit(b).await,
        IV,
        "required_edge",
    );
    let b = holding(db.batch())
        .edge(
            "d9v",
            "decided_in",
            "/h/9",
            "/j/9",
            json!({"evidence": {"version": {"ref": "h9"}, "byte_start": 0, "byte_len": 7},
                   "state": {"valid_from": "2000-01-01", "lifecycle": "verified", "tier": "machine"}}),
        )
        .approve_local("edge", "d9v");
    rec.accepted("legal.required_edge.satisfied", db.commit(b).await);

    let b = db.batch().node("/j/x", "judgment", json!({})).version(
        "jx",
        "/j/x",
        "Judgment.",
        json!({}),
    );
    rec.rejected(
        "legal.required_attr.missing",
        db.commit(b).await,
        IV,
        "required_attr",
    );
    let b = db
        .batch()
        .node("/j/y", "judgment", json!({"decision_date": ""}))
        .version("jy", "/j/y", "Judgment.", json!({}));
    rec.rejected(
        "legal.required_attr.empty",
        db.commit(b).await,
        IV,
        "required_attr",
    );
    let b = db
        .batch()
        .node("/j/z", "judgment", json!({"decision_date": "2020-02-02"}))
        .version("jz", "/j/z", "Judgment.", json!({}));
    rec.accepted("legal.required_attr.present", db.commit(b).await);

    let mut cdb = empty_db_with_pack(GoldenKind::Clinical, CLINICAL_PACK, true)
        .await
        .unwrap();
    let b = cdb
        .batch()
        .node("/substance/a", "substance", json!({"inn": "warfarin"}));
    rec.accepted("clinical.unique_attr.first", cdb.commit(b).await);
    let b = cdb
        .batch()
        .node("/substance/b", "substance", json!({"inn": "warfarin"}));
    rec.rejected(
        "clinical.unique_attr.duplicate",
        cdb.commit(b).await,
        IV,
        "unique_attr",
    );
    let b = cdb
        .batch()
        .node("/substance/c", "substance", json!({"inn": "heparin"}))
        .node("/substance/d", "substance", json!({"inn": "heparin"}));
    rec.rejected(
        "clinical.unique_attr.within_commit",
        cdb.commit(b).await,
        IV,
        "unique_attr",
    );

    let mut sdb = scenario_db(SCENARIO_PACK).await;
    let b = sdb
        .batch()
        .scope("x")
        .node("/s/1", "section", json!({}))
        .node("/s/2", "section", json!({}))
        .version("a", "/s/1", "Section text.", json!({}))
        .version("b", "/s/2", "Section text.", json!({}))
        .node("/r/1", "rule", json!({}))
        .version("r", "/r/1", "Rule text.", json!({}))
        .edge(
            "ok",
            "implements",
            "/r/1",
            "/s/1",
            verified("2000-01-01", None),
        )
        .approve_local("edge", "ok");
    rec.accepted("scenario.authority_order.src_lt_dst", sdb.commit(b).await);
    let b = sdb
        .batch()
        .edge(
            "bad",
            "implements",
            "/s/1",
            "/s/2",
            verified("2000-01-01", None),
        )
        .approve_local("edge", "bad");
    rec.rejected(
        "scenario.authority_order.equal",
        sdb.commit(b).await,
        IV,
        "authority_order",
    );
    let b = sdb
        .batch()
        .scope("x")
        .node("/s/9", "section", json!({}))
        .version(
            "s9",
            "/s/9",
            "Section text.",
            verified("2000-01-01", Some("2010-01-01")),
        )
        .approve_local("version", "s9")
        .node("/c/1", "case", json!({"date": "2001-01-01"}))
        .version("c", "/c/1", "Case.", json!({}));
    sdb.commit(b).await.unwrap();
    let b = sdb
        .batch()
        .edge("e1", "cites", "/c/1", "/s/9", verified("1995-01-01", None))
        .approve_local("edge", "e1");
    rec.rejected(
        "scenario.edge_valid_within.before",
        sdb.commit(b).await,
        IV,
        "edge_valid_within",
    );
    let b = sdb
        .batch()
        .edge(
            "e2",
            "cites",
            "/c/1",
            "/s/9",
            verified("2001-01-01", Some("2009-01-01")),
        )
        .approve_local("edge", "e2");
    rec.accepted("scenario.edge_valid_within.inside", sdb.commit(b).await);
}

async fn triggers(rec: &mut Rec) {
    let legal = normadb_conformance::golden::build(GoldenKind::Legal)
        .await
        .unwrap();
    let o = oracle(&legal).await;
    let head = legal.head().await.unwrap().0.tx;
    let e = |r: &str| EdgeId::new(legal.id(r).unwrap()).unwrap();
    let v = |r: &str| VersionId::new(legal.id(r).unwrap()).unwrap();
    let flagged_e = |id| {
        o.edge_state(id, head)
            .is_some_and(|s| s.flags.contains(FLAG_REVERIFY_NEEDED))
    };
    let flagged_v = |id| {
        o.version_state(id, head)
            .is_some_and(|s| s.flags.contains(FLAG_REVERIFY_NEEDED))
    };
    rec.check(
        "legal.trigger.edge_verified.amends",
        flagged_e(e("e_interprets")) && !flagged_e(e("e_cites")),
        "the interprets edge is flagged reverify_needed",
    );
    rec.check(
        "legal.trigger.edge_verified.overrules",
        !flagged_v(v("faragher_v1")) && !flagged_v(v("vance_v1")),
        "proposed follower versions are not far_versions targets",
    );

    let clinical = normadb_conformance::golden::build(GoldenKind::Clinical)
        .await
        .unwrap();
    let o = oracle(&clinical).await;
    let head = clinical.head().await.unwrap().0.tx;
    let cv = |r: &str| VersionId::new(clinical.id(r).unwrap()).unwrap();
    let fv = |id| {
        o.version_state(id, head)
            .is_some_and(|s| s.flags.contains(FLAG_REVERIFY_NEEDED))
    };
    rec.check(
        "clinical.trigger.version_ended",
        !fv(cv("ix_v1")) && !fv(cv("guideline_v1")) && !fv(cv("trial_v1")),
        "proposed claims supported by the closed label are not far_versions targets",
    );

    let mut db = scenario_db(SCENARIO_PACK).await;
    let b = db
        .batch()
        .scope("x")
        .node("/s/1", "section", json!({}))
        .version("s", "/s/1", "Section text.", verified("2000-01-01", None))
        .approve_local("version", "s")
        .node("/c/1", "case", json!({"date": "2001-01-01"}))
        .version("c", "/c/1", "Case text.", verified("2001-01-01", None))
        .approve_local("version", "c")
        .node("/c/2", "case", json!({"date": "2002-01-01"}))
        .version("c2", "/c/2", "Unverified case.", json!({}))
        .edge("e", "cites", "/c/1", "/s/1", json!({}))
        .edge("e2", "cites", "/c/2", "/s/1", json!({}));
    db.commit(b).await.unwrap();
    let b = db
        .batch()
        .change("version", "s", json!({"lifecycle": "retracted"}));
    let r = db.commit(b).await;
    let n = r.as_ref().map(|o| o.triggered).unwrap_or(0);
    rec.accepted("scenario.trigger.version_retracted", r);
    let o = oracle(&db).await;
    let head = db.head().await.unwrap().0.tx;
    let fv = |r: &str| {
        o.version_state(VersionId::new(db.id(r).unwrap()).unwrap(), head)
            .is_some_and(|s| s.flags.contains(FLAG_REVERIFY_NEEDED))
    };
    rec.check(
        "scenario.trigger.version_retracted",
        n == 1 && fv("c") && !fv("c2"),
        "one verified far version flagged",
    );

    let mut db = scenario_db(SCENARIO_PACK).await;
    let b = db
        .batch()
        .scope("x")
        .node("/s/a", "section", json!({}))
        .node("/s/b", "section", json!({}))
        .version("a", "/s/a", "A text.", json!({}))
        .version("b", "/s/b", "B text.", json!({}))
        .node("/r/1", "rule", json!({}))
        .node("/r/2", "rule", json!({}))
        .version("r1", "/r/1", "Rule.", json!({}))
        .version("r2", "/r/2", "Rule.", json!({}))
        .edge(
            "ref",
            "refines",
            "/s/a",
            "/s/b",
            verified("2000-01-01", None),
        )
        .approve_local("edge", "ref")
        .edge(
            "i1",
            "implements",
            "/r/1",
            "/s/b",
            json!({"state": {"valid_from": "1999-01-01", "tier": "machine"}}),
        )
        .edge(
            "i2",
            "implements",
            "/r/2",
            "/s/b",
            json!({"state": {"valid_from": "2005-01-01", "tier": "machine"}}),
        );
    db.commit(b).await.unwrap();
    let b = db
        .batch()
        .change("edge", "ref", json!({"lifecycle": "retracted"}));
    let r = db.commit(b).await;
    let n = r.as_ref().map(|o| o.triggered).unwrap_or(0);
    rec.accepted("scenario.trigger.edge_retracted", r);
    let o = oracle(&db).await;
    let head = db.head().await.unwrap().0.tx;
    let fe = |r: &str| {
        o.edge_state(EdgeId::new(db.id(r).unwrap()).unwrap(), head)
            .is_some_and(|s| s.flags.contains(FLAG_REVERIFY_NEEDED))
    };
    rec.check(
        "scenario.trigger.edge_retracted",
        n == 1 && fe("i1") && !fe("i2"),
        "only the edge valid at the event is flagged",
    );

    let mut db = scenario_db(SCENARIO_PACK).await;
    let mut b = db
        .batch()
        .scope("x")
        .node("/s/1", "section", json!({}))
        .version("s", "/s/1", "Section text.", verified("2000-01-01", None))
        .approve_local("version", "s");
    for i in 0..2 {
        let uri = format!("/r/{i}");
        b = b
            .node(&uri, "rule", json!({}))
            .version(&format!("r{i}"), &uri, "Rule text.", json!({}))
            .edge(&format!("e{i}"), "implements", &uri, "/s/1", json!({}));
    }
    db.commit(b).await.unwrap();
    let b = db
        .batch()
        .change("version", "s", json!({"valid_to": "2020-01-01"}));
    let r = db.commit(b).await;
    let n = r.as_ref().map(|o| o.triggered).unwrap_or(0);
    rec.accepted("scenario.trigger.version_ended", r);
    let o = oracle(&db).await;
    let head = db.head().await.unwrap().0.tx;
    let disputed = db.pack.flag_mask("disputed").unwrap();
    let fe = |r: &str| {
        o.edge_state(EdgeId::new(db.id(r).unwrap()).unwrap(), head)
            .is_some_and(|s| s.flags.bits() & disputed != 0)
    };
    rec.check(
        "scenario.trigger.version_ended",
        n == 2 && fe("e0") && fe("e1"),
        "both implementing edges are flagged disputed",
    );

    let mut db = scenario_db(SCENARIO_PACK).await;
    let mut b = db
        .batch()
        .scope("x")
        .node("/s/1", "section", json!({}))
        .version("s", "/s/1", "Section text.", verified("2000-01-01", None))
        .approve_local("version", "s");
    for i in 0..3 {
        let uri = format!("/r/{i}");
        b = b
            .node(&uri, "rule", json!({}))
            .version(&format!("r{i}"), &uri, "Rule text.", json!({}))
            .edge(&format!("e{i}"), "implements", &uri, "/s/1", json!({}));
    }
    db.commit(b).await.unwrap();
    let before = db.head().await.unwrap().0.tx;
    let b = db
        .batch()
        .change("version", "s", json!({"valid_to": "2020-01-01"}));
    rec.rejected(
        "scenario.trigger.max_targets",
        db.commit(b).await,
        ErrorCode::TriggerTooLarge,
        "trigger",
    );
    rec.check(
        "scenario.trigger.max_targets",
        db.head().await.unwrap().0.tx == before,
        "nothing committed",
    );
}

async fn reviews(rec: &mut Rec) {
    async fn setup() -> (GoldenDb, u64) {
        let mut db = scenario_db(SCENARIO_PACK).await;
        let b = db
            .batch()
            .scope("x")
            .node("/s/1", "section", json!({}))
            .version("s", "/s/1", "Section text.", json!({}));
        db.commit(b).await.unwrap();
        let id = db.id("s").unwrap();
        (db, id)
    }
    async fn review(
        db: &GoldenDb,
        who: &Identity,
        v: u64,
        verdict: &str,
    ) -> normadb_write::commit::ReviewTargetOutcome {
        let r = db
            .committer
            .submit_reviews(
                ReviewsRequest {
                    reviews: vec![ReviewSubmission {
                        target_type: TargetType::Version,
                        target_id: v,
                        verdict: verdict.into(),
                        tier: Some("reviewed".into()),
                        note: None,
                    }],
                    apply: true,
                },
                who,
            )
            .await
            .unwrap();
        r.targets[0].clone()
    }
    let human = |n: &str| ident(n, "human", &[Permission::Read, Permission::Review]);

    let (db, v) = setup().await;
    let a = review(&db, &human("bob"), v, "approve").await;
    let again = db
        .committer
        .submit_reviews(
            ReviewsRequest {
                reviews: vec![ReviewSubmission {
                    target_type: TargetType::Version,
                    target_id: v,
                    verdict: "approve".into(),
                    tier: Some("reviewed".into()),
                    note: None,
                }],
                apply: true,
            },
            &human("bob"),
        )
        .await;
    rec.rejected(
        "review.duplicate_review",
        again,
        ErrorCode::Conflict,
        "duplicate_review",
    );
    let c = review(&db, &human("carol"), v, "approve").await;
    rec.check(
        "review.distinct_principals",
        !a.verified && a.remaining_approvals == 1 && c.verified,
        "one principal counts once; a second principal verifies",
    );

    let (db, v) = setup().await;
    review(&db, &human(writer().principal.as_str()), v, "approve").await;
    let t = review(&db, &human("bob"), v, "approve").await;
    rec.check(
        "review.forbid_self_review",
        !t.verified && t.remaining_approvals == 1,
        "the committing principal's own approval does not count",
    );

    let (db, v) = setup().await;
    review(&db, &human(PRODUCER), v, "approve").await;
    let t = review(&db, &human("bob"), v, "approve").await;
    rec.check(
        "review.producer_is_not_the_author",
        t.verified,
        "the producer is free metadata: its approval counts",
    );

    let (db, v) = setup().await;
    review(
        &db,
        &ident("robo", "model", &[Permission::Read, Permission::Review]),
        v,
        "approve",
    )
    .await;
    let t = review(&db, &human("bob"), v, "approve").await;
    rec.check(
        "review.allowed_classes",
        !t.verified && t.remaining_approvals == 1,
        "a model-class approval does not count",
    );

    let (mut db, v) = setup().await;
    review(&db, &human("bob"), v, "approve").await;
    review(&db, &human("dave"), v, "reject").await;
    let t = review(&db, &human("carol"), v, "approve").await;
    rec.check(
        "review.reject_blocks",
        !t.verified && t.blocked_by_reject,
        "a reject blocks verification",
    );
    let b = db.batch().change(
        "version",
        "s",
        json!({"lifecycle": "verified", "tier": "reviewed"}),
    );
    rec.rejected(
        "review.reject_blocks.builder_path",
        db.commit(b).await,
        ErrorCode::ReviewRequired,
        "K7",
    );

    let mut db = scenario_db(SCENARIO_PACK).await;
    let b = db
        .batch()
        .scope("x")
        .node("/s/1", "section", json!({}))
        .version(
            "s",
            "/s/1",
            "Section text.",
            json!({"state": {"valid_from": "2000-01-01", "lifecycle": "verified", "tier": "reviewed"}}),
        )
        .approve_local("version", "s");
    rec.rejected(
        "review.min_approvals.builder_path",
        db.commit(b).await,
        ErrorCode::ReviewRequired,
        "K7",
    );

    let mut db = scenario_db(LEGAL_PACK).await;
    let b = db
        .batch()
        .node("/s/1", "statute_section", json!({}))
        .version("s", "/s/1", "Statute text.", json!({}));
    db.commit(b).await.unwrap();
    let b = db.batch().approve("version", "s", None).change(
        "version",
        "s",
        json!({"lifecycle": "verified"}),
    );
    rec.rejected(
        "legal.review.one_approval_is_not_enough",
        db.commit_as(b, &reviewer("bob")).await,
        ErrorCode::ReviewRequired,
        "K7",
    );
    let b = db.batch().approve("version", "s", None);
    db.commit_as(b, &reviewer("bob")).await.unwrap();
    let b = db.batch().approve("version", "s", None).change(
        "version",
        "s",
        json!({"lifecycle": "verified"}),
    );
    rec.accepted(
        "legal.review.two_distinct_humans",
        db.commit_as(b, &reviewer("carol")).await,
    );
    let o = oracle(&db).await;
    let head = db.head().await.unwrap().0.tx;
    rec.check(
        "legal.review.two_distinct_humans",
        o.version_state(VersionId::new(db.id("s").unwrap()).unwrap(), head)
            .is_some_and(|s| s.lifecycle == Lifecycle::Verified),
        "the version is verified",
    );

    let only_write = |n: &str| ident(n, "human", &[Permission::Read, Permission::Write]);
    let rejection = |db: &mut GoldenDb| {
        db.batch()
            .change("version", "s", json!({"lifecycle": "rejected"}))
    };
    let (mut db, v) = setup().await;
    let b = rejection(&mut db);
    rec.accepted(
        "review.withdraw_own_proposal",
        db.commit_as(b, &only_write(writer().principal.as_str()))
            .await,
    );
    let snap = db.committer.snapshot().await.unwrap();
    rec.check(
        "review.withdraw_own_proposal",
        snap.reviews(TargetType::Version, v).is_empty(),
        "the creator withdraws with write and no review is recorded",
    );
    let (mut db, v) = setup().await;
    let b = rejection(&mut db);
    rec.rejected(
        "review.reject_needs_review",
        db.commit_as(b, &only_write("dave")).await,
        ErrorCode::Forbidden,
        REJECT_NEEDS_REVIEW_RULE,
    );
    let b = rejection(&mut db);
    let tx = rec
        .accepted(
            "review.reject_records_a_review",
            db.commit_as(b, &reviewer("bob")).await,
        )
        .map(|o| o.tx);
    let snap = db.committer.snapshot().await.unwrap();
    let rows = snap.reviews(TargetType::Version, v);
    rec.check(
        "review.reject_records_a_review",
        tx.is_some_and(|t| {
            rows.len() == 1
                && (
                    rows[0].principal.as_str(),
                    rows[0].verdict.as_str(),
                    rows[0].tx,
                ) == ("bob", "reject", t)
        }),
        "a reject review by the rejecting principal is recorded at the commit",
    );

    let verified = || async {
        let mut db = scenario_db(SCENARIO_PACK).await;
        let b = db.batch().scope("x").node("/r/1", "rule", json!({})).version(
            "r",
            "/r/1",
            "Rule.",
            json!({"state": {"valid_from": "2000-01-01", "lifecycle": "verified", "tier": "machine"}}),
        );
        db.commit(b.approve_local("version", "r")).await.unwrap();
        let id = db.id("r").unwrap();
        (db, id)
    };
    let retraction = |db: &mut GoldenDb| {
        db.batch()
            .change("version", "r", json!({"lifecycle": "retracted"}))
    };
    let (mut db, v) = verified().await;
    let b = retraction(&mut db);
    rec.accepted(
        "review.retract_own_verified",
        db.commit_as(b, &only_write(writer().principal.as_str()))
            .await,
    );
    rec.check(
        "review.retract_own_verified",
        rejects(&db, v).await.is_empty(),
        "the creator retracts with write and no review is recorded",
    );
    let (mut db, v) = verified().await;
    let b = retraction(&mut db);
    rec.rejected(
        "review.retract_needs_review",
        db.commit_as(b, &only_write("dave")).await,
        ErrorCode::Forbidden,
        REJECT_NEEDS_REVIEW_RULE,
    );
    let b = retraction(&mut db);
    let tx = rec
        .accepted(
            "review.retract_records_a_review",
            db.commit_as(b, &reviewer("bob")).await,
        )
        .map(|o| o.tx);
    rec.check(
        "review.retract_records_a_review",
        tx.map(|t| vec![("bob".to_owned(), t)]) == Some(rejects(&db, v).await),
        "a reject review by the retracting principal is recorded at the commit",
    );
}

/// The principal and `tx` of each `reject` review of version `v`.
async fn rejects(db: &GoldenDb, v: u64) -> Vec<(String, Tx)> {
    let snap = db.committer.snapshot().await.unwrap();
    snap.reviews(TargetType::Version, v)
        .iter()
        .filter(|r| r.verdict == "reject")
        .map(|r| (r.principal.clone(), r.tx))
        .collect()
}

async fn operations(rec: &mut Rec) {
    let mut db = scenario_db(SCENARIO_PACK).await;
    let c2 = Committer::start(Arc::clone(&db.store), "writer-2")
        .await
        .unwrap();
    let b = db
        .batch()
        .scope("x")
        .node("/s/1", "section", json!({}))
        .version("v", "/s/1", "Text.", json!({}));
    b.check().unwrap();
    let staged = b.staged.clone();
    let first = db.commit(b).await;
    match first {
        Err(e) if e.code() == ErrorCode::NotCommitter => {
            rec.table.insert(
                "fencing.old_committer_is_fenced".into(),
                json!({"outcome": "rejected", "code": code_name(ErrorCode::NotCommitter)}),
            );
        }
        r => rec
            .failures
            .push(format!("fencing.old_committer_is_fenced: {r:?}")),
    }
    rec.check(
        "fencing.old_committer_is_fenced",
        db.committer.is_fenced(),
        "the old committer reports fenced",
    );
    let r = c2.stage_build_and_commit(&staged, &writer()).await;
    rec.accepted("fencing.new_committer_commits", r);
    let (head, _) = db.head().await.unwrap();
    rec.check(
        "fencing.new_committer_commits",
        head.writer.id == "writer-2" && head.writer.epoch == c2.epoch(),
        "the head carries the new writer's epoch",
    );

    let mut db = scenario_db(SCENARIO_PACK).await;
    let a = db
        .batch()
        .scope("x")
        .node("/s/1", "section", json!({}))
        .version("v", "/s/1", "One.", json!({}));
    let a_id = a.staged.meta.batch_id.clone();
    db.commit(a).await.unwrap();
    let b = db
        .batch()
        .change("version", "v", json!({"flags_set": ["disputed"]}));
    let b_id = b.staged.meta.batch_id.clone();
    db.commit(b).await.unwrap();
    let c = db
        .batch()
        .change("version", "v", json!({"valid_to": "2030-01-01"}));
    let c_id = c.staged.meta.batch_id.clone();
    db.commit(c).await.unwrap();
    let head_before = db.head().await.unwrap().0.tx;
    rec.rejected(
        "rollback.later_change_conflicts",
        db.committer
            .commit_rollback(std::slice::from_ref(&b_id), false, "x", &writer())
            .await,
        ErrorCode::Conflict,
        "rollback_conflict",
    );
    rec.rejected(
        "rollback.creator_with_later_changes_conflicts",
        db.committer
            .commit_rollback(std::slice::from_ref(&a_id), false, "x", &writer())
            .await,
        ErrorCode::Conflict,
        "rollback_conflict",
    );
    rec.check(
        "rollback.later_change_conflicts",
        db.head().await.unwrap().0.tx == head_before,
        "nothing committed",
    );
    let r = db
        .committer
        .commit_rollback(&[b_id, c_id], false, "bad batches", &writer())
        .await;
    rec.accepted("rollback.together_succeeds", r);
    let o = oracle(&db).await;
    let head = db.head().await.unwrap().0.tx;
    let vid = VersionId::new(db.id("v").unwrap()).unwrap();
    rec.check(
        "rollback.together_succeeds",
        o.version_state(vid, head)
            .is_some_and(|s| s.flags.bits() == 0 && s.valid_to == normadb_types::DAY_MAX),
        "the state from the first batch is restored",
    );
    let r = db
        .committer
        .commit_rollback(std::slice::from_ref(&a_id), true, "wrong source", &writer())
        .await;
    rec.accepted("rollback.withdraw_creator", r);
    let o = oracle(&db).await;
    let head = db.head().await.unwrap().0.tx;
    rec.check(
        "rollback.withdraw_creator",
        o.version_gone(vid, head),
        "the created version is withdrawn",
    );

    Box::pin(erasure_overrides_pins(rec)).await;
}

async fn erasure_overrides_pins(rec: &mut Rec) {
    use normadb_maint::{
        check_exact_replay, create_pin, get_pin, run_erasure_pipeline, verify, VerifyCheck,
    };
    let mut db = empty_db_with_pack(GoldenKind::Legal, LEGAL_PACK, false)
        .await
        .unwrap();
    let b = db
        .batch()
        .node("/s/1", "statute_section", json!({}))
        .version("secret", "/s/1", "Confidential rule on wages.", json!({}))
        .passage_at("secret", 0, 0, 27, None)
        .node("/s/2", "statute_section", json!({}))
        .version("keep", "/s/2", "Public rule on wages.", json!({}))
        .passage_at("keep", 0, 0, 21, None);
    db.commit(b).await.unwrap();
    let (t, _) = db.head().await.unwrap();
    let held: Vec<String> = t
        .segments
        .iter()
        .flat_map(|s| s.canonical.iter().map(|f| f.path.clone()))
        .collect();
    create_pin(&db.store, "audit", t.tx, "alice", "evidence", None)
        .await
        .unwrap();
    let secret = db.id("secret").unwrap();
    let r = db
        .committer
        .commit_erase(
            &[(TargetType::Version, secret)],
            "court order",
            false,
            &writer(),
        )
        .await;
    rec.accepted("D28.erase_pinned_version", r);
    let report = run_erasure_pipeline(&db.committer, true).await.unwrap();
    let mut gone = true;
    for f in &held {
        gone &= db.store.client().get_opt(f).await.unwrap().is_none();
    }
    rec.check(
        "D28.erase_pinned_version",
        gone && report.compactions.len() == 1 && get_pin(&db.store, "audit").await.is_ok(),
        "the pinned commit's segment files are deleted; the pin stays",
    );
    let e = check_exact_replay(&db.store, t.tx).await;
    rec.rejected(
        "D28.exact_replay_of_pinned_commit",
        e,
        ErrorCode::ReplayUnavailable,
        "erased",
    );
    let v = verify(&db.store, &VerifyCheck::ALL).await.unwrap();
    rec.check(
        "D28.erase_pinned_version",
        v.passed,
        "verify passes after physical erasure",
    );
}

/// A verified state with an optional `asserted_at`.
fn vst(from: &str, to: Option<&str>, asserted: Option<&str>) -> Value {
    let mut v = verified(from, to);
    if let Some(a) = asserted {
        v["state"]["asserted_at"] = json!(a);
    }
    v
}

/// A verified void version's object (K15: empty text, no passages).
fn void_v(from: &str, to: Option<&str>, asserted: &str) -> Value {
    let mut v = vst(from, to, Some(asserted));
    v["void"] = json!(true);
    v
}

/// A lookup of `uri` by a reader holding `labels`.
async fn look(
    db: &GoldenDb,
    uri: &str,
    as_of: &str,
    cutoff: Option<&str>,
    history: bool,
    labels: &[&str],
) -> Vec<LookupVersion> {
    let req: LookupRequest = serde_json::from_value(json!({
        "uris": [uri], "as_of": as_of, "assertion_cutoff": cutoff, "history": history,
        "lifecycle": ["proposed", "verified"]
    }))
    .unwrap();
    db.engine
        .lookup(&reader(labels).unwrap(), &req)
        .await
        .unwrap()
        .results
        .into_iter()
        .next()
        .flatten()
        .map(|r| r.versions)
        .unwrap_or_default()
}

/// The version IDs of a lookup.
fn ids(vs: &[LookupVersion]) -> Vec<u64> {
    vs.iter().map(|v| v.version_id().get()).collect()
}

/// A query of the nodes `uris` by a reader holding `labels`.
async fn query(
    db: &GoldenDb,
    text: &str,
    as_of: &str,
    cutoff: Option<&str>,
    filter: Value,
    labels: &[&str],
) -> QueryResponse {
    let req: QueryRequest = serde_json::from_value(json!({
        "query": {"text": text}, "as_of": as_of, "assertion_cutoff": cutoff,
        "lifecycle": ["proposed", "verified"], "filter": filter, "closure": null
    }))
    .unwrap();
    db.engine
        .query(&reader(labels).unwrap(), &req)
        .await
        .unwrap()
}

/// The negative treatment kinds of the first item of a query.
fn treatment(r: &QueryResponse) -> Vec<String> {
    r.pack
        .items
        .first()
        .map(|i| i.treatment.iter().map(|t| t.kind.clone()).collect())
        .unwrap_or_default()
}

fn d(s: &str) -> Day {
    Day::parse_iso(s).unwrap()
}

/// The change log rows of commit `tx`.
async fn changes(db: &GoldenDb, tx: Tx) -> Vec<ChangeRow> {
    let bytes = db
        .store
        .client()
        .get(&layout::change_path(tx))
        .await
        .unwrap();
    let batches = ParquetFormat::new().scan(&bytes, None, None).unwrap();
    batches_to_rows(&batches).unwrap()
}

/// Plan §6 scenario 1: the motivating retroactive amendment.
async fn motivating_case(rec: &mut Rec) {
    let mut db = scenario_db(SCENARIO_PACK).await;
    let b = db
        .batch()
        .scope("x")
        .node("/t1", "section", json!({}))
        .version(
            "v1",
            "/t1",
            "Original text.",
            vst("2020-01-01", None, Some("2019-12-01")),
        )
        .approve_local("version", "v1");
    db.commit(b).await.unwrap();
    let b = db
        .batch()
        .version(
            "v2",
            "/t1",
            "Amended text.",
            vst("2024-01-01", None, Some("2024-12-01")),
        )
        .approve_local("version", "v2");
    rec.accepted("T1.motivating.retroactive_amendment", db.commit(b).await);
    let (v1, v2) = (db.id("v1").unwrap(), db.id("v2").unwrap());
    let now = look(&db, "/t1", "2024-05-01", None, false, &[]).await;
    rec.check(
        "T1.motivating.no_cutoff",
        ids(&now) == [v2],
        "as_of 2024-05-01 without a cutoff returns the amendment",
    );
    let then = look(&db, "/t1", "2024-05-01", Some("2024-05-01"), false, &[]).await;
    rec.check(
        "T1.motivating.cutoff",
        ids(&then) == [v1]
            && then[0]
                .as_current()
                .is_some_and(|c| c.version.effective_to.is_none()),
        "with cutoff 2024-05-01 the original is returned with effective_to null",
    );
    let before = look(&db, "/t1", "2023-06-01", None, false, &[]).await;
    rec.check(
        "T1.motivating.effective_to",
        ids(&before) == [v1]
            && before[0]
                .as_current()
                .is_some_and(|c| c.version.effective_to == Some(d("2024-01-01"))),
        "at as_of 2023-06-01 the original's effective_to is 2024-01-01",
    );
    let hist = look(&db, "/t1", "2024-05-01", None, true, &[]).await;
    let eff = |v: &LookupVersion| {
        v.as_history()
            .map(|h| {
                h.effective
                    .iter()
                    .map(|e| (e.from, e.to))
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default()
    };
    rec.check(
        "T1.motivating.history",
        ids(&hist) == [v1, v2]
            && eff(&hist[0]) == [(Some(d("2020-01-01")), Some(d("2024-01-01")))]
            && eff(&hist[1]) == [(Some(d("2024-01-01")), None)],
        "lookup(history: true) ends the original's effective interval at 2024-01-01",
    );
    let hist = look(&db, "/t1", "2024-05-01", Some("2024-05-01"), true, &[]).await;
    rec.check(
        "T1.motivating.history_cutoff",
        ids(&hist) == [v1] && eff(&hist[0]) == [(Some(d("2020-01-01")), None)],
        "lookup(history: true) honours the cutoff (G-TIME)",
    );
}

/// Plan §6 scenario 2: void versions.
#[expect(
    clippy::too_many_lines,
    reason = "one scenario per function keeps the published sequence readable"
)]
async fn void_versions(rec: &mut Rec) {
    let mut db = scenario_db(SCENARIO_PACK).await;
    let mut b = db.batch().scope("x");
    for (n, uri) in ["/t2/r", "/t2/a", "/t2/s", "/t2/e"].iter().enumerate() {
        let r = format!("o{n}");
        b = b
            .node(uri, "section", json!({}))
            .version(
                &r,
                uri,
                "In force.",
                vst("2000-01-01", None, Some("1999-06-01")),
            )
            .approve_local("version", &r);
    }
    let b = b
        .node("/t2/rule", "rule", json!({}))
        .version("rule", "/t2/rule", "A rule.", json!({}))
        .edge("impl", "implements", "/t2/rule", "/t2/e", json!({}));
    db.commit(b).await.unwrap();
    let o = |n: usize| db.id(&format!("o{n}")).unwrap();
    let (o0, o1, o2, o3) = (o(0), o(1), o(2), o(3));

    let b = db
        .batch()
        .version("rep", "/t2/r", "", void_v("2015-01-01", None, "2014-12-01"))
        .approve_local("version", "rep");
    rec.accepted("T2.void.repeal", db.commit(b).await);
    let after = look(&db, "/t2/r", "2016-01-01", None, false, &[]).await;
    let before = look(&db, "/t2/r", "2010-01-01", None, false, &[]).await;
    let early = look(&db, "/t2/r", "2016-01-01", Some("2014-01-01"), false, &[]).await;
    let hist = look(&db, "/t2/r", "2016-01-01", None, true, &[]).await;
    rec.check(
        "T2.void.repeal",
        after.is_empty()
            && ids(&before) == [o0]
            && ids(&early) == [o0]
            && hist.len() == 2
            && hist[1].as_history().is_some_and(|h| h.void),
        "nothing after the repeal; the old text before it and at earlier cutoffs; \
         history lists the void version",
    );

    let b = db
        .batch()
        .version("ann", "/t2/a", "", void_v("2000-01-01", None, "2005-03-01"))
        .approve_local("version", "ann");
    rec.accepted("T2.void.annulment", db.commit(b).await);
    let now = look(&db, "/t2/a", "2003-01-01", None, false, &[]).await;
    let early = look(&db, "/t2/a", "2003-01-01", Some("2004-01-01"), false, &[]).await;
    rec.check(
        "T2.void.annulment",
        now.is_empty() && ids(&early) == [o1],
        "annulled from the start; the law still appears at earlier cutoffs",
    );

    let b = db
        .batch()
        .version(
            "sus",
            "/t2/s",
            "",
            void_v("2016-01-01", Some("2018-01-01"), "2015-06-01"),
        )
        .approve_local("version", "sus");
    rec.accepted("T2.void.suspension", db.commit(b).await);
    let during = look(&db, "/t2/s", "2017-01-01", None, false, &[]).await;
    let after = look(&db, "/t2/s", "2019-01-01", None, false, &[]).await;
    rec.check(
        "T2.void.suspension",
        during.is_empty() && ids(&after) == [o2],
        "the old version resumes after the window with no further write",
    );

    let b = db
        .batch()
        .version(
            "rep2",
            "/t2/e",
            "",
            void_v("2010-01-01", None, "2009-06-01"),
        )
        .approve_local("version", "rep2");
    let r = db.commit(b).await;
    let fired = r.as_ref().map(|o| o.triggered).unwrap_or(0);
    rec.accepted("T2.void.reenactment.repeal", r);
    rec.check(
        "T2.void.reenactment.repeal",
        fired == 1,
        "the repeal fires version_ended on the implementing edge",
    );
    let b = db
        .batch()
        .version(
            "re",
            "/t2/e",
            "Re-enacted.",
            vst("2020-01-01", None, Some("2019-06-01")),
        )
        .approve_local("version", "re");
    let r = db.commit(b).await;
    let fired = r.as_ref().map(|o| o.triggered).unwrap_or(0);
    rec.accepted("T2.void.reenactment", r);
    let re = db.id("re").unwrap();
    let gap = look(&db, "/t2/e", "2015-01-01", None, false, &[]).await;
    let back = look(&db, "/t2/e", "2021-01-01", None, false, &[]).await;
    let old = look(&db, "/t2/e", "2005-01-01", None, false, &[]).await;
    let early = look(&db, "/t2/e", "2021-01-01", Some("2019-01-01"), false, &[]).await;
    rec.check(
        "T2.void.reenactment",
        gap.is_empty() && ids(&back) == [re] && ids(&old) == [o3] && early.is_empty(),
        "repealed 2010-2020, re-enacted from 2020; before the re-enactment's \
         assertion the repeal still holds",
    );
    rec.check(
        "T2.void.reenactment.version_ended_not_fired",
        fired == 0,
        "superseding a void version does not fire version_ended",
    );
    let (head, _) = db.head().await.unwrap();
    let orc = oracle(&db).await;
    let seg = orc.version_segment(VersionId::new(db.id("rep2").unwrap()).unwrap());
    let patched = head
        .segments
        .iter()
        .find(|s| Some(s.id) == seg)
        .is_some_and(|s| s.patch.is_some());
    let rebuilt = rebuilt_sidecar_hashes(&db.store, &head, &db.pack)
        .await
        .unwrap();
    rec.check(
        "T2.void.reenactment.patch_override",
        patched && rebuilt == manifest_sidecar_hashes(&head),
        "the void version gets a patch override that rebuilds from canonical rows",
    );

    let b = db.batch().version(
        "bad",
        "/t2/r",
        "Not empty.",
        void_v("2030-01-01", None, "2029-01-01"),
    );
    rec.rejected("K15.void_with_text", db.commit(b).await, IV, "K15");
    let b = db
        .batch()
        .scope("x")
        .node("/t2/c", "case", json!({"date": "2001-01-01"}))
        .version("cv", "/t2/c", "", void_v("2001-01-01", None, "2001-01-01"));
    rec.rejected(
        "K15.void_without_supersession",
        db.commit(b).await,
        IV,
        "K15",
    );
}

/// Plan §6 scenario 3: K9 under supersession.
async fn k9_supersession(rec: &mut Rec) {
    let mut db = scenario_db(SCENARIO_PACK).await;
    let b = db
        .batch()
        .scope("x")
        .node("/t3", "section", json!({}))
        .version(
            "v1",
            "/t3",
            "First.",
            vst("2000-01-01", None, Some("2005-01-01")),
        )
        .approve_local("version", "v1")
        .node("/t3/u", "section", json!({}))
        .version("u1", "/t3/u", "Undated.", vst("2000-01-01", None, None))
        .approve_local("version", "u1");
    db.commit(b).await.unwrap();
    let b = db
        .batch()
        .version(
            "v2",
            "/t3",
            "Same day.",
            vst("2010-01-01", None, Some("2005-01-01")),
        )
        .approve_local("version", "v2");
    rec.rejected("K9.same_day_overlap", db.commit(b).await, IV, "K9");
    let b = db
        .batch()
        .version("v3", "/t3", "Undated.", vst("2010-01-01", None, None))
        .approve_local("version", "v3");
    rec.rejected("K9.undated_overlaps_dated", db.commit(b).await, IV, "K9");
    let b = db
        .batch()
        .version("u2", "/t3/u", "Undated too.", vst("2010-01-01", None, None))
        .approve_local("version", "u2");
    rec.rejected("K9.undated_overlaps_undated", db.commit(b).await, IV, "K9");
    let b = db
        .batch()
        .version(
            "v4",
            "/t3",
            "Later.",
            vst("2010-01-01", None, Some("2009-01-01")),
        )
        .approve_local("version", "v4");
    rec.accepted("K9.distinct_days", db.commit(b).await);

    let mut b = db.batch().scope("x").node("/t3/big", "rule", json!({}));
    let start = d("2000-01-01");
    for i in 0..4_097 {
        let from = start.checked_add_days(i).unwrap();
        let to = from.checked_add_days(1).unwrap();
        b = b.version(
            &format!("big{i}"),
            "/t3/big",
            "x",
            json!({"state": {"valid_from": from.to_iso_string().unwrap(),
                             "valid_to": to.to_iso_string().unwrap(),
                             "lifecycle": "verified", "tier": "machine"}}),
        );
    }
    rec.rejected("K9.resolution_set_cap", db.commit(b).await, IV, "K9");
}

/// Plan §6 scenario 4: no `asserted_at` anywhere behaves bitemporally.
async fn bitemporal_degenerate(rec: &mut Rec) {
    let mut db = scenario_db(SCENARIO_PACK).await;
    let b = db
        .batch()
        .scope("x")
        .node("/t4", "section", json!({}))
        .version("v1", "/t4", "Old.", vst("2000-01-01", None, None))
        .approve_local("version", "v1");
    db.commit(b).await.unwrap();
    let b = db
        .batch()
        .change("version", "v1", json!({"valid_to": "2010-01-01"}))
        .version("v2", "/t4", "New.", vst("2010-01-01", None, None))
        .approve_local("version", "v2");
    rec.accepted("T4.bitemporal.close_without_note", db.commit(b).await);
    let a = look(&db, "/t4", "2005-01-01", None, false, &[]).await;
    let b = look(&db, "/t4", "2015-01-01", None, false, &[]).await;
    rec.check(
        "T4.bitemporal.close_without_note",
        ids(&a) == [db.id("v1").unwrap()] && ids(&b) == [db.id("v2").unwrap()],
        "closed intervals select the version, as in the bitemporal model",
    );
}

/// Plan §6 scenario 5 and K8, K14: corrections of time coordinates.
#[expect(
    clippy::too_many_lines,
    reason = "one scenario per function keeps the published sequence readable"
)]
async fn corrections(rec: &mut Rec) {
    let mut db = scenario_db(SCENARIO_PACK).await;
    let b = db
        .batch()
        .scope("x")
        .node("/t5", "section", json!({}))
        .version(
            "v",
            "/t5",
            "Dated.",
            vst("2000-01-01", None, Some("1999-06-01")),
        )
        .approve_local("version", "v")
        .node("/t5/r", "rule", json!({}))
        .version("r", "/t5/r", "Rule.", json!({}))
        .edge(
            "e",
            "implements",
            "/t5/r",
            "/t5",
            json!({"state": {"valid_from": "2001-01-01", "asserted_at": "2001-01-01",
                             "tier": "machine"}}),
        );
    db.commit(b).await.unwrap();
    let vid = VersionId::new(db.id("v").unwrap()).unwrap();
    let b = db
        .batch()
        .change("version", "v", json!({"valid_to": "2010-01-01"}));
    rec.rejected(
        "K13.dated_version_without_note",
        db.commit(b).await,
        IV,
        "K13",
    );
    let note = "consolidation error";
    let b = db
        .batch()
        .change_noted("version", "v", json!({"valid_to": "2010-01-01"}), note);
    let fix_id = b.staged.meta.batch_id.clone();
    let r = db.commit(b).await;
    let tx = r.as_ref().map(|o| o.tx).ok();
    rec.accepted("K13.dated_version_with_note", r);
    let o = oracle(&db).await;
    let head = db.head().await.unwrap().0.tx;
    let logged = match tx {
        Some(t) => changes(&db, t)
            .await
            .iter()
            .any(|c| c.op == ChangeRow::OP_CORRECT && c.id == vid.get()),
        None => false,
    };
    rec.check(
        "K13.dated_version_with_note",
        o.version_state(vid, head).is_some_and(|s| {
            s.correction.as_deref() == Some(note) && s.valid_to == d("2010-01-01")
        }) && logged,
        "the note is persisted in canonical version_state and logged as correct",
    );
    let r = db
        .committer
        .commit_rollback(std::slice::from_ref(&fix_id), false, "undo", &writer())
        .await;
    rec.accepted("K13.rollback_without_note", r);
    let o = oracle(&db).await;
    let head = db.head().await.unwrap().0.tx;
    rec.check(
        "K13.rollback_without_note",
        o.version_state(vid, head)
            .is_some_and(|s| s.valid_to == normadb_types::DAY_MAX),
        "the rollback restores the open interval without a note",
    );

    let b = db.batch().change(
        "edge",
        "e",
        json!({"valid_to": "2012-01-01", "end_asserted_at": "2012-06-01"}),
    );
    rec.accepted("K13.open_edge_close", db.commit(b).await);
    let b = db
        .batch()
        .change("edge", "e", json!({"end_asserted_at": "2013-01-01"}));
    rec.rejected(
        "K13.dated_edge_end_without_note",
        db.commit(b).await,
        IV,
        "K13",
    );
    let b = db.batch().change_noted(
        "edge",
        "e",
        json!({"end_asserted_at": "2013-01-01"}),
        "the repeal was published later",
    );
    rec.accepted("K13.dated_edge_end_with_note", db.commit(b).await);
    let b = db
        .batch()
        .scope("x")
        .node("/t5/u", "section", json!({}))
        .version("u", "/t5/u", "Undated.", vst("2000-01-01", None, None))
        .approve_local("version", "u");
    db.commit(b).await.unwrap();
    let b = db.batch().change(
        "version",
        "u",
        json!({"asserted_at": "1999-01-01", "valid_to": "2020-01-01"}),
    );
    rec.accepted("K13.undated_changes_freely", db.commit(b).await);

    let b = db.batch().edge(
        "e2",
        "implements",
        "/t5/r",
        "/t5",
        json!({"state": {"valid_from": "2001-01-01", "asserted_at": "2001-01-01",
                         "end_asserted_at": "2002-01-01", "tier": "machine"}}),
    );
    rec.rejected("K14.open_edge_with_end", db.commit(b).await, IV, "K14");
    let b = db.batch().edge(
        "e3",
        "implements",
        "/t5/r",
        "/t5",
        json!({"state": {"valid_from": "2001-01-01", "valid_to": "2003-01-01",
                         "asserted_at": "2001-01-01", "end_asserted_at": "2000-01-01",
                         "tier": "machine"}}),
    );
    rec.rejected("K14.end_before_assertion", db.commit(b).await, IV, "K14");

    let b = db
        .batch()
        .scope("x")
        .node("/t5/c", "case", json!({"date": "2001-01-01"}))
        .version("c", "/t5/c", "Case.", json!({}))
        .edge("ov", "overturns", "/t5/c", "/t5", json!({}));
    rec.rejected("K8.assertion_required", db.commit(b).await, IV, "K8");
}

/// Plan §6 scenario 6: edges under a cutoff.
async fn edges_with_cutoff(rec: &mut Rec) {
    let mut db = scenario_db(SCENARIO_PACK).await;
    let b = db
        .batch()
        .scope("x")
        .node("/t6/s", "section", json!({}))
        .version(
            "s",
            "/t6/s",
            "Treated section alpha.",
            vst("2000-01-01", None, Some("1999-06-01")),
        )
        .passage("s", 0, "Treated section alpha.", None)
        .approve_local("version", "s")
        .node("/t6/u", "section", json!({}))
        .version(
            "u",
            "/t6/u",
            "Doubted section beta.",
            vst("2000-01-01", None, Some("1999-06-01")),
        )
        .passage("u", 0, "Doubted section beta.", None)
        .approve_local("version", "u")
        .node("/t6/c", "case", json!({"date": "2000-01-01"}))
        .version(
            "c",
            "/t6/c",
            "Case.",
            vst("2000-01-01", None, Some("2000-01-01")),
        )
        .passage("c", 0, "Case.", None)
        .approve_local("version", "c")
        .edge(
            "ov",
            "overturns",
            "/t6/c",
            "/t6/s",
            json!({"state": {"valid_from": "2015-01-01", "asserted_at": "2015-01-01",
                             "tier": "machine"}}),
        )
        .edge(
            "dh",
            "doubts",
            "/t6/c",
            "/t6/s",
            json!({"state": {"valid_from": "2001-01-01", "valid_to": "2010-01-01",
                             "asserted_at": "2001-01-01", "end_asserted_at": "2012-01-01",
                             "tier": "machine"}}),
        )
        .edge(
            "du",
            "doubts",
            "/t6/c",
            "/t6/u",
            json!({"state": {"valid_from": "2001-01-01", "tier": "machine"}}),
        );
    rec.accepted("T6.edges.historically_ended_edge", db.commit(b).await);
    let s = json!({"nodes": ["/t6/s"]});
    let now = query(&db, "alpha", "2020-01-01", None, s.clone(), &[]).await;
    let early = query(
        &db,
        "alpha",
        "2020-01-01",
        Some("2014-01-01"),
        s.clone(),
        &[],
    )
    .await;
    rec.check(
        "T6.edges.treatment_after_cutoff",
        treatment(&now) == ["overturns"]
            && treatment(&early).is_empty()
            && early.pack.items.len() == 1,
        "a negative edge asserted after the cutoff produces no treatment",
    );
    let ended = query(&db, "alpha", "2011-01-01", None, s.clone(), &[]).await;
    let unknown_end = query(
        &db,
        "alpha",
        "2011-01-01",
        Some("2011-06-01"),
        s.clone(),
        &[],
    )
    .await;
    let known_end = query(&db, "alpha", "2011-01-01", Some("2013-01-01"), s, &[]).await;
    rec.check(
        "T6.edges.end_asserted_after_cutoff",
        treatment(&ended).is_empty()
            && treatment(&unknown_end) == ["doubts"]
            && treatment(&known_end).is_empty(),
        "an edge end asserted after the cutoff is ignored",
    );
    let u = json!({"nodes": ["/t6/u"]});
    let open = query(&db, "beta", "2020-01-01", None, u.clone(), &[]).await;
    let bounded = query(&db, "beta", "2020-01-01", Some("2020-01-01"), u, &[]).await;
    rec.check(
        "T6.edges.undated_only_negative_edges",
        treatment(&open) == ["doubts"]
            && treatment(&bounded).is_empty()
            && bounded.pack.items.len() == 1,
        "an undated-only negative edge yields no treatment under a bounded cutoff (hast)",
    );
}

/// Plan §6 scenario 7: undated rows under a bounded cutoff.
async fn undated_rows(rec: &mut Rec) {
    let mut db = scenario_db(SCENARIO_PACK).await;
    let b = db
        .batch()
        .scope("x")
        .node("/t7/a", "section", json!({}))
        .version(
            "a",
            "/t7/a",
            "Alpha undated.",
            vst("2000-01-01", None, None),
        )
        .passage("a", 0, "Alpha undated.", None)
        .approve_local("version", "a")
        .node("/t7/r", "rule", json!({}))
        .version("r", "/t7/r", "Alpha rule undated.", json!({}))
        .passage("r", 0, "Alpha rule undated.", None);
    db.commit(b).await.unwrap();
    let b = db
        .batch()
        .scope("x")
        .node("/t7/c", "section", json!({}))
        .version(
            "c",
            "/t7/c",
            "Alpha dated.",
            vst("2000-01-01", None, Some("2020-01-01")),
        )
        .passage("c", 0, "Alpha dated.", None)
        .approve_local("version", "c")
        .node("/t7/d", "section", json!({}))
        .version(
            "d",
            "/t7/d",
            "Alpha undated too.",
            vst("2000-01-01", None, None),
        )
        .passage("d", 0, "Alpha undated too.", None)
        .approve_local("version", "d")
        .node("/t7/e", "section", json!({}))
        .version(
            "e",
            "/t7/e",
            "Alpha restricted.",
            json!({"state": {"valid_from": "2000-01-01", "tier": "machine",
                             "acl": {"allow": ["team:a"], "deny": []}}}),
        )
        .passage("e", 0, "Alpha restricted.", None)
        .node("/t7/b", "section", json!({}))
        .version(
            "b",
            "/t7/b",
            "Alpha dated early.",
            vst("2000-01-01", None, Some("2005-01-01")),
        )
        .approve_local("version", "b")
        .passage("b", 0, "Alpha dated early.", None)
        .node("/t7/v", "section", json!({}))
        .version(
            "v0",
            "/t7/v",
            "Alpha voided.",
            vst("2000-01-01", None, Some("1999-01-01")),
        )
        .passage("v0", 0, "Alpha voided.", None)
        .approve_local("version", "v0")
        .version("v1", "/t7/v", "", void_v("2000-01-01", None, "2000-01-01"))
        .approve_local("version", "v1");
    db.commit(b).await.unwrap();
    let count = |r: &QueryResponse| r.pack.omitted.undated_versions;
    let all = json!({});
    let public = query(
        &db,
        "alpha",
        "2021-01-01",
        Some("2010-01-01"),
        all.clone(),
        &[],
    )
    .await;
    let team = query(
        &db,
        "alpha",
        "2021-01-01",
        Some("2010-01-01"),
        all.clone(),
        &["team:a"],
    )
    .await;
    let rules = query(
        &db,
        "alpha",
        "2021-01-01",
        Some("2010-01-01"),
        json!({"kinds": ["rule"]}),
        &[],
    )
    .await;
    let open = query(&db, "alpha", "2021-01-01", None, all, &[]).await;
    rec.check(
        "T7.undated.counted",
        count(&public) == 3
            && public
                .pack
                .items
                .iter()
                .map(|i| i.node.uri.as_str())
                .collect::<Vec<_>>()
                == ["/t7/b"],
        "undated rows are excluded and counted, also in all-undated segments and \
         segments whose dated rows are all after the cutoff",
    );
    rec.check(
        "T7.undated.acl_and_filters",
        count(&team) == 4 && count(&rules) == 1 && count(&open) == 0,
        "the count respects ACLs and filters, and is 0 when unbounded",
    );
}

/// Plan §6 scenario 8: supersession by a version the caller cannot see.
async fn hidden_successor(rec: &mut Rec) {
    let mut db = scenario_db(SCENARIO_PACK).await;
    let b = db
        .batch()
        .scope("x")
        .node("/t8", "section", json!({}))
        .version(
            "v1",
            "/t8",
            "Public text.",
            vst("2000-01-01", None, Some("1999-06-01")),
        )
        .approve_local("version", "v1")
        .version(
            "v2",
            "/t8",
            "Sealed amendment.",
            json!({"state": {"valid_from": "2010-01-01", "asserted_at": "2009-06-01",
                             "lifecycle": "verified", "tier": "machine",
                             "acl": {"allow": ["court:sealed"], "deny": []}}}),
        )
        .approve_local("version", "v2");
    rec.accepted("T8.hidden_successor", db.commit(b).await);
    let public = look(&db, "/t8", "2015-01-01", None, false, &[]).await;
    let sealed = look(&db, "/t8", "2015-01-01", None, false, &["court:sealed"]).await;
    let early = look(&db, "/t8", "2015-01-01", Some("2009-01-01"), false, &[]).await;
    let old = look(&db, "/t8", "2005-01-01", None, false, &[]).await;
    rec.check(
        "T8.hidden_successor",
        public.is_empty()
            && ids(&sealed) == [db.id("v2").unwrap()]
            && ids(&early) == [db.id("v1").unwrap()]
            && ids(&old) == [db.id("v1").unwrap()],
        "the visible predecessor is ineligible and nothing else is revealed",
    );
}

async fn tritemporal(rec: &mut Rec) {
    Box::pin(motivating_case(rec)).await;
    Box::pin(void_versions(rec)).await;
    Box::pin(k9_supersession(rec)).await;
    Box::pin(bitemporal_degenerate(rec)).await;
    Box::pin(corrections(rec)).await;
    Box::pin(edges_with_cutoff(rec)).await;
    Box::pin(undated_rows(rec)).await;
    Box::pin(hidden_successor(rec)).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn commit_scenarios_have_the_published_outcomes() {
    let mut rec = Rec::default();
    Box::pin(kernel(&mut rec)).await;
    pack_invariants(&mut rec).await;
    Box::pin(triggers(&mut rec)).await;
    Box::pin(reviews(&mut rec)).await;
    Box::pin(operations(&mut rec)).await;
    Box::pin(tritemporal(&mut rec)).await;
    assert!(
        rec.failures.is_empty(),
        "scenario failures:\n{}",
        rec.failures.join("\n")
    );
    let keys: Vec<&String> = rec.table.keys().collect();
    for k in 1..=15 {
        assert!(
            keys.iter().any(|x| x.starts_with(&format!("K{k}."))),
            "no scenario for K{k}"
        );
    }
    for inv in [
        "acyclic",
        "cardinality_any_day",
        "cardinality_ever",
        "authority_order",
        "required_edge",
        "required_attr",
        "unique_attr",
        "edge_valid_within",
    ] {
        assert!(
            keys.iter().any(|x| x.contains(inv)),
            "no scenario for {inv}"
        );
    }
    for ev in [
        "edge_verified",
        "version_ended",
        "version_retracted",
        "edge_retracted",
    ] {
        assert!(keys.iter().any(|x| x.contains(ev)), "no scenario for {ev}");
    }
    let rejected = rec
        .table
        .values()
        .filter(|v| v["outcome"] == "rejected")
        .count();
    let doc = json!({
        "normadb": "0.1",
        "scenarios": rec.table.len(),
        "rejected": rejected,
        "outcomes": rec.table,
    });
    check_vector_file(FILE, &doc).unwrap();
}
