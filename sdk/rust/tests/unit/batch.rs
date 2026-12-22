use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use normadb_client::{
    chunk_paragraphs, BatchOptions, BatchSession, BatchState, ChangeSet, ErrorKind, InputPassage,
    InputState, InputTable, NormaError, StatePatchSet, TargetId,
};
use serde_json::{json, Value};

use crate::{not_found, offline, ok, src, Mock, Seen};

fn status(state: &str, extra: Value) -> Value {
    crate::merge(
        json!({"batch_id": "01JB", "state": state, "tx": null, "assigned":
            {"nodes": {}, "versions": {}, "edges": {}, "mentions": {}}, "triggered": 0,
            "error": null}),
        extra,
    )
}

fn offline_batch() -> BatchSession {
    offline().database("db").attach_batch("01JTESTBATCH")
}

fn lines(b: &BatchSession, table: InputTable) -> Vec<Value> {
    b.pending_ndjson(table)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

#[tokio::test]
async fn run_uploads_ndjson_and_polls_until_committed() {
    let polls = Arc::new(AtomicUsize::new(0));
    let p2 = Arc::clone(&polls);
    let m = Mock::start(move |s| match (s.method.as_str(), s.path.as_str()) {
        ("POST", "/v1/db/d/batches") => (
            201,
            vec![],
            json!({"batch_id": "01JB", "state": "open"}).to_string(),
        ),
        ("PUT", _) => ok(json!({"rows_added": 1})),
        ("POST", "/v1/db/d/batches/01JB/commit") => {
            (202, vec![], status("queued", json!({})).to_string())
        }
        ("GET", "/v1/db/d/batches/01JB") => {
            if p2.fetch_add(1, Ordering::SeqCst) < 2 {
                ok(status("building", json!({})))
            } else {
                ok(status(
                    "committed",
                    json!({"tx": 43, "manifest_sha256": "m",
                    "assigned": {"nodes": {"/s": 8812}, "versions": {"v1": 220_145u64},
                                 "edges": {}, "mentions": {}}, "triggered": 3}),
                ))
            }
        }
        _ => not_found(),
    })
    .await;
    let opts = BatchOptions {
        poll_interval: Duration::from_millis(5),
        ..Default::default()
    };
    let db = m.client().database("d");
    let out = db
        .batch("alice")
        .note("seed")
        .options(opts)
        .run(async |b: &mut BatchSession| {
            let mut cs = ChangeSet::new("alice");
            cs.node("/s", "statute_section", "us/ny")?;
            cs.version(
                "/s",
                "text",
                src(),
                InputState::tier("machine").valid_from("2019-01-01"),
            )?
            .passages(chunk_paragraphs("text"))?;
            b.add_changeset(&cs)
        })
        .await
        .unwrap();
    assert_eq!((out.tx, out.triggered), (43, 3));
    assert_eq!(out.version("v1"), Some(220_145));
    assert_eq!(out.assigned.nodes["/s"], 8812);
    let seen = m.seen();
    let puts: Vec<&Seen> = seen.iter().filter(|s| s.method == "PUT").collect();
    assert_eq!(
        puts.iter()
            .map(|s| s.path.rsplit('/').next().unwrap())
            .collect::<Vec<_>>(),
        vec!["nodes", "versions", "passages"],
        "staging order"
    );
    assert!(puts
        .iter()
        .all(|s| s.headers["content-type"] == "application/x-ndjson"));
    assert!(puts.iter().all(|s| s.body.ends_with('\n')));
    let passage: Value = serde_json::from_str(puts[2].body.trim()).unwrap();
    assert_eq!(
        passage,
        json!({"version": {"ref": "~v1"}, "seq": 0, "byte_start": 0, "byte_len": 4})
    );
    assert_eq!(seen[0].json(), json!({"producer": "alice", "note": "seed"}));
    assert!(polls.load(Ordering::SeqCst) >= 3);
}

#[tokio::test]
async fn uploads_are_chunked() {
    let m = Mock::start(|s| match s.method.as_str() {
        "PUT" => ok(json!({"rows_added": 1})),
        _ => ok(json!({"batch_id": "01JB"})),
    })
    .await;
    let opts = BatchOptions {
        max_upload_bytes: 120,
        ..Default::default()
    };
    let db = m.client().database("d");
    let mut b = db.batch("alice").options(opts).await.unwrap();
    let mut cs = ChangeSet::new("alice");
    for i in 0..10 {
        cs.node(format!("/n/{i}"), "statute_section", "us/ny")
            .unwrap();
    }
    b.add_changeset(&cs).unwrap();
    assert_eq!(b.pending_count(), 10);
    b.flush().await.unwrap();
    let puts: Vec<Seen> = m.seen().into_iter().filter(|s| s.method == "PUT").collect();
    assert!(puts.len() > 1, "split into several requests");
    assert!(puts.iter().all(|s| s.body.len() <= 120));
    assert_eq!(
        puts.iter().map(|s| s.body.lines().count()).sum::<usize>(),
        10
    );
    assert_eq!(b.pending_count(), 0);
    assert_eq!(b.record_counts()["nodes"], 10);
}

#[tokio::test]
async fn rejected_batch_is_an_error_with_details() {
    let m = Mock::start(|s| match (s.method.as_str(), s.path.as_str()) {
        ("POST", "/v1/db/d/batches") => ok(json!({"batch_id": "01JB"})),
        _ => ok(status("rejected", json!({"error": {"code": "invariant_violation",
            "message": "1 violation", "details": [{"rule": "K13", "message": "needs a correction"}]}}))),
    })
    .await;
    let db = m.client().database("d");
    let mut b = db.batch("alice").await.unwrap();
    let mut cs = ChangeSet::new("alice");
    cs.state_change(normadb_client::InputStateChange::new(
        TargetId::version(1),
        StatePatchSet {
            valid_to: "2023-01-01".into(),
            ..Default::default()
        },
    ))
    .unwrap();
    b.add_changeset(&cs).unwrap();
    let st = b.commit_status().await.unwrap();
    assert_eq!(st.state, BatchState::Rejected);
    let e = b.commit().await.unwrap_err();
    assert_eq!(e.kind(), ErrorKind::BatchRejected);
    assert_eq!(e.batch_id(), Some("01JB"));
    assert_eq!(e.code(), "invariant_violation");
    assert_eq!(e.details()[0].rule.as_deref(), Some("K13"));
    assert!(e.has_rule("K13"));
    assert_eq!(
        e.to_string(),
        "invariant_violation (K13) batch 01JB: 1 violation"
    );
}

#[tokio::test]
async fn a_failed_commit_is_an_error_at_once_and_can_be_repeated() {
    let commits = Arc::new(AtomicUsize::new(0));
    let seen_commits = Arc::clone(&commits);
    let m = Mock::start(move |s| match (s.method.as_str(), s.path.as_str()) {
        ("POST", "/v1/db/d/batches") => ok(json!({"batch_id": "01JB"})),
        ("PUT", _) => ok(json!({"rows_added": 1})),
        ("POST", _) => {
            seen_commits.fetch_add(1, Ordering::SeqCst);
            (202, vec![], status("queued", json!({})).to_string())
        }
        ("GET", _) if seen_commits.load(Ordering::SeqCst) == 1 => ok(status(
            "open",
            json!({"error": {"code": "unavailable", "message": "timed out", "details": []}}),
        )),
        ("GET", _) => ok(status("committed", json!({"tx": 43}))),
        _ => not_found(),
    })
    .await;
    let opts = BatchOptions {
        poll_interval: Duration::from_millis(5),
        wait_timeout: Duration::from_secs(5),
        ..Default::default()
    };
    let nodes = |uri: &str| {
        let mut cs = ChangeSet::new("alice");
        cs.node(uri, "statute_section", "us/ny").unwrap();
        cs
    };
    let db = m.client().database("d");
    let mut b = db.batch("alice").options(opts).await.unwrap();
    b.add_changeset(&nodes("/a")).unwrap();
    let e = b.commit().await.unwrap_err();
    assert_eq!(e.kind(), ErrorKind::BatchCommitFailed);
    assert_eq!((e.code(), e.batch_id()), ("unavailable", Some("01JB")));
    assert!(e.is_retryable());
    let late = b.add_changeset(&nodes("/late")).unwrap_err();
    assert_eq!(late.kind(), ErrorKind::Validation);
    assert_eq!(b.pending_count(), 0);
    assert_eq!(b.commit().await.unwrap().tx, 43);
    assert_eq!(commits.load(Ordering::SeqCst), 2);
    let seen = m.seen();
    assert_eq!(seen.iter().filter(|s| s.method == "PUT").count(), 1);
    assert!(seen.iter().all(|s| s.method != "DELETE"));
}

#[derive(Debug)]
enum AppError {
    Norma(NormaError),
    Mine(&'static str),
}

impl From<NormaError> for AppError {
    fn from(e: NormaError) -> Self {
        Self::Norma(e)
    }
}

#[tokio::test]
async fn run_discards_on_error() {
    let m = Mock::start(|s| match (s.method.as_str(), s.path.as_str()) {
        ("POST", "/v1/db/d/batches") => ok(json!({"batch_id": "01JDISCARD"})),
        ("DELETE", _) => (204, vec![], String::new()),
        _ => (500, vec![], "should not be called".into()),
    })
    .await;
    let db = m.client().database("d");
    let e = db
        .batch("alice")
        .run(async |b: &mut BatchSession| b.add_changeset(&ChangeSet::new("alice")))
        .await
        .unwrap_err();
    assert_eq!(e.kind(), ErrorKind::Validation);
    let e = db
        .batch("alice")
        .run(async |_b: &mut BatchSession| Err::<(), _>(AppError::Mine("extractor failed")))
        .await
        .unwrap_err();
    assert!(matches!(e, AppError::Mine("extractor failed")));
    let seen = m.seen();
    let methods: Vec<(&str, &str)> = seen
        .iter()
        .map(|s| (s.method.as_str(), s.path.as_str()))
        .collect();
    assert_eq!(
        methods,
        vec![
            ("POST", "/v1/db/d/batches"),
            ("DELETE", "/v1/db/d/batches/01JDISCARD"),
            ("POST", "/v1/db/d/batches"),
            ("DELETE", "/v1/db/d/batches/01JDISCARD"),
        ],
        "nothing uploaded or committed; each batch discarded"
    );
    let e = db.batch(" ").await.unwrap_err();
    match AppError::from(e) {
        AppError::Norma(e) => assert_eq!(e.kind(), ErrorKind::Validation),
        AppError::Mine(m) => panic!("unexpected {m}"),
    }
}

#[test]
fn changesets_share_refs_and_texts_across_a_batch() {
    let text = "قانون العمل";
    let mut b = offline_batch();
    let mut first = ChangeSet::new("alice");
    let v = first
        .version("/s", text, src(), InputState::tier("machine"))
        .unwrap()
        .with_ref("law")
        .unwrap()
        .reference();
    b.add_changeset(&first).unwrap();

    let mut second = ChangeSet::new("alice");
    second
        .passage(InputPassage::new(v.item(), 0, 0, 10))
        .unwrap();
    assert!(
        second.validate().is_err(),
        "alone, the set names an unknown ref"
    );
    b.add_changeset(&second).unwrap();
    let mut bad = ChangeSet::new("alice");
    bad.passage(InputPassage::new(v.item(), 0, 1, 2)).unwrap();
    let e = b.add_changeset(&bad).unwrap_err();
    assert_eq!(e.rule(), Some("K4"), "{e}");
    assert!(e.to_string().contains("character boundary"), "{e}");
    let mut ghost = ChangeSet::new("alice");
    ghost
        .passage(InputPassage::new(
            normadb_client::ItemRef::local("ghost"),
            0,
            0,
            1,
        ))
        .unwrap();
    let e = b.add_changeset(&ghost).unwrap_err();
    assert!(
        e.to_string().contains("unknown version ref \"ghost\""),
        "{e}"
    );

    let mut dup = ChangeSet::new("alice");
    dup.version("/t", "x", src(), InputState::tier("m"))
        .unwrap()
        .with_ref("law")
        .unwrap();
    let e = b.add_changeset(&dup).unwrap_err();
    assert!(e.has_rule("duplicate_ref"), "{e}");
    assert_eq!(b.record_counts()["versions"], 1);
    assert_eq!(b.record_counts()["passages"], 1);
}

#[test]
fn batch_rejects_interactive_only_members() {
    let mut b = offline_batch();
    let mut cs = ChangeSet::new("alice").expected_head_tx(3);
    cs.node("/s", "k", "us").unwrap();
    assert!(b.add_changeset(&cs).unwrap_err().has_rule("batch"));
    let mut cs = ChangeSet::new("alice");
    cs.state_change(
        normadb_client::MutateStateChange::from(normadb_client::InputStateChange::new(
            TargetId::version(1),
            StatePatchSet::default(),
        ))
        .expect_state_hash("h"),
    )
    .unwrap();
    assert!(b.add_changeset(&cs).unwrap_err().has_rule("batch"));
    assert_eq!(b.pending_count(), 0);
}

#[test]
fn staged_rows_use_wire_names() {
    let mut b = offline_batch();
    let mut cs = ChangeSet::new("alice");
    cs.node("/s", "statute_section", "us/ny")
        .unwrap()
        .attr("instrument", "lab")
        .alias("/us/ny/labor/201");
    cs.void_version(
        "/r",
        src(),
        InputState::tier("machine")
            .valid_from("2023-01-01")
            .asserted_at("2022-11-15"),
    )
    .unwrap();
    cs.correction(
        TargetId::version(1),
        StatePatchSet {
            asserted_at: normadb_client::PatchField::Null,
            ..Default::default()
        },
        "the gazette date was wrong",
    )
    .unwrap();
    b.add_changeset(&cs).unwrap();
    let node = &lines(&b, InputTable::Nodes)[0];
    assert_eq!(node["aliases"], json!(["/us/ny/labor/201"]));
    assert_eq!(node["attrs"], json!({"instrument": "lab"}));
    let version = &lines(&b, InputTable::Versions)[0];
    assert_eq!(version["void"], json!(true));
    assert!(version.get("text").is_none());
    let change = &lines(&b, InputTable::StateChanges)[0];
    assert_eq!(change["set"], json!({"asserted_at": null}));
    assert_eq!(change["correction"], "the gazette date was wrong");
}
