//! End-to-end tests that pin every answer of `POST /v1/db/{db}/reviews`:
//! the short form of a plain request and the long form of a request with a
//! key, a precondition or a `reject` to apply.
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use common::*;
use serde_json::{json, Value};

const PATH: &str = "/v1/db/law/reviews";

struct Law {
    _server: normad::RunningServer,
    alice: Client,
    bob: Client,
    carol: Client,
    out: Value,
}

impl Law {
    /// A database with a statute version `s` (two distinct human approvals
    /// needed), guidance versions `g` and `h` (one approval) and the
    /// mention `m`, all proposed.
    async fn start() -> Self {
        let server = start(static_config(standard_tokens())).await;
        let anon = Client::new(server.addr(), None);
        create_legal(&anon, "law", None).await;
        let guidance = |uri: &str| json!({"uri": uri, "kind": "guidance", "scope": "us/ny"});
        let body = json!({
            "nodes": [tnode(TS1), guidance("/g/1"), guidance("/g/2"),
                      {"uri": "/terms/wage", "kind": "defined_term", "scope": "us/ny"}],
            "versions": [
                tversion("s", TS1, T_ORIG, "2020-01-01", None),
                tversion("g", "/g/1", "Pay the wage weekly.", "2020-01-01", None),
                tversion("h", "/g/2", "Post the notice.", "2020-01-01", None)
            ],
            "mentions": [{"ref": "m", "version": {"ref": "g"}, "byte_start": 8, "byte_len": 4,
                          "surface": "wage", "expected_kind": "defined_term",
                          "source": source("https://example.org/m"),
                          "resolution": {"node": "/terms/wage", "confidence": 8000,
                                         "lifecycle": "proposed"}}]
        });
        let out = anon
            .as_("writer-token")
            .post("/v1/db/law/mutate", &body)
            .await
            .ok(200);
        Self {
            alice: anon.as_("alice-token"),
            bob: anon.as_("bob-token"),
            carol: anon.as_("carol-token"),
            out,
            _server: server,
        }
    }

    fn version(&self, r: &str) -> u64 {
        self.out["assigned"]["versions"][r].as_u64().unwrap()
    }

    fn mention(&self) -> u64 {
        self.out["assigned"]["mentions"]["m"].as_u64().unwrap()
    }

    fn hash(&self, r: &str) -> String {
        let id = self.version(r).to_string();
        self.out["state_hashes"]["versions"][id]
            .as_str()
            .unwrap()
            .to_owned()
    }

    async fn mention_lifecycle(&self) -> Value {
        let every = ["proposed", "verified", "rejected", "retracted"];
        self.alice
            .post(
                "/v1/db/law/scan",
                &json!({"target": "mentions", "lifecycle": every, "as_of": "2024-06-01"}),
            )
            .await
            .ok(200)["mentions"][0]["mention"]["state"]["lifecycle"]
            .clone()
    }

    async fn head(&self) -> u64 {
        self.alice.get("/v1/db/law/head").await.ok(200)["tx"]
            .as_u64()
            .unwrap()
    }
}

fn review(ty: &str, id: u64, verdict: &str) -> Value {
    json!({"target": {"type": ty, "id": id}, "verdict": verdict})
}

fn body(reviews: &[Value], apply: bool) -> Value {
    json!({"reviews": reviews, "apply": apply})
}

fn with(mut v: Value, key: &str, value: Value) -> Value {
    v[key] = value;
    v
}

fn target(ty: &str, id: u64, verified: bool, remaining: u32, blocked: bool) -> Value {
    json!({"target_type": ty, "target_id": id, "verified": verified,
           "remaining_approvals": remaining, "blocked_by_reject": blocked})
}

/// `out` with its hashes and batch ID, once checked, replaced by `"*"`.
fn masked(mut out: Value) -> Value {
    let is_hash = |v: &Value| v.as_str().is_some_and(|s| s.len() == 64);
    assert!(is_hash(&out["manifest_sha256"]), "{out}");
    assert_eq!(out["batch_id"].as_str().unwrap().len(), 26, "{out}");
    out["manifest_sha256"] = json!("*");
    out["batch_id"] = json!("*");
    let hashes = out.pointer_mut("/state_hashes/versions");
    for v in hashes.and_then(Value::as_object_mut).into_iter().flatten() {
        assert!(is_hash(v.1), "{v:?}");
        *v.1 = json!("*");
    }
    out
}

fn short(tx: u64, review_ids: &[u64], targets: &[Value]) -> Value {
    json!({"tx": tx, "manifest_sha256": "*", "batch_id": "*", "review_ids": review_ids,
           "targets": targets, "triggered": 0, "idempotent_replay": false})
}

fn long(tx: u64, review_ids: &[u64], targets: &[Value], changed: &[u64], refused: &[u64]) -> Value {
    let hashes: serde_json::Map<String, Value> = changed
        .iter()
        .map(|v| (v.to_string(), json!("*")))
        .collect();
    let refused: Vec<Value> = refused
        .iter()
        .map(|v| json!({"type": "version", "id": v}))
        .collect();
    let mut out = short(tx, review_ids, targets);
    out["kind"] = json!("state");
    out["assigned"] = json!({"nodes": {}, "versions": {}, "edges": {}, "mentions": {}});
    out["state_hashes"] = json!({"versions": hashes, "edges": {}});
    out["rejected"] = json!(refused);
    out
}

#[tokio::test(flavor = "multi_thread")]
async fn plain_requests_answer_in_the_short_form() {
    let law = Law::start().await;
    let (s, g, h) = (law.version("s"), law.version("g"), law.version("h"));
    let tx = law.head().await;

    let out = law
        .bob
        .post(PATH, &body(&[review("version", g, "approve")], false))
        .await;
    assert_eq!(out.tx(), tx + 1);
    assert_eq!(
        masked(out.ok(200)),
        short(tx + 1, &[1], &[target("version", g, false, 0, false)])
    );

    let both = [
        review("version", s, "approve"),
        review("version", h, "approve"),
    ];
    let out = law.bob.post(PATH, &body(&both, true)).await.ok(200);
    let want = [
        target("version", s, false, 1, false),
        target("version", h, true, 0, false),
    ];
    assert_eq!(masked(out), short(tx + 2, &[2, 3], &want));

    let out = law.carol.post(PATH, &body(&both, true)).await.ok(200);
    let want = [
        target("version", s, true, 0, false),
        target("version", h, true, 0, false),
    ];
    assert_eq!(
        masked(out),
        short(tx + 3, &[4, 5], &want),
        "`h` was verified already"
    );

    let out = law
        .carol
        .post(PATH, &body(&[review("version", g, "reject")], false))
        .await
        .ok(200);
    assert_eq!(
        masked(out),
        short(tx + 4, &[6], &[target("version", g, false, 1, true)])
    );

    let twice = [
        with(review("version", g, "approve"), "tier", json!("machine")),
        with(review("version", g, "approve"), "tier", json!("reviewed")),
    ];
    let out = law.carol.post(PATH, &body(&twice, true)).await.ok(200);
    assert_eq!(
        masked(out),
        short(tx + 5, &[7, 8], &[target("version", g, false, 1, true)])
    );

    let m = law.mention();
    let out = law
        .bob
        .post(PATH, &body(&[review("mention", m, "approve")], true))
        .await
        .ok(200);
    assert_eq!(
        masked(out),
        short(tx + 6, &[9], &[target("mention", m, true, 0, false)])
    );
    assert_eq!(law.mention_lifecycle().await, "verified");
}

#[tokio::test(flavor = "multi_thread")]
async fn extended_requests_answer_in_the_long_form() {
    let law = Law::start().await;
    let (s, g, h) = (law.version("s"), law.version("g"), law.version("h"));
    let tx = law.head().await;
    let post = |c: &Client, b: Value, key: &'static str| {
        let c = c.clone();
        async move { c.post_keyed(PATH, &b, key).await.ok(200) }
    };

    let approve_s = body(&[review("version", s, "approve")], true);
    let out = post(&law.bob, approve_s.clone(), "few").await;
    let want = long(
        tx + 1,
        &[1],
        &[target("version", s, false, 1, false)],
        &[],
        &[],
    );
    assert_eq!(masked(out), want);

    let out = post(&law.carol, approve_s.clone(), "enough").await;
    let verified = [target("version", s, true, 0, false)];
    assert_eq!(masked(out), long(tx + 2, &[2], &verified, &[s], &[]));

    let out = post(&law.bob, approve_s, "again").await;
    assert_eq!(masked(out), long(tx + 3, &[3], &verified, &[], &[]));

    let reject = body(&[review("version", h, "reject")], false);
    let out = post(&law.bob, reject, "reject").await;
    let blocked = [target("version", h, false, 1, true)];
    assert_eq!(masked(out), long(tx + 4, &[4], &blocked, &[], &[]));

    let reject = body(&[review("version", h, "reject")], true);
    let out = law.carol.post(PATH, &reject).await.ok(200);
    assert_eq!(masked(out), long(tx + 5, &[5], &blocked, &[h], &[h]));

    let approve = body(&[review("version", h, "approve")], true);
    let out = post(&law.alice, approve, "too late").await;
    let late = [target("version", h, false, 0, false)];
    assert_eq!(masked(out), long(tx + 6, &[6], &late, &[], &[h]));

    let twice = [
        with(review("version", g, "approve"), "tier", json!("machine")),
        with(review("version", g, "approve"), "tier", json!("reviewed")),
    ];
    let out = post(&law.bob, body(&twice, true), "twice").await;
    let one = [target("version", g, true, 0, false)];
    assert_eq!(masked(out), long(tx + 7, &[7, 8], &one, &[g], &[]));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_replayed_key_answers_like_its_first_request() {
    let law = Law::start().await;
    let (s, g, h) = (law.version("s"), law.version("g"), law.version("h"));
    for (n, b) in [
        body(
            &[
                review("version", s, "approve"),
                review("version", h, "reject"),
            ],
            true,
        ),
        body(&[review("version", g, "approve")], true),
    ]
    .into_iter()
    .enumerate()
    {
        let key = format!("key-{n}");
        let first = law.bob.post_keyed(PATH, &b, &key).await.ok(200);
        assert_eq!(first["idempotent_replay"], false, "{first}");
        let tx = law.head().await;
        let again = law.bob.post_keyed(PATH, &b, &key).await.ok(200);
        assert_eq!(again, with(first, "idempotent_replay", json!(true)));
        assert_eq!(law.head().await, tx);
    }
    let other = body(&[review("version", s, "reject")], false);
    let e = law.bob.post_keyed(PATH, &other, "key-0").await.ok(409)["error"].clone();
    assert_eq!(e["code"], "conflict", "{e}");
    assert_eq!(e["rule"], "idempotency_key", "{e}");
    assert!(e.get("param").is_none(), "{e}");
}

#[tokio::test(flavor = "multi_thread")]
async fn refused_requests_name_the_review_at_fault() {
    let law = Law::start().await;
    let (s, g, h) = (law.version("s"), law.version("g"), law.version("h"));
    let erase = json!({"targets": [{"type": "version", "id": h}], "reason": "court order"});
    law.alice.post("/v1/db/law/erase", &erase).await.ok(200);
    let tx = law.head().await;
    let on = |id: u64| review("version", id, "approve");
    let cases = [
        (
            body(&[on(g), on(999)], true),
            404,
            "not_found",
            None,
            Some("reviews[1].target"),
        ),
        (
            body(&[on(g), on(h)], true),
            404,
            "not_found",
            None,
            Some("reviews[1].target"),
        ),
        (
            body(&[on(g), with(on(s), "expect_tx", json!(1))], true),
            409,
            "conflict",
            Some("expect_tx"),
            Some("reviews[1].expect_tx"),
        ),
        (
            body(
                &[
                    on(g),
                    with(on(s), "expect_state_hash", json!("f".repeat(64))),
                ],
                true,
            ),
            409,
            "conflict",
            Some("expect_state_hash"),
            Some("reviews[1].expect_state_hash"),
        ),
        (
            with(body(&[on(g)], true), "expected_head_tx", json!(tx - 1)),
            409,
            "conflict",
            Some("expected_head_tx"),
            Some("expected_head_tx"),
        ),
        (
            with(body(&[on(g)], true), "expected_head_tx", json!(0)),
            400,
            "invalid_request",
            None,
            Some("expected_head_tx"),
        ),
        (
            body(&[on(g), on(g)], false),
            409,
            "conflict",
            Some("duplicate_review"),
            Some("reviews[1]"),
        ),
    ];
    for (b, status, code, rule, param) in cases {
        for key in [None, Some("k")] {
            let r = match key {
                None => law.bob.post(PATH, &b).await,
                Some(k) => law.bob.post_keyed(PATH, &b, k).await,
            };
            let e = r.ok(status)["error"].clone();
            assert_eq!(e["code"], code, "{e}");
            assert_eq!(e.get("rule").and_then(Value::as_str), rule, "{e}");
            assert_eq!(e.get("param").and_then(Value::as_str), param, "{e}");
        }
    }
    assert_eq!(law.head().await, tx, "a refused request writes nothing");
    let ok = json!({"reviews": [with(with(on(g), "expect_state_hash", json!(law.hash("g"))),
                                     "expect_tx", law.out["tx"].clone())],
                    "apply": true, "expected_head_tx": tx});
    let out = law.bob.post(PATH, &ok).await.ok(200);
    assert_eq!(
        masked(out),
        long(
            tx + 1,
            &[1],
            &[target("version", g, true, 0, false)],
            &[g],
            &[]
        )
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reviewer_needs_the_review_permission() {
    let law = Law::start().await;
    let b = body(&[review("version", law.version("s"), "approve")], true);
    for r in [
        law.alice.as_("reader-token").post(PATH, &b).await,
        law.alice
            .as_("reader-token")
            .post_keyed(PATH, &b, "k")
            .await,
    ] {
        assert_eq!(r.ok(403)["error"]["code"], "forbidden");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn both_forms_follow_the_same_rules() {
    let law = Law::start().await;
    let g = law.version("g");
    let nope = with(review("version", g, "approve"), "tier", json!("nope"));
    for (b, status, code, param) in [
        (body(&[], true), 400, "invalid_request", "reviews"),
        (body(&[nope], true), 400, "invalid_request", "reviews[0]"),
        (
            body(&[review("version", 999, "approve")], true),
            404,
            "not_found",
            "reviews[0].target",
        ),
    ] {
        let mut plain = law.bob.post(PATH, &b).await.ok(status)["error"].clone();
        let mut keyed = law.bob.post_keyed(PATH, &b, "k").await.ok(status)["error"].clone();
        for e in [&mut plain, &mut keyed] {
            assert_eq!(e["code"], code, "{e}");
            assert_eq!(e["param"], param, "{e}");
            if code == "invalid_request" {
                e.as_object_mut().unwrap().remove("message");
            }
        }
        assert_eq!(plain, keyed);
    }

    let approve = body(&[review("mention", law.mention(), "approve")], true);
    let out = law.bob.post_keyed(PATH, &approve, "m").await.ok(200);
    assert_eq!(
        out["targets"],
        json!([target("mention", law.mention(), true, 0, false)])
    );
    assert_eq!(law.mention_lifecycle().await, "verified");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rejected_mention_is_listed() {
    let law = Law::start().await;
    let m = law.mention();
    let reject = body(&[review("mention", m, "reject")], true);
    let out = law.bob.post(PATH, &reject).await.ok(200);
    assert_eq!(
        out["targets"],
        json!([target("mention", m, false, 1, true)])
    );
    assert_eq!(
        out["rejected"],
        json!([{"type": "mention", "id": m}]),
        "{out}"
    );
    assert_eq!(law.mention_lifecycle().await, "rejected");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_replay_ignores_the_state_its_first_request_changed() {
    let law = Law::start().await;
    let v = law.version("g");
    let once = with(
        review("version", v, "approve"),
        "expect_tx",
        law.out["tx"].clone(),
    );
    let once = body(&[once], true);
    let first = law.bob.post_keyed(PATH, &once, "once").await.ok(200);
    let again = law.bob.post_keyed(PATH, &once, "once").await.ok(200);
    assert_eq!(again, with(first, "idempotent_replay", json!(true)));

    let erase = json!({"targets": [{"type": "version", "id": v}], "reason": "court order"});
    law.alice.post("/v1/db/law/erase", &erase).await.ok(200);
    let r = law.bob.post_keyed(PATH, &once, "once").await;
    assert_eq!(r.ok(404)["error"]["param"], "reviews[0].target");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_plain_review_commit_records_its_batch_and_counts() {
    let law = Law::start().await;
    let v = law.version("g");
    let out = law
        .bob
        .post(PATH, &body(&[review("version", v, "approve")], true))
        .await
        .ok(200);
    let tx = &out["tx"];
    let manifest = law
        .alice
        .get(&format!("/v1/db/law/manifests/{tx}"))
        .await
        .ok(200);
    assert_eq!(manifest["kind"], "state", "{manifest}");
    assert_eq!(manifest["batches"], json!([out["batch_id"]]), "{manifest}");
    let summary = json!({"added": {"reviews": 1}, "state_changes": 1, "triggered": 0});
    assert_eq!(manifest["summary"], summary, "{manifest}");
    assert_eq!(manifest["wal"][1]["data"]["rows"], 2, "{manifest}");
    let from = &law.out["tx"];
    let log = law
        .alice
        .get(&format!("/v1/db/law/changes?from_tx={from}"))
        .await
        .ok(200);
    let row = |seq: u32, op: &str, uri: Value| {
        json!({"batch_id": out["batch_id"], "cause": "request", "entity": "version", "id": v,
               "op": op, "seq": seq, "tx": tx, "uri": uri})
    };
    assert_eq!(
        log["changes"],
        json!([
            row(0, "state", json!("/g/1")),
            row(1, "review", json!(null))
        ])
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_keyed_approvals_verify_without_a_conflict() {
    let law = Law::start().await;
    let writer = law.alice.as_("writer-token");
    for i in 0..40 {
        let uri = format!("/us/ny/lab/race-{i}");
        let new = json!({"nodes": [tnode(&uri)],
                         "versions": [tversion("v", &uri, T_ORIG, "2020-01-01", None)]});
        let out = writer.post("/v1/db/law/mutate", &new).await.ok(200);
        let v = out["assigned"]["versions"]["v"].as_u64().unwrap();
        let approve = body(&[review("version", v, "approve")], true);
        let (kb, kc) = (format!("b{i}"), format!("c{i}"));
        let (b, c) = tokio::join!(
            law.bob.post_keyed(PATH, &approve, &kb),
            law.carol.post_keyed(PATH, &approve, &kc)
        );
        let verified = [b.ok(200), c.ok(200)].map(|o| o["targets"][0]["verified"] == true);
        assert!(
            verified.contains(&true),
            "two approvals of {v} did not verify it"
        );
        assert_ne!(
            verified,
            [true, true],
            "{v} was verified by the first approval"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_keyed_request_records_the_same_digest_as_ever() {
    let law = Law::start().await;
    let approve = with(review("version", 1, "approve"), "tier", json!("reviewed"));
    let approve = body(&[with(approve, "note", json!("checked"))], true);
    let out = law.bob.post_keyed(PATH, &approve, "digest").await.ok(200);
    let path = format!("/v1/db/law/manifests/{}", out["tx"]);
    let manifest = law.alice.get(&path).await.ok(200);
    assert_eq!(
        manifest["summary"]["request_digests"],
        json!({"5MQ3DT0FA56DQDGNBYHQDM5M7K": "2f12b4fc0cbf362a71c92e5cb71afa09eb521305b6437191a3316559f96f4cc2"})
    );
}
