//! Opt-in version metadata projections over the HTTP read endpoints.
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use common::schema::Schemas;
use common::*;
use serde_json::{json, Value};

const T: &str = "Employers shall pay wages weekly to every employee.";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Endpoint {
    Query,
    Lookup,
    LookupHistory,
    Scan,
}

impl Endpoint {
    const ALL: [Self; 4] = [Self::Query, Self::Lookup, Self::LookupHistory, Self::Scan];

    fn path(self) -> &'static str {
        match self {
            Self::Query => "/v1/db/law/query",
            Self::Lookup | Self::LookupHistory => "/v1/db/law/lookup",
            Self::Scan => "/v1/db/law/scan",
        }
    }

    fn request_ptr(self) -> &'static str {
        match self {
            Self::Query => "",
            Self::Lookup | Self::LookupHistory => "/$defs/lookup_request",
            Self::Scan => "/$defs/scan_request",
        }
    }

    fn request(self, projection: Value) -> Value {
        let mut body = match self {
            Self::Query => json!({
                "query": {"text": "wages weekly"},
                "as_of": "2024-05-01",
                "lifecycle": ["proposed", "verified"],
                "filter": {"nodes": [TS1]}
            }),
            Self::Lookup => json!({
                "as_of": "2024-05-01",
                "uris": [TS1],
                "lifecycle": ["proposed", "verified"]
            }),
            Self::LookupHistory => json!({
                "as_of": "2024-05-01",
                "uris": [TS1],
                "history": true,
                "lifecycle": ["proposed", "verified"]
            }),
            Self::Scan => json!({
                "as_of": "2024-05-01",
                "lifecycle": ["proposed", "verified"],
                "filter": {"nodes": [TS1]}
            }),
        };
        if let (Some(o), Value::Object(p)) = (body.as_object_mut(), projection) {
            o.extend(p);
        }
        body
    }

    fn versions(self, response: &Value) -> Vec<Value> {
        match self {
            Self::Query => response["items"]
                .as_array()
                .unwrap()
                .iter()
                .map(|i| i["version"].clone())
                .collect(),
            Self::Lookup | Self::LookupHistory => response["results"][0]["versions"]
                .as_array()
                .unwrap()
                .clone(),
            Self::Scan => response["rows"]
                .as_array()
                .unwrap()
                .iter()
                .map(|r| r["version"].clone())
                .collect(),
        }
    }

    fn check_response(self, sc: &Schemas, response: &Value) {
        match self {
            Self::Query => sc.check("evidence-pack", response),
            Self::LookupHistory => assert!(response["results"][0]["versions"].is_array()),
            Self::Lookup => {
                sc.check_ptr("evidence-pack", "/properties/context", &response["context"]);
                for r in response["results"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|r| !r.is_null())
                {
                    sc.check_ptr("evidence-pack", "/$defs/node", &r["node"]);
                    for v in r["versions"].as_array().unwrap() {
                        let mut ver = v.clone();
                        ver.as_object_mut().unwrap().remove("text");
                        sc.check_ptr("evidence-pack", "/$defs/version", &ver);
                    }
                }
            }
            Self::Scan => {
                sc.check_ptr("evidence-pack", "/$defs/scan_response", response);
            }
        }
    }
}

fn node(uri: &str, attrs: &Value) -> Value {
    json!({"uri": uri, "kind": "statute_section", "scope": "us/ny", "attrs": attrs})
}

struct Seeded {
    server: normad::RunningServer,
    reader: Client,
    vid: u64,
    created: u64,
    batch_id: String,
    committed_at: i64,
}

async fn seeded() -> Seeded {
    let server = start(static_config(standard_tokens())).await;
    let anon = Client::new(server.addr(), None);
    create_legal(&anon, "law", None).await;
    let alice = anon.as_("alice-token");
    let mut v = tversion("v1", TS1, T, "2020-01-01", Some("2019-12-01"));
    v["attrs"] = json!({"subject": "wages", "population": "100"});
    let st = committed(
        &alice,
        "law",
        &[
            (
                "nodes",
                vec![node(
                    TS1,
                    &json!({"issuer": "legislature", "court": "scotus"}),
                )],
            ),
            ("versions", vec![v]),
            ("passages", vec![tpassage("v1", T)]),
            (
                "reviews",
                vec![json!({
                    "target": {"type": "version", "ref": "v1"},
                    "verdict": "approve",
                    "tier": "machine",
                    "note": "batch review"
                })],
            ),
        ],
    )
    .await;
    let vid = st["assigned"]["versions"]["v1"].as_u64().unwrap();
    let created = st["tx"].as_u64().unwrap();
    let batch_id = st["batch_id"].as_str().unwrap().to_owned();
    let committed_at = alice
        .get(&format!("/v1/db/law/manifests/{created}"))
        .await
        .ok(200)["committed_at"]
        .as_i64()
        .unwrap();
    anon.as_("bob-token")
        .post(
            "/v1/db/law/reviews",
            &json!({"reviews": [{
                "target": {"type": "version", "id": vid},
                "verdict": "approve",
                "note": "bob checked"
            }]}),
        )
        .await
        .ok(200);
    anon.as_("carol-token")
        .post(
            "/v1/db/law/reviews",
            &json!({"reviews": [{
                "target": {"type": "version", "id": vid},
                "verdict": "reject",
                "note": "carol objected"
            }]}),
        )
        .await
        .ok(200);
    Seeded {
        server,
        reader: anon.as_("reader-token"),
        vid,
        created,
        batch_id,
        committed_at,
    }
}

const ALL_KEYS: [&str; 7] = [
    "attrs",
    "facets",
    "created_by",
    "created_tx",
    "reviews",
    "committed_at",
    "batch_id",
];

const ALL_FLAGS: [&str; 7] = [
    "include_attrs",
    "include_facets",
    "include_reviews",
    "include_created_by",
    "include_created_tx",
    "include_committed_at",
    "include_batch_id",
];

fn flags(on: bool) -> Value {
    Value::Object(
        ALL_FLAGS
            .iter()
            .map(|f| ((*f).to_owned(), Value::Bool(on)))
            .collect(),
    )
}

fn maybe_present(v: &Value, key: &str) -> bool {
    v.as_object().is_some_and(|o| o.contains_key(key))
}

#[tokio::test(flavor = "multi_thread")]
async fn projections_are_opt_in_and_default_responses_are_unchanged() {
    let Seeded { server, reader, .. } = seeded().await;
    let sc = Schemas::load();
    for ep in Endpoint::ALL {
        let default = ep.request(json!({}));
        let r = reader.post(ep.path(), &default).await.ok(200);
        sc.check_ptr("query-request", ep.request_ptr(), &default);
        ep.check_response(&sc, &r);
        for v in ep.versions(&r) {
            for key in ALL_KEYS {
                assert!(!maybe_present(&v, key), "{ep:?} default leaked {key}: {v}");
            }
        }
        let explicitly_off = ep.request(flags(false));
        let off = reader.post(ep.path(), &explicitly_off).await;
        let off = off.ok(200);
        assert_eq!(
            serde_json::to_string(&r).unwrap(),
            serde_json::to_string(&off).unwrap(),
            "{ep:?}"
        );
        if matches!(ep, Endpoint::Query | Endpoint::Scan) {
            assert_eq!(r["request_sha256"], off["request_sha256"]);
            assert_eq!(r["result_sha256"], off["result_sha256"]);
        }
    }
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn each_projection_flag_projects_on_each_endpoint() {
    let Seeded {
        server,
        reader,
        vid,
        created,
        batch_id,
        committed_at,
    } = seeded().await;
    let sc = Schemas::load();
    let all_keys = ALL_KEYS;
    let cases = [
        (
            "include_attrs",
            "attrs",
            json!({"attrs": {"population": "100", "subject": "wages"}}),
        ),
        (
            "include_facets",
            "facets",
            json!({"facets": {"court": "scotus", "issuer": "legislature"}}),
        ),
        (
            "include_created_by",
            "created_by",
            json!({"created_by": "alice"}),
        ),
        (
            "include_created_tx",
            "created_tx",
            json!({ "created_tx": created }),
        ),
        (
            "include_committed_at",
            "committed_at",
            json!({ "committed_at": committed_at }),
        ),
        (
            "include_batch_id",
            "batch_id",
            json!({ "batch_id": batch_id }),
        ),
    ];
    for ep in Endpoint::ALL {
        for (flag, key, expected) in &cases {
            let body = ep.request(json!({(*flag): true}));
            sc.check_ptr("query-request", ep.request_ptr(), &body);
            let r = reader.post(ep.path(), &body).await.ok(200);
            ep.check_response(&sc, &r);
            let versions = ep.versions(&r);
            assert!(!versions.is_empty(), "{ep:?} {flag}");
            for v in &versions {
                for other in all_keys {
                    if other != *key {
                        assert!(
                            !maybe_present(v, other),
                            "{ep:?} {flag} unexpectedly has {other}: {v}"
                        );
                    }
                }
                for (field, want) in expected.as_object().unwrap() {
                    assert_eq!(&v[field], want, "{ep:?} {flag}");
                }
            }
        }
        let body = ep.request(json!({"include_reviews": true}));
        sc.check_ptr("query-request", ep.request_ptr(), &body);
        let r = reader.post(ep.path(), &body).await.ok(200);
        ep.check_response(&sc, &r);
        let versions = ep.versions(&r);
        assert!(!versions.is_empty(), "{ep:?} include_reviews");
        for v in &versions {
            for other in ALL_KEYS.iter().filter(|k| **k != "reviews") {
                assert!(
                    !maybe_present(v, other),
                    "{ep:?} include_reviews unexpectedly has {other}: {v}"
                );
            }
            let reviews = v["reviews"].as_array().unwrap();
            assert_eq!(reviews.len(), 3, "{ep:?}: {reviews:?}");
            let principals: Vec<&str> = reviews
                .iter()
                .map(|r| r["principal"].as_str().unwrap())
                .collect();
            assert_eq!(principals, ["alice", "bob", "carol"], "{ep:?}");
            assert_eq!(reviews[0]["principal_class"], "human");
            assert_eq!(reviews[0]["verdict"], "approve");
            assert_eq!(reviews[0]["tier"], "machine");
            assert_eq!(reviews[0]["note"], "batch review");
            assert_eq!(reviews[1]["verdict"], "approve");
            assert_eq!(reviews[1]["note"], "bob checked");
            assert_eq!(reviews[1]["tier"], Value::Null);
            assert_eq!(reviews[2]["verdict"], "reject");
            assert_eq!(reviews[2]["note"], "carol objected");
            for review in reviews {
                assert!(review["review_id"].as_u64().is_some());
                assert!(review["tx"].as_u64().is_some());
                assert!(!maybe_present(review, "committed_at"), "{review}");
            }
            assert_eq!(v["version_id"], json!(vid));
        }
        let body = ep.request(flags(true));
        sc.check_ptr("query-request", ep.request_ptr(), &body);
        let r = reader.post(ep.path(), &body).await.ok(200);
        ep.check_response(&sc, &r);
        for v in ep.versions(&r) {
            for key in all_keys {
                assert!(
                    maybe_present(&v, key),
                    "{ep:?} all flags missing {key}: {v}"
                );
            }
            assert_eq!(v["reviews"][0]["committed_at"], json!(committed_at));
            for review in v["reviews"].as_array().unwrap() {
                assert!(review["committed_at"].as_i64().unwrap() >= committed_at);
            }
        }
        let body = ep.request(json!({"include_attrs": ["subject", "absent"]}));
        sc.check_ptr("query-request", ep.request_ptr(), &body);
        let r = reader.post(ep.path(), &body).await.ok(200);
        ep.check_response(&sc, &r);
        let versions = ep.versions(&r);
        assert!(!versions.is_empty(), "{ep:?} include_attrs keys");
        for v in &versions {
            assert_eq!(v["attrs"], json!({"subject": "wages"}), "{ep:?}");
        }
        let over: Vec<String> = (0..101).map(|i| format!("k{i}")).collect();
        let r = reader
            .post(ep.path(), &ep.request(json!({ "include_attrs": over })))
            .await;
        assert_eq!(
            (r.status, r.code().as_str()),
            (400, "invalid_request"),
            "{ep:?}"
        );
    }
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn scan_rejects_projections_a_target_cannot_carry() {
    let Seeded { server, reader, .. } = seeded().await;
    let mentions = ALL_FLAGS.map(|f| ("mentions", f));
    for (target, flag) in mentions.into_iter().chain([("edges", "include_facets")]) {
        let body = json!({
            "as_of": "2024-05-01",
            "target": target,
            "lifecycle": ["proposed", "verified"],
            flag: true
        });
        let r = reader.post("/v1/db/law/scan", &body).await;
        assert_eq!(
            (r.status, r.code().as_str()),
            (400, "invalid_request"),
            "{target} {flag}"
        );
    }
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn projected_query_replays_to_the_same_pack() {
    let Seeded { server, reader, .. } = seeded().await;
    let body = Endpoint::Query.request(flags(true));
    let pack = reader.post("/v1/db/law/query", &body).await.ok(200);
    let replay = reader
        .post(
            "/v1/db/law/replay",
            &json!({
                "request": body,
                "token": pack["replay"]["token"],
                "expect_result_sha256": pack["result_sha256"]
            }),
        )
        .await
        .ok(200);
    assert_eq!(replay["match"], true);
    assert_eq!(replay["items"], pack["items"]);
    assert_eq!(replay["result_sha256"], pack["result_sha256"]);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn changes_name_who_wrote_each_change_only_when_asked() {
    let Seeded {
        server,
        reader,
        vid,
        created,
        ..
    } = seeded().await;
    let plain = reader.get("/v1/db/law/changes").await.ok(200);
    for row in plain["changes"].as_array().unwrap() {
        assert!(!maybe_present(row, "created_by"), "{row}");
    }
    let off = reader
        .get("/v1/db/law/changes?include_created_by=false")
        .await
        .ok(200);
    assert_eq!(off, plain);
    let r = reader
        .get("/v1/db/law/changes?include_created_by=true")
        .await
        .ok(200);
    let rows = r["changes"].as_array().unwrap();
    assert_eq!(rows.len(), plain["changes"].as_array().unwrap().len());
    let about = |op: &str| -> Vec<Value> {
        rows.iter()
            .filter(|c| c["op"] == op && c["entity"] == "version" && c["id"] == json!(vid))
            .map(|c| c["created_by"].clone())
            .collect()
    };
    assert_eq!(about("add"), vec![json!("alice")]);
    let reviewers = about("review");
    assert!(reviewers.contains(&json!("bob")), "{reviewers:?}");
    assert!(reviewers.contains(&json!("carol")), "{reviewers:?}");
    for row in rows {
        assert!(maybe_present(row, "created_by"), "{row}");
        if row["tx"] == json!(created) && row["op"] == "add" && row["entity"] == "node" {
            assert_eq!(
                row["created_by"], "alice",
                "a node is named by the batch that created it with a version"
            );
        }
        if row["tx"] == json!(created) && row["op"] == "add" && row["entity"] == "version" {
            assert_eq!(row["created_by"], "alice");
        }
    }
    let bad = reader
        .get("/v1/db/law/changes?include_created_by=yes")
        .await;
    assert_eq!((bad.status, bad.code().as_str()), (400, "invalid_request"));
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn state_rows_name_their_batch_s_principal_when_the_commit_shows_it() {
    let Seeded {
        server,
        reader,
        vid,
        ..
    } = seeded().await;
    let anon = Client::new(server.addr(), None);
    let target = json!({"type": "version", "id": vid});
    let reviewed = json!({
        "state_changes": [{"target": target, "set": {"flags_set": ["translation"]}}],
        "reviews": [{"target": target, "verdict": "approve", "note": "flagged"}]
    });
    let by_alice = anon
        .as_("alice-token")
        .post("/v1/db/law/mutate", &reviewed)
        .await
        .ok(200)["tx"]
        .as_u64()
        .unwrap();
    let bare =
        json!({"state_changes": [{"target": target, "set": {"flags_clear": ["translation"]}}]});
    let by_writer = anon
        .as_("writer-token")
        .post("/v1/db/law/mutate", &bare)
        .await
        .ok(200)["tx"]
        .as_u64()
        .unwrap();
    let r = reader
        .get(&format!(
            "/v1/db/law/changes?from_tx={}&include_created_by=true",
            by_alice - 1
        ))
        .await
        .ok(200);
    let state_at = |tx: u64| -> Value {
        r["changes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["tx"] == json!(tx) && c["op"] == "state" && c["id"] == json!(vid))
            .unwrap()["created_by"]
            .clone()
    };
    assert_eq!(
        state_at(by_alice),
        "alice",
        "the batch's review names it: {r}"
    );
    assert_eq!(
        state_at(by_writer),
        Value::Null,
        "a batch of state changes alone records no principal: {r}"
    );
    server.shutdown().await;
}
