//! The published JSON Schemas (spec 08 §11) are well-formed, agree with
//! the server's types, and accept the live HTTP traffic of a tritemporal
//! session: every request body and uploaded row, every response.
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use common::schema::{load_schema as load, Schemas, SCHEMA_NAMES as NAMES};
use common::*;
use normadb_types::ErrorCode;
use serde_json::{json, Value};

fn strings(v: &Value) -> Vec<String> {
    v.as_array()
        .unwrap()
        .iter()
        .map(|s| s.as_str().unwrap().to_owned())
        .collect()
}

#[test]
fn schemas_are_draft_2020_12() {
    for n in NAMES {
        let s = load(n);
        assert_eq!(
            s["$schema"], "https://json-schema.org/draft/2020-12/schema",
            "{n}"
        );
        assert_eq!(s["$id"], format!("urn:normadb:schema:v1:{n}"));
        assert!(
            s["title"].is_string() && s["description"].is_string(),
            "{n}"
        );
    }
}

#[test]
fn error_codes_match_the_server() {
    let s = load("error");
    let codes = strings(&s["$defs"]["code"]["enum"]);
    let server: Vec<String> = ErrorCode::ALL
        .iter()
        .map(|c| c.as_str().to_owned())
        .collect();
    assert_eq!(codes, server);
    assert_eq!(strings(&s["required"]), ["error"]);
}

#[test]
fn batch_input_covers_every_table() {
    let s = load("batch-input");
    for t in normadb_write::build::InputTable::ALL {
        assert!(s["$defs"][t.name()].is_object(), "{t}");
        assert!(s["properties"][t.name()].is_object(), "{t}");
    }
}

#[test]
fn evidence_pack_requires_every_member() {
    let s = load("evidence-pack");
    let required = strings(&s["required"]);
    for m in [
        "normadb",
        "context",
        "request_sha256",
        "replay",
        "items",
        "attached",
        "omitted",
        "budget",
        "result_sha256",
    ] {
        assert!(required.iter().any(|r| r == m), "{m}");
    }
}

const TS5: &str = "/us/ny/lab/s205";
const T_UNDATED: &str = "Wages owed on termination are paid within seven days.";

/// Sends a read, checks the request against `request_ptr` of
/// `query-request` and returns the 200 response.
async fn read(sc: &Schemas, c: &Client, ep: &str, request_ptr: &str, body: &Value) -> Value {
    sc.check_ptr("query-request", request_ptr, body);
    c.post(&format!("/v1/db/law/{ep}"), body).await.ok(200)
}

/// A read context whose `assertion_cutoff` is absent, `null` or a day.
fn cutoffs() -> [Option<Option<&'static str>>; 3] {
    [None, Some(None), Some(Some("2024-05-01"))]
}

fn with_cutoff(mut body: Value, c: Option<Option<&str>>) -> Value {
    if let Some(x) = c {
        body["assertion_cutoff"] = x.map_or(Value::Null, |d| json!(d));
    }
    body
}

#[tokio::test(flavor = "multi_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "end-to-end scenario reads best as one linear script"
)]
async fn live_tritemporal_traffic_matches_the_schemas() {
    let sc = Schemas::load();
    let server = start(static_config(standard_tokens())).await;
    let anon = Client::new(server.addr(), None);
    let alice = anon.as_("alice-token");
    let reader = anon.as_("reader-token");
    create_legal(&anon, "law", None).await;
    let a = seed_amendment(&anon).await;

    let extra: Vec<(&str, Vec<Value>)> = vec![
        ("nodes", vec![tnode(TS4), tnode(TS5)]),
        (
            "versions",
            vec![
                tversion("va", TS4, T_BREAKS, "2020-01-01", Some("2019-12-01")),
                tversion("vu", TS5, T_UNDATED, "2020-01-01", None),
            ],
        ),
        (
            "passages",
            vec![tpassage("va", T_BREAKS), tpassage("vu", T_UNDATED)],
        ),
    ];
    let st = committed(&alice, "law", &extra).await;
    let va = st["assigned"]["versions"]["va"].as_u64().unwrap();
    let vu = st["assigned"]["versions"]["vu"].as_u64().unwrap();
    approve_all(&anon, "law", &[("version", va), ("version", vu)]).await;
    let void_batch: Vec<(&str, Vec<Value>)> = vec![(
        "versions",
        vec![tvoid("vv", TS4, "2024-01-01", "2023-12-01")],
    )];
    let st_void = committed(&alice, "law", &void_batch).await;
    let vv = st_void["assigned"]["versions"]["vv"].as_u64().unwrap();
    approve_all(&anon, "law", &[("version", vv)]).await;
    let correction = |note: Option<&str>| {
        let mut v = json!({"target": {"type": "version", "id": va},
                           "set": {"valid_from": "2019-01-01", "asserted_at": "2019-12-01"},
                           "expect_tx": null});
        if let Some(n) = note {
            v["correction"] = json!(n);
        }
        v
    };
    let edge_end = json!({"target": {"type": "edge", "id": a.e2},
                          "set": {"end_asserted_at": null, "flags_set": ["transitional"]}});
    let rejected_batch: Vec<(&str, Vec<Value>)> = vec![("state_changes", vec![correction(None)])];
    let st_rejected = run_batch(&alice, "law", &rejected_batch).await;
    assert_eq!(st_rejected["state"], "rejected");
    let corrected_batch: Vec<(&str, Vec<Value>)> = vec![(
        "state_changes",
        vec![
            correction(Some("start date mis-keyed from the gazette")),
            edge_end,
        ],
    )];
    let st_corrected = committed(&alice, "law", &corrected_batch).await;

    let mut batches: Vec<Vec<(String, Vec<Value>)>> = vec![a.uploads.clone()];
    for b in [&extra, &void_batch, &rejected_batch, &corrected_batch] {
        batches.push(
            b.iter()
                .map(|(t, rows)| ((*t).to_owned(), rows.clone()))
                .collect(),
        );
    }
    for b in &batches {
        let mut whole = serde_json::Map::new();
        for (t, rows) in b {
            for r in rows {
                sc.check_ptr("batch-input", &format!("/$defs/{t}"), r);
            }
            let e = whole.entry(t.clone()).or_insert_with(|| json!([]));
            e.as_array_mut().unwrap().extend(rows.iter().cloned());
        }
        sc.check("batch-input", &Value::Object(whole));
    }
    sc.check_ptr(
        "batch-input",
        "/$defs/open_batch",
        &json!({"producer": "http-test", "import": true}),
    );
    sc.check_ptr(
        "batch-input",
        "/$defs/open_batch",
        &json!({"producer": "http-test"}),
    );
    for st in a
        .statuses
        .iter()
        .chain([&st, &st_void, &st_rejected, &st_corrected])
    {
        sc.check_ptr("batch-input", "/$defs/batch_status", st);
    }
    assert!(st_rejected["error"]["code"] == "invariant_violation");
    sc.check_ptr("error", "/$defs/body", &st_rejected["error"]);

    let mut packs = Vec::new();
    for c in cutoffs() {
        for (text, as_of, nodes) in [
            ("wages", "2024-05-01", vec![]),
            ("wages", "2023-06-01", vec![TS1]),
            ("overtime", "2024-05-01", vec![TS2]),
            ("rest breaks", "2024-05-01", vec![TS4]),
            ("rest breaks", "2023-06-01", vec![TS4]),
        ] {
            let q = tquery(text, as_of, c, &nodes);
            let p = read(&sc, &reader, "query", "", &q).await;
            sc.check("evidence-pack", &p);
            packs.push((q, p));
        }
    }
    let bounded = &packs
        .iter()
        .find(|(q, _)| q["assertion_cutoff"] == "2024-05-01" && q.get("filter").is_none())
        .unwrap()
        .1;
    assert_eq!(bounded["omitted"]["undated_versions"], 1, "{bounded}");
    assert!(!item_ids(bounded).contains(&vu));
    let unbounded = &packs[0].1;
    assert_eq!(unbounded["omitted"]["undated_versions"], 0);
    let undated = unbounded["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|i| i["version"]["version_id"] == vu)
        .expect("the undated version is eligible when unbounded");
    assert_eq!(undated["version"]["asserted_at"], Value::Null);
    let treated = &packs[2].1;
    assert_eq!(
        treated["items"][0]["treatment"][0]["asserted_at"],
        "2024-01-15"
    );
    let mut qx = packs[0].0.clone();
    qx["explain"] = json!(true);
    let px = read(&sc, &reader, "query", "", &qx).await;
    sc.check("evidence-pack", &px);
    for (q, p) in &packs {
        let rp = json!({"request": q, "token": p["replay"]["token"],
                        "expect_result_sha256": p["result_sha256"]});
        let r = read(&sc, &reader, "replay", "/$defs/replay_request", &rp).await;
        assert_eq!(r["match"], true);
        sc.check("evidence-pack", &r);
    }

    for c in cutoffs() {
        for history in [false, true] {
            let body = with_cutoff(
                json!({"as_of": "2024-05-01", "uris": [TS1, TS4, TS5],
                       "history": history, "include_text": true}),
                c,
            );
            let l = read(&sc, &reader, "lookup", "/$defs/lookup_request", &body).await;
            sc.check_ptr("evidence-pack", "/properties/context", &l["context"]);
            for r in l["results"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|r| !r.is_null())
            {
                sc.check_ptr("evidence-pack", "/$defs/node", &r["node"]);
                for v in r["versions"].as_array().unwrap() {
                    if history {
                        assert!(v["void"].is_boolean() && v["effective"].is_array(), "{v}");
                        assert!(v.get("effective_from").is_none(), "{v}");
                    } else {
                        assert!(v.get("void").is_none() && v.get("effective").is_none());
                        let mut ver = v.clone();
                        ver.as_object_mut().unwrap().remove("text");
                        sc.check_ptr("evidence-pack", "/$defs/version", &ver);
                    }
                }
            }
            if history && c.is_none() {
                let s4 = &l["results"][1]["versions"];
                assert_eq!(s4[1]["version_id"], vv);
                assert_eq!(s4[1]["void"], true);
            }
        }
        let tb = with_cutoff(
            json!({"as_of": "2024-05-01",
                   "spans": [{"version_id": a.v2, "byte_start": 0, "byte_len": 9}]}),
            c,
        );
        let t = read(&sc, &reader, "text", "/$defs/text_request", &tb).await;
        sc.check_ptr("evidence-pack", "/properties/context", &t["context"]);
        let tr = with_cutoff(
            json!({"as_of": "2024-05-01", "node": TS1, "direction": "in",
                   "edge_kinds": ["special_rule_of"], "limit": 10, "cursor": null,
                   "include_attrs": true}),
            c,
        );
        let t = read(&sc, &reader, "traverse", "/$defs/traverse_request", &tr).await;
        sc.check_ptr("evidence-pack", "/properties/context", &t["context"]);
        sc.check_ptr("evidence-pack", "/$defs/node", &t["node"]);
        for sb in [
            json!({"as_of": "2024-05-01", "count": true, "text": {"max_bytes_per_row": 5},
                   "page": {"limit": 2}}),
            json!({"as_of": "2024-05-01", "mode": "timeline", "include_superseded": true,
                   "window": {"from": "2020-01-01", "to": null},
                   "valid_from": {"gte": "2000-01-01"}, "order": "valid_from_desc",
                   "filter": {"nodes": [TS1, TS4]}, "budget": {"max_bytes": 1}}),
            json!({"as_of": "2024-05-01", "target": "edges", "mode": "timeline",
                   "lifecycle": ["proposed", "verified"], "count": true,
                   "filter": {"kinds": ["special_rule_of"]}, "page": {"limit": 1}}),
            json!({"as_of": "2024-05-01", "target": "edges", "lifecycle": ["proposed", "verified"],
                   "filter": {"src_uri": TS2, "dst_uri": TS1}}),
            json!({"as_of": "2024-05-01", "target": "mentions",
                   "lifecycle": ["proposed", "verified"], "count": true}),
        ] {
            let in_force = sb["mode"].is_null() && sb["target"].is_null();
            let s = read(
                &sc,
                &reader,
                "scan",
                "/$defs/scan_request",
                &with_cutoff(sb, c),
            )
            .await;
            sc.check_ptr("evidence-pack", "/$defs/scan_response", &s);
            assert!(
                !in_force || !s["rows"].as_array().unwrap().is_empty(),
                "{s}"
            );
        }
    }

    let head = alice.get("/v1/db/law/head").await.ok(200);
    for tx in 1..=head["tx"].as_u64().unwrap() {
        let m = alice
            .get(&format!("/v1/db/law/manifests/{tx}"))
            .await
            .ok(200);
        sc.check("manifest", &m);
    }

    let mut bad_q = tquery("wages", "2024-05-01", None, &[]);
    bad_q["assertion_cutoff"] = json!("+5881580-07-11");
    let mut errors = vec![
        reader.post("/v1/db/law/query", &bad_q).await,
        anon.get("/v1/db/law/head").await,
        alice.get("/v1/db/missing/head").await,
    ];
    let id = alice
        .post("/v1/db/law/batches", &json!({"producer": "overlay"}))
        .await
        .ok(201)["batch_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let mut k13 = correction(None);
    k13["set"] = json!({"valid_from": "2018-01-01"});
    alice
        .put_raw(
            &format!("/v1/db/law/batches/{id}/records/state_changes"),
            "application/x-ndjson",
            &ndjson(&[k13]),
        )
        .await
        .ok(200);
    sc.check_ptr(
        "batch-input",
        "/$defs/batch_status",
        &alice
            .post(&format!("/v1/db/law/batches/{id}/build"), &json!({}))
            .await
            .ok(200),
    );
    errors.push(
        reader
            .post(
                "/v1/db/law/query",
                &json!({"query": {"text": "rest"}, "overlay": id}),
            )
            .await,
    );
    let pack = LEGAL.replacen("supersession = false", "supersession = true", 1);
    errors.push(
        alice
            .put_raw("/v1/db/law/pack", "application/toml", pack.as_bytes())
            .await,
    );
    let codes: Vec<(u16, String)> = errors.iter().map(|r| (r.status, r.code())).collect();
    assert_eq!(
        codes,
        [
            (400, "invalid_request".to_owned()),
            (401, "unauthenticated".to_owned()),
            (404, "not_found".to_owned()),
            (422, "invariant_violation".to_owned()),
            (422, "pack_change_forbidden".to_owned()),
        ]
    );
    for r in &errors {
        sc.check("error", &r.json());
    }

    let mut p = unbounded.clone();
    p["context"]
        .as_object_mut()
        .unwrap()
        .remove("assertion_cutoff");
    assert!(!sc.is_valid("evidence-pack", "", &p));
    let mut p = unbounded.clone();
    p["omitted"]["undated_versions"] = json!(-1);
    assert!(!sc.is_valid("evidence-pack", "", &p));
    let mut row = tvoid("vz", TS4, "2025-01-01", "2024-12-01");
    row["void"] = json!("yes");
    assert!(!sc.is_valid("batch-input", "/$defs/versions", &row));
    let mut q = tquery("wages", "2024-05-01", None, &[]);
    q["assertion_cutoff"] = json!("+5881580-07-11");
    assert!(!sc.is_valid("query-request", "", &q));
    let bad_scan = json!({"as_of": "2024-05-01",
                          "text": {"max_bytes_per_row": null}});
    assert!(!sc.is_valid("query-request", "/$defs/scan_request", &bad_scan));
    let mut good_scan = bad_scan;
    good_scan["text"]["max_bytes_per_row"] = json!(4096);
    assert!(sc.is_valid("query-request", "/$defs/scan_request", &good_scan));
}
