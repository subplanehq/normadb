use normadb_client::{EvidencePack, QueryRequest};
use serde_json::{json, Value};

use crate::{item_json, pack_json, version_json};

fn pack(v: Value) -> EvidencePack {
    EvidencePack::new(
        serde_json::from_value(v).unwrap(),
        None,
        QueryRequest::text("notice"),
    )
}

fn rich() -> Value {
    let mut p = pack_json();
    let mut first = item_json();
    first["version"]["source"]["locator"] = json!("art. 5");
    first["passages"] = json!([
        {"seq": 2, "span": {"byte_start": 10, "byte_len": 5}, "text": "second", "truncated": true},
        {"seq": 1, "span": {"byte_start": 0, "byte_len": 9}, "text": "line one\nline two",
         "truncated": false}
    ]);
    let mut second = item_json();
    second["rank"] = json!(2);
    second["node"]["uri"] = json!("/t");
    second["version"] = version_json(
        5,
        json!({"variant": "fr", "valid_from": null, "valid_to": "2030-01-01", "tier": null,
            "lifecycle": "proposed", "effective_from": null, "effective_to": "2025-01-01"}),
    );
    second["treatment"] = json!([]);
    second["verification_required"] = json!(true);
    second["reasons"] = json!([]);
    second["restricted_context_omitted"] = json!(true);
    p["items"] = json!([first, second]);
    p["attached"] = json!([{"ref": "a1",
        "node": {"uri": "/j", "node_id": 9, "kind": "judgment", "scope": "us/ny",
                 "authority": 2, "redirected_from": []},
        "version": version_json(9, json!({"effective_from": "2024-03-01", "effective_to": null})),
        "excerpt": {"mode": "span", "span": {"version_id": 9, "byte_start": 0, "byte_len": 4},
                    "text": "held", "truncated": false},
        "treatment": [], "verification_required": false, "reasons": []}]);
    p["omitted"] = json!({"items": [{"rank": 3, "uri": "/u", "node_id": 11, "version_id": 12,
            "scores": {"final": 1, "base": 1, "rrf": 0, "channels": {}}}],
        "closure": [
            {"rank": 1, "rule": "definitions", "required": true, "uri": "/defs", "node_id": 13,
             "version_id": 14, "reason": "budget"},
            {"rank": 1, "rule": "related", "required": false, "uri": "/rel", "node_id": 15,
             "version_id": 16, "reason": "budget"}],
        "undated_versions": 0});
    p
}

#[test]
fn format_context_follows_the_shared_template() {
    let expected = [
        "NormaDB evidence | tx 9007199254740993 | as_of 2024-05-01 | assertion_cutoff 2024-05-01 | pack legal@1.0.0",
        "",
        "[1] /s | version 220101 | en | valid 2020-01-01..open | effective 2020-01-01..open | tier machine | verified",
        "source: https://example.org (art. 5)",
        "WARNING: 3 by /j (invalidates, 200)",
        "VERIFICATION REQUIRED: negative_treatment",
        "> line one",
        "> line two",
        "> second",
        "> [truncated]",
        "",
        "[2] /t | version 5 | fr | valid -..2030-01-01 | effective -..2025-01-01 | tier - | proposed",
        "source: https://example.org",
        "VERIFICATION REQUIRED: -",
        "NOTE: restricted context omitted",
        "",
        "[A1] /j | version 9 | en | valid 2020-01-01..open | effective 2024-03-01..open | tier machine | verified",
        "source: https://example.org",
        "> held",
        "",
        "OMITTED: 1 ranked, 2 closure, 0 undated",
        "- /defs: budget",
    ]
    .join("\n");
    assert_eq!(pack(rich()).format_context(), expected);
}

#[test]
fn format_context_of_a_plain_pack() {
    let mut p = pack_json();
    p["context"]["assertion_cutoff"] = Value::Null;
    p["omitted"]["undated_versions"] = json!(0);
    p["items"][0]["treatment"] = json!([]);
    p["items"][0]["verification_required"] = json!(false);
    let text = pack(p).format_context();
    assert_eq!(
        text,
        "NormaDB evidence | tx 9007199254740993 | as_of 2024-05-01 | assertion_cutoff none | pack legal@1.0.0\n\
         \n\
         [1] /s | version 220101 | en | valid 2020-01-01..open | effective 2020-01-01..open | tier machine | verified\n\
         source: https://example.org"
    );
    let mut p = pack_json();
    p["items"] = json!([]);
    let text = pack(p).format_context();
    assert!(
        text.ends_with("\n\nOMITTED: 0 ranked, 0 closure, 2 undated"),
        "{text}"
    );
}

#[test]
fn inspection_helpers() {
    let p = pack(rich());
    assert!(p.has_warnings());
    assert!(p.has_omissions());
    assert!(p.needs_verification());
    assert!(p.contains("/s", None));
    assert!(p.contains("/s", Some(220_101)));
    assert!(!p.contains("/s", Some(1)));
    assert!(p.contains("/j", Some(9)), "attached entries count");
    assert!(!p.contains("/u", None), "omitted items do not");

    let mut v = pack_json();
    v["items"][0]["treatment"] = json!([]);
    v["items"][0]["verification_required"] = json!(false);
    v["omitted"]["undated_versions"] = json!(0);
    let quiet = pack(v);
    assert!(!quiet.has_warnings());
    assert!(!quiet.has_omissions());
    assert!(!quiet.needs_verification());
    assert!(pack(pack_json()).has_omissions(), "undated versions count");
    assert!(quiet.explain().is_none());
    assert_eq!(quiet.request().query.text.as_deref(), Some("notice"));
    assert_eq!(quiet.into_inner().result_sha256, "res");
}

#[test]
fn format_context_matches_the_shared_golden() {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../conformance/http-contract/format-context.json");
    let fixture: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let expected: Vec<&str> = fixture["expected"]
        .as_array()
        .unwrap()
        .iter()
        .map(|l| l.as_str().unwrap())
        .collect();
    assert_eq!(
        pack(fixture["pack"].clone()).format_context(),
        expected.join("\n")
    );
}
