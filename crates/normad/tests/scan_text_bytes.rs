//! HTTP scan `text.max_bytes_per_row` default and explicit null rejection.

mod common;

use common::*;
use serde_json::json;

#[tokio::test(flavor = "multi_thread")]
async fn scan_text_max_bytes_rejects_null_and_defaults_to_4096() {
    let server = start(static_config(standard_tokens())).await;
    let anon = Client::new(server.addr(), None);
    let reader = anon.as_("reader-token");
    create_legal(&anon, "law", None).await;
    let _ = seed_amendment(&anon).await;
    let base = json!({"as_of": "2020-06-01", "lifecycle": ["verified"]});
    for (value, status) in [(json!(null), 400), (json!(0), 400), (json!(65_537), 400)] {
        let mut body = base.clone();
        body["text"] = json!({"max_bytes_per_row": value});
        let r = reader.post("/v1/db/law/scan", &body).await;
        assert_eq!(r.status, status, "{}", String::from_utf8_lossy(&r.body));
        assert_eq!(r.code(), "invalid_request");
        let msg = r.json()["error"]["message"]
            .as_str()
            .unwrap_or_default()
            .to_owned();
        assert!(msg.contains("text.max_bytes_per_row"), "{msg}");
        assert!(msg.contains("65536"), "{msg}");
    }
    let mut omitted = base.clone();
    omitted["text"] = json!({});
    let default = reader.post("/v1/db/law/scan", &omitted).await.ok(200);
    let mut explicit = base.clone();
    explicit["text"] = json!({"max_bytes_per_row": 4096});
    let explicit = reader.post("/v1/db/law/scan", &explicit).await.ok(200);
    assert_eq!(default, explicit);
    let rows = default["rows"].as_array().unwrap();
    assert!(!rows.is_empty(), "{default}");
    assert_eq!(rows[0]["text"]["truncated"], false);
    let mut small = base.clone();
    small["text"] = json!({"max_bytes_per_row": 3});
    let r = reader.post("/v1/db/law/scan", &small).await.ok(200);
    let text = r["rows"][0]["text"].as_object().unwrap();
    assert_eq!(text["truncated"], true);
    assert!(text["text"].as_str().unwrap().len() <= 3);
    let mut null_text = base;
    null_text["text"] = json!(null);
    let r = reader.post("/v1/db/law/scan", &null_text).await.ok(200);
    assert!(r["rows"][0].get("text").is_none(), "{r}");
}
