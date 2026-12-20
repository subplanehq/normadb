use super::*;

#[test]
fn query_request_defaults_and_unknown_fields() {
    let r: QueryRequest = serde_json::from_str(r#"{"query": {"text": "x"}}"#).unwrap();
    assert_eq!(r.retrieval, RetrievalConfig::default());
    assert!(r.closure.is_none());
    assert_eq!(r.budget.resolved_max_bytes(), DEFAULT_MAX_BYTES);
    let r: QueryRequest =
        serde_json::from_str(r#"{"query": {"text": "x"}, "closure": null}"#).unwrap();
    assert_eq!(r.closure, Some(None));
    let r: QueryRequest =
        serde_json::from_str(r#"{"query": {"text": "x"}, "closure": {"profile": "p"}}"#).unwrap();
    assert_eq!(
        r.closure,
        Some(Some(ClosureRef {
            profile: "p".into()
        }))
    );
    assert!(serde_json::from_str::<QueryRequest>(r#"{"query": {}, "bogus": 1}"#).is_err());
    assert!(
        serde_json::from_str::<QueryRequest>(r#"{"query": {}, "retrieval": {"x": 1}}"#).is_err()
    );
    let b = BudgetConfig {
        max_bytes: None,
        max_tokens: Some(6000),
        bytes_per_token_milli: None,
    };
    assert_eq!(b.resolved_max_bytes(), 24_000);
}

#[test]
fn edge_reads_accept_projection_and_endpoint_filters() {
    let t: TraverseRequest =
        serde_json::from_str(r#"{"node":"/a","direction":"in","include_attrs":true}"#).unwrap();
    assert_eq!(serde_json::to_value(&t).unwrap()["include_attrs"], true);
    let s: ScanRequest =
        serde_json::from_str(r#"{"target":"edges","filter":{"src_uri":"/a","dst_uri":"/b"}}"#)
            .unwrap();
    let filter = serde_json::to_value(&s.filter).unwrap();
    assert_eq!(filter["src_uri"], "/a");
    assert_eq!(filter["dst_uri"], "/b");
    let plain = serde_json::to_value(QueryFilter::default()).unwrap();
    assert!(plain.get("src_uri").is_none() && plain.get("dst_uri").is_none());
    assert!(plain.get("src_uris").is_none() && plain.get("dst_uris").is_none());
    assert_eq!(QueryFilter::default().first_endpoint(), None);
    let lists: ScanRequest = serde_json::from_str(
        r#"{"target":"edges","filter":{"src_uris":["/a","/b"],"dst_uris":["/c"]}}"#,
    )
    .unwrap();
    assert_eq!(lists.filter.src_uris, ["/a", "/b"]);
    assert_eq!(lists.filter.dst_uris, ["/c"]);
    assert_eq!(lists.filter.first_endpoint(), Some("filter.src_uris"));
    let t: TraverseRequest =
        serde_json::from_str(r#"{"node":"/a","direction":"out","include_source":true}"#).unwrap();
    assert!(t.include_source && t.projection.include_attrs.is_none());
}

#[test]
fn scan_text_max_bytes_defaults_and_rejects_null() {
    let absent: ScanRequest = serde_json::from_str(r#"{"text": {}}"#).unwrap();
    assert_eq!(
        serde_json::to_value(absent.text).unwrap(),
        serde_json::json!({"max_bytes_per_row": 4096})
    );
    let err = serde_json::from_str::<ScanRequest>(r#"{"text": {"max_bytes_per_row": null}}"#)
        .unwrap_err()
        .to_string();
    assert!(err.contains("text.max_bytes_per_row"), "{err}");
    assert!(err.contains("65536"), "{err}");
    let valued: ScanRequest =
        serde_json::from_str(r#"{"text": {"max_bytes_per_row": 7}}"#).unwrap();
    assert_eq!(
        serde_json::to_value(valued.text).unwrap(),
        serde_json::json!({"max_bytes_per_row": 7})
    );
    assert_eq!(
        serde_json::to_value(ScanTextOptions::default()).unwrap(),
        serde_json::json!({"max_bytes_per_row": 4096})
    );
}
