use bytes::Bytes;
use normadb_types::ErrorCode;

use super::{
    default_retry_config, map_err, ObjectStoreClient, S3ConditionalPut, S3Config,
    UNSUPPORTED_STORE_RULE,
};

fn generic(msg: &str) -> object_store::Error {
    object_store::Error::Generic {
        store: "S3",
        source: msg.to_owned().into(),
    }
}

#[test]
fn transient_errors_are_unavailable_never_corrupt() {
    for e in [
        generic("Server returned non-2xx status code: 503 Service Unavailable"),
        generic("Server returned non-2xx status code: 429 Too Many Requests"),
        generic("error sending request: connection refused"),
        object_store::Error::NotImplemented {
            operation: "x".into(),
            implementer: "y".into(),
        },
    ] {
        let n = map_err(e, "k");
        assert_eq!(n.code(), ErrorCode::Unavailable, "{n}");
        assert!(!super::is_missing_object(&n), "{n}");
    }
}

#[test]
fn dedicated_codes() {
    let nf = object_store::Error::NotFound {
        path: "k".into(),
        source: "gone".into(),
    };
    let missing = map_err(nf, "k");
    assert_eq!(missing.code(), ErrorCode::Unavailable);
    assert!(super::is_missing_object(&missing), "{missing}");
    let pre = object_store::Error::Precondition {
        path: "k".into(),
        source: "412".into(),
    };
    assert_eq!(map_err(pre, "k").code(), ErrorCode::Conflict);
    let ae = object_store::Error::AlreadyExists {
        path: "k".into(),
        source: "exists".into(),
    };
    assert_eq!(map_err(ae, "k").code(), ErrorCode::Conflict);
}

#[test]
fn s3_config_builds_without_io() {
    let c = ObjectStoreClient::s3_compatible(
        "http://127.0.0.1:1",
        "bucket",
        "tenant/db",
        "ak",
        "sk",
        None,
    )
    .unwrap();
    assert_eq!(c.prefix().as_ref(), "tenant/db");
    let cfg = S3Config::new("b")
        .with_conditional_put(S3ConditionalPut::Disabled)
        .with_region("eu-west-1")
        .with_credentials("a", "b");
    assert!(ObjectStoreClient::s3(&cfg).is_ok());
    assert_eq!(default_retry_config().max_retries, 5);
}

#[test]
fn s3_config_debug_redacts_secrets() {
    let cfg = S3Config::new("bucket")
        .with_credentials("AKIDEXAMPLE", "super-secret-key")
        .with_session_token("session-token-value");
    let dbg = format!("{cfg:?}");
    assert!(!dbg.contains("super-secret-key"), "{dbg}");
    assert!(!dbg.contains("session-token-value"), "{dbg}");
    assert!(dbg.contains("<redacted>"), "{dbg}");
    assert!(dbg.contains("bucket"), "{dbg}");
    assert!(matches!(cfg.conditional_put, S3ConditionalPut::ETagMatch));
}

#[tokio::test]
async fn disabled_conditional_put_is_unavailable() {
    let cfg = S3Config::new("b")
        .with_endpoint("http://127.0.0.1:1")
        .with_credentials("a", "b")
        .with_conditional_put(S3ConditionalPut::Disabled);
    let c = ObjectStoreClient::s3(&cfg).unwrap();
    let e = c
        .put_if_absent("x", Bytes::from_static(b"x"))
        .await
        .unwrap_err();
    assert_eq!(e.code(), ErrorCode::Unavailable);
    assert_eq!(e.rule(), Some(UNSUPPORTED_STORE_RULE));
}
