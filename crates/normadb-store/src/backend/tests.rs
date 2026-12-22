use std::sync::Arc;

use bytes::Bytes;
use normadb_types::ErrorCode;

use object_store::aws::{AmazonS3Builder, S3ConditionalPut};
use object_store::path::Path;

use super::{map_err, ObjectStoreClient, UNSUPPORTED_STORE_RULE};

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

#[tokio::test]
async fn disabled_conditional_put_is_unavailable() {
    let s3 = AmazonS3Builder::new()
        .with_bucket_name("b")
        .with_endpoint("http://127.0.0.1:1")
        .with_access_key_id("a")
        .with_secret_access_key("b")
        .with_conditional_put(S3ConditionalPut::Disabled)
        .build()
        .unwrap();
    let c = ObjectStoreClient::new(Arc::new(s3), Path::default());
    let e = c
        .put_if_absent("x", Bytes::from_static(b"x"))
        .await
        .unwrap_err();
    assert_eq!(e.code(), ErrorCode::Unavailable);
    assert_eq!(e.rule(), Some(UNSUPPORTED_STORE_RULE));
}
