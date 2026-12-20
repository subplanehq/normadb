use std::time::Duration;

use axum::Router;
use normadb_client::{
    CreateDatabaseRequest, ErrorKind, ListDatabasesOptions, MountDatabaseRequest, NormaClient,
    DELETE_DATA_TIMEOUT,
};
use serde_json::json;

use crate::{not_found, ok, Mock, BIG};

#[tokio::test]
async fn sends_auth_and_custom_headers() {
    let m = Mock::start(|_| {
        ok(
            json!({"tx": 12, "pack": {"id": "legal", "version": "1", "sha256": "x"},
            "settings": {"hidden_context": "flag"}, "future_member": true}),
        )
    })
    .await;
    let head = m.client().database("ny law").admin().info().await.unwrap();
    assert_eq!(head.tx, 12);
    assert_eq!(head.pack.unwrap().id, "legal");
    assert_eq!(
        head.extra["future_member"],
        json!(true),
        "unknown fields are kept, not rejected"
    );
    let s = &m.seen()[0];
    assert_eq!(s.method, "GET");
    assert_eq!(s.path, "/v1/db/ny%20law/head");
    assert_eq!(s.headers["authorization"], "Bearer tok-123");
    assert_eq!(s.headers["x-trace"], "unit");
    assert_eq!(s.headers["accept"], "application/json");
}

#[tokio::test]
async fn maps_api_errors_with_and_without_the_new_fields() {
    let m = Mock::start(|s| match s.path.as_str() {
        "/v1/db/x/head" => (
            422,
            vec![
                ("x-normadb-request-id", "req-1".into()),
                ("x-normadb-tx", "41".into()),
            ],
            json!({"error": {"code": "invariant_violation", "message": "bad",
                "details": [{"rule": "K9", "target": {"type": "version", "ref": "v1"},
                             "message": "overlap"}]}})
            .to_string(),
        ),
        "/v1/db/r/head" => (
            400,
            vec![("x-normadb-request-id", "req-2".into())],
            json!({"error": {"code": "invalid_request", "message": "bad day",
                "rule": "day", "param": "as_of", "hint": "use YYYY-MM-DD",
                "details": []}})
            .to_string(),
        ),
        "/v1/db/y/head" => (503, vec![], "upstream down".into()),
        "/v1/db/w/head" => (503, vec![("retry-after", "1".into())], "warming".into()),
        _ => (429, vec![("retry-after", "7".into())], String::new()),
    })
    .await;
    let c = NormaClient::builder(&m.url).max_retries(0).build().unwrap();
    let e = c.database("x").admin().info().await.unwrap_err();
    assert_eq!(e.kind(), ErrorKind::Api);
    assert_eq!((e.status(), e.code()), (Some(422), "invariant_violation"));
    assert_eq!(e.message(), "bad");
    assert_eq!(e.details()[0].rule.as_deref(), Some("K9"));
    assert_eq!(e.request_id(), Some("req-1"));
    assert_eq!(e.tx(), Some(41));
    assert_eq!((e.rule(), e.param(), e.hint()), (None, None, None));
    assert!(e.has_rule("K9"));
    assert!(!e.is_retryable());

    let e = c.database("r").admin().info().await.unwrap_err();
    assert_eq!(e.rule(), Some("day"));
    assert_eq!(e.param(), Some("as_of"));
    assert_eq!(e.hint(), Some("use YYYY-MM-DD"));
    assert_eq!(
        e.to_string(),
        "invalid_request (400, day): bad day [param as_of] (hint: use YYYY-MM-DD)"
    );

    let e = c.database("y").admin().info().await.unwrap_err();
    assert_eq!((e.status(), e.code()), (Some(503), "unavailable"));
    assert_eq!(e.message(), "upstream down");
    assert!(
        !e.is_retryable(),
        "a 503 without Retry-After does not clear with time"
    );
    let e = c.database("w").admin().info().await.unwrap_err();
    assert_eq!(e.retry_after(), Some(Duration::from_secs(1)));
    assert!(e.is_retryable());
    let e = c.database("z").admin().info().await.unwrap_err();
    assert_eq!((e.status(), e.code()), (Some(429), "rate_limited"));
    assert_eq!(e.retry_after(), Some(Duration::from_secs(7)));
    assert!(e.is_retryable());
}

#[tokio::test]
async fn health_metrics_and_create_database() {
    let m = Mock::start(|s| match s.path.as_str() {
        "/v1/healthz" => ok(json!({"status": "ok"})),
        "/v1/readyz" => (503, vec![], "not ready".into()),
        "/metrics" => (200, vec![], "# HELP normad_up 1\nnormad_up 1\n".into()),
        "/v1/databases" => (
            201,
            vec![],
            json!({"name": "law", "db_id": "d1", "tx": 1,
            "manifest_sha256": "m", "pack": {"id": "legal", "version": "1", "sha256": "s"}})
            .to_string(),
        ),
        _ => not_found(),
    })
    .await;
    let c = m.client();
    let h = c.health().await.unwrap();
    assert!(h.ok);
    assert_eq!(h.body["status"], "ok");
    let r = c.ready().await.unwrap();
    assert!(!r.ok);
    assert_eq!(r.status, 503);
    assert_eq!(
        m.seen().len(),
        2,
        "a probe's status is its answer: never retried"
    );
    assert!(c.metrics().await.unwrap().contains("normad_up 1"));
    let created = c
        .create_database(
            &CreateDatabaseRequest::new("law", "[pack]\n")
                .settings(json!({"hidden_context": "flag"})),
        )
        .await
        .unwrap();
    assert_eq!(created.pack.id, "legal");
    assert_eq!(
        m.seen().last().unwrap().json(),
        json!({"name": "law", "pack_toml": "[pack]\n", "settings": {"hidden_context": "flag"}})
    );
    let e = c
        .create_database(&CreateDatabaseRequest::new("", "[pack]"))
        .await
        .unwrap_err();
    assert_eq!(e.kind(), ErrorKind::Validation);
}

#[tokio::test]
async fn database_lifecycle_endpoints() {
    let m = Mock::start(|s| match (s.method.as_str(), s.path.as_str()) {
        ("POST", "/v1/databases") => (
            201,
            vec![],
            json!({"name": "law", "db_id": "d1", "tx": 1, "manifest_sha256": "m",
                "pack": {"id": "legal", "version": "1", "sha256": "s"},
                "configured": false, "committer_active": false})
            .to_string(),
        ),
        ("GET", "/v1/databases") if s.query.as_deref() == Some("prefix=la&limit=1") => {
            ok(json!({"databases": [{"name": "law", "open": true, "committer_active": true,
                "configured": true, "known": true}], "next_cursor": "law"}))
        }
        ("GET", "/v1/databases") => ok(json!({"databases": [{"name": "law2", "open": false,
            "committer_active": false, "configured": false, "known": false}], "next_cursor": null})),
        ("GET", "/v1/databases/ny%20law") => ok(json!({"database": "ny law", "db_id": "d1",
            "tx": BIG, "manifest_sha256": "m", "open": true, "committer_active": false,
            "configured": true, "wal_entries": 2, "segments": 3,
            "pack": {"id": "legal", "version": "1", "sha256": "s"}, "settings": {"a": 1}})),
        ("DELETE", "/v1/databases/law") => ok(json!({"database": "law", "deleted": true,
            "data_deleted": true, "lease_released": false, "objects_deleted": 12, "resumed": false})),
        ("POST", "/v1/databases/law/mount") => ok(json!({"database": "law", "mounted": true,
            "already_mounted": false, "db_id": "d1", "tx": 4, "manifest_sha256": "m"})),
        ("POST", "/v1/databases/law/unmount") => ok(json!({"database": "law", "unmounted": true,
            "lease_released": true})),
        _ => not_found(),
    })
    .await;
    let c = m.client();
    let created = c
        .create_database(
            &CreateDatabaseRequest::new("law", "[pack]")
                .storage_url("file:///tmp/law")
                .start_committer(false),
        )
        .await
        .unwrap();
    assert_eq!(created.configured, Some(false));
    let all = c
        .list_databases(&ListDatabasesOptions::default().prefix("la").limit(1))
        .await
        .unwrap();
    assert_eq!(
        all.iter().map(|d| d.name.as_str()).collect::<Vec<_>>(),
        vec!["law", "law2"],
        "the listing follows next_cursor"
    );
    let info = c.get_database("ny law").await.unwrap();
    assert_eq!(info.tx, BIG);
    assert_eq!(info.wal_entries, 2);
    let deleted = c.delete_database("law", true).await.unwrap();
    assert_eq!(deleted.objects_deleted, 12);
    let mounted = c
        .mount_database(
            "law",
            &MountDatabaseRequest::new("file:///tmp/law").max_cached_commits(8),
        )
        .await
        .unwrap();
    assert!(mounted.mounted && !mounted.already_mounted);
    let unmounted = c.unmount_database("law").await.unwrap();
    assert!(unmounted.lease_released);
    let e = c
        .mount_database("law", &MountDatabaseRequest::default())
        .await
        .unwrap_err();
    assert_eq!(e.kind(), ErrorKind::Validation);
    let seen = m.seen();
    assert_eq!(
        seen[0].json(),
        json!({"name": "law", "pack_toml": "[pack]", "storage_url": "file:///tmp/law",
            "start_committer": false})
    );
    assert_eq!(seen[1].query.as_deref(), Some("prefix=la&limit=1"));
    assert_eq!(
        seen[2].query.as_deref(),
        Some("prefix=la&cursor=law&limit=1")
    );
    assert_eq!(
        seen[4].json(),
        json!({"confirm_database": "law", "delete_data": true})
    );
    assert_eq!(
        seen[5].json(),
        json!({"storage": "file:///tmp/law", "max_cached_commits": 8})
    );
    assert_eq!(seen[6].json(), json!({}));
    assert_eq!(seen.len(), 7);
}

#[test]
fn invalid_base_url() {
    for bad in ["not a url", "ftp://x"] {
        let e = NormaClient::builder(bad).build().unwrap_err();
        assert_eq!(e.kind(), ErrorKind::Config, "{bad}");
        assert_eq!(e.code(), "invalid_config");
    }
}

#[tokio::test]
async fn deleting_data_waits_out_the_server_fence() {
    let app = Router::new().fallback(|| async {
        tokio::time::sleep(Duration::from_millis(600)).await;
        json!({"database": "law", "deleted": true, "data_deleted": true, "objects_deleted": 3})
            .to_string()
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let c = NormaClient::builder(format!("http://{addr}"))
        .timeout(Duration::from_millis(150))
        .build()
        .unwrap();
    assert!(DELETE_DATA_TIMEOUT >= Duration::from_secs(300));
    let deleted = c.delete_database("law", true).await.unwrap();
    assert_eq!(deleted.objects_deleted, 3);
    let unmount_only = c.delete_database("law", false).await.unwrap_err();
    assert_eq!(unmount_only.code(), "timeout", "{unmount_only}");
    assert_eq!(unmount_only.kind(), ErrorKind::Timeout);
}
