//! Production hardening: `/metrics`, graceful shutdown with lease release,
//! automatic background maintenance, and adversarial requests.
#![expect(
    clippy::expect_used,
    clippy::panic,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use std::path::Path;
use std::time::Duration;

use common::*;
use normad::metrics::{MaintenanceOutcome, MaintenanceTask};
use normad::{MaintenanceConfig, Role};
use serde_json::{json, Value};

/// The value of one sample line (`name{labels} value`) or `None`.
fn sample(text: &str, series: &str) -> Option<f64> {
    text.lines()
        .find(|l| {
            l.strip_prefix(series)
                .is_some_and(|rest| rest.starts_with(' '))
        })
        .and_then(|l| l.rsplit(' ').next())
        .and_then(|v| v.parse().ok())
}

/// The sum of every sample of a metric whose labels contain all `parts`.
fn sum_matching(text: &str, metric: &str, parts: &[&str]) -> f64 {
    text.lines()
        .filter(|l| !l.starts_with('#'))
        .filter(|l| {
            l.strip_prefix(metric)
                .is_some_and(|r| r.starts_with('{') || r.starts_with(' '))
        })
        .filter(|l| parts.iter().all(|p| l.contains(p)))
        .filter_map(|l| l.rsplit(' ').next()?.parse::<f64>().ok())
        .sum()
}

async fn metrics_text(c: &Client) -> String {
    let r = c.get("/metrics").await;
    assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
    String::from_utf8(r.body).expect("UTF-8 exposition")
}

/// Every non-comment line is `name[{labels}] value` with a numeric value,
/// and every metric family has HELP and TYPE lines.
fn assert_valid_exposition(text: &str) {
    for line in text.lines() {
        if line.is_empty() {
            continue;
        }
        if let Some(rest) = line.strip_prefix("# ") {
            assert!(
                rest.starts_with("HELP ") || rest.starts_with("TYPE "),
                "bad comment line {line:?}"
            );
            continue;
        }
        let (series, value) = line.rsplit_once(' ').expect("sample line");
        assert!(
            value.parse::<f64>().is_ok() || value == "+Inf" || value == "NaN",
            "bad value in {line:?}"
        );
        let name_end = series.find('{').unwrap_or(series.len());
        let name = &series[..name_end];
        assert!(
            name.chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == ':'),
            "bad metric name in {line:?}"
        );
        if name_end < series.len() {
            assert!(series.ends_with('}'), "unterminated labels in {line:?}");
        }
    }
}

fn batch_tables(i: usize) -> Vec<(&'static str, Vec<Value>)> {
    let uri: &'static str = Box::leak(format!("/us/ny/lab/h{i}").into_boxed_str());
    let text: &'static str =
        Box::leak(format!("Hardening section {i} applies to every employer.").into_boxed_str());
    let r: &'static str = Box::leak(format!("v{i}").into_boxed_str());
    vec![
        ("nodes", vec![tnode(uri)]),
        (
            "versions",
            vec![tversion(r, uri, text, "2020-01-01", Some("2019-12-01"))],
        ),
        ("passages", vec![tpassage(r, text)]),
    ]
}

fn lease_path(root: &Path, reader_id: &str) -> std::path::PathBuf {
    root.join("leases").join(format!("{reader_id}.json"))
}

#[tokio::test(flavor = "multi_thread")]
async fn metrics_count_requests_commits_queries_and_errors() {
    let server = start(static_config(standard_tokens())).await;
    let anon = Client::new(server.addr(), None);
    let alice = anon.as_("alice-token");
    create_legal(&alice, "law", None).await;
    committed(&alice, "law", &batch_tables(1)).await;
    alice
        .post(
            "/v1/db/law/lookup",
            &json!({"as_of": "2024-03-01", "uris": ["/us/ny/lab/h1"]}),
        )
        .await
        .ok(200);
    alice
        .post(
            "/v1/db/law/query",
            &tquery("employer", "2024-03-01", None, &[]),
        )
        .await
        .ok(200);
    assert_eq!(anon.get("/v1/db/law/head").await.status, 401);
    assert_eq!(
        alice
            .post("/v1/db/law/query", &json!({"bogus": 1}))
            .await
            .status,
        400
    );

    let r = anon.get("/metrics").await;
    assert_eq!(r.status, 200);
    assert_eq!(
        r.header("content-type"),
        Some("text/plain; version=0.0.4; charset=utf-8")
    );
    let text = String::from_utf8(r.body).unwrap();
    assert_valid_exposition(&text);
    for family in [
        "normad_http_requests_total",
        "normad_http_request_duration_seconds",
        "normad_errors_total",
        "normad_queries_total",
        "normad_query_duration_seconds",
        "normad_commits_total",
        "normad_commit_duration_seconds",
        "normad_maintenance_runs_total",
        "normad_databases_registered",
        "normad_uptime_seconds",
    ] {
        assert!(
            text.contains(&format!("# TYPE {family} ")),
            "missing {family}"
        );
    }
    assert_eq!(
        sample(&text, "normad_commits_total{db=\"law\",kind=\"batch\"}"),
        Some(1.0),
        "{text}"
    );
    assert_eq!(
        sample(
            &text,
            "normad_queries_total{db=\"law\",endpoint=\"lookup\"}"
        ),
        Some(1.0)
    );
    assert_eq!(
        sample(&text, "normad_queries_total{db=\"law\",endpoint=\"query\"}"),
        Some(1.0)
    );
    assert!(
        sample(
            &text,
            "normad_query_duration_seconds_count{db=\"law\",endpoint=\"query\"}"
        ) == Some(1.0)
    );
    assert!(
        sample(
            &text,
            "normad_commit_duration_seconds_bucket{db=\"law\",kind=\"batch\",le=\"+Inf\"}"
        ) == Some(1.0)
    );
    assert!(sample(&text, "normad_errors_total{code=\"unauthenticated\"}") >= Some(1.0));
    assert!(sample(&text, "normad_errors_total{code=\"invalid_request\"}") >= Some(1.0));
    assert!(
        sample(
            &text,
            "normad_http_requests_total{route=\"/v1/db/{db}/query\",method=\"POST\",status=\"200\"}"
        ) == Some(1.0),
        "{text}"
    );
    assert!(
        sample(
            &text,
            "normad_http_requests_total{route=\"/v1/db/{db}/query\",method=\"POST\",status=\"400\"}"
        ) == Some(1.0)
    );
    assert!(!text.contains("route=\"/v1/db/law/"), "raw paths leak");
    assert!(
        sum_matching(
            &text,
            "normad_http_request_duration_seconds_count",
            &["route=\"/v1/db/{db}/lookup\""]
        ) >= 1.0
    );
    assert_eq!(sample(&text, "normad_databases_registered"), Some(1.0));
    assert!(sample(&text, "normad_uptime_seconds").unwrap() >= 0.0);

    anon.get("/no/such/path/12345").await;
    let text = metrics_text(&anon).await;
    assert!(!text.contains("12345"));
    assert!(text.contains("route=\"unmatched\""));
    assert_eq!(anon.get("/v1/metrics").await.status, 200);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn metrics_can_be_disabled() {
    let mut config = static_config(standard_tokens());
    config.metrics_enabled = false;
    let server = start(config).await;
    let anon = Client::new(server.addr(), None);
    for path in ["/metrics", "/v1/metrics"] {
        let r = anon.get(path).await;
        assert_eq!(r.status, 404);
        assert_eq!(r.code(), "not_found");
    }
    anon.get("/v1/healthz").await.ok(200);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn shutdown_stops_background_tasks_and_releases_leases() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = static_config(standard_tokens());
    config.reader_id = Some("node-h".to_owned());
    config.lease_renew_secs = 1;
    config.maintenance = MaintenanceConfig {
        compact_interval_secs: Some(3600),
        gc_interval_secs: Some(3600),
        verify_interval_secs: Some(3600),
        ..MaintenanceConfig::default()
    };
    let server = start(config).await;
    assert!(server.lease_renewal_running());
    assert_eq!(server.maintenance_loops_running(), 3);
    let c = Client::new(server.addr(), Some("alice-token"));
    let mut roots = Vec::new();
    for name in ["law", "tax"] {
        let root = dir.path().join(name);
        create_legal(&c, name, Some(&format!("file://{}", root.display()))).await;
        c.post(
            &format!("/v1/db/{name}/lookup"),
            &json!({"as_of": "2024-03-01", "uris": ["/us/ny/lab/none"]}),
        )
        .await
        .ok(200);
        let lease = lease_path(&root, &format!("node-h-{name}"));
        assert!(lease.is_file(), "the read published {}", lease.display());
        roots.push((root, lease));
    }
    let state = std::sync::Arc::clone(server.state());
    let report = tokio::time::timeout(Duration::from_secs(20), server.shutdown_report())
        .await
        .expect("shutdown finishes");
    assert_eq!(report.maintenance_loops_stopped, 3, "{report:?}");
    assert!(report.lease_renewal_stopped, "{report:?}");
    assert_eq!(report.leases_released, 2, "{report:?}");
    for (_, lease) in &roots {
        assert!(!lease.exists(), "{} survived shutdown", lease.display());
    }
    for db in state.handles() {
        let active =
            normadb_maint::list_active_leases(&db.store, normadb_types::TimestampUs::now())
                .await
                .unwrap();
        assert!(active.0.is_empty(), "{}: {active:?}", db.name);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn shutdown_drains_in_flight_requests() {
    let server = start(static_config(standard_tokens())).await;
    let addr = server.addr();
    let c = Client::new(addr, Some("alice-token"));
    create_legal(&c, "law", None).await;
    let mut tasks = Vec::new();
    for _ in 0..8 {
        let c = c.clone();
        tasks.push(tokio::spawn(async move {
            c.post(
                "/v1/db/law/query",
                &tquery("wages", "2024-03-01", None, &[]),
            )
            .await
            .status
        }));
    }
    tokio::time::sleep(Duration::from_millis(5)).await;
    tokio::time::timeout(Duration::from_secs(20), server.shutdown())
        .await
        .expect("shutdown finishes");
    for t in tasks {
        if let Ok(status) = t.await {
            assert_eq!(status, 200);
        }
    }
    assert!(tokio::net::TcpStream::connect(addr).await.is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn background_maintenance_compacts_gcs_and_verifies() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("law");
    let server = start(static_config(standard_tokens())).await;
    let c = Client::new(server.addr(), Some("alice-token"));
    create_legal(&c, "law", Some(&format!("file://{}", root.display()))).await;
    for i in 0..3 {
        committed(&c, "law", &batch_tables(i)).await;
    }
    let head = c.get("/v1/db/law/head").await.ok(200);
    assert_eq!(head["segments"], 3, "{head}");
    let lookup = json!({"as_of": "2024-03-01", "lifecycle": ["proposed", "verified"],
                        "uris": ["/us/ny/lab/h0", "/us/ny/lab/h2"]});
    let before = c.post("/v1/db/law/lookup", &lookup).await.ok(200);
    assert!(before["results"][1].is_object(), "{before}");
    server.shutdown().await;

    let mut config = static_config(standard_tokens());
    config.databases.insert(
        "law".to_owned(),
        normad::DatabaseConfig::new(format!("file://{}", root.display())),
    );
    config.maintenance = MaintenanceConfig {
        compact_min_segments: Some(2),
        ..MaintenanceConfig::every(Duration::from_millis(50))
    };
    let server = start(config).await;
    assert_eq!(server.maintenance_loops_running(), 4);
    let metrics = std::sync::Arc::clone(&server.state().metrics);
    let c = Client::new(server.addr(), Some("alice-token"));

    let mut compacted = false;
    for _ in 0..400 {
        let head = c.get("/v1/db/law/head").await.ok(200);
        let ok = |t| metrics.maintenance_runs("law", t, MaintenanceOutcome::Ok);
        if head["segments"] == 1
            && ok(MaintenanceTask::Compact) >= 1
            && ok(MaintenanceTask::Gc) >= 1
            && ok(MaintenanceTask::Verify) >= 1
        {
            compacted = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let text = metrics_text(&c).await;
    assert!(compacted, "maintenance did not converge:\n{text}");
    let mut skipped = false;
    for _ in 0..200 {
        if metrics.maintenance_runs("law", MaintenanceTask::Compact, MaintenanceOutcome::Skipped)
            >= 1
        {
            skipped = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(skipped, "compaction never skipped");
    let text = metrics_text(&c).await;
    assert!(
        sample(
            &text,
            "normad_maintenance_runs_total{db=\"law\",task=\"compact\",outcome=\"ok\"}"
        ) >= Some(1.0),
        "{text}"
    );
    assert!(
        sample(
            &text,
            "normad_maintenance_runs_total{db=\"law\",task=\"gc\",outcome=\"ok\"}"
        ) >= Some(1.0)
    );
    assert!(
        sample(
            &text,
            "normad_maintenance_runs_total{db=\"law\",task=\"verify\",outcome=\"ok\"}"
        ) >= Some(1.0)
    );
    assert_eq!(
        sample(
            &text,
            "normad_maintenance_runs_total{db=\"law\",task=\"verify\",outcome=\"error\"}"
        ),
        None,
        "verification failed:\n{text}"
    );
    assert!(
        sample(
            &text,
            "normad_commits_total{db=\"law\",kind=\"compaction\"}"
        ) >= Some(1.0)
    );
    assert!(
        std::fs::read_dir(root.join("gc")).is_ok_and(|mut d| d.next().is_some()),
        "no GC plan written"
    );
    let after = c.post("/v1/db/law/lookup", &lookup).await.ok(200);
    assert_eq!(after["results"], before["results"], "{after}");
    let ver = c
        .post(
            "/v1/db/law/verify",
            &json!({"checks": ["chain", "files", "invariants"]}),
        )
        .await
        .ok(200);
    assert_eq!(ver["passed"], true, "{ver}");

    let report = tokio::time::timeout(Duration::from_secs(30), server.shutdown_report())
        .await
        .expect("shutdown finishes");
    assert_eq!(report.maintenance_loops_stopped, 4);
}

#[tokio::test(flavor = "multi_thread")]
async fn maintenance_needs_the_committer_role_and_an_interval() {
    let server = start(static_config(standard_tokens())).await;
    assert_eq!(server.maintenance_loops_running(), 0, "disabled by default");
    server.shutdown().await;

    let mut config = static_config(standard_tokens());
    config.roles = vec![Role::Query];
    config.maintenance = MaintenanceConfig::every(Duration::from_millis(10));
    let server = start(config).await;
    assert_eq!(server.maintenance_loops_running(), 0);
    server.shutdown().await;

    let mut config = static_config(standard_tokens());
    config.databases.insert(
        "empty".to_owned(),
        normad::DatabaseConfig::new("memory:///empty"),
    );
    config.maintenance = MaintenanceConfig::every(Duration::from_millis(10));
    let server = start(config).await;
    let metrics = std::sync::Arc::clone(&server.state().metrics);
    let mut all_skipped = false;
    for _ in 0..200 {
        let s = |t| metrics.maintenance_runs("empty", t, MaintenanceOutcome::Skipped);
        if s(MaintenanceTask::Compact) >= 1
            && s(MaintenanceTask::Gc) >= 1
            && s(MaintenanceTask::Verify) >= 1
        {
            all_skipped = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let errors: u64 = [
        MaintenanceTask::Compact,
        MaintenanceTask::Gc,
        MaintenanceTask::Verify,
    ]
    .into_iter()
    .map(|t| metrics.maintenance_runs("empty", t, MaintenanceOutcome::Error))
    .sum();
    assert!(all_skipped, "{}", metrics.render(1));
    assert_eq!(errors, 0, "{}", metrics.render(1));
    server.shutdown().await;
}

/// Asserts a clean error envelope with one of `statuses`.
#[track_caller]
fn assert_envelope(r: &Resp, statuses: &[u16], what: &str) {
    assert!(
        statuses.contains(&r.status),
        "{what}: status {} not in {statuses:?}; body {}",
        r.status,
        String::from_utf8_lossy(&r.body)
    );
    assert!(
        r.header("content-type")
            .is_some_and(|c| c.starts_with("application/json")),
        "{what}: content-type {:?}",
        r.header("content-type")
    );
    let v: Value = serde_json::from_slice(&r.body).unwrap_or_else(|e| {
        panic!(
            "{what}: not JSON ({e}): {}",
            String::from_utf8_lossy(&r.body)
        )
    });
    assert!(v["error"]["code"].is_string(), "{what}: {v}");
    assert!(v["error"]["message"].is_string(), "{what}: {v}");
    assert!(r.header("x-normadb-request-id").is_some(), "{what}");
}

#[tokio::test(flavor = "multi_thread")]
async fn adversarial_requests_get_clean_envelopes() {
    let mut config = static_config(standard_tokens());
    config.max_body_bytes = 64 * 1024;
    let server = start(config).await;
    let addr = server.addr();
    let anon = Client::new(addr, None);
    let alice = anon.as_("alice-token");
    create_legal(&alice, "law", None).await;
    committed(&alice, "law", &batch_tables(1)).await;
    let tok = Some("alice-token");
    let json_ct = Some("application/json");

    for body in [
        &b"{"[..],
        b"{\"query\": ",
        b"[1,2,3]",
        b"null",
        b"\"text\"",
        b"{\"query\": {\"text\": \"a\"}, \"as_of\": \"2024-03-01\",}",
        b"{\"a\":1}{\"b\":2}",
    ] {
        let r = request(addr, "POST", "/v1/db/law/query", tok, json_ct, body).await;
        assert_envelope(
            &r,
            &[400],
            &format!("malformed {:?}", String::from_utf8_lossy(body)),
        );
    }
    let deep = format!("{}{}", "[".repeat(100_000), "]".repeat(100_000));
    let r = request(
        addr,
        "POST",
        "/v1/db/law/query",
        tok,
        json_ct,
        deep.as_bytes(),
    )
    .await;
    assert_envelope(&r, &[400, 413], "deeply nested JSON");
    let r = request(
        addr,
        "POST",
        "/v1/db/law/query",
        tok,
        json_ct,
        b"{\"query\": {\"text\": \"\xff\xfe\xfd\"}}",
    )
    .await;
    assert_envelope(&r, &[400], "non-UTF-8 JSON");
    let batch = alice
        .post("/v1/db/law/batches", &json!({"producer": "fuzz"}))
        .await
        .ok(201);
    let bid = batch["batch_id"].as_str().unwrap().to_owned();
    let r = alice
        .put_raw(
            &format!("/v1/db/law/batches/{bid}/records/nodes"),
            "application/x-ndjson",
            b"\xff\xfe\n\x00\x01{{{\n",
        )
        .await;
    assert_envelope(&r, &[400, 422], "non-UTF-8 NDJSON");
    let r = alice
        .put_raw(
            &format!("/v1/db/law/batches/{bid}/records/nodes"),
            "application/vnd.apache.parquet",
            b"PAR1 definitely not parquet PAR1",
        )
        .await;
    assert_envelope(&r, &[400, 415, 422], "garbage parquet");
    let big = vec![b' '; 256 * 1024];
    let r = request(addr, "POST", "/v1/db/law/query", tok, json_ct, &big).await;
    assert_envelope(&r, &[413], "oversized body");
    assert!(
        String::from_utf8_lossy(&r.body).contains("65536"),
        "limit named"
    );
    for ct in [
        "text/html",
        "application/xml",
        "multipart/form-data; boundary=x",
    ] {
        let r = request(
            addr,
            "POST",
            "/v1/db/law/query",
            tok,
            Some(ct),
            br#"{"query": {"text": "a"}, "as_of": "2024-03-01"}"#,
        )
        .await;
        assert_envelope(&r, &[400, 415], &format!("content-type {ct}"));
    }
    for path in [
        "/v1/db/..%2F..%2Fetc%2Fpasswd/head",
        "/v1/db/../../etc/passwd",
        "/v1/db/%2e%2e/head",
        "/v1/db/law%00/head",
        "/v1/db/%FF%FE/head",
        "/v1/db/a%20b/head",
        "/v1/db/nope/head",
        "/v1/db//head",
        "/v1/db/law/manifests/..%2F_normadb.json",
        "/v1/db/law/views/%2e%2e%2f%2e%2e",
    ] {
        let r = request(addr, "GET", path, tok, None, b"").await;
        assert_envelope(&r, &[400, 403, 404], path);
    }
    let r = alice
        .post(
            "/v1/databases",
            &json!({"name": "../escape", "pack_toml": LEGAL}),
        )
        .await;
    assert_envelope(&r, &[400], "create ../escape");
    let r = alice
        .post(
            "/v1/databases",
            &json!({"name": "x".repeat(10_000), "pack_toml": LEGAL}),
        )
        .await;
    assert_envelope(&r, &[400], "create huge name");
    for limit in ["0", "10001", "18446744073709551616", "-1", "1e9", "abc"] {
        let r = alice
            .get(&format!("/v1/db/law/changes?limit={limit}"))
            .await;
        assert_envelope(&r, &[400], &format!("limit={limit}"));
    }
    for top_k in [
        json!(u64::MAX),
        json!(4_294_967_296_u64),
        json!(-1),
        json!(1e300),
        json!("10"),
    ] {
        let r = alice
            .post(
                "/v1/db/law/query",
                &json!({"query": {"text": "employer"}, "as_of": "2024-03-01",
                        "retrieval": {"top_k": top_k}}),
            )
            .await;
        if r.status == 200 {
            assert!(r.json()["items"].is_array(), "top_k {top_k}");
        } else {
            assert_envelope(&r, &[400, 422], &format!("top_k {top_k}"));
        }
    }
    for tx in [
        "-1",
        "0",
        "18446744073709551616",
        "99999999999999999999999",
        "1.5",
        "0x10",
    ] {
        for kind in ["manifests", "views"] {
            let r = request(
                addr,
                "GET",
                &format!("/v1/db/law/{kind}/{tx}"),
                tok,
                None,
                b"",
            )
            .await;
            assert_envelope(&r, &[400, 403, 404], &format!("{kind}/{tx}"));
        }
    }
    for tx in [
        json!(-1),
        json!(0),
        json!(1e30),
        json!(u64::MAX),
        json!("1"),
    ] {
        let r = alice
            .post(
                "/v1/db/law/lookup",
                &json!({"tx": tx, "as_of": "2024-03-01", "uris": ["/us/ny/lab/h1"]}),
            )
            .await;
        assert_envelope(&r, &[400, 404, 409, 410], &format!("lookup tx {tx}"));
    }
    for id in [json!(-5), json!(u64::MAX), json!(1.5)] {
        let r = alice
            .post(
                "/v1/db/law/erase",
                &json!({"targets": [{"target_type": "version", "id": id}], "reason": "fuzz"}),
            )
            .await;
        assert_envelope(&r, &[400, 404, 422], &format!("erase id {id}"));
        let r = alice
            .post(
                "/v1/db/law/pins",
                &json!({"pin_id": "p1", "tx": id, "reason": "fuzz"}),
            )
            .await;
        assert_envelope(&r, &[400, 404, 410], &format!("pin tx {id}"));
    }
    for id in [
        "..%2F..%2Fstatus",
        "-1",
        "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
    ] {
        let r = request(
            addr,
            "GET",
            &format!("/v1/db/law/batches/{id}"),
            tok,
            None,
            b"",
        )
        .await;
        assert_envelope(&r, &[400, 404], &format!("batch {id}"));
    }
    let r = request(addr, "PATCH", "/v1/db/law/query", tok, json_ct, b"{}").await;
    assert_envelope(&r, &[400, 405], "bad method");
    let r = request(addr, "GET", "/v1/nope", tok, None, b"").await;
    assert_envelope(&r, &[404], "unknown endpoint");
    let r = request(
        addr,
        "GET",
        "/v1/db/law/head",
        Some("t\u{e9}k\u{fffd}"),
        None,
        b"",
    )
    .await;
    assert_envelope(&r, &[400, 401], "non-ASCII token");
    let r = request(
        addr,
        "GET",
        "/v1/db/law/head",
        Some(&"x".repeat(32 * 1024)),
        None,
        b"",
    )
    .await;
    assert!(
        r.status == 401 || r.status == 431 || r.status == 400,
        "{}",
        r.status
    );

    anon.get("/v1/healthz").await.ok(200);
    alice
        .post(
            "/v1/db/law/lookup",
            &json!({"as_of": "2024-03-01", "uris": ["/us/ny/lab/h1"]}),
        )
        .await
        .ok(200);
    let text = metrics_text(&anon).await;
    assert!(sample(&text, "normad_errors_total{code=\"invalid_request\"}") >= Some(10.0));
    assert!(
        sum_matching(&text, "normad_http_requests_total", &["status=\"500\""]) <= 0.0,
        "no internal errors:\n{text}"
    );
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn request_timeout_zero_disables_and_router_works_in_process() {
    use tower::ServiceExt;
    let mut config = static_config(standard_tokens());
    config.request_timeout_secs = 0;
    let app = normad::NormadApp::new(config).await.unwrap();
    let resp = app
        .router()
        .oneshot(
            axum::http::Request::builder()
                .uri("/metrics")
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
}

#[tokio::test(flavor = "multi_thread")]
async fn slow_handlers_time_out_and_panics_become_500_envelopes() {
    use axum::routing::get;
    use tower::ServiceExt;
    let mut config = static_config(standard_tokens());
    config.request_timeout_secs = 1;
    let verifier = normad::Verifier::from_config(&config.auth).unwrap();
    let state = std::sync::Arc::new(normad::AppState::new(config, verifier));
    let router = axum::Router::new()
        .route(
            "/slow",
            get(|| async {
                tokio::time::sleep(Duration::from_secs(30)).await;
                "late"
            }),
        )
        .route(
            "/boom",
            get(|| async {
                if std::env::var_os("NORMAD_NEVER_SET_THIS").is_none() {
                    panic!("handler bug");
                }
                "unreachable"
            }),
        )
        .layer(axum::middleware::from_fn_with_state(
            std::sync::Arc::clone(&state),
            normad::middleware::response_headers,
        ));
    let call = |path: &'static str| {
        let router = router.clone();
        async move {
            let resp = router
                .oneshot(
                    axum::http::Request::builder()
                        .uri(path)
                        .body(axum::body::Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            let status = resp.status().as_u16();
            let body = axum::body::to_bytes(resp.into_body(), 1 << 20)
                .await
                .unwrap();
            (status, serde_json::from_slice::<Value>(&body).unwrap())
        }
    };
    let started = std::time::Instant::now();
    let (status, body) = call("/slow").await;
    assert_eq!(status, 503, "{body}");
    assert_eq!(body["error"]["code"], "unavailable");
    assert!(started.elapsed() < Duration::from_secs(10));
    let (status, body) = call("/boom").await;
    assert_eq!(status, 500, "{body}");
    assert_eq!(body["error"]["code"], "corrupt");
    let text = state.metrics.render(0);
    assert!(
        text.contains("normad_errors_total{code=\"unavailable\"} 1"),
        "{text}"
    );
    assert!(
        text.contains("normad_errors_total{code=\"corrupt\"} 1"),
        "{text}"
    );
}
