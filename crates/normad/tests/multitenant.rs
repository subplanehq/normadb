//! Cheap dynamic multi-tenancy (spec 08 §2.5, §3): databases under a
//! `db_root` opened lazily by name after the grant check, with a negative
//! cache and single-flight probes; the database lifecycle endpoints;
//! crash-safe deletion; committers evicted independently of handles;
//! read-idle lease release; per-database scoped grants in static and OIDC
//! tokens; and a bounded metrics `db` label. Writes resend after a refusal
//! that carries `Retry-After`, since the test write bound is far below a
//! loaded disk's.
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use bytes::Bytes;
use common::{
    committed_resent, resent, standard_tokens, start, static_config, tnode, token, tpassage,
    tversion, Client, ALL_PERMS, LEGAL, TS1, TS2, T_ORIG, T_OVERTIME,
};
use normad::metrics::{MaintenanceOutcome, MaintenanceTask};
use normad::{
    AuthConfig, DbRootConfig, MaintenanceConfig, MetricsDbLabelMode, OidcConfig, ServerConfig,
    StaticGrantEntry,
};
use normadb_pack::DomainPack;
use normadb_store::{
    layout, records::to_record_bytes, DatabaseStore, DeletingMarker, ObjectStoreClient,
    DRAFT_FORMAT,
};
use normadb_types::{DbSettings, Permission, WalSettings};
use normadb_write::commit::create_database;
use serde_json::{json, Value};

const READER_ID: &str = "tenants";
const LOOKUP: &str = r#"{"as_of": "2024-03-01", "uris": ["/us/ny/lab/none"]}"#;

fn root_config(root: &Path) -> ServerConfig {
    let mut tokens = standard_tokens();
    let mut acme = token(
        "acme-token",
        "acme",
        &["group:flat"],
        &["public-law"],
        &[Permission::Read],
    );
    acme.grants = vec![StaticGrantEntry {
        pattern: "tenant-acme-*".to_owned(),
        permissions: vec![Permission::Read, Permission::Write, Permission::Erase],
        labels: Some(vec!["group:acme".to_owned()]),
    }];
    tokens.push(acme);
    let mut config = static_config(tokens);
    config.reader_id = Some(READER_ID.to_owned());
    let mut db_root = DbRootConfig::new(format!("file://{}", root.display()));
    db_root.allow_delete = true;
    config.fence_timing_override = Some(common::quick_fence());
    db_root.negative_cache_secs = 60;
    config.db_root = Some(db_root);
    config
}

async fn seed(root: &Path, name: &str) -> DatabaseStore {
    seed_with(root, name, None).await
}

async fn seed_with(root: &Path, name: &str, settings: Option<DbSettings>) -> DatabaseStore {
    let store = DatabaseStore::new(ObjectStoreClient::local_fs(root.join(name)).unwrap());
    let pack = DomainPack::parse(LEGAL).unwrap();
    create_database(&store, &pack, settings, "seeder")
        .await
        .unwrap();
    store
}

fn files_under(dir: &Path) -> usize {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    entries
        .map(|e| e.unwrap().path())
        .map(|p| if p.is_dir() { files_under(&p) } else { 1 })
        .sum()
}

fn files_in(dir: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            out.extend(files_in(&path));
        } else {
            out.push(path);
        }
    }
    out
}

fn lookup_body() -> Value {
    serde_json::from_str(LOOKUP).unwrap()
}

fn has_members(schema: &Value, def: &str, value: &Value) -> bool {
    let d = &schema["$defs"][def];
    let props = d["properties"].as_object().unwrap();
    let required = d["required"].as_array().unwrap();
    let obj = value.as_object().unwrap();
    obj.keys().all(|k| props.contains_key(k))
        && required
            .iter()
            .all(|r| obj.contains_key(r.as_str().unwrap()))
}

fn admin_schema() -> Value {
    let path = format!(
        "{}/../../schemas/database-admin.schema.json",
        env!("CARGO_MANIFEST_DIR")
    );
    serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn lazy_open_is_zero_scan_auth_first_and_single_flight() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    seed(root, "t1").await;
    let server = start(root_config(root)).await;
    let st = server.state();
    assert_eq!(
        st.database_count(),
        0,
        "start-up lists nothing under db_root"
    );
    assert_eq!(st.db_root_probes(), 0);
    let c = Client::new(server.addr(), Some("alice-token"));

    let r = c.as_("outsider-token").get("/v1/db/t1/head").await;
    assert_eq!((r.status, r.code().as_str()), (403, "forbidden"));
    assert_eq!(st.db_root_probes(), 0, "no probe before the grant check");

    for _ in 0..3 {
        let r = c.get("/v1/db/missing/head").await;
        assert_eq!((r.status, r.code().as_str()), (404, "not_found"));
    }
    assert_eq!(st.db_root_probes(), 1, "the negative cache answers repeats");
    assert!(st.is_negatively_cached("missing"));
    assert!(!root.join("missing").exists(), "a probe creates nothing");

    let mut tasks = Vec::new();
    for _ in 0..16 {
        let c = c.clone();
        tasks.push(tokio::spawn(async move { c.get("/v1/db/t1/head").await }));
    }
    for t in tasks {
        let head = t.await.unwrap().ok(200);
        assert_eq!(head["tx"], 1);
    }
    assert_eq!(
        st.db_root_probes(),
        2,
        "concurrent cold opens share one probe"
    );
    assert!(st.is_open("t1"));
    let handle = st.database("t1").unwrap();
    assert!(!handle.is_configured());
    assert!(
        !handle.committer_started(),
        "a lazy open starts no committer"
    );
    drop(handle);
    let on_disk = DatabaseStore::new(ObjectStoreClient::local_fs(root.join("t1")).unwrap());
    assert_eq!(
        on_disk.find_head_tx(None).await.unwrap().map(|t| t.get()),
        Some(1),
        "a lazy open commits nothing"
    );
    let r = c.get("/v1/db/a..b/head").await;
    assert_eq!(r.status, 404);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn lifecycle_endpoints_under_db_root() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let schema = admin_schema();
    let server = start(root_config(root)).await;
    let c = Client::new(server.addr(), Some("alice-token"));

    let created = c
        .post("/v1/databases", &json!({"name": "t2", "pack_toml": LEGAL}))
        .await
        .ok(201);
    assert!(
        has_members(&schema, "create_response", &created),
        "{created}"
    );
    assert_eq!(created["configured"], false);
    assert_eq!(created["committer_active"], false);
    assert!(root.join("t2").join("_normadb.json").is_file());
    let r = c
        .post("/v1/databases", &json!({"name": "t2", "pack_toml": LEGAL}))
        .await;
    assert_eq!((r.status, r.code().as_str()), (409, "conflict"));

    let got = c.get("/v1/databases/t2").await.ok(200);
    assert!(has_members(&schema, "get_response", &got), "{got}");
    assert_eq!(got["tx"], 1, "no eager epoch commit under db_root");
    assert_eq!(got["committer_active"], false);
    assert_eq!(got["configured"], false);
    assert_eq!(got["wal_entries"], 0);

    c.post(
        "/v1/databases",
        &json!({"name": "t3", "pack_toml": LEGAL, "start_committer": true}),
    )
    .await
    .ok(201);
    seed(root, "t4").await;

    let page = c.get("/v1/databases?limit=1").await.ok(200);
    assert!(has_members(&schema, "list_response", &page), "{page}");
    assert_eq!(page["databases"].as_array().unwrap().len(), 1);
    assert_eq!(page["databases"][0]["name"], "t2");
    assert!(has_members(&schema, "list_entry", &page["databases"][0]));
    assert_eq!(page["next_cursor"], "t2");
    let page = c.get("/v1/databases?limit=1&cursor=t2").await.ok(200);
    assert_eq!(page["databases"][0]["name"], "t3");
    assert_eq!(page["databases"][0]["committer_active"], true);
    assert_eq!(page["next_cursor"], Value::Null);
    let listed = c.get("/v1/databases?scan_root=true").await.ok(200);
    let names: Vec<&str> = listed["databases"]
        .as_array()
        .unwrap()
        .iter()
        .map(|d| d["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["t2", "t3", "t4"]);
    assert_eq!(listed["databases"][2]["known"], false);
    let r = c.get("/v1/databases?bogus=1").await;
    assert_eq!(r.status, 400);
    let mine = c.as_("acme-token").get("/v1/databases").await.ok(200);
    assert_eq!(mine["databases"], json!([]));

    let r = c
        .send_json(
            "DELETE",
            "/v1/databases/t2",
            &json!({"confirm_database": "nope", "delete_data": true}),
        )
        .await;
    assert_eq!((r.status, r.code().as_str()), (400, "invalid_request"));
    let r = c
        .as_("writer-token")
        .send_json(
            "DELETE",
            "/v1/databases/t2",
            &json!({"confirm_database": "t2", "delete_data": true}),
        )
        .await;
    assert_eq!(r.status, 403);
    let deleted = c
        .send_json(
            "DELETE",
            "/v1/databases/t2",
            &json!({"confirm_database": "t2", "delete_data": true}),
        )
        .await
        .ok(200);
    assert!(
        has_members(&schema, "delete_response", &deleted),
        "{deleted}"
    );
    assert_eq!(deleted["data_deleted"], true);
    assert_eq!(deleted["resumed"], false);
    assert_eq!(files_under(&root.join("t2")), 0, "every object is deleted");
    let r = c.get("/v1/db/t2/head").await;
    assert_eq!(r.status, 404);
    c.post("/v1/databases", &json!({"name": "t2", "pack_toml": LEGAL}))
        .await
        .ok(201);
    c.get("/v1/db/t2/head").await.ok(200);

    let unmounted = c
        .send_json(
            "DELETE",
            "/v1/databases/t3",
            &json!({"confirm_database": "t3"}),
        )
        .await
        .ok(200);
    assert_eq!(unmounted["data_deleted"], false);
    assert!(!server.state().is_known("t3"));
    assert!(root.join("t3").join("_normadb.json").is_file());
    c.get("/v1/db/t3/head").await.ok(200);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn deleting_a_database_prunes_its_file_directory() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let server = start(root_config(root)).await;
    let c = Client::new(server.addr(), Some("alice-token"));
    for name in ["t-delete", "t-keep"] {
        c.post("/v1/databases", &json!({"name": name, "pack_toml": LEGAL}))
            .await
            .ok(201);
        let st = committed_resent(
            &c,
            name,
            &[(
                "nodes",
                vec![json!({"uri": "/us/ny/lab/n1", "kind": "statute_section", "scope": "us/ny"})],
            )],
        )
        .await;
        assert_eq!(st["state"], "committed", "{st}");
    }
    assert!(root.join("t-delete/segments").is_dir());
    assert!(root.join("t-delete/manifests").is_dir());
    c.send_json(
        "DELETE",
        "/v1/databases/t-delete",
        &json!({"confirm_database": "t-delete", "delete_data": true}),
    )
    .await
    .ok(200);
    assert!(
        !root.join("t-delete").exists(),
        "the database directory and its nested prefixes are pruned"
    );
    assert!(root.is_dir(), "the db_root survives");
    assert!(root.join("t-keep").join("_normadb.json").is_file());
    c.post(
        "/v1/databases",
        &json!({"name": "t-delete", "pack_toml": LEGAL}),
    )
    .await
    .ok(201);
    c.get("/v1/db/t-delete/head").await.ok(200);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn deleting_tombstone_blocks_open_and_deletion_resumes() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let tomb = DeletingMarker {
        format: DRAFT_FORMAT,
        started_at: 1,
        principal: "crashed".to_owned(),
    };
    let tomb = Bytes::from(to_record_bytes(&tomb).unwrap());
    let t5 = seed(root, "t5").await;
    assert!(t5
        .client()
        .put_if_absent(layout::DELETING, tomb.clone())
        .await
        .unwrap());
    let t6 = seed(root, "t6").await;
    assert!(t6
        .client()
        .put_if_absent(layout::DELETING, tomb.clone())
        .await
        .unwrap());
    t6.client().delete("_normadb.json").await.unwrap();

    let server = start(root_config(root)).await;
    let c = Client::new(server.addr(), Some("alice-token"));
    let r = c.get("/v1/db/t5/head").await;
    assert_eq!(r.status, 404, "_deleting.json blocks the lazy open");
    let r = c
        .post("/v1/databases", &json!({"name": "t5", "pack_toml": LEGAL}))
        .await;
    assert_eq!(r.status, 409, "a deletion in progress is not recreated");
    for name in ["t5", "t6"] {
        let deleted = c
            .send_json(
                "DELETE",
                &format!("/v1/databases/{name}"),
                &json!({"confirm_database": name, "delete_data": true}),
            )
            .await
            .ok(200);
        assert_eq!(deleted["resumed"], true, "{deleted}");
        assert_eq!(files_under(&root.join(name)), 0, "{name}");
    }
    let r = c
        .send_json(
            "DELETE",
            "/v1/databases/t6",
            &json!({"confirm_database": "t6", "delete_data": true}),
        )
        .await;
    assert_eq!(r.status, 404);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn committers_are_evicted_independently_of_handles() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    for name in ["t7", "t8", "t9"] {
        seed(root, name).await;
    }
    let mut config = root_config(root);
    config.max_active_committers = Some(1);
    let server = start(config).await;
    let st = server.state();
    let c = Client::new(server.addr(), Some("alice-token"));
    let patch = json!({"hidden_context": "flag"});

    c.patch("/v1/db/t7/settings", &patch).await.ok(200);
    assert_eq!(
        c.get("/v1/databases/t7").await.ok(200)["committer_active"],
        true
    );
    assert_eq!(st.metrics.committers_active(), 1);
    c.patch("/v1/db/t8/settings", &patch).await.ok(200);
    let t7 = c.get("/v1/databases/t7").await.ok(200);
    assert_eq!(t7["committer_active"], false, "{t7}");
    assert_eq!(t7["open"], true, "the handle stays open for reads");
    assert_eq!(
        c.get("/v1/databases/t8").await.ok(200)["committer_active"],
        true
    );
    assert_eq!(st.metrics.committers_active(), 1);
    assert!(st.metrics.committers_evicted() >= 1);
    c.post("/v1/db/t7/lookup", &lookup_body()).await.ok(200);
    assert!(!st.database("t7").unwrap().committer_started());
    let metrics = c.get("/metrics").await;
    assert!(String::from_utf8_lossy(&metrics.body).contains("normad_committers_active 1"));
    server.shutdown().await;

    let mut config = root_config(root);
    config.committer_idle_secs = Some(1);
    let server = start(config).await;
    let st = server.state();
    assert!(server.idle_reaper_running());
    assert_eq!(st.idle_reaper_interval(), Duration::from_secs(1));
    let c = Client::new(server.addr(), Some("alice-token"));
    c.patch("/v1/db/t9/settings", &patch).await.ok(200);
    let mut stopped = false;
    for _ in 0..100 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if !st.database("t9").unwrap().committer_started() {
            stopped = true;
            break;
        }
    }
    assert!(stopped, "the idle committer was not stopped");
    assert!(st.is_open("t9"), "the handle outlives its committer");
    assert_eq!(st.metrics.committers_active(), 0);
    c.post("/v1/db/t9/lookup", &lookup_body()).await.ok(200);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn read_idle_leases_are_released_and_handles_evicted() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    seed(root, "t10").await;
    let mut config = root_config(root);
    config.lease_renew_secs = 1;
    config.lease_idle_secs = Some(1);
    let server = start(config).await;
    let c = Client::new(server.addr(), Some("alice-token"));
    let lease = root.join("t10").join("leases").join("tenants-t10.json");
    c.post("/v1/db/t10/lookup", &lookup_body()).await.ok(200);
    assert!(lease.is_file(), "the read publishes the lease");
    let mut released = false;
    for _ in 0..100 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if !lease.exists() {
            released = true;
            break;
        }
    }
    assert!(released, "the read-idle lease was not released");
    assert!(server.state().is_open("t10"), "the handle stays open");
    c.post("/v1/db/t10/lookup", &lookup_body()).await.ok(200);
    assert!(lease.is_file(), "the next read writes the lease again");
    server.shutdown().await;

    let mut config = root_config(root);
    config.handle_idle_secs = Some(1);
    let server = start(config).await;
    let c = Client::new(server.addr(), Some("alice-token"));
    c.get("/v1/db/t10/head").await.ok(200);
    let mut evicted = false;
    for _ in 0..100 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if !server.state().is_open("t10") {
            evicted = true;
            break;
        }
    }
    assert!(evicted, "the idle handle was not evicted");
    assert!(server.state().is_known("t10"));
    c.get("/v1/db/t10/head").await.ok(200);
    server.shutdown().await;
}

async fn check_scoped_access(c: &Client, admin: &Client, tenant: &Client) {
    for name in ["public-law", "tenant-acme-1", "tenant-globex"] {
        admin
            .post("/v1/databases", &json!({"name": name, "pack_toml": LEGAL}))
            .await
            .ok(201);
    }
    tenant.get("/v1/db/public-law/head").await.ok(200);
    let r = tenant
        .post("/v1/db/public-law/batches", &json!({"producer": "acme"}))
        .await;
    assert_eq!((r.status, r.code().as_str()), (403, "forbidden"));
    let acme = json!({"producer": "acme"});
    resent(|| tenant.post("/v1/db/tenant-acme-1/batches", &acme))
        .await
        .ok(201);
    tenant
        .post("/v1/db/tenant-acme-1/lookup", &lookup_body())
        .await
        .ok(200);
    let r = tenant.get("/v1/db/tenant-globex/head").await;
    assert_eq!((r.status, r.code().as_str()), (403, "forbidden"));
    let r = tenant
        .send_json(
            "DELETE",
            "/v1/databases/tenant-acme-1",
            &json!({"confirm_database": "tenant-acme-1", "delete_data": true}),
        )
        .await;
    assert_eq!(r.status, 403, "deletion needs admin as well as erase");
    let listed = tenant.get("/v1/databases").await.ok(200);
    let names: Vec<&str> = listed["databases"]
        .as_array()
        .unwrap()
        .iter()
        .map(|d| d["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["public-law", "tenant-acme-1"]);
    let r = c.get("/v1/db/tenant-acme-1/head").await;
    assert_eq!(r.status, 401);
}

#[tokio::test(flavor = "multi_thread")]
async fn scoped_grants_in_static_tokens() {
    let dir = tempfile::tempdir().unwrap();
    let server = start(root_config(dir.path())).await;
    let anonymous = Client::new(server.addr(), None);
    let admin = anonymous.as_("alice-token");
    let tenant = anonymous.as_("acme-token");
    check_scoped_access(&anonymous, &admin, &tenant).await;
    let id = server.state().verifier.verify_token("acme-token").unwrap();
    assert!(id
        .labels_for("tenant-acme-1")
        .unwrap()
        .contains("group:acme"));
    assert!(!id
        .labels_for("tenant-acme-1")
        .unwrap()
        .contains("group:flat"));
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[expect(clippy::disallowed_methods, reason = "test harness wall clock")]
async fn scoped_grants_in_oidc_tokens() {
    use jsonwebtoken::{encode, EncodingKey, Header};

    let dir = tempfile::tempdir().unwrap();
    let mut config = root_config(dir.path());
    let mut oidc = OidcConfig::hs256("https://idp.example.org", "normad", "shared-secret");
    oidc.grants_claim = Some("grants".to_owned());
    config.auth = AuthConfig::Oidc(Box::new(oidc));
    let server = start(config).await;
    let now = chrono::Utc::now().timestamp();
    let sign = |claims: &Value| {
        encode(
            &Header::default(),
            claims,
            &EncodingKey::from_secret(b"shared-secret"),
        )
        .unwrap()
    };
    let perms: Vec<Value> = ALL_PERMS
        .iter()
        .map(|p| serde_json::to_value(p).unwrap())
        .collect();
    let admin = json!({"iss": "https://idp.example.org", "aud": "normad", "sub": "alice",
        "exp": now + 600, "databases": ["*"], "permissions": perms});
    let acme = json!({"iss": "https://idp.example.org", "aud": "normad", "sub": "acme",
    "exp": now + 600,
    "grants": [
        {"pattern": "public-law", "permissions": ["read"]},
        {"pattern": "tenant-acme-*", "permissions": ["read", "write", "erase"],
         "labels": ["group:acme"]}
    ]});
    let anonymous = Client::new(server.addr(), None);
    let admin = anonymous.as_(&sign(&admin));
    let tenant = anonymous.as_(&sign(&acme));
    check_scoped_access(&anonymous, &admin, &tenant).await;
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn dynamic_databases_share_one_metrics_label() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("root");
    for name in ["t11", "t12"] {
        seed(&root, name).await;
    }
    let shared = dir.path().join("law");
    seed(dir.path(), "law").await;
    let mut config = root_config(&root);
    config.databases.insert(
        "law".to_owned(),
        normad::DatabaseConfig::new(format!("file://{}", shared.display())),
    );
    let server = start(config).await;
    let c = Client::new(server.addr(), Some("alice-token"));
    for db in ["t11", "t12", "law"] {
        c.post(&format!("/v1/db/{db}/lookup"), &lookup_body())
            .await
            .ok(200);
    }
    let text = String::from_utf8(c.get("/metrics").await.body).unwrap();
    assert!(
        text.contains("normad_queries_total{db=\"__dynamic__\",endpoint=\"lookup\"} 2"),
        "{text}"
    );
    assert!(text.contains("normad_queries_total{db=\"law\",endpoint=\"lookup\"} 1"));
    assert!(!text.contains("db=\"t11\"") && !text.contains("db=\"t12\""));
    server.shutdown().await;
}

fn runs(server: &normad::RunningServer, db: &str, task: MaintenanceTask) -> u64 {
    [
        MaintenanceOutcome::Ok,
        MaintenanceOutcome::Skipped,
        MaintenanceOutcome::Error,
    ]
    .into_iter()
    .map(|o| server.state().metrics.maintenance_runs(db, task, o))
    .sum()
}

fn maintained_config(root: &Path, maintenance: MaintenanceConfig) -> ServerConfig {
    let mut config = root_config(root);
    config.metrics_db_label_mode = Some(MetricsDbLabelMode::All);
    config.maintenance = maintenance;
    config
}

async fn eventually(what: &str, done: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !done() {
        assert!(Instant::now() < deadline, "{what}");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn seed_quick(root: &Path, name: &str) {
    let settings = DbSettings {
        grace_secs: 1,
        wal: WalSettings {
            flush_max_age_secs: 1,
            ..WalSettings::default()
        },
        ..DbSettings::default()
    };
    seed_with(root, name, Some(settings)).await;
}

async fn commit_two_and_erase_one(c: &Client, root: &Path, db: &str) -> Vec<PathBuf> {
    seed_quick(root, db).await;
    let versions = vec![
        tversion("v1", TS1, T_ORIG, "2020-01-01", None),
        tversion("v2", TS2, T_OVERTIME, "2020-01-01", None),
    ];
    let tables = [
        ("nodes", vec![tnode(TS1), tnode(TS2)]),
        ("versions", versions),
        (
            "passages",
            vec![tpassage("v1", T_ORIG), tpassage("v2", T_OVERTIME)],
        ),
    ];
    let id = committed_resent(c, db, &tables).await["assigned"]["versions"]["v1"].clone();
    let holding = files_in(&root.join(db).join("segments"));
    assert!(!holding.is_empty());
    let erase = json!({"targets": [{"type": "version", "id": id}], "reason": "request"});
    let path = format!("/v1/db/{db}/erase");
    resent(|| c.post(&path, &erase)).await.ok(200);
    holding
}

fn compact_and_gc() -> MaintenanceConfig {
    MaintenanceConfig {
        compact_interval_ms: Some(50),
        gc_interval_ms: Some(50),
        ..MaintenanceConfig::default()
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_erased_tenant_is_swept_after_the_grace_and_then_left_alone() {
    let dir = tempfile::tempdir().unwrap();
    let server = start(maintained_config(dir.path(), compact_and_gc())).await;
    let c = Client::new(server.addr(), Some("alice-token"));
    let erased = commit_two_and_erase_one(&c, dir.path(), "t15").await;
    eventually("the erased content is still stored", || {
        erased.iter().all(|f| !f.exists())
    })
    .await;
    let visits = || {
        [
            MaintenanceTask::WalFlush,
            MaintenanceTask::Compact,
            MaintenanceTask::Gc,
        ]
        .map(|task| runs(&server, "t15", task))
    };
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let before = visits();
        tokio::time::sleep(Duration::from_millis(500)).await;
        if visits() == before && !server.state().dirty_queue().contains("t15") {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the swept tenant is still visited"
        );
    }
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn content_erased_in_the_log_is_swept_without_a_flush_interval() {
    let dir = tempfile::tempdir().unwrap();
    let server = start(maintained_config(dir.path(), compact_and_gc())).await;
    let c = Client::new(server.addr(), Some("alice-token"));
    seed_quick(dir.path(), "t19").await;
    let write = json!({
        "nodes": [tnode(TS1)],
        "versions": [tversion("v1", TS1, T_ORIG, "2020-01-01", None)]
    });
    let out = resent(|| c.post("/v1/db/t19/mutate", &write)).await.ok(200);
    let id = out["assigned"]["versions"]["v1"].clone();
    let logged = files_in(&dir.path().join("t19/wal"));
    assert_eq!(logged.len(), 1, "{logged:?}");
    let erase = json!({"targets": [{"type": "version", "id": id}], "reason": "request"});
    resent(|| c.post("/v1/db/t19/erase", &erase)).await.ok(200);
    eventually("the erased content is still in the log", || {
        logged.iter().all(|f| !f.exists())
    })
    .await;
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_erased_tenant_is_swept_after_its_handle_was_evicted() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = maintained_config(dir.path(), compact_and_gc());
    config.max_open_databases = Some(1);
    let server = start(config).await;
    let c = Client::new(server.addr(), Some("alice-token"));
    let erased = commit_two_and_erase_one(&c, dir.path(), "t16").await;
    let mut evicted = false;
    for n in 0..20 {
        let other = json!({"name": format!("other{n}"), "pack_toml": LEGAL});
        c.post("/v1/databases", &other).await.ok(201);
        evicted = !server.state().is_open("t16");
        if evicted {
            break;
        }
    }
    assert!(evicted, "opening other databases evicts an idle handle");
    eventually("the erased content is still stored", || {
        erased.iter().all(|f| !f.exists())
    })
    .await;
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn each_task_visits_a_tenant_at_its_own_interval() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    seed(root, "t18").await;
    let maintenance = MaintenanceConfig {
        wal_flush_interval_ms: Some(50),
        verify_interval_secs: Some(3600),
        ..MaintenanceConfig::default()
    };
    let server = start(maintained_config(root, maintenance)).await;
    let c = Client::new(server.addr(), Some("alice-token"));
    let flag = json!({"hidden_context": "flag"});
    resent(|| c.patch("/v1/db/t18/settings", &flag))
        .await
        .ok(200);
    eventually("the flush task never ran", || {
        runs(&server, "t18", MaintenanceTask::WalFlush) > 0
    })
    .await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(runs(&server, "t18", MaintenanceTask::Verify), 0);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn dirty_databases_are_maintained_and_idle_ones_skipped() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    for name in ["t13", "t14"] {
        seed(root, name).await;
    }
    let maintenance = MaintenanceConfig {
        verify_interval_ms: Some(50),
        ..MaintenanceConfig::default()
    };
    let server = start(maintained_config(root, maintenance)).await;
    assert_eq!(server.maintenance_loops_running(), 1);
    let c = Client::new(server.addr(), Some("alice-token"));
    c.post("/v1/db/t14/lookup", &lookup_body()).await.ok(200);
    let flag = json!({"hidden_context": "flag"});
    resent(|| c.patch("/v1/db/t13/settings", &flag))
        .await
        .ok(200);
    eventually("the dirty database was not maintained", || {
        runs(&server, "t13", MaintenanceTask::Verify) > 0
    })
    .await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        runs(&server, "t14", MaintenanceTask::Verify),
        0,
        "an idle tenant is never visited"
    );
    assert!(!server.state().dirty_queue().contains("t14"));
    let report = server.shutdown_report().await;
    assert_eq!(report.maintenance_loops_stopped, 1);
}
