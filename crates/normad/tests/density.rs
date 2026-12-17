//! Process-local density: `mount`/`unmount` over HTTP, and the bounded set
//! of open handles (`max_open_databases`), whose least recently used idle
//! handles are evicted and reopened on demand without committing.

mod common;

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use common::{
    committed, standard_tokens, start, static_config, tnode, tpassage, tversion, Client, Resp,
    LEGAL, TS1, T_ORIG,
};
use normad::{DatabaseConfig, MaintenanceConfig, ServerConfig};
use normadb_pack::DomainPack;
use normadb_store::{DatabaseStore, ObjectStoreClient};
use normadb_types::{NormaError, Tx};
use normadb_write::commit::create_database;
use serde_json::{json, Value};

const READER_ID: &str = "density";
const COMMIT_SETTLE_ATTEMPTS: usize = 400;

fn file_url(dir: &Path) -> String {
    format!("file://{}", dir.display())
}

async fn seed(root: &Path, names: &[&str]) -> Result<BTreeMap<String, String>, NormaError> {
    let pack = DomainPack::parse(LEGAL)?;
    let mut urls = BTreeMap::new();
    for name in names {
        let dir = root.join(name);
        let store = DatabaseStore::new(ObjectStoreClient::local_fs(&dir)?);
        create_database(&store, &pack, None, "seeder").await?;
        urls.insert((*name).to_owned(), file_url(&dir));
    }
    Ok(urls)
}

async fn disk_head(dir: &Path) -> Result<Option<Tx>, NormaError> {
    DatabaseStore::new(ObjectStoreClient::local_fs(dir)?)
        .find_head_tx(None)
        .await
}

fn config_with(urls: &BTreeMap<String, String>, max_open: Option<usize>) -> ServerConfig {
    let mut config = static_config(standard_tokens());
    config.reader_id = Some(READER_ID.to_owned());
    config.max_open_databases = max_open;
    for (name, url) in urls {
        config
            .databases
            .insert(name.clone(), DatabaseConfig::new(url.as_str()));
    }
    config
}

fn statute_batch() -> Vec<(&'static str, Vec<Value>)> {
    vec![
        ("nodes", vec![tnode(TS1)]),
        (
            "versions",
            vec![tversion(
                "v1",
                TS1,
                T_ORIG,
                "2020-01-01",
                Some("2019-12-01"),
            )],
        ),
        ("passages", vec![tpassage("v1", T_ORIG)]),
    ]
}

async fn head_tx(c: &Client, db: &str) -> u64 {
    c.get(&format!("/v1/db/{db}/head")).await.ok(200)["tx"]
        .as_u64()
        .unwrap_or_default()
}

async fn unmount_once_settled(c: &Client, db: &str) -> Resp {
    let path = format!("/v1/databases/{db}/unmount");
    let mut r = c.post(&path, &json!({})).await;
    for _ in 0..COMMIT_SETTLE_ATTEMPTS {
        if r.status != 409 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
        r = c.post(&path, &json!({})).await;
    }
    r
}

#[tokio::test(flavor = "multi_thread")]
async fn mount_serves_an_existing_database_and_unmount_keeps_its_data() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("law");
    let urls = seed(dir.path(), &["law"]).await.unwrap();
    let url = urls["law"].clone();
    let lease_file = root.join("leases").join(format!("{READER_ID}-law.json"));

    let server = start(config_with(&BTreeMap::new(), None)).await;
    let anon = Client::new(server.addr(), None);
    let alice = anon.as_("alice-token");
    let state = server.state();

    let r = alice.get("/v1/db/law/head").await;
    assert_eq!((r.status, r.code().as_str()), (404, "not_found"));

    let mount = json!({"storage": url});
    let r = anon.post("/v1/databases/law/mount", &mount).await;
    assert_eq!(r.status, 401);
    for token in ["reader-token", "outsider-token"] {
        let r = anon
            .as_(token)
            .post("/v1/databases/law/mount", &mount)
            .await;
        assert_eq!((r.status, r.code().as_str()), (403, "forbidden"), "{token}");
        let r = anon
            .as_(token)
            .post("/v1/databases/law/unmount", &json!({}))
            .await;
        assert_eq!((r.status, r.code().as_str()), (403, "forbidden"), "{token}");
    }
    let r = alice.post("/v1/databases/bad.name/mount", &mount).await;
    assert_eq!((r.status, r.code().as_str()), (400, "invalid_request"));
    let r = alice
        .post(
            "/v1/databases/law/mount",
            &json!({"storage": url, "bogus": 1}),
        )
        .await;
    assert_eq!((r.status, r.code().as_str()), (400, "invalid_request"));
    let r = alice
        .post(
            "/v1/databases/law/mount",
            &json!({"storage": "ftp://nowhere/law"}),
        )
        .await;
    assert_eq!((r.status, r.code().as_str()), (400, "invalid_request"));
    let empty = file_url(&dir.path().join("empty"));
    let r = alice
        .post("/v1/databases/empty/mount", &json!({"storage": empty}))
        .await;
    assert_eq!((r.status, r.code().as_str()), (404, "not_found"));
    assert!(!state.is_known("empty"));

    let mounted = alice.post("/v1/databases/law/mount", &mount).await.ok(200);
    assert_eq!(mounted["database"], "law", "{mounted}");
    assert_eq!(mounted["mounted"], true, "{mounted}");
    assert_eq!(mounted["already_mounted"], false, "{mounted}");
    assert_eq!(mounted["tx"].as_u64(), Some(Tx::MIN.get()), "{mounted}");
    assert_eq!(
        disk_head(&root).await.unwrap(),
        Some(Tx::MIN),
        "mount committed"
    );
    let handle = state.database("law").unwrap();
    assert!(!handle.committer_started());
    assert!(handle.published_lease().is_none());
    drop(handle);
    assert_eq!(head_tx(&alice, "law").await, Tx::MIN.get());
    assert_eq!(
        disk_head(&root).await.unwrap(),
        Some(Tx::MIN),
        "head committed"
    );

    alice
        .post(
            "/v1/db/law/lookup",
            &json!({"as_of": "2024-03-01", "uris": [TS1]}),
        )
        .await
        .ok(200);
    assert!(lease_file.is_file(), "the read published the lease");

    let status = committed(&alice, "law", &statute_batch()).await;
    let written = status["tx"].as_u64().unwrap();
    assert!(written > Tx::MIN.get(), "{status}");
    assert!(state.database("law").unwrap().committer_started());
    assert_eq!(head_tx(&alice, "law").await, written);

    let again = alice.post("/v1/databases/law/mount", &mount).await.ok(200);
    assert_eq!(again["already_mounted"], true, "{again}");
    assert_eq!(again["tx"].as_u64(), Some(written), "{again}");
    let other = file_url(&dir.path().join("other"));
    let r = alice
        .post("/v1/databases/law/mount", &json!({"storage": other}))
        .await;
    assert_eq!((r.status, r.code().as_str()), (409, "conflict"));

    let unmounted = unmount_once_settled(&alice, "law").await.ok(200);
    assert_eq!(
        unmounted,
        json!({"database": "law", "unmounted": true, "lease_released": true})
    );
    assert!(!lease_file.exists(), "unmount released the lease");
    assert!(!state.is_known("law"));
    let r = alice.get("/v1/db/law/head").await;
    assert_eq!((r.status, r.code().as_str()), (404, "not_found"));
    let ready = anon.get("/v1/readyz").await.ok(200);
    assert_eq!(ready["databases"], json!([]), "{ready}");
    let r = alice.post("/v1/databases/law/unmount", &json!({})).await;
    assert_eq!((r.status, r.code().as_str()), (404, "not_found"));
    assert_eq!(
        disk_head(&root).await.unwrap(),
        Tx::new(written),
        "unmount kept the data"
    );

    let remounted = alice.post("/v1/databases/law/mount", &mount).await.ok(200);
    assert_eq!(remounted["already_mounted"], false, "{remounted}");
    assert_eq!(remounted["tx"].as_u64(), Some(written), "{remounted}");
    assert_eq!(head_tx(&alice, "law").await, written);
    assert!(!state.database("law").unwrap().committer_started());
    assert_eq!(disk_head(&root).await.unwrap(), Tx::new(written));

    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_least_recently_used_idle_handles_are_evicted_and_reopened_lazily() {
    const MAX_OPEN: usize = 3;
    let dir = tempfile::tempdir().unwrap();
    let names = ["db000", "db001", "db002", "db003", "db004"];
    let mut urls = seed(dir.path(), &names).await.unwrap();
    let mounted = seed(dir.path(), &["db005"]).await.unwrap();
    let server = start(config_with(&urls, Some(MAX_OPEN))).await;
    let anon = Client::new(server.addr(), None);
    let alice = anon.as_("alice-token");
    let state = server.state();

    assert_eq!(state.database_count(), names.len());
    assert_eq!(state.open_database_count(), MAX_OPEN);
    assert_eq!(state.database_names(), names.to_vec());
    for name in ["db002", "db003", "db004"] {
        assert!(state.is_open(name), "{name} was registered last");
    }

    for name in names {
        assert_eq!(head_tx(&alice, name).await, Tx::MIN.get(), "{name}");
        assert!(state.is_open(name), "{name}");
        assert!(
            state.open_database_count() <= MAX_OPEN,
            "{} handles open",
            state.open_database_count()
        );
    }
    for name in ["db000", "db001"] {
        assert!(!state.is_open(name), "{name} is the least recently used");
        assert!(state.is_known(name), "{name} stays served");
    }
    for name in ["db002", "db003", "db004"] {
        assert!(state.is_open(name), "{name}");
    }

    assert_eq!(head_tx(&alice, "db000").await, Tx::MIN.get());
    assert!(state.is_open("db000"));
    assert!(!state.database("db000").unwrap().committer_started());
    assert_eq!(state.metrics.handles_evicted(), 8);
    for name in names {
        assert_eq!(
            disk_head(&dir.path().join(name)).await.unwrap(),
            Some(Tx::MIN),
            "{name}: eviction or reopening committed"
        );
    }

    let status = committed(&alice, "db001", &statute_batch()).await;
    let written = status["tx"].as_u64().unwrap();
    for name in ["db002", "db003", "db004", "db000"] {
        head_tx(&alice, name).await;
        assert!(state.open_database_count() <= MAX_OPEN);
    }
    assert_eq!(head_tx(&alice, "db001").await, written);
    assert_eq!(
        disk_head(&dir.path().join("db001")).await.unwrap(),
        Tx::new(written)
    );

    let url = mounted["db005"].clone();
    alice
        .post("/v1/databases/db005/mount", &json!({"storage": url}))
        .await
        .ok(200);
    urls.extend(mounted);
    assert!(state.is_open("db005"));
    assert_eq!(state.database_count(), urls.len());
    assert!(state.open_database_count() <= MAX_OPEN);
    assert_eq!(head_tx(&alice, "db005").await, Tx::MIN.get());

    let metrics = anon.get("/metrics").await;
    let text = String::from_utf8_lossy(&metrics.body);
    assert!(
        text.contains(&format!("normad_databases_open {MAX_OPEN}")),
        "{text}"
    );
    assert!(text.contains("normad_databases_registered 6"), "{text}");

    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn idle_maintenance_loops_do_not_block_handle_eviction() {
    const DATABASES: usize = 60;
    let dir = tempfile::tempdir().unwrap();
    let names: Vec<String> = (0..DATABASES).map(|i| format!("db{i:03}")).collect();
    let name_refs: Vec<&str> = names.iter().map(String::as_str).collect();
    let urls = seed(dir.path(), &name_refs).await.unwrap();
    let mut config = config_with(&urls, None);
    config.handle_idle_secs = Some(1);
    config.maintenance = MaintenanceConfig {
        wal_flush_interval_ms: Some(1),
        ..MaintenanceConfig::default()
    };
    let server = start(config).await;
    let state = server.state();
    assert_eq!(state.open_database_count(), DATABASES);
    let refs: Vec<_> = names
        .iter()
        .map(|name| Arc::downgrade(&state.database(name).unwrap()))
        .collect();

    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let evicted = refs.iter().filter(|weak| weak.upgrade().is_none()).count();
        if evicted >= DATABASES - 1 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "only {evicted} of {DATABASES} idle handles were evicted; open {}",
            state.open_database_count()
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(state.open_database_count() <= 1);
    server.shutdown().await;
}
