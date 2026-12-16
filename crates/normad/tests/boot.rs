//! Start-up with many databases: it commits nothing, writes no lease and
//! shares one read cache; the first write starts the committer.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use normad::{DatabaseConfig, NormadApp, ServerConfig};
use normadb_pack::DomainPack;
use normadb_store::{DatabaseStore, ObjectStoreClient};
use normadb_types::{NormaError, Tx};
use normadb_write::commit::create_database;

const LEGAL: &str = include_str!("../../../packs/legal.pack.toml");
const DATABASES: usize = 100;
const BOOT_BUDGET: Duration = Duration::from_secs(1);

async fn seed(root: &Path, count: usize) -> Result<BTreeMap<String, String>, NormaError> {
    let pack = DomainPack::parse(LEGAL)?;
    let mut urls = BTreeMap::new();
    for i in 0..count {
        let name = format!("db{i:03}");
        let dir = root.join(&name);
        let store = DatabaseStore::new(ObjectStoreClient::local_fs(&dir)?);
        create_database(&store, &pack, None, "seeder").await?;
        urls.insert(name, format!("file://{}", dir.display()));
    }
    Ok(urls)
}

fn config_for(urls: &BTreeMap<String, String>) -> ServerConfig {
    let mut config = ServerConfig {
        reader_id: Some("boot".to_owned()),
        ..ServerConfig::default()
    };
    for (name, url) in urls {
        config
            .databases
            .insert(name.clone(), DatabaseConfig::new(url.as_str()));
    }
    config
}

fn has_leases(db_root: &Path) -> bool {
    std::fs::read_dir(db_root.join("leases")).is_ok_and(|mut d| d.next().is_some())
}

#[tokio::test(flavor = "multi_thread")]
async fn hundred_databases_boot_fast_without_commits_on_one_cache() {
    let dir = tempfile::tempdir().unwrap();
    let urls = seed(dir.path(), DATABASES).await.unwrap();

    let started = Instant::now();
    let app = NormadApp::new(config_for(&urls)).await.unwrap();
    let elapsed = started.elapsed();
    assert!(
        elapsed < BOOT_BUDGET,
        "booting {DATABASES} databases took {elapsed:?}"
    );

    let state = app.state();
    assert_eq!(state.database_count(), DATABASES);
    for db in state.handles() {
        assert_eq!(db.last_tx(), Tx::MIN.get(), "{}", db.name);
        assert_eq!(
            db.store.find_head_tx(None).await.unwrap(),
            Some(Tx::MIN),
            "{}: start-up committed",
            db.name
        );
        assert!(!db.committer_started(), "{}", db.name);
        assert!(db.published_lease().is_none(), "{}", db.name);
        assert!(!has_leases(&dir.path().join(&db.name)), "{}", db.name);
        assert!(
            Arc::ptr_eq(db.store.cache(), state.cache()),
            "{} has its own cache",
            db.name
        );
    }

    let first = state.database("db000").unwrap();
    let (a, b) = tokio::join!(first.committer(), first.committer());
    let (a, b) = (a.unwrap(), b.unwrap());
    assert!(
        Arc::ptr_eq(&a, &b),
        "concurrent first writes start one committer"
    );
    assert!(first.committer_started());
    let epoch_tx = Tx::MIN.checked_next();
    assert_eq!(first.store.find_head_tx(None).await.unwrap(), epoch_tx);
    assert!(Arc::ptr_eq(&first.committer().await.unwrap(), &a));
    assert_eq!(first.store.find_head_tx(None).await.unwrap(), epoch_tx);

    let other = state.database("db001").unwrap();
    assert!(!other.committer_started());
    assert_eq!(other.store.find_head_tx(None).await.unwrap(), Some(Tx::MIN));
}

#[tokio::test(flavor = "multi_thread")]
async fn databases_with_cache_settings_keep_a_dedicated_cache() {
    let dir = tempfile::tempdir().unwrap();
    let urls = seed(dir.path(), 3).await.unwrap();
    let mut config = config_for(&urls);
    config.cache_ring_blocks = Some(32);
    config.databases.get_mut("db002").unwrap().cache_ring_blocks = Some(4);

    let app = NormadApp::new(config).await.unwrap();
    let state = app.state();
    assert_eq!(state.cache().config().ring_blocks, 32);
    let shares = |name: &str| {
        let db = state.database(name).unwrap();
        Arc::ptr_eq(db.store.cache(), state.cache())
    };
    assert!(shares("db000"));
    assert!(shares("db001"));
    assert!(!shares("db002"));
    assert_eq!(
        state
            .database("db002")
            .unwrap()
            .store
            .cache()
            .config()
            .ring_blocks,
        4
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dedicated_cache_may_not_reuse_the_shared_ring_dir() {
    let dir = tempfile::tempdir().unwrap();
    let urls = seed(dir.path(), 1).await.unwrap();
    let ring = dir.path().join("ring");
    let mut config = config_for(&urls);
    config.ring_dir = Some(ring.clone());
    config.databases.get_mut("db000").unwrap().ring_dir = Some(ring);

    let err = NormadApp::new(config).await.unwrap_err();
    assert!(err.to_string().contains("shared cache"), "{err}");
}

#[tokio::test(flavor = "multi_thread")]
async fn idle_databases_never_write_or_release_a_lease() {
    let dir = tempfile::tempdir().unwrap();
    let urls = seed(dir.path(), 2).await.unwrap();
    let mut config = config_for(&urls);
    config.lease_renew_secs = 1;

    let app = NormadApp::new(config).await.unwrap();
    let server = app.serve("127.0.0.1:0".parse().unwrap()).await.unwrap();
    assert!(server.lease_renewal_running());
    tokio::time::sleep(Duration::from_millis(1500)).await;
    for name in urls.keys() {
        assert!(!has_leases(&dir.path().join(name)), "{name}");
    }

    let state = Arc::clone(server.state());
    let report = tokio::time::timeout(Duration::from_secs(10), server.shutdown_report())
        .await
        .unwrap();
    assert!(report.lease_renewal_stopped, "{report:?}");
    assert_eq!(report.leases_released, 0, "{report:?}");
    for db in state.handles() {
        assert!(!db.committer_started(), "{}", db.name);
        assert_eq!(
            db.store.find_head_tx(None).await.unwrap(),
            Some(Tx::MIN),
            "{}",
            db.name
        );
    }
}
