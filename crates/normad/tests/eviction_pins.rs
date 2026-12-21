//! Write, read, idle and evict cycles across many databases release every
//! evicted handle and the cache entries its query state pinned.
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use common::{committed, standard_tokens, start, static_config, tnode, tpassage, tversion, Client};
use normad::{DatabaseConfig, MetricsDbLabelMode};
use normadb_pack::DomainPack;
use normadb_store::{DatabaseStore, ObjectStoreClient};
use normadb_write::commit::create_database;
use serde_json::Value;

const DATABASES: usize = 16;

fn batch(i: usize) -> Vec<(&'static str, Vec<Value>)> {
    let uri: &'static str = Box::leak(format!("/us/ny/lab/h{i}").into_boxed_str());
    let text: &'static str =
        Box::leak(format!("Section {i} applies to every employer.").into_boxed_str());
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

async fn seed(root: &std::path::Path, names: &[String]) -> BTreeMap<String, String> {
    let pack = DomainPack::parse(common::LEGAL).unwrap();
    let mut urls = BTreeMap::new();
    for name in names {
        let dir = root.join(name);
        let store = DatabaseStore::new(ObjectStoreClient::local_fs(&dir).unwrap());
        create_database(&store, &pack, None, "seeder")
            .await
            .unwrap();
        urls.insert(name.clone(), format!("file://{}", dir.display()));
    }
    urls
}

#[tokio::test(flavor = "multi_thread")]
async fn evicting_idle_databases_unpins_their_cache_entries() {
    let dir = tempfile::tempdir().unwrap();
    let names: Vec<String> = (0..DATABASES).map(|i| format!("db{i:03}")).collect();
    let urls = seed(dir.path(), &names).await;
    let mut config = static_config(standard_tokens());
    config.reader_id = Some("heap".to_owned());
    config.handle_idle_secs = Some(1);
    config.cache_ring_blocks = Some(0);
    config.shared_manifest_cache_bytes = Some(8 * 1024);
    config.metrics_db_label_mode = Some(MetricsDbLabelMode::Aggregate);
    for (name, url) in &urls {
        config
            .databases
            .insert(name.clone(), DatabaseConfig::new(url.as_str()));
    }
    let server = start(config).await;
    let anon = Client::new(server.addr(), None);
    let alice = anon.as_("alice-token");
    let state = server.state();
    let refs: Vec<_> = names
        .iter()
        .map(|name| Arc::downgrade(&state.database(name).unwrap()))
        .collect();
    for (i, name) in names.iter().enumerate() {
        committed(&alice, name, &batch(i)).await;
        alice
            .post(
                &format!("/v1/db/{name}/lookup"),
                &serde_json::json!({"as_of": "2024-03-01", "uris": [format!("/us/ny/lab/h{i}")]}),
            )
            .await
            .ok(200);
    }
    let pinned_loaded = state.cache().metrics().pinned_bytes;
    assert!(pinned_loaded > 0, "lookups pinned segment sidecars");
    let deadline = Instant::now() + Duration::from_secs(8);
    while state.open_database_count() > 0 {
        assert!(
            Instant::now() < deadline,
            "idle handles were not evicted: {} open",
            state.open_database_count()
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        state.cache().metrics().pinned_bytes,
        0,
        "eviction released every pinned cache entry"
    );
    assert_eq!(state.cache().metrics().ring_bytes, 0);
    let weak_alive = refs.iter().filter(|w| w.upgrade().is_some()).count();
    assert_eq!(weak_alive, 0, "every evicted handle was dropped");
    assert!(state.manifest_cache().used_bytes() <= 8 * 1024);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn background_adoption_warms_reads_and_never_keeps_an_evicted_database() {
    let dir = tempfile::tempdir().unwrap();
    let name = "warm".to_owned();
    let urls = seed(dir.path(), std::slice::from_ref(&name)).await;
    let mut config = static_config(standard_tokens());
    config.reader_id = Some("bg".to_owned());
    config.handle_idle_secs = Some(1);
    for (n, url) in &urls {
        config
            .databases
            .insert(n.clone(), DatabaseConfig::new(url.as_str()));
    }
    assert!(
        config.background_adoption,
        "background adoption is on by default"
    );
    let other = {
        let mut c = config.clone();
        c.writer_id = "other-node".to_owned();
        c.reader_id = Some("other".to_owned());
        c.handle_idle_secs = None;
        c
    };
    let server = start(config).await;
    let alice = Client::new(server.addr(), None).as_("alice-token");
    let state = server.state();
    let lookup =
        |i: usize| serde_json::json!({"as_of": "2024-03-01", "uris": [format!("/us/ny/lab/h{i}")]});
    let path = format!("/v1/db/{name}/lookup");

    committed(&alice, &name, &batch(0)).await;
    alice.post(&path, &lookup(0)).await.ok(200);
    let handle = state.database(&name).unwrap();
    let st = committed(&alice, &name, &batch(1)).await;
    let tx = normadb_types::Tx::new(st["tx"].as_u64().unwrap()).unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    while handle.engine.cached_commit(tx).is_none() {
        assert!(
            Instant::now() < deadline,
            "commit {tx} was not adopted in the background"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let adopted = handle.engine.adoption_stats();
    assert!(adopted.background >= 1, "{adopted:?}");
    alice.post(&path, &lookup(1)).await.ok(200);
    assert_eq!(
        handle.engine.adoption_stats().on_read,
        adopted.on_read,
        "the read after the commit found it adopted"
    );

    let evicted = Arc::downgrade(&handle);
    drop(handle);
    let deadline = Instant::now() + Duration::from_secs(8);
    while state.open_database_count() > 0 {
        assert!(Instant::now() < deadline, "the idle handle was not evicted");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let other = start(other).await;
    let bob = Client::new(other.addr(), None).as_("alice-token");
    committed(&bob, &name, &batch(2)).await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(
        state.open_database_count(),
        0,
        "no background work reopened the evicted database"
    );
    assert!(
        evicted.upgrade().is_none(),
        "the evicted handle was dropped"
    );
    assert_eq!(state.cache().metrics().pinned_bytes, 0);
    other.shutdown().await;
    server.shutdown().await;
}
