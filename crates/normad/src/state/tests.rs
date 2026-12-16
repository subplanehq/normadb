use std::sync::Arc;

use normadb_store::ObjectStoreClient;

use crate::auth::Verifier;
use crate::config::{DatabaseConfig, ServerConfig};

use super::{is_memory_url, AppState, DbHandle, Unmount};

fn state_with(max_open: Option<usize>) -> AppState {
    let config = ServerConfig {
        max_open_databases: max_open,
        ..ServerConfig::default()
    };
    let verifier = Verifier::from_config(&config.auth).unwrap();
    AppState::new(config, verifier)
}

fn register_memory(state: &AppState, name: &str) -> Arc<DbHandle> {
    let url = format!("memory:///{name}");
    let store = state.shared_store(ObjectStoreClient::from_url(&url).unwrap());
    let handle = Arc::new(state.new_handle(name, Some(url.clone()), store).unwrap());
    assert!(state.register_configured(Arc::clone(&handle), DatabaseConfig::new(url)));
    handle
}

#[test]
fn recognises_in_memory_urls() {
    assert!(is_memory_url("memory:///law"));
    assert!(is_memory_url("MEMORY:///law"));
    assert!(!is_memory_url("file:///data/memory"));
    assert!(!is_memory_url("s3://memory/law"));
    assert!(!is_memory_url("memory"));
}

#[tokio::test(flavor = "multi_thread")]
async fn evicts_the_least_recently_used_idle_handle_and_reopens_it() {
    let state = state_with(Some(2));
    let a_store = Arc::clone(&register_memory(&state, "a").store);
    drop(register_memory(&state, "b"));
    drop(register_memory(&state, "c"));
    assert_eq!(state.database_names(), ["a", "b", "c"]);
    assert_eq!(state.open_database_count(), 2);
    assert!(!state.is_open("a") && state.is_known("a"));
    assert_eq!(state.metrics.databases_open(), 2);

    let busy = state.database("b").unwrap();
    drop(state.database("c").unwrap());
    drop(register_memory(&state, "d"));
    assert!(state.is_open("b"), "a handle in use is never evicted");
    assert!(!state.is_open("c"));
    assert!(state.is_open("d"));
    drop(busy);

    let reopened = state.open_database("a").await.unwrap().unwrap();
    assert!(Arc::ptr_eq(&reopened.store, &a_store), "the store is kept");
    assert!(state.is_open("a"));
    assert_eq!(state.open_database_count(), 2);
    assert!(!state.is_open("b"), "b became the least recently used");
    assert_eq!(state.metrics.handles_evicted(), 3);
    assert!(state.open_database("zz").await.unwrap().is_none());
    assert!(!state.register(Arc::clone(&reopened)), "the name is taken");
}

#[tokio::test(flavor = "multi_thread")]
async fn unmount_refuses_a_running_commit_and_forgets_the_database() {
    let state = state_with(None);
    let handle = register_memory(&state, "law");
    handle.running.lock().insert("batch".to_owned());
    assert!(matches!(state.unmount("law"), Unmount::Busy));
    assert!(state.is_known("law"));
    handle.running.lock().clear();
    match state.unmount("law") {
        Unmount::Unmounted(Some(removed)) => assert!(Arc::ptr_eq(&removed, &handle)),
        other => panic!("unexpected {other:?}"),
    }
    assert!(!state.is_known("law"));
    assert!(state.open_database("law").await.unwrap().is_none());
    assert!(matches!(state.unmount("law"), Unmount::NotMounted));
    assert_eq!(state.storage_of("law"), None);
}
