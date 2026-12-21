use std::sync::Arc;

use normadb_store::layout;

use crate::config::{validate_db_name, DatabaseConfig};
use crate::error::ApiResult;

use super::registry::{
    DatabaseEntry, DbRoot, HandleSource, KnownDatabase, OpenDatabase, RootProbe, Unmount,
};
use super::store::open_store_blocking;
use super::{is_memory_url, AppState, DbHandle};

impl AppState {
    /// The handle of `name`, marked most recently used, reopening it when
    /// it was evicted, or opening it from `db_root` when it exists there
    /// (a read of the head, never a commit); `None` when the database is not
    /// served.
    ///
    /// # Errors
    ///
    /// Store errors opening the database.
    pub async fn open_database(&self, name: &str) -> ApiResult<Option<Arc<DbHandle>>> {
        match self.open_known(name).await? {
            Some(handle) => Ok(Some(handle)),
            None => Box::pin(self.open_from_db_root(name)).await,
        }
    }

    /// [`AppState::open_database`] of a database this process already
    /// serves, without looking under `db_root`. It takes no turn at the
    /// name's gate, so a holder of that turn may call it.
    pub(crate) async fn open_known(&self, name: &str) -> ApiResult<Option<Arc<DbHandle>>> {
        match self.database(name) {
            Some(handle) => Ok(Some(handle)),
            None => Box::pin(self.reopen(name, self.tick())).await,
        }
    }

    /// The handle of a database this process already serves, opened for
    /// background work: it is not marked used, and one that had to be
    /// reopened is the first to be evicted again.
    pub(crate) async fn open_for_maintenance(
        &self,
        name: &str,
    ) -> ApiResult<Option<Arc<DbHandle>>> {
        match self.peek_database(name) {
            Some(handle) => Ok(Some(handle)),
            None => Box::pin(self.reopen(name, 0)).await,
        }
    }

    /// Opens database `name` under `db_root` on demand: checks the name and
    /// the negative cache, takes the name's turn (concurrent cold opens wait
    /// for the first one instead of each probing the store), probes the
    /// markers and registers a handle that has read only the head.
    async fn open_from_db_root(&self, name: &str) -> ApiResult<Option<Arc<DbHandle>>> {
        let Some(root) = self.db_root.as_ref().filter(|r| r.config.auto_open) else {
            return Ok(None);
        };
        if validate_db_name(name).is_err() || root.is_negative(name) {
            return Ok(None);
        }
        let _turn = self.gates.enter(name).await;
        if let Some(handle) = self.open_known(name).await? {
            return Ok(Some(handle));
        }
        if root.is_negative(name) {
            return Ok(None);
        }
        Box::pin(self.open_root_handle(root, name)).await
    }

    async fn open_root_handle(
        &self,
        root: &DbRoot,
        name: &str,
    ) -> ApiResult<Option<Arc<DbHandle>>> {
        match self.probe_db_root(name).await? {
            RootProbe::Present => {}
            RootProbe::Deleting | RootProbe::Absent => {
                root.remember_negative(name);
                return Ok(None);
            }
        }
        let url = root.config.storage_url_for(name);
        let config = DatabaseConfig::new(url.clone());
        let store = open_store_blocking(
            config.clone(),
            Arc::clone(&self.cache),
            Arc::clone(&self.manifests),
            Arc::clone(&self.permits),
        )
        .await?;
        let handle = Arc::new(
            self.new_handle_with(name, Some(url), store, None)?
                .with_configured(false),
        );
        match handle.store.find_head_tx(None).await {
            Ok(Some(tx)) => handle.observe_tx(tx),
            Ok(None) => {}
            Err(e) => tracing::warn!(db = %name, error = %e, "cannot read the head yet"),
        }
        if !self.insert(Arc::clone(&handle), HandleSource::Config(config)) {
            return Ok(self.database(name));
        }
        tracing::debug!(db = %name, "opened a database from db_root");
        Ok(Some(handle))
    }

    /// Opens the handle of a known database that is not open, last used at
    /// `stamp`.
    async fn reopen(&self, name: &str, stamp: u64) -> ApiResult<Option<Arc<DbHandle>>> {
        let known = self.registry.read().known.get(name).cloned();
        let Some(known) = known else {
            return Ok(None);
        };
        let (store, max_cached_commits) = match known.source {
            HandleSource::Config(config) => {
                let max_cached_commits = config.max_cached_commits;
                let store = open_store_blocking(
                    config,
                    Arc::clone(&self.cache),
                    Arc::clone(&self.manifests),
                    Arc::clone(&self.permits),
                )
                .await?;
                (store, max_cached_commits)
            }
            HandleSource::Store(store) => (store, self.configured_max_cached_commits(name)),
        };
        let handle = Arc::new(
            self.new_handle_with(name, known.storage, store, max_cached_commits)?
                .with_configured(!known.dynamic),
        );
        match handle.store.find_head_tx(None).await {
            Ok(Some(tx)) => handle.observe_tx(tx),
            Ok(None) => {}
            Err(e) => tracing::warn!(db = %name, error = %e, "cannot read the head yet"),
        }
        let mut registry = self.registry.write();
        if !registry.known.contains_key(name) {
            drop(registry);
            return Ok(None);
        }
        if let Some(entry) = registry.open.get(name) {
            entry.touch(stamp);
            let existing = Arc::clone(&entry.handle);
            drop(registry);
            return Ok(Some(existing));
        }
        registry.open.insert(
            name.to_owned(),
            OpenDatabase::new(Arc::clone(&handle), stamp),
        );
        let evicted = self.evict_idle(&mut registry);
        drop(registry);
        tracing::debug!(db = %name, "reopened an evicted database handle");
        self.after_eviction(evicted);
        Ok(Some(handle))
    }

    /// Registers a database over the store it was opened with, kept to
    /// reopen it after an eviction; `false` if the name is taken.
    pub fn register(&self, handle: Arc<DbHandle>) -> bool {
        let source = HandleSource::Store(Arc::clone(&handle.store));
        self.insert(handle, source)
    }

    /// Registers a database reopened from `config` after an eviction (an
    /// in-memory store is kept instead, as its data lives only there);
    /// `false` if the name is taken.
    pub fn register_configured(&self, handle: Arc<DbHandle>, config: DatabaseConfig) -> bool {
        let source = if is_memory_url(&config.storage) {
            HandleSource::Store(Arc::clone(&handle.store))
        } else {
            HandleSource::Config(config)
        };
        self.insert(handle, source)
    }

    fn insert(&self, handle: Arc<DbHandle>, source: HandleSource) -> bool {
        use std::collections::btree_map::Entry;
        let name = handle.name.clone();
        let known = KnownDatabase {
            storage: handle.storage.clone(),
            source,
            dynamic: !handle.is_configured(),
        };
        let stamp = self.tick();
        let mut registry = self.registry.write();
        let inserted = match registry.known.entry(name.clone()) {
            Entry::Occupied(_) => false,
            Entry::Vacant(slot) => {
                slot.insert(known);
                true
            }
        };
        if !inserted {
            drop(registry);
            return false;
        }
        registry.open.insert(name, OpenDatabase::new(handle, stamp));
        let evicted = self.evict_idle(&mut registry);
        drop(registry);
        self.after_eviction(evicted);
        true
    }

    /// Removes `name` from this process (its data stays in the store)
    /// unless a batch commit runs on it.
    pub fn unmount(&self, name: &str) -> Unmount {
        let mut registry = self.registry.write();
        if !registry.known.contains_key(name) {
            drop(registry);
            return Unmount::NotMounted;
        }
        let busy = registry
            .open
            .get(name)
            .is_some_and(|entry| !entry.handle.running.lock().is_empty());
        if busy {
            drop(registry);
            return Unmount::Busy;
        }
        registry.known.remove(name);
        let handle = registry.open.remove(name).map(|entry| entry.handle);
        self.metrics.set_databases_open(registry.open.len());
        drop(registry);
        self.dirty.remove(name);
        Unmount::Unmounted(handle)
    }

    /// The names of the databases under `db_root` (keys
    /// `<name>/_normadb.json`), sorted. Lists every object under the root:
    /// an administrative operation, never run on a request path.
    ///
    /// # Errors
    ///
    /// Store errors.
    pub async fn list_db_root(&self) -> ApiResult<Vec<String>> {
        let Some(root) = &self.db_root else {
            return Ok(Vec::new());
        };
        let client = root.client().await?;
        let metas = client.list_prefix("").await?;
        let mut names: Vec<String> = metas
            .iter()
            .filter_map(|m| m.path.strip_suffix(layout::MARKER)?.strip_suffix('/'))
            .filter(|n| !n.contains('/') && validate_db_name(n).is_ok())
            .map(str::to_owned)
            .collect();
        names.dedup();
        Ok(names)
    }

    /// Every known database with its open, committer and configured state,
    /// sorted by name.
    #[must_use]
    pub fn database_entries(&self) -> Vec<DatabaseEntry> {
        let registry = self.registry.read();
        let entries = registry
            .known
            .iter()
            .map(|(name, known)| {
                let open = registry.open.get(name);
                DatabaseEntry {
                    name: name.clone(),
                    open: open.is_some(),
                    committer_active: open.is_some_and(|e| e.handle.committer_started()),
                    configured: !known.dynamic,
                }
            })
            .collect();
        drop(registry);
        entries
    }
}
