//! Shared server state: the configured databases, their query engines and
//! committers, and the token verifier.

mod committer;
mod handle;
mod maintenance;
mod mount;
mod registry;
mod store;

#[cfg(test)]
mod tests;

pub use committer::HeadState;
pub use handle::DbHandle;
pub use maintenance::ReapReport;
pub(crate) use registry::OpenGate;
pub use registry::{DatabaseEntry, RootProbe, Unmount};
pub use store::{delete_database_objects, erase_database, open_store, open_store_blocking};

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use normadb_store::{
    layout, DatabaseStore, ManifestCache, ObjectStoreClient, TwoTierCache, WritePermits,
};
use normadb_types::{ErrorCode, NormaError};
use parking_lot::RwLock;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::auth::Verifier;
use crate::config::{validate_db_name, Role, ServerConfig};
use crate::error::{ApiError, ApiResult};
use crate::maintenance::DirtyQueue;
use crate::metrics::Metrics;
use registry::{DbRoot, Registry};

/// The process's monotonic time origin.
fn boot() -> Instant {
    static BOOT: OnceLock<Instant> = OnceLock::new();
    *BOOT.get_or_init(Instant::now)
}

/// Milliseconds on this process's monotonic clock (not wall-clock time;
/// used only for idle timers).
#[must_use]
#[inline]
pub fn mono_ms() -> u64 {
    u64::try_from(boot().elapsed().as_millis()).unwrap_or(u64::MAX)
}

/// How long an unused query-engine overlay base is kept.
pub const OVERLAY_BASE_IDLE: Duration = Duration::from_secs(60);

/// The longest interval of the idle reaper.
pub const REAPER_MAX_INTERVAL: Duration = Duration::from_secs(15);

/// Most names the `db_root` negative cache remembers.
pub const NEGATIVE_CACHE_CAPACITY: usize = 4096;

/// How many request bodies of `max_body_bytes` the process holds at once.
const BODY_BUDGET_BODIES: usize = 2;

/// Bytes per permit of the body budget.
const BODY_BUDGET_UNIT: usize = 1024;

/// Whether `url` names an in-memory store, whose data lives only in its
/// opened client.
fn is_memory_url(url: &str) -> bool {
    url.split_once(':')
        .is_some_and(|(scheme, _)| scheme.eq_ignore_ascii_case("memory"))
}

/// The state shared by every request.
pub struct AppState {
    /// The configuration the server started with.
    pub config: ServerConfig,
    /// The roles held.
    pub roles: BTreeSet<Role>,
    /// The token verifier.
    pub verifier: Verifier,
    /// The metrics registry.
    pub metrics: Arc<Metrics>,
    cache: Arc<TwoTierCache>,
    manifests: Arc<ManifestCache>,
    permits: Arc<WritePermits>,
    registry: Arc<RwLock<Registry>>,
    clock: AtomicU64,
    /// Serialises `POST /v1/databases` and the `mount`/`unmount` routes.
    pub(crate) create_lock: tokio::sync::Mutex<()>,
    db_root: Option<DbRoot>,
    dirty: Arc<DirtyQueue>,
    maintenance: Arc<Semaphore>,
    bodies: Arc<Semaphore>,
}

impl std::fmt::Debug for AppState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AppState")
            .field("roles", &self.roles)
            .field("databases", &self.database_names())
            .field("open_databases", &self.open_database_count())
            .finish_non_exhaustive()
    }
}

impl AppState {
    /// State with a verifier and no databases yet. The shared read cache
    /// follows [`ServerConfig::shared_cache_config`], keeping its ring in
    /// memory when the configured ring directory is unusable.
    #[must_use]
    pub fn new(config: ServerConfig, verifier: Verifier) -> Self {
        let cache = Arc::new(TwoTierCache::new(config.shared_cache_config()));
        Self::with_cache(config, verifier, cache)
    }

    /// State with a verifier, `cache` as the read cache shared by every
    /// database without cache settings of its own, a manifest cache shared
    /// by every database ([`ServerConfig::manifest_cache_budget`]), and no
    /// databases yet.
    #[must_use]
    pub fn with_cache(config: ServerConfig, verifier: Verifier, cache: Arc<TwoTierCache>) -> Self {
        let manifests = Arc::new(ManifestCache::new(config.manifest_cache_budget()));
        let metrics =
            Arc::new(Metrics::new().with_db_label_mode(config.effective_metrics_db_label_mode()));
        let db_root = config.db_root.clone().map(DbRoot::new);
        let permits = Arc::new(WritePermits::new(config.fence_timing()));
        let maintenance = Arc::new(Semaphore::new(config.effective_maintenance_concurrency()));
        let bodies = Arc::new(Semaphore::new(
            config
                .max_body_bytes
                .div_ceil(BODY_BUDGET_UNIT)
                .saturating_mul(BODY_BUDGET_BODIES)
                .min(Semaphore::MAX_PERMITS),
        ));
        Self {
            roles: config.role_set(),
            config,
            verifier,
            metrics,
            cache,
            manifests,
            permits,
            registry: Arc::new(RwLock::new(Registry::default())),
            clock: AtomicU64::new(0),
            create_lock: tokio::sync::Mutex::new(()),
            db_root,
            dirty: Arc::new(DirtyQueue::default()),
            maintenance,
            bodies,
        }
    }

    /// Reserves the memory of a request body of up to `size` bytes (unknown:
    /// `max_body_bytes`, which also caps it) from the budget every request
    /// shares, twice `max_body_bytes`, until the reservation is dropped. It
    /// never waits: one large upload would hold up every request behind it.
    ///
    /// # Errors
    ///
    /// `unavailable` when the budget is used up.
    pub fn reserve_body(&self, size: Option<u64>) -> ApiResult<OwnedSemaphorePermit> {
        let max = self.config.max_body_bytes;
        let bytes = size
            .and_then(|n| usize::try_from(n).ok())
            .map_or(max, |n| n.min(max));
        let units = u32::try_from(bytes.div_ceil(BODY_BUDGET_UNIT)).unwrap_or(u32::MAX);
        Arc::clone(&self.bodies)
            .try_acquire_many_owned(units)
            .map_err(|_| {
                ApiError::new(
                    ErrorCode::Unavailable,
                    "the server holds as many request bodies as its memory budget allows",
                )
            })
    }

    /// The queue of databases background maintenance should visit.
    #[must_use]
    pub fn dirty_queue(&self) -> &Arc<DirtyQueue> {
        &self.dirty
    }

    /// The process's background maintenance permits
    /// (`maintenance_concurrency`): every background run holds one.
    #[must_use]
    pub fn maintenance_permits(&self) -> &Arc<Semaphore> {
        &self.maintenance
    }

    /// Queues database `name` for background maintenance.
    pub fn mark_dirty(&self, name: &str) {
        self.dirty.mark(name);
    }

    /// How many times `db_root` was probed for a database (one probe reads
    /// `_deleting.json` and `_normadb.json`).
    #[must_use]
    pub fn db_root_probes(&self) -> u64 {
        self.db_root
            .as_ref()
            .map_or(0, |r| r.probes.load(Ordering::Relaxed))
    }

    /// Whether a recent probe found no database `name` under `db_root`.
    #[must_use]
    pub fn is_negatively_cached(&self, name: &str) -> bool {
        self.db_root.as_ref().is_some_and(|r| r.is_negative(name))
    }

    /// Remembers that `db_root` holds no database `name`.
    pub fn remember_absent(&self, name: &str) {
        if let Some(r) = &self.db_root {
            r.remember_negative(name);
        }
    }

    /// Forgets a remembered absence of `name` (it was just created).
    pub fn forget_absent(&self, name: &str) {
        if let Some(r) = &self.db_root {
            r.forget_negative(name);
        }
    }

    /// The single-flight turn for `name` under `db_root`, when one is
    /// configured.
    pub(crate) async fn db_root_gate(&self, name: &str) -> Option<OpenGate<'_>> {
        match &self.db_root {
            Some(r) => Some(r.gate(name).await),
            None => None,
        }
    }

    /// Looks for database `name` under `db_root`: `_deleting.json`, then
    /// `_normadb.json`. Nothing is created.
    ///
    /// # Errors
    ///
    /// `invalid_request` for an invalid name; store errors.
    pub async fn probe_db_root(&self, name: &str) -> ApiResult<RootProbe> {
        let Some(root) = &self.db_root else {
            return Ok(RootProbe::Absent);
        };
        validate_db_name(name).map_err(ApiError::invalid)?;
        let client = root.client().await?;
        root.probes.fetch_add(1, Ordering::Relaxed);
        let deleting = format!("{name}/{}", layout::DELETING);
        if client.get_opt(&deleting).await?.is_some() {
            return Ok(RootProbe::Deleting);
        }
        let marker = format!("{name}/{}", layout::MARKER);
        Ok(if client.get_opt(&marker).await?.is_some() {
            RootProbe::Present
        } else {
            RootProbe::Absent
        })
    }

    /// The read cache shared by every database without cache settings of
    /// its own: one budget for the whole process.
    #[must_use]
    pub fn cache(&self) -> &Arc<TwoTierCache> {
        &self.cache
    }

    /// The manifest cache shared by every database: one byte budget for
    /// the whole process.
    #[must_use]
    pub fn manifest_cache(&self) -> &Arc<ManifestCache> {
        &self.manifests
    }

    /// This process's write permits, one per storage URL.
    #[must_use]
    pub fn write_permits(&self) -> &Arc<WritePermits> {
        &self.permits
    }

    /// A store over `client` that uses the shared read and manifest caches.
    /// Its writes are not fenced: only a database's creation, before its
    /// marker exists, uses it.
    #[must_use]
    pub fn shared_store(&self, client: ObjectStoreClient) -> Arc<DatabaseStore> {
        Arc::new(
            DatabaseStore::with_cache(client, Arc::clone(&self.cache))
                .with_manifest_cache(Arc::clone(&self.manifests)),
        )
    }

    /// [`AppState::shared_store`] with writes fenced by this process's
    /// write permit for `storage`.
    #[must_use]
    pub fn fenced_store(&self, storage: &str, client: ObjectStoreClient) -> Arc<DatabaseStore> {
        self.shared_store(self.permits.fence(storage, client))
    }

    /// Whether this process holds `role`.
    #[must_use]
    #[inline]
    pub fn has_role(&self, role: Role) -> bool {
        self.roles.contains(&role)
    }

    /// The database names served, open or evicted, sorted.
    #[must_use]
    pub fn database_names(&self) -> Vec<String> {
        self.registry.read().known.keys().cloned().collect()
    }

    /// The database names whose handles are open, sorted. Background work
    /// iterates these names and looks each handle up for one operation at
    /// a time, so idle handles are never kept alive by a loop snapshot.
    #[must_use]
    pub(crate) fn open_database_names(&self) -> Vec<String> {
        self.registry.read().open.keys().cloned().collect()
    }

    /// The next recency stamp.
    ///
    /// `Relaxed` is enough (`conc-atomic-ordering`): stamps only order
    /// handles for eviction, which reads them under the registry's write
    /// lock.
    #[inline]
    fn tick(&self) -> u64 {
        self.clock.fetch_add(1, Ordering::Relaxed)
    }

    /// The open handle of `name`, marked most recently used; `None` when
    /// the database is unknown or its handle was evicted (see
    /// [`AppState::open_database`]).
    #[must_use]
    pub fn database(&self, name: &str) -> Option<Arc<DbHandle>> {
        let stamp = self.tick();
        let registry = self.registry.read();
        let handle = registry.open.get(name).map(|entry| {
            entry.touch(stamp);
            Arc::clone(&entry.handle)
        });
        drop(registry);
        self.unless_fenced_out(handle?)
    }

    /// The open handle of `name` without marking it used (background work
    /// must not keep a handle from being evicted).
    #[must_use]
    pub fn peek_database(&self, name: &str) -> Option<Arc<DbHandle>> {
        let handle = self
            .registry
            .read()
            .open
            .get(name)
            .map(|entry| Arc::clone(&entry.handle));
        self.unless_fenced_out(handle?)
    }

    /// `handle`, unless its write permit was revoked: its database was
    /// deleted or replaced, so the handle is forgotten and retired and the
    /// name answers like an unknown database.
    fn unless_fenced_out(&self, handle: Arc<DbHandle>) -> Option<Arc<DbHandle>> {
        if !handle.is_fenced_out() {
            return Some(handle);
        }
        let mut registry = self.registry.write();
        let current = registry
            .open
            .get(&handle.name)
            .is_some_and(|entry| Arc::ptr_eq(&entry.handle, &handle));
        if current {
            registry.open.remove(&handle.name);
            registry.known.remove(&handle.name);
            self.metrics.set_databases_open(registry.open.len());
        }
        drop(registry);
        if current {
            self.dirty.remove(&handle.name);
            tracing::info!(db = %handle.name, "forgot a database whose write permit was revoked");
            handle.retire();
        }
        None
    }

    /// The storage URL `name` is served from, when it is served and the URL
    /// is known.
    #[must_use]
    pub fn storage_of(&self, name: &str) -> Option<Option<String>> {
        self.registry
            .read()
            .known
            .get(name)
            .map(|known| known.storage.clone())
    }

    /// Whether `name` is served by this process, open or evicted.
    #[must_use]
    pub fn is_known(&self, name: &str) -> bool {
        self.registry.read().known.contains_key(name)
    }

    /// Whether the handle of `name` is open.
    #[must_use]
    pub fn is_open(&self, name: &str) -> bool {
        self.registry.read().open.contains_key(name)
    }

    /// The `max_cached_commits` configured for `name`, if any.
    fn configured_max_cached_commits(&self, name: &str) -> Option<usize> {
        self.config
            .databases
            .get(name)
            .and_then(|d| d.max_cached_commits)
    }

    /// A handle over `store` configured for this process: a reader lease
    /// when it holds the `query` role, and the database's engine settings.
    ///
    /// # Errors
    ///
    /// `invalid_request` on an invalid reader ID.
    pub fn new_handle(
        &self,
        name: &str,
        storage: Option<String>,
        store: Arc<DatabaseStore>,
    ) -> Result<DbHandle, NormaError> {
        let max_cached_commits = self.configured_max_cached_commits(name);
        self.new_handle_with(name, storage, store, max_cached_commits)
    }

    /// [`AppState::new_handle`] with an explicit engine cache bound.
    ///
    /// # Errors
    ///
    /// `invalid_request` on an invalid reader ID.
    pub fn new_handle_with(
        &self,
        name: &str,
        storage: Option<String>,
        store: Arc<DatabaseStore>,
        max_cached_commits: Option<usize>,
    ) -> Result<DbHandle, NormaError> {
        let mut h = DbHandle::new(name, storage, store, self.writer_id().to_owned())
            .with_metrics(Arc::clone(&self.metrics))
            .with_dirty_queue(Arc::clone(&self.dirty))
            .with_read_max_staleness(Duration::from_millis(self.config.read_max_staleness_ms))
            .with_maintenance_permits(Arc::clone(&self.maintenance));
        if self.config.background_adoption {
            h = h.with_background_adoption(Arc::clone(&self.maintenance));
        }
        if let Some(n) = max_cached_commits.or(self.config.default_max_cached_commits) {
            h = h.with_max_cached_commits(n);
        }
        if self.has_role(Role::Query) {
            h = h.with_reader_lease(&self.config.reader_id_for(name))?;
        }
        Ok(h)
    }

    /// How many databases are served, open or evicted.
    #[must_use]
    pub fn database_count(&self) -> usize {
        self.registry.read().known.len()
    }

    /// How many database handles are open.
    #[must_use]
    pub fn open_database_count(&self) -> usize {
        self.registry.read().open.len()
    }

    /// Every open handle (cloned out of the lock, so callers may `.await`
    /// while iterating). Evicted databases are not listed.
    #[must_use]
    pub fn handles(&self) -> Vec<Arc<DbHandle>> {
        self.registry
            .read()
            .open
            .values()
            .map(|entry| Arc::clone(&entry.handle))
            .collect()
    }

    /// The writer ID used by this process's committers.
    #[must_use]
    pub fn writer_id(&self) -> &str {
        &self.config.writer_id
    }
}
