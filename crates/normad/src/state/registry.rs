use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use normadb_store::{DatabaseStore, ObjectStoreClient};
use normadb_types::ErrorCode;

use crate::config::{DatabaseConfig, DbRootConfig};
use crate::error::{ApiError, ApiResult};

use super::handle::DbHandle;
use super::{mono_ms, NEGATIVE_CACHE_CAPACITY};

/// A registered database whose handle is open.
pub(super) struct OpenDatabase {
    pub(super) handle: Arc<DbHandle>,
    pub(super) last_used: AtomicU64,
    pub(super) touched_ms: AtomicU64,
}

impl OpenDatabase {
    pub(super) fn new(handle: Arc<DbHandle>, stamp: u64) -> Self {
        Self {
            handle,
            last_used: AtomicU64::new(stamp),
            touched_ms: AtomicU64::new(mono_ms()),
        }
    }

    pub(super) fn touch(&self, stamp: u64) {
        self.last_used.fetch_max(stamp, Ordering::Relaxed);
        self.touched_ms.store(mono_ms(), Ordering::Relaxed);
    }

    /// Whether nothing but the registry holds the handle and no batch
    /// commit runs on it: evicting it interrupts nothing.
    pub(super) fn is_idle(&self) -> bool {
        Arc::strong_count(&self.handle) == 1 && self.handle.running.lock().is_empty()
    }
}

/// How the handle of a registered database is opened again after an
/// eviction.
#[derive(Clone)]
pub(super) enum HandleSource {
    /// From its configuration, over the shared or a dedicated cache.
    Config(DatabaseConfig),
    /// Over the store it was registered with (kept while evicted).
    Store(Arc<DatabaseStore>),
}

/// A database served by this process, open or evicted.
#[derive(Clone)]
pub(super) struct KnownDatabase {
    pub(super) storage: Option<String>,
    pub(super) source: HandleSource,
    pub(super) dynamic: bool,
}

/// The databases of this process: every known one, and the subset whose
/// handle is open. Every open name is known.
#[derive(Default)]
pub(super) struct Registry {
    pub(super) open: BTreeMap<String, OpenDatabase>,
    pub(super) known: BTreeMap<String, KnownDatabase>,
}

/// What [`AppState::unmount`](crate::state::AppState::unmount) did.
#[derive(Debug)]
pub enum Unmount {
    /// The database is not served by this process.
    NotMounted,
    /// A batch commit runs on the database.
    Busy,
    /// The database was removed; its handle, when it was open.
    Unmounted(Option<Arc<DbHandle>>),
}

/// One database known to this process, as `GET /v1/databases` lists it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DatabaseEntry {
    /// The database name.
    pub name: String,
    /// Whether its handle is open.
    pub open: bool,
    /// Whether this process's committer for it runs or is starting.
    pub committer_active: bool,
    /// False for a database opened or created under `db_root`.
    pub configured: bool,
}

/// What [`AppState::probe_db_root`](crate::state::AppState::probe_db_root) found under `db_root/<name>`.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum RootProbe {
    /// No database (no `db_root`, or neither marker exists).
    Absent,
    /// A database (`_normadb.json`) with no deletion in progress.
    Present,
    /// A deletion in progress (`_deleting.json`).
    Deleting,
}

/// One gate per database name: whatever makes a name known or unknown to
/// this process (create, delete, mount, unmount, a cold open under
/// `db_root`) takes the name's turn first, so none of them ever waits for
/// another name.
#[derive(Default)]
pub(crate) struct NameGates(parking_lot::Mutex<BTreeMap<String, Arc<tokio::sync::Mutex<()>>>>);

impl NameGates {
    /// The turn of `name`, held until dropped. A holder that enters the same
    /// name again waits for itself.
    pub(crate) async fn enter(&self, name: &str) -> NameTurn<'_> {
        let gate = {
            let mut gates = self.0.lock();
            Arc::clone(gates.entry(name.to_owned()).or_default())
        };
        let turn = Arc::clone(&gate).lock_owned().await;
        NameTurn {
            gates: self,
            name: name.to_owned(),
            gate,
            turn: Some(turn),
        }
    }
}

/// A turn of one name's gate. The gate is removed by its last holder.
pub(crate) struct NameTurn<'a> {
    gates: &'a NameGates,
    name: String,
    gate: Arc<tokio::sync::Mutex<()>>,
    turn: Option<tokio::sync::OwnedMutexGuard<()>>,
}

impl Drop for NameTurn<'_> {
    fn drop(&mut self) {
        drop(self.turn.take());
        let mut gates = self.gates.0.lock();
        let last = gates
            .get(&self.name)
            .is_some_and(|g| Arc::ptr_eq(g, &self.gate))
            && Arc::strong_count(&self.gate) == 2;
        if last {
            gates.remove(&self.name);
        }
        drop(gates);
    }
}

/// The `db_root` of a process: its client (opened on first use) and the
/// negative cache of probes that found no database.
pub(super) struct DbRoot {
    pub(super) config: DbRootConfig,
    client: OnceLock<ObjectStoreClient>,
    negative: parking_lot::Mutex<BTreeMap<String, Instant>>,
    pub(super) probes: AtomicU64,
}

impl DbRoot {
    pub(super) fn new(config: DbRootConfig) -> Self {
        Self {
            config,
            client: OnceLock::new(),
            negative: parking_lot::Mutex::new(BTreeMap::new()),
            probes: AtomicU64::new(0),
        }
    }

    /// The root client, opened on the blocking pool on first use (a local
    /// root directory is created).
    pub(super) async fn client(&self) -> ApiResult<ObjectStoreClient> {
        if let Some(c) = self.client.get() {
            return Ok(c.clone());
        }
        let url = self.config.storage.clone();
        let client = tokio::task::spawn_blocking(move || ObjectStoreClient::from_url(&url))
            .await
            .map_err(|e| {
                ApiError::new(ErrorCode::Unavailable, format!("cannot open db_root: {e}"))
            })??;
        Ok(self.client.get_or_init(|| client).clone())
    }

    fn negative_ttl(&self) -> Option<Duration> {
        (self.config.negative_cache_secs > 0)
            .then(|| Duration::from_secs(self.config.negative_cache_secs))
    }

    pub(super) fn is_negative(&self, name: &str) -> bool {
        let Some(ttl) = self.negative_ttl() else {
            return false;
        };
        let mut cache = self.negative.lock();
        let fresh = cache.get(name).map(|at| at.elapsed() < ttl);
        if fresh == Some(false) {
            cache.remove(name);
        }
        drop(cache);
        fresh == Some(true)
    }

    pub(super) fn remember_negative(&self, name: &str) {
        let Some(ttl) = self.negative_ttl() else {
            return;
        };
        let mut cache = self.negative.lock();
        if cache.len() >= NEGATIVE_CACHE_CAPACITY && !cache.contains_key(name) {
            cache.retain(|_, at| at.elapsed() < ttl);
            if cache.len() >= NEGATIVE_CACHE_CAPACITY {
                let oldest = cache
                    .iter()
                    .min_by_key(|(_, at)| **at)
                    .map(|(n, _)| n.clone());
                if let Some(oldest) = oldest {
                    cache.remove(&oldest);
                }
            }
        }
        cache.insert(name.to_owned(), Instant::now());
        drop(cache);
    }

    pub(super) fn forget_negative(&self, name: &str) {
        self.negative.lock().remove(name);
    }
}
