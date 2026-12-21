//! The `NormaDB` server binary and its HTTP API.
//!
//! `normad` wires every `NormaDB` layer behind the `/v1` HTTP API (spec 08).
//! The library target holds the server so integration tests (and SDK
//! tests) can run it in-process or on an ephemeral localhost port; the
//! binary is a thin CLI entry point.
//!
//! ```no_run
//! # async fn demo() -> anyhow::Result<()> {
//! use normad::{NormadApp, ServerConfig};
//! let app = NormadApp::new(ServerConfig::default()).await?;
//! let server = app.serve("127.0.0.1:0".parse()?).await?;
//! println!("listening on {}", server.addr());
//! server.shutdown().await;
//! # Ok(()) }
//! ```
//!
//! Layering: this crate may depend only on the `NormaDB` crates listed in its
//! `Cargo.toml`; see `ARCHITECTURE.md` for the repository layout.

pub mod auth;
pub mod batches;
pub mod cli;
pub mod config;
pub mod error;
pub mod extract;
pub mod maintenance;
pub mod malloc;
pub mod metrics;
pub mod middleware;
pub mod routes;
pub mod state;

use std::net::SocketAddr;
use std::sync::Arc;

use axum::Router;
use normadb_store::{DatabaseStore, TwoTierCache};

pub use auth::Verifier;
pub use config::{
    AuthConfig, CeilingEntry, DatabaseConfig, DbRootConfig, MaintenanceConfig, MetricsDbLabelMode,
    OidcConfig, Role, ServerConfig, StaticGrantEntry, StaticTokenEntry,
};
pub use error::ApiError;
pub use metrics::Metrics;
pub use state::{AppState, DatabaseEntry, DbHandle, ReapReport, RootProbe};

/// The version of this crate, as set in the workspace manifest.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<NormadApp>();
    assert_send_sync::<RunningServer>();
    assert_send_sync::<AppState>();
    assert_send_sync::<DbHandle>();
    assert_send_sync::<Verifier>();
    assert_send_sync::<Metrics>();
    assert_send_sync::<ServerConfig>();
    assert_send_sync::<ApiError>();
    assert_send_sync::<batches::BatchStatus>();
    assert_send_sync::<DbRootConfig>();
    assert_send_sync::<maintenance::DirtyQueue>();
};

/// A configured `normad` server, ready to serve.
#[derive(Clone, Debug)]
pub struct NormadApp {
    state: Arc<AppState>,
}

impl NormadApp {
    /// Builds the server: the verifier, the read cache shared by every
    /// database without cache settings of its own, and every configured
    /// database. A database whose log is still empty is registered anyway
    /// (reads answer `unavailable` until it is created). Start-up writes
    /// nothing: committers start on the first write and reader leases are
    /// published by the first read.
    ///
    /// # Errors
    ///
    /// Fails on a bad verifier configuration, an unusable shared ring
    /// directory, an invalid database name, an unopenable storage URL or an
    /// invalid `db_root`. Nothing under `db_root` is listed or opened.
    pub async fn new(config: ServerConfig) -> anyhow::Result<Self> {
        config.validate().map_err(|e| anyhow::anyhow!(e))?;
        let verifier = Verifier::from_config(&config.auth)?;
        let dbs = config.databases.clone();
        let shared_cache = config.shared_cache_config();
        let cache = tokio::task::spawn_blocking(move || TwoTierCache::try_new(shared_cache))
            .await
            .map_err(|e| anyhow::anyhow!("cannot open the shared read cache: {e}"))?
            .map_err(|e| anyhow::anyhow!("shared read cache: {e}"))?;
        let state = Arc::new(AppState::with_cache(config, verifier, Arc::new(cache)));
        let app = Self { state };
        for (name, db) in &dbs {
            config::validate_db_name(name).map_err(|e| anyhow::anyhow!(e))?;
            let store = state::open_store(
                db,
                app.state.cache(),
                app.state.manifest_cache(),
                app.state.write_permits(),
            )
            .map_err(|e| anyhow::anyhow!("database {name:?}: {e}"))?;
            app.register_with(name, Some(db.storage.clone()), store, Some(db.clone()))
                .await?;
        }
        app.register_data_dir().await?;
        Ok(app)
    }

    /// Registers every database under `data_dir` (created earlier with
    /// `POST /v1/databases`) that is not configured explicitly.
    async fn register_data_dir(&self) -> anyhow::Result<()> {
        let Some(dir) = self.state.config.data_dir.clone() else {
            return Ok(());
        };
        let found = tokio::task::spawn_blocking(move || scan_data_dir(&dir))
            .await
            .map_err(|e| anyhow::anyhow!("cannot scan data_dir: {e}"))?;
        for (name, path) in found {
            if self.state.is_known(&name) {
                continue;
            }
            let client = normadb_store::ObjectStoreClient::local_fs(&path)
                .map_err(|e| anyhow::anyhow!("database {name:?}: {e}"))?;
            let storage = format!("file://{}", path.display());
            self.register_with(
                &name,
                Some(storage.clone()),
                self.state.fenced_store(&storage, client),
                Some(DatabaseConfig::new(storage)),
            )
            .await?;
            tracing::info!(db = %name, "registered database from data_dir");
        }
        Ok(())
    }

    /// Registers an already opened store under `name` (useful for tests that
    /// share an in-memory store between processes). Only the head is read:
    /// the committer and the reader lease stay idle until first used.
    ///
    /// # Errors
    ///
    /// Fails when the name is taken.
    pub async fn register_store(
        &self,
        name: &str,
        storage: Option<String>,
        store: Arc<DatabaseStore>,
    ) -> anyhow::Result<Arc<DbHandle>> {
        self.register_with(name, storage, store, None).await
    }

    /// [`NormadApp::register_store`]; with `config`, an evicted handle is
    /// reopened from it instead of keeping `store`.
    async fn register_with(
        &self,
        name: &str,
        storage: Option<String>,
        store: Arc<DatabaseStore>,
        config: Option<DatabaseConfig>,
    ) -> anyhow::Result<Arc<DbHandle>> {
        let handle = Arc::new(
            self.state
                .new_handle(name, storage, store)
                .map_err(|e| anyhow::anyhow!("database {name:?}: {e}"))?,
        );
        let registered = match config {
            Some(config) => self.state.register_configured(Arc::clone(&handle), config),
            None => self.state.register(Arc::clone(&handle)),
        };
        if !registered {
            anyhow::bail!("database {name:?} is configured twice");
        }
        match handle.store.find_head_tx(None).await {
            Ok(Some(tx)) => handle.observe_tx(tx),
            Ok(None) => tracing::warn!(db = %name, "database has no commit yet"),
            Err(e) => tracing::warn!(db = %name, error = %e, "cannot read the head yet"),
        }
        Ok(handle)
    }

    /// The shared state.
    #[must_use]
    pub fn state(&self) -> &Arc<AppState> {
        &self.state
    }

    /// The axum router (for in-process use with `tower::ServiceExt`).
    pub fn router(&self) -> Router {
        routes::router(Arc::clone(&self.state))
    }

    /// Binds `addr` (port 0 picks a free port) and serves in the background.
    ///
    /// # Errors
    ///
    /// Fails when the address cannot be bound.
    pub async fn serve(&self, addr: SocketAddr) -> anyhow::Result<RunningServer> {
        let listener = tokio::net::TcpListener::bind(addr)
            .await
            .map_err(|e| anyhow::anyhow!("cannot bind {addr}: {e}"))?;
        let addr = listener.local_addr()?;
        let (tx, rx) = tokio::sync::watch::channel(false);
        let router = self.router();
        let mut server_rx = rx;
        let handle = tokio::spawn(async move {
            let r = axum::serve(listener, router)
                .with_graceful_shutdown(async move {
                    let _ = server_rx.wait_for(|stop| *stop).await;
                })
                .await;
            if let Err(e) = r {
                tracing::error!(error = %e, "server stopped with an error");
            }
        });
        let (renewal_stop, renewal_rx) = tokio::sync::watch::channel(false);
        let renewal = self.state.has_role(Role::Query).then(|| {
            let secs = self.state.config.lease_renew_secs.clamp(1, 60);
            spawn_lease_renewal(
                Arc::clone(&self.state),
                std::time::Duration::from_secs(secs),
                renewal_rx,
            )
        });
        let (maintenance_stop, maintenance_rx) = tokio::sync::watch::channel(false);
        let maintenance = maintenance::spawn(&self.state, &maintenance_rx);
        let dirty_worker = maintenance::spawn_dirty_worker(&self.state, &maintenance_rx);
        let reaper = spawn_idle_reaper(Arc::clone(&self.state), maintenance_rx);
        tracing::info!(%addr, roles = ?self.state.roles,
            maintenance_loops = maintenance.len(),
            dirty_worker = dirty_worker.is_some(), "normad listening");
        Ok(RunningServer {
            addr,
            state: Arc::clone(&self.state),
            shutdown: Some(tx),
            handle,
            renewal_stop,
            renewal,
            maintenance_stop,
            maintenance,
            dirty_worker,
            reaper: Some(reaper),
        })
    }

    /// Serves on the configured `listen` address until SIGINT (Ctrl-C) or,
    /// on Unix, SIGTERM; then shuts down gracefully (see
    /// [`RunningServer::shutdown`]).
    ///
    /// # Errors
    ///
    /// Fails when the address cannot be bound or signals cannot be
    /// installed.
    pub async fn run_until_shutdown_signal(&self) -> anyhow::Result<()> {
        let server = self.serve(self.state.config.listen).await?;
        let signal = shutdown_signal().await?;
        tracing::info!(signal, "shutting down");
        server.shutdown().await;
        tracing::info!("shutdown complete");
        Ok(())
    }

    /// Alias of [`NormadApp::run_until_shutdown_signal`].
    ///
    /// # Errors
    ///
    /// As [`NormadApp::run_until_shutdown_signal`].
    pub async fn run_until_ctrl_c(&self) -> anyhow::Result<()> {
        self.run_until_shutdown_signal().await
    }
}

/// The databases under `dir`: subdirectories holding `_normadb.json` whose
/// name is a valid database name, sorted by name. An unreadable `dir` yields
/// nothing.
fn scan_data_dir(dir: &std::path::Path) -> Vec<(String, std::path::PathBuf)> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    let mut found: Vec<(String, std::path::PathBuf)> = entries
        .filter_map(Result::ok)
        .filter(|e| e.path().join("_normadb.json").is_file())
        .filter_map(|e| Some((e.file_name().into_string().ok()?, e.path())))
        .filter(|(name, _)| config::validate_db_name(name).is_ok())
        .collect();
    found.sort_unstable();
    found
}

/// Waits for SIGINT or (Unix) SIGTERM; returns the signal's name.
///
/// # Errors
///
/// Fails when a signal handler cannot be installed.
pub async fn shutdown_signal() -> anyhow::Result<&'static str> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut term = signal(SignalKind::terminate())?;
        tokio::select! {
            r = tokio::signal::ctrl_c() => { r?; Ok("SIGINT") }
            _ = term.recv() => Ok("SIGTERM"),
        }
    }
    #[cfg(not(unix))]
    {
        tokio::signal::ctrl_c().await?;
        Ok("ctrl-c")
    }
}

/// Runs [`AppState::reap_idle`] every [`AppState::idle_reaper_interval`]
/// until `stop` turns true.
fn spawn_idle_reaper(
    state: Arc<AppState>,
    mut stop: tokio::sync::watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let every = state.idle_reaper_interval();
        let mut tick = tokio::time::interval_at(tokio::time::Instant::now() + every, every);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                biased;
                _ = stop.wait_for(|s| *s) => break,
                _ = tick.tick() => {}
            }
            let report = state.reap_idle();
            if report.committers_evicted > 0 || report.handles_evicted > 0 {
                tracing::debug!(
                    committers = report.committers_evicted,
                    handles = report.handles_evicted,
                    "idle reaper pass"
                );
            }
        }
    })
}

/// Whether `db`'s published lease should be deleted for read idleness:
/// `lease_idle_secs` is set, no read was served for that long and no
/// request holds the handle (`holders` counts the registry's and the
/// caller's references).
fn lease_read_idle(state: &AppState, db: &Arc<DbHandle>, holders: usize) -> bool {
    let Some(secs) = state.config.lease_idle_secs else {
        return false;
    };
    Arc::strong_count(db) <= holders
        && state::mono_ms().saturating_sub(db.last_read_at()) >= secs.saturating_mul(1000)
}

/// Renews each `interval` (spec 07 §3.1: at least every 60 s) the reader
/// lease of every registered database a read has published one for, until
/// `stop` turns true; then deletes those leases, as a node shutting down
/// cleanly does. Idle databases never get a lease written, and with
/// `lease_idle_secs` a published lease is deleted once its database served
/// no read for that long (the next read writes it again).
fn spawn_lease_renewal(
    state: Arc<AppState>,
    interval: std::time::Duration,
    mut stop: tokio::sync::watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = stop.wait_for(|s| *s) => break,
                _ = tick.tick() => {}
            }
            for name in state.open_database_names() {
                let Some(db) = state.peek_database(&name) else {
                    continue;
                };
                let Some(lease) = db.published_lease().cloned() else {
                    continue;
                };
                if lease_read_idle(&state, &db, 2) {
                    db.release_idle_lease().await;
                    continue;
                }
                if let Err(e) = lease.renew().await {
                    tracing::warn!(db = %db.name, reader = %lease.reader_id(), error = %e,
                        "lease renewal failed");
                }
            }
        }
        for name in state.open_database_names() {
            let Some(lease) = state
                .peek_database(&name)
                .and_then(|db| db.published_lease().cloned())
            else {
                continue;
            };
            if let Err(e) = lease.release().await {
                tracing::warn!(db = %name, error = %e, "cannot release the lease");
            }
        }
    })
}

/// A server running in the background. Dropping it without calling
/// [`RunningServer::shutdown`] also stops the server.
#[derive(Debug)]
pub struct RunningServer {
    addr: SocketAddr,
    state: Arc<AppState>,
    shutdown: Option<tokio::sync::watch::Sender<bool>>,
    handle: tokio::task::JoinHandle<()>,
    renewal_stop: tokio::sync::watch::Sender<bool>,
    renewal: Option<tokio::task::JoinHandle<()>>,
    maintenance_stop: tokio::sync::watch::Sender<bool>,
    maintenance: Vec<tokio::task::JoinHandle<()>>,
    dirty_worker: Option<tokio::task::JoinHandle<()>>,
    reaper: Option<tokio::task::JoinHandle<()>>,
}

/// What [`RunningServer::shutdown_report`] observed.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ShutdownReport {
    /// Background maintenance loops stopped.
    pub maintenance_loops_stopped: usize,
    /// Whether the lease renewal task ran and was stopped.
    pub lease_renewal_stopped: bool,
    /// Reader leases released: one per database whose lease a read
    /// published.
    pub leases_released: usize,
}

impl RunningServer {
    /// The bound address.
    #[must_use]
    #[inline]
    pub const fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// The base URL, e.g. `http://127.0.0.1:41234`.
    #[must_use]
    pub fn base_url(&self) -> String {
        format!("http://{}", self.addr)
    }

    /// The shared state.
    #[must_use]
    pub fn state(&self) -> &Arc<AppState> {
        &self.state
    }

    /// Whether the lease renewal task is running (it runs with the `query`
    /// role until shutdown).
    #[must_use]
    pub fn lease_renewal_running(&self) -> bool {
        self.renewal.as_ref().is_some_and(|h| !h.is_finished())
    }

    /// How many background maintenance loops are running.
    #[must_use]
    pub fn maintenance_loops_running(&self) -> usize {
        self.maintenance.iter().filter(|h| !h.is_finished()).count()
    }

    /// Whether the dirty-database maintenance worker is running (with the
    /// committer role, a `db_root` and an enabled maintenance task).
    #[must_use]
    pub fn dirty_worker_running(&self) -> bool {
        self.dirty_worker.as_ref().is_some_and(|h| !h.is_finished())
    }

    /// Whether the idle reaper is running.
    #[must_use]
    pub fn idle_reaper_running(&self) -> bool {
        self.reaper.as_ref().is_some_and(|h| !h.is_finished())
    }

    /// Stops accepting connections, waits for in-flight requests, stops the
    /// background maintenance loops (a run in progress finishes first), then
    /// stops lease renewal and releases every reader lease a read published.
    pub async fn shutdown(self) {
        let _ = self.shutdown_report().await;
    }

    /// [`RunningServer::shutdown`], reporting what was stopped.
    pub async fn shutdown_report(mut self) -> ShutdownReport {
        let mut report = ShutdownReport::default();
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(true);
        }
        let _ = (&mut self.handle).await;
        let _ = self.maintenance_stop.send(true);
        for h in self.maintenance.drain(..) {
            if h.await.is_ok() {
                report.maintenance_loops_stopped += 1;
            }
        }
        if let Some(h) = self.dirty_worker.take() {
            let _ = h.await;
        }
        if let Some(h) = self.reaper.take() {
            let _ = h.await;
        }
        let _ = self.renewal_stop.send(true);
        if let Some(h) = self.renewal.take() {
            report.lease_renewal_stopped = h.await.is_ok();
        }
        for name in self.state.open_database_names() {
            let Some(lease) = self
                .state
                .peek_database(&name)
                .and_then(|db| db.published_lease().cloned())
            else {
                continue;
            };
            match lease.release().await {
                Ok(()) => report.leases_released += 1,
                Err(e) => {
                    tracing::warn!(db = %name, error = %e, "cannot release the lease");
                }
            }
        }
        report
    }
}

/// Runs the CLI with the process arguments.
///
/// # Errors
///
/// Fails when the subcommand fails.
pub fn run() -> anyhow::Result<std::process::ExitCode> {
    cli::main_with_args(std::env::args_os())
}
