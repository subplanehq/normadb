//! The `normad` command line: `serve`, `init`, `verify`, `check`, `repair`,
//! `compact` and `gc`.

#![expect(
    clippy::print_stdout,
    reason = "subcommands print their JSON reports on stdout"
)]

use std::ffi::OsString;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use clap::{Parser, Subcommand};
use normadb_maint::{gc_plan, gc_sweep, store_now, verify, VerifyCheck};
use normadb_pack::DomainPack;
use normadb_store::{DatabaseStore, FenceTiming, ObjectStoreClient, WritePermits};
use normadb_types::{DbSettings, SegmentId};
use normadb_write::commit::create_database;
use serde::Serialize;

use crate::config::{parse_roles, AuthConfig, DatabaseConfig, DbRootConfig, ServerConfig};
use crate::state::DbHandle;
use crate::NormadApp;

/// The `NormaDB` server.
#[derive(Debug, Parser)]
#[command(
    name = "normad",
    version,
    about = "The NormaDB server and maintenance tool"
)]
pub struct Cli {
    /// The subcommand.
    #[command(subcommand)]
    pub command: Command,
}

/// A subcommand.
#[derive(Debug, Subcommand)]
pub enum Command {
    /// Serve the HTTP API.
    Serve(ServeArgs),
    /// Create a database at a storage URL with a Domain Pack.
    Init {
        /// Storage URL (`file:///…`, `s3://…`).
        #[arg(long)]
        storage: String,
        /// Path of the Domain Pack TOML.
        #[arg(long)]
        pack: PathBuf,
        /// Database settings as JSON (partial; defaults fill the rest).
        #[arg(long)]
        settings: Option<String>,
    },
    /// Run verification checks (spec 07 §7); exits 1 when any check fails.
    Verify {
        /// Storage URL.
        #[arg(long)]
        storage: String,
        /// Comma-separated checks: chain,files,rebuild,invariants,oracle.
        #[arg(long, value_delimiter = ',')]
        checks: Option<Vec<String>>,
    },
    /// Check kernel and pack invariants (spec 05 §6); exits 1 on a violation.
    Check {
        /// Storage URL.
        #[arg(long)]
        storage: String,
    },
    /// Repair the state patches that `verify` reports: flush the
    /// write-ahead log, then rewrite every state patch that does not hold
    /// from canonical rows in one new commit. Never overwrites a file.
    Repair {
        /// Storage URL.
        #[arg(long)]
        storage: String,
    },
    /// Compact segments.
    Compact {
        /// Storage URL.
        #[arg(long)]
        storage: String,
        /// Compact every live segment into one.
        #[arg(long)]
        all: bool,
        /// Compact these segments (16 hex digits each).
        #[arg(long, value_delimiter = ',')]
        segments: Option<Vec<String>>,
    },
    /// Garbage collection (spec 07 §4).
    Gc {
        /// Storage URL.
        #[arg(long)]
        storage: String,
        /// Write a deletion plan (the default).
        #[arg(long, conflicts_with = "sweep")]
        plan: bool,
        /// Delete the files of plans whose grace has passed.
        #[arg(long)]
        sweep: bool,
        /// With `--sweep`: ignore the grace period.
        #[arg(long, requires = "sweep")]
        force: bool,
    },
}

/// Arguments of `normad serve`.
#[derive(Debug, clap::Args)]
pub struct ServeArgs {
    /// TOML configuration file.
    #[arg(long, env = "NORMAD_CONFIG")]
    pub config: Option<PathBuf>,
    /// Listen address, e.g. `0.0.0.0:8080`.
    #[arg(long)]
    pub listen: Option<std::net::SocketAddr>,
    /// A database `name=storage_url`; repeatable.
    #[arg(long = "db")]
    pub dbs: Vec<String>,
    /// A static token file (TOML or JSON).
    #[arg(long)]
    pub auth_file: Option<PathBuf>,
    /// Comma-separated roles: query,builder,committer,maintainer.
    #[arg(long)]
    pub roles: Option<String>,
    /// Directory for databases created with `POST /v1/databases`.
    #[arg(long)]
    pub data_dir: Option<PathBuf>,
    /// Most database handles kept open at once; idle ones beyond it are
    /// evicted and reopened on demand.
    #[arg(long)]
    pub max_open_databases: Option<usize>,
    /// A storage root (`file:///…` or `s3://…`) whose databases are opened
    /// on demand by name.
    #[arg(long)]
    pub db_root: Option<String>,
    /// Most committers kept running at once; idle ones beyond it are
    /// stopped while their handles stay open.
    #[arg(long)]
    pub max_active_committers: Option<usize>,
}

impl ServeArgs {
    /// The configuration: the file (if any) overridden by flags.
    ///
    /// # Errors
    ///
    /// Fails on an unreadable file or a malformed flag.
    pub fn to_config(&self) -> anyhow::Result<ServerConfig> {
        let mut c = match &self.config {
            Some(p) => ServerConfig::load(p)?,
            None => ServerConfig::default(),
        };
        if let Some(l) = self.listen {
            c.listen = l;
        }
        for spec in &self.dbs {
            let (name, url) = spec
                .split_once('=')
                .ok_or_else(|| anyhow::anyhow!("--db expects name=storage_url, got {spec:?}"))?;
            c.databases
                .insert(name.to_owned(), DatabaseConfig::new(url.to_owned()));
        }
        if let Some(f) = &self.auth_file {
            c.auth = AuthConfig::Static {
                tokens: Vec::new(),
                tokens_file: Some(f.clone()),
            };
        }
        if let Some(r) = &self.roles {
            c.roles = parse_roles(r).map_err(|e| anyhow::anyhow!(e))?;
        }
        if let Some(d) = &self.data_dir {
            c.data_dir = Some(d.clone());
        }
        if let Some(n) = self.max_open_databases {
            c.max_open_databases = Some(n);
        }
        if let Some(url) = &self.db_root {
            match &mut c.db_root {
                Some(root) => root.storage.clone_from(url),
                None => c.db_root = Some(DbRootConfig::new(url.clone())),
            }
        }
        if let Some(n) = self.max_active_committers {
            c.max_active_committers = Some(n);
        }
        c.validate().map_err(|e| anyhow::anyhow!(e))?;
        Ok(c)
    }
}

fn print_json<T: Serialize>(v: &T) -> anyhow::Result<()> {
    println!("{}", serde_json::to_string_pretty(v)?);
    Ok(())
}

/// The database at `storage`, its writes fenced like a server's: the
/// command is a node of its own that follows the fence protocol.
fn open(storage: &str) -> anyhow::Result<Arc<DatabaseStore>> {
    let permits = WritePermits::new(FenceTiming::protocol());
    let client = permits.fence(storage, ObjectStoreClient::from_url(storage)?);
    Ok(Arc::new(DatabaseStore::new(client)))
}

fn init_tracing() {
    let filter = tracing_subscriber::EnvFilter::try_from_env("NORMAD_LOG")
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .try_init();
}

/// Parses `args` and runs the subcommand on a new Tokio runtime.
///
/// # Errors
///
/// Fails when the subcommand fails.
pub fn main_with_args<I, T>(args: I) -> anyhow::Result<ExitCode>
where
    I: IntoIterator<Item = T>,
    T: Into<OsString> + Clone,
{
    let cli = Cli::parse_from(args);
    init_tracing();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    rt.block_on(execute(cli.command))
}

/// Runs one subcommand.
///
/// # Errors
///
/// Fails when the subcommand fails.
pub async fn execute(command: Command) -> anyhow::Result<ExitCode> {
    match command {
        Command::Serve(args) => {
            let config = args.to_config()?;
            let app = NormadApp::new(config).await?;
            app.run_until_shutdown_signal().await?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Init {
            storage,
            pack,
            settings,
        } => {
            let text = std::fs::read_to_string(&pack)
                .map_err(|e| anyhow::anyhow!("cannot read {}: {e}", pack.display()))?;
            let pack = DomainPack::parse(&text)?;
            let settings = match settings {
                None => None,
                Some(s) => {
                    let v: serde_json::Value = serde_json::from_str(&s)?;
                    Some(
                        crate::routes::apply_settings_patch(&DbSettings::default(), &v)
                            .map_err(|e| anyhow::anyhow!("{e}"))?,
                    )
                }
            };
            let store = DatabaseStore::new(ObjectStoreClient::from_url(&storage)?);
            let (m, sha) = create_database(&store, &pack, settings, "normad-init").await?;
            print_json(&serde_json::json!({"db_id": m.db_id, "tx": m.tx,
                "manifest_sha256": sha, "pack": {"id": m.pack.id, "version": m.pack.version,
                "sha256": m.pack.sha256}}))?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Verify { storage, checks } => {
            let checks: Vec<VerifyCheck> = match checks {
                None => VerifyCheck::ALL.to_vec(),
                Some(list) => list
                    .iter()
                    .map(|c| {
                        serde_json::from_value(serde_json::Value::String(c.trim().to_owned()))
                            .map_err(|_| anyhow::anyhow!("unknown check {c:?}"))
                    })
                    .collect::<anyhow::Result<_>>()?,
            };
            let report = verify(&open(&storage)?, &checks).await?;
            print_json(&report)?;
            Ok(if report.passed {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            })
        }
        Command::Check { storage } => {
            let report = verify(&open(&storage)?, &[VerifyCheck::Invariants]).await?;
            print_json(&report)?;
            Ok(if report.passed {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            })
        }
        Command::Repair { storage } => {
            let handle = DbHandle::new(
                "cli",
                Some(storage.clone()),
                open(&storage)?,
                "normad-repair",
            );
            let report = crate::routes::run_patch_repair(&handle)
                .await
                .map_err(|e| anyhow::anyhow!("{e}"))?;
            print_json(&report)?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Compact {
            storage,
            all,
            segments,
        } => {
            let ids: Vec<SegmentId> = segments
                .unwrap_or_default()
                .iter()
                .map(|s| s.parse::<SegmentId>())
                .collect::<Result<_, _>>()?;
            let store = open(&storage)?;
            let handle = DbHandle::new("cli", Some(storage), store, "normad-compact");
            let report = crate::routes::run_compaction(&handle, all, &ids)
                .await
                .map_err(|e| anyhow::anyhow!("{e}"))?;
            print_json(&report)?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Gc {
            storage,
            plan: _,
            sweep,
            force,
        } => {
            let store = open(&storage)?;
            let now = store_now(&store).await?;
            if sweep {
                print_json(&gc_sweep(&store, now, force).await?)?;
            } else {
                print_json(&gc_plan(&store, now).await?)?;
            }
            Ok(ExitCode::SUCCESS)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Role;

    #[test]
    fn parses_subcommands() {
        let c = Cli::parse_from([
            "normad",
            "serve",
            "--listen",
            "127.0.0.1:0",
            "--db",
            "law=memory:///law",
            "--roles",
            "query",
        ]);
        let Command::Serve(a) = c.command else {
            panic!("serve expected")
        };
        let cfg = a.to_config().unwrap();
        assert_eq!(cfg.roles, vec![Role::Query]);
        assert_eq!(cfg.databases["law"].storage, "memory:///law");
        let c = Cli::parse_from([
            "normad",
            "verify",
            "--storage",
            "file:///x",
            "--checks",
            "chain,files",
        ]);
        assert!(matches!(c.command, Command::Verify { checks: Some(ref v), .. } if v.len() == 2));
        let c = Cli::parse_from([
            "normad",
            "serve",
            "--db-root",
            "s3://bucket/tenants",
            "--max-active-committers",
            "16",
        ]);
        let Command::Serve(a) = c.command else {
            panic!("serve expected")
        };
        let cfg = a.to_config().unwrap();
        assert_eq!(
            cfg.db_root.as_ref().map(|r| r.storage.as_str()),
            Some("s3://bucket/tenants")
        );
        assert_eq!(cfg.max_active_committers, Some(16));
        let c = Cli::parse_from(["normad", "serve", "--db-root", "memory:///x"]);
        let Command::Serve(a) = c.command else {
            panic!("serve expected")
        };
        assert!(a.to_config().is_err());
        assert!(
            Cli::try_parse_from(["normad", "gc", "--storage", "x", "--plan", "--sweep"]).is_err()
        );
        let c = Cli::parse_from(["normad", "repair", "--storage", "file:///x"]);
        assert!(matches!(c.command, Command::Repair { ref storage } if storage == "file:///x"));
    }
}
