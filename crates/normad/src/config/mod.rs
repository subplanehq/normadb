//! Server configuration (spec 08 §2, §3): listen address, roles, databases
//! and the token verifier. Loadable from a TOML file and overridable from
//! the command line.

mod parse;
mod redact;
mod server;
#[cfg(test)]
mod tests;
mod types;

pub use parse::{parse_roles, validate_db_name};
pub use redact::redact_url;
pub use server::{MaintenanceConfig, ServerConfig, DEFAULT_MAINTENANCE_CONCURRENCY};
pub use types::{
    AuthConfig, CeilingEntry, DatabaseConfig, DbRootConfig, MetricsDbLabelMode, OidcConfig, Role,
    StaticGrantEntry, StaticTokenEntry, StaticTokenFile,
};
