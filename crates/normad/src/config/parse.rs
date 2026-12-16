use std::path::Path;
use std::str::FromStr;

use super::redact::redact_url;
use super::server::ServerConfig;
use super::types::{DbRootConfig, Role, StaticTokenFile};

/// Parses a comma-separated role list such as `query,committer`.
///
/// # Errors
///
/// Returns a message naming the first unknown role, or an error if the list
/// is empty.
pub fn parse_roles(s: &str) -> Result<Vec<Role>, String> {
    let roles: Vec<Role> = s
        .split(',')
        .filter(|p| !p.trim().is_empty())
        .map(Role::from_str)
        .collect::<Result<_, _>>()?;
    if roles.is_empty() {
        return Err("the role list is empty".to_owned());
    }
    Ok(roles)
}

impl StaticTokenFile {
    /// Loads a token file; `.json` files are parsed as JSON, everything else
    /// as TOML.
    ///
    /// # Errors
    ///
    /// Fails when the file cannot be read or parsed.
    pub fn load(path: &Path) -> anyhow::Result<Self> {
        let text = std::fs::read_to_string(path)
            .map_err(|e| anyhow::anyhow!("cannot read token file {}: {e}", path.display()))?;
        if path.extension().is_some_and(|e| e == "json") {
            serde_json::from_str(&text)
                .map_err(|e| anyhow::anyhow!("bad token file {}: {e}", path.display()))
        } else {
            toml::from_str(&text)
                .map_err(|e| anyhow::anyhow!("bad token file {}: {e}", path.display()))
        }
    }
}

impl DbRootConfig {
    /// Checks the root URL: a `file`, `s3`, `s3a`, `http` or `https` URL
    /// naming a directory or bucket.
    ///
    /// # Errors
    ///
    /// Returns a message (with the URL redacted) for a malformed URL, an
    /// in-memory or unsupported scheme, or a URL naming no location.
    pub fn validate(&self) -> Result<(), String> {
        let base = self
            .storage
            .split_once('?')
            .map_or(self.storage.as_str(), |(b, _)| b);
        let Some((scheme, rest)) = base.split_once("://") else {
            return Err(format!(
                "db_root storage {:?} is not a URL",
                redact_url(&self.storage)
            ));
        };
        let scheme = scheme.to_ascii_lowercase();
        if !matches!(scheme.as_str(), "file" | "s3" | "s3a" | "http" | "https") {
            return Err(format!(
                "db_root storage {:?} has unsupported scheme {scheme:?} (expected file, s3, s3a, http or https)",
                redact_url(&self.storage)
            ));
        }
        if rest.trim_matches('/').is_empty() {
            return Err(format!(
                "db_root storage {:?} names no directory or bucket",
                redact_url(&self.storage)
            ));
        }
        Ok(())
    }
}

impl ServerConfig {
    /// Parses a TOML configuration.
    ///
    /// # Errors
    ///
    /// Fails on a TOML syntax error or an unknown field.
    pub fn from_toml(text: &str) -> anyhow::Result<Self> {
        toml::from_str(text).map_err(|e| anyhow::anyhow!("bad configuration: {e}"))
    }

    /// Loads a TOML configuration file.
    ///
    /// # Errors
    ///
    /// Fails when the file cannot be read or parsed.
    pub fn load(path: &Path) -> anyhow::Result<Self> {
        let text = std::fs::read_to_string(path)
            .map_err(|e| anyhow::anyhow!("cannot read {}: {e}", path.display()))?;
        Self::from_toml(&text)
    }

    /// Checks the settings that cannot be checked while parsing.
    ///
    /// # Errors
    ///
    /// Returns a message for an invalid `db_root`.
    pub fn validate(&self) -> Result<(), String> {
        match &self.db_root {
            Some(root) => root.validate(),
            None => Ok(()),
        }
    }
}

/// Validates a database name: 1 to 64 characters of `[A-Za-z0-9_-]`.
///
/// # Errors
///
/// Returns a message describing the problem.
pub fn validate_db_name(name: &str) -> Result<(), String> {
    if name.is_empty() || name.len() > 64 {
        return Err(format!("database name {name:?} must be 1 to 64 characters"));
    }
    if !name
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        return Err(format!(
            "database name {name:?} may contain only letters, digits, '_' and '-'"
        ));
    }
    Ok(())
}
