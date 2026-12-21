use std::borrow::Cow;
use std::fmt;

use super::types::{DatabaseConfig, DbRootConfig, OidcConfig, StaticTokenEntry};

/// Masks the parts of a storage URL that may carry credentials: the
/// userinfo (`user:password@`) and the query string (presigned tokens).
/// Used by every `Debug` impl and log line that shows a storage URL
/// (`obs-no-sensitive-data`).
#[must_use]
pub fn redact_url(url: &str) -> Cow<'_, str> {
    let (base, has_query) = match url.split_once('?') {
        Some((base, _)) => (base, true),
        None => (url, false),
    };
    let after_scheme = base.find("://").map_or(0, |i| i + 3);
    let authority_end = base[after_scheme..]
        .find('/')
        .map_or(base.len(), |i| after_scheme + i);
    let userinfo_end = base[after_scheme..authority_end]
        .rfind('@')
        .map(|i| after_scheme + i);
    if userinfo_end.is_none() && !has_query {
        return Cow::Borrowed(url);
    }
    let mut out = String::with_capacity(url.len());
    match userinfo_end {
        Some(at) => {
            out.push_str(&base[..after_scheme]);
            out.push_str("***");
            out.push_str(&base[at..]);
        }
        None => out.push_str(base),
    }
    if has_query {
        out.push_str("?***");
    }
    Cow::Owned(out)
}

/// Placeholder printed instead of a secret.
const REDACTED: &str = "<redacted>";

/// `Some(<redacted>)` / `None`, for optional secrets in `Debug` output.
fn redact_opt<T>(v: Option<&T>) -> Option<&'static str> {
    v.map(|_| REDACTED)
}

impl fmt::Debug for DatabaseConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DatabaseConfig")
            .field("storage", &redact_url(&self.storage))
            .field("cache_ring_blocks", &self.cache_ring_blocks)
            .field("cache_small_file_limit", &self.cache_small_file_limit)
            .field("ring_dir", &self.ring_dir)
            .field("cache_ram_blocks", &self.cache_ram_blocks)
            .field("cache_resident_bytes", &self.cache_resident_bytes)
            .field("max_cached_commits", &self.max_cached_commits)
            .finish()
    }
}

impl fmt::Debug for StaticTokenEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StaticTokenEntry")
            .field("token", &REDACTED)
            .field("principal", &self.principal)
            .field("principal_class", &self.principal_class)
            .field("labels", &self.labels)
            .field("databases", &self.databases)
            .field("permissions", &self.permissions)
            .field("grants", &self.grants)
            .finish()
    }
}

impl fmt::Debug for OidcConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OidcConfig")
            .field("issuer", &self.issuer)
            .field("audience", &self.audience)
            .field("jwks_json", &redact_opt(self.jwks_json.as_ref()))
            .field("jwks_file", &self.jwks_file)
            .field("hs256_secret", &redact_opt(self.hs256_secret.as_ref()))
            .field("rsa_pem", &redact_opt(self.rsa_pem.as_ref()))
            .field("rsa_pem_file", &self.rsa_pem_file)
            .field("ec_pem", &redact_opt(self.ec_pem.as_ref()))
            .field("ec_pem_file", &self.ec_pem_file)
            .field("principal_claim", &self.principal_claim)
            .field("principal_class_claim", &self.principal_class_claim)
            .field("default_principal_class", &self.default_principal_class)
            .field("labels_claim", &self.labels_claim)
            .field("databases_claim", &self.databases_claim)
            .field("permissions_claim", &self.permissions_claim)
            .field("leeway_secs", &self.leeway_secs)
            .field("grants_claim", &self.grants_claim)
            .field("hs256_kid", &self.hs256_kid)
            .field("rsa_pem_kid", &self.rsa_pem_kid)
            .field("ec_pem_kid", &self.ec_pem_kid)
            .field("key_ceilings", &self.key_ceilings)
            .field("default_ceiling", &self.default_ceiling)
            .finish()
    }
}

impl fmt::Debug for DbRootConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DbRootConfig")
            .field("storage", &redact_url(&self.storage))
            .field("auto_open", &self.auto_open)
            .field("allow_create", &self.allow_create)
            .field("allow_delete", &self.allow_delete)
            .field("negative_cache_secs", &self.negative_cache_secs)
            .finish()
    }
}
