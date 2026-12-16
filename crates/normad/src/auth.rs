//! Bearer-token verification (spec 08 §3): a static token map or OIDC JWTs
//! verified with locally configured keys.

#[expect(
    clippy::disallowed_types,
    reason = "O(1) token lookup by SHA-256; iteration order never affects output"
)]
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::Path;
use std::str::FromStr;

use axum::http::HeaderMap;
use jsonwebtoken::jwk::{AlgorithmParameters, JwkSet};
use jsonwebtoken::{Algorithm, DecodingKey, Validation};
use normadb_types::{
    validate_database_pattern, DatabaseGrant, ErrorCode, Identity, NormaError, Permission, Sha256,
    PUBLIC_LABEL,
};
use serde::de::IntoDeserializer as _;
use serde::Deserialize as _;
use serde_json::Value;

use crate::config::{
    AuthConfig, CeilingEntry, OidcConfig, StaticGrantEntry, StaticTokenEntry, StaticTokenFile,
};

/// The wildcard database grant.
pub const ANY_DATABASE: &str = "*";

/// Verifies bearer tokens and produces identities.
///
/// Its `Debug` output shows neither tokens nor their hashes, only how many
/// are configured (`obs-no-sensitive-data`).
#[expect(
    clippy::disallowed_types,
    reason = "O(1) token lookup by SHA-256; iteration order never affects output"
)]
pub enum Verifier {
    /// Tokens looked up by their SHA-256.
    Static(HashMap<Sha256, Identity>),
    /// JWTs verified against configured keys.
    Oidc(Box<OidcVerifier>),
}

impl std::fmt::Debug for Verifier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Static(map) => f
                .debug_struct("Verifier::Static")
                .field("tokens", &map.len())
                .finish(),
            Self::Oidc(v) => f.debug_tuple("Verifier::Oidc").field(v).finish(),
        }
    }
}

#[cold]
#[inline(never)]
fn unauthenticated(message: impl Into<String>) -> NormaError {
    NormaError::new(ErrorCode::Unauthenticated, message)
}

impl Verifier {
    /// Builds the verifier of `config`.
    ///
    /// # Errors
    ///
    /// Fails on an unreadable token or key file, an invalid key or an
    /// invalid identity in the static map.
    pub fn from_config(config: &AuthConfig) -> anyhow::Result<Self> {
        match config {
            AuthConfig::Static {
                tokens,
                tokens_file,
            } => {
                let mut all: Vec<StaticTokenEntry> = tokens.clone();
                if let Some(path) = tokens_file {
                    all.extend(StaticTokenFile::load(path)?.tokens);
                }
                Self::from_static_entries(&all)
            }
            AuthConfig::Oidc(o) => Ok(Self::Oidc(Box::new(OidcVerifier::new(o)?))),
        }
    }

    /// A static verifier over `entries`.
    ///
    /// # Errors
    ///
    /// Fails on a duplicate token, an invalid label, or an invalid or
    /// duplicate grant pattern.
    #[expect(
        clippy::disallowed_types,
        reason = "O(1) token lookup by SHA-256; iteration order never affects output"
    )]
    pub fn from_static_entries(entries: &[StaticTokenEntry]) -> anyhow::Result<Self> {
        let mut map = HashMap::with_capacity(entries.len());
        for e in entries {
            let grants = e
                .grants
                .iter()
                .map(static_grant)
                .collect::<Result<Vec<_>, _>>()
                .map_err(|err| anyhow::anyhow!("token of {}: {err}", e.principal))?;
            let id = Identity::new(
                e.principal.clone(),
                e.principal_class.clone(),
                e.labels.iter().cloned(),
                e.databases.iter().cloned(),
                e.permissions.iter().copied(),
            )
            .and_then(|id| id.with_grants(grants))
            .map_err(|err| anyhow::anyhow!("token of {}: {err}", e.principal))?;
            if map.insert(Sha256::digest(e.token.as_bytes()), id).is_some() {
                anyhow::bail!("duplicate token (principal {})", e.principal);
            }
        }
        Ok(Self::Static(map))
    }

    /// Verifies a raw token.
    ///
    /// # Errors
    ///
    /// `unauthenticated` when the token is unknown or invalid.
    pub fn verify_token(&self, token: &str) -> Result<Identity, NormaError> {
        match self {
            Self::Static(map) => map
                .get(&Sha256::digest(token.as_bytes()))
                .cloned()
                .ok_or_else(|| unauthenticated("invalid token")),
            Self::Oidc(v) => v.verify(token),
        }
    }

    /// Extracts and verifies `Authorization: Bearer <token>`.
    ///
    /// # Errors
    ///
    /// `unauthenticated` when the header is missing, malformed or the token
    /// is invalid.
    pub fn verify_headers(&self, headers: &HeaderMap) -> Result<Identity, NormaError> {
        let value = headers
            .get(axum::http::header::AUTHORIZATION)
            .ok_or_else(|| unauthenticated("missing Authorization header"))?
            .to_str()
            .map_err(|_| unauthenticated("malformed Authorization header"))?;
        let (scheme, token) = value
            .split_once(' ')
            .ok_or_else(|| unauthenticated("expected a Bearer token"))?;
        let token = token.trim();
        if !scheme.eq_ignore_ascii_case("bearer") || token.is_empty() {
            return Err(unauthenticated("expected a Bearer token"));
        }
        self.verify_token(token)
    }
}

/// The scoped grant of a static token entry.
fn static_grant(g: &StaticGrantEntry) -> Result<DatabaseGrant, NormaError> {
    let grant = DatabaseGrant::new(g.pattern.clone(), g.permissions.iter().copied())?;
    match &g.labels {
        Some(labels) => grant.with_labels(labels.iter().cloned()),
        None => Ok(grant),
    }
}

/// True when `identity` may use database `db`: a flat grant naming it or
/// `"*"`, or a per-database grant whose pattern matches it.
#[must_use]
#[inline]
pub fn may_use_database(identity: &Identity, db: &str) -> bool {
    identity.may_access_database(db)
}

struct KeyEntry {
    kid: Option<String>,
    key: DecodingKey,
    algorithms: Vec<Algorithm>,
    ceiling: Option<Vec<CompiledEntry>>,
}

impl KeyEntry {
    fn new(kid: Option<String>, key: DecodingKey, algorithms: Vec<Algorithm>) -> Self {
        Self {
            kid,
            key,
            algorithms,
            ceiling: None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DbPattern<S> {
    Any,
    Exact(S),
    Prefix(S),
}

impl<'a> DbPattern<&'a str> {
    #[inline]
    fn of_valid(pattern: &'a str) -> Self {
        if pattern == ANY_DATABASE {
            return Self::Any;
        }
        match pattern.strip_suffix('*') {
            Some(prefix) => Self::Prefix(prefix),
            None => Self::Exact(pattern),
        }
    }
}

impl DbPattern<String> {
    fn compile(pattern: &str) -> Result<Self, NormaError> {
        validate_database_pattern(pattern)?;
        Ok(match DbPattern::of_valid(pattern) {
            DbPattern::Any => Self::Any,
            DbPattern::Exact(name) => Self::Exact(name.to_owned()),
            DbPattern::Prefix(prefix) => Self::Prefix(prefix.to_owned()),
        })
    }

    #[inline]
    fn covers(&self, pattern: DbPattern<&str>) -> bool {
        match (pattern, self) {
            (_, Self::Any) => true,
            (DbPattern::Exact(name), Self::Exact(bound)) => name == bound,
            (DbPattern::Exact(p) | DbPattern::Prefix(p), Self::Prefix(bound)) => {
                p.starts_with(bound.as_str())
            }
            (DbPattern::Any, _) | (DbPattern::Prefix(_), Self::Exact(_)) => false,
        }
    }
}

#[inline]
const fn permission_bit(p: Permission) -> u8 {
    match p {
        Permission::Read => 1,
        Permission::Write => 1 << 1,
        Permission::Review => 1 << 2,
        Permission::Admin => 1 << 3,
        Permission::Erase => 1 << 4,
        Permission::Audit => 1 << 5,
    }
}

#[inline]
fn permission_mask<'a>(permissions: impl IntoIterator<Item = &'a Permission>) -> u8 {
    permissions
        .into_iter()
        .fold(0, |mask, p| mask | permission_bit(*p))
}

#[inline]
fn is_label_prefix(prefix: &str) -> bool {
    prefix.is_empty() || prefix.find(':').is_some_and(|i| i > 0)
}

/// One ceiling entry, checked and compiled at start-up.
#[derive(Clone, Debug)]
struct CompiledEntry {
    databases: Vec<DbPattern<String>>,
    permissions: u8,
    label_prefixes: Vec<String>,
    principal_classes: Vec<String>,
}

impl CompiledEntry {
    fn compile(entry: &CeilingEntry) -> anyhow::Result<Self> {
        let databases = entry
            .databases
            .iter()
            .map(|p| DbPattern::compile(p).map_err(|e| anyhow::anyhow!("{}", e.message())))
            .collect::<anyhow::Result<_>>()?;
        if let Some(bad) = entry.label_prefixes.iter().find(|p| !is_label_prefix(p)) {
            anyhow::bail!("label prefix {bad:?} must be \"\" or start with \"namespace:\"");
        }
        Ok(Self {
            databases,
            permissions: permission_mask(&entry.permissions),
            label_prefixes: entry.label_prefixes.clone(),
            principal_classes: entry.principal_classes.clone(),
        })
    }

    #[inline]
    fn admits_label(&self, label: &str) -> bool {
        label == PUBLIC_LABEL
            || self
                .label_prefixes
                .iter()
                .any(|p| label.starts_with(p.as_str()))
    }

    fn admits<'a>(
        &self,
        class: &str,
        permissions: u8,
        labels: &BTreeSet<String>,
        mut databases: impl Iterator<Item = DbPattern<&'a str>>,
    ) -> bool {
        permissions & !self.permissions == 0
            && self.principal_classes.iter().any(|c| c == class)
            && labels.iter().all(|l| self.admits_label(l))
            && databases.all(|d| self.databases.iter().any(|c| c.covers(d)))
    }
}

/// What `identity` claims beyond the ceiling `entries`, or `None` when its
/// flat claims, taken as one grant, and each of its grants fit within a
/// single entry. A grant without labels of its own carries the flat labels.
fn ceiling_excess(entries: &[CompiledEntry], identity: &Identity) -> Option<String> {
    if let Some(bad) = identity
        .databases
        .iter()
        .find(|d| validate_database_pattern(d).is_err())
    {
        return Some(format!("invalid database {bad:?}"));
    }
    let class = identity.principal_class.as_str();
    let flat = permission_mask(&identity.permissions);
    let flat_dbs = || identity.databases.iter().map(|d| DbPattern::of_valid(d));
    if !entries
        .iter()
        .any(|e| e.admits(class, flat, &identity.labels, flat_dbs()))
    {
        return Some("the flat databases, permissions and labels".to_owned());
    }
    for g in identity.grants() {
        let pattern = DbPattern::of_valid(g.pattern());
        let permissions = permission_mask(g.permissions());
        let labels = g.labels().unwrap_or(&identity.labels);
        let fits =
            |e: &CompiledEntry| e.admits(class, permissions, labels, std::iter::once(pattern));
        if !entries.iter().any(fits) {
            return Some(format!("grant {:?}", g.pattern()));
        }
    }
    None
}

fn compile_ceiling(name: &str, entries: &[CeilingEntry]) -> anyhow::Result<Vec<CompiledEntry>> {
    entries
        .iter()
        .enumerate()
        .map(|(i, e)| {
            CompiledEntry::compile(e).map_err(|err| anyhow::anyhow!("{name}[{i}]: {err}"))
        })
        .collect()
}

/// Checks key IDs and attaches each key's compiled grant ceiling: several
/// keys must each have a distinct `kid`, and every `key_ceilings` entry
/// must name one.
fn assign_ceilings(keys: &mut [KeyEntry], config: &OidcConfig) -> anyhow::Result<()> {
    if keys.len() > 1 && keys.iter().any(|k| k.kid.is_none()) {
        anyhow::bail!(
            "OIDC has {} keys, so each needs a kid (hs256_kid, rsa_pem_kid, ec_pem_kid or the JWK kid)",
            keys.len()
        );
    }
    let mut kids: BTreeSet<&str> = BTreeSet::new();
    for kid in keys.iter().filter_map(|k| k.kid.as_deref()) {
        if !kids.insert(kid) {
            anyhow::bail!("duplicate OIDC key id {kid:?}");
        }
    }
    if let Some(kid) = config
        .key_ceilings
        .keys()
        .find(|kid| !kids.contains(kid.as_str()))
    {
        anyhow::bail!("key_ceilings names key id {kid:?}, which no configured key has");
    }
    let mut ceilings = BTreeMap::new();
    for (kid, entries) in &config.key_ceilings {
        ceilings.insert(
            kid.as_str(),
            compile_ceiling(&format!("key_ceilings.{kid}"), entries)?,
        );
    }
    let default = config
        .default_ceiling
        .as_deref()
        .map(|entries| compile_ceiling("default_ceiling", entries))
        .transpose()?;
    for k in keys.iter_mut() {
        k.ceiling = k
            .kid
            .as_deref()
            .and_then(|kid| ceilings.get(kid))
            .or(default.as_ref())
            .cloned();
        if k.ceiling.is_none() {
            tracing::warn!(
                kid = ?k.kid,
                "OIDC key has no grant ceiling: tokens it signs may claim any database, permission, label or principal class"
            );
        }
    }
    Ok(())
}

/// An OIDC JWT verifier. Its `Debug` output shows the issuer and the key
/// count only.
pub struct OidcVerifier {
    config: OidcConfig,
    keys: Vec<KeyEntry>,
}

impl std::fmt::Debug for OidcVerifier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OidcVerifier")
            .field("issuer", &self.config.issuer)
            .field("keys", &self.keys.len())
            .finish_non_exhaustive()
    }
}

const RSA_ALGS: [Algorithm; 6] = [
    Algorithm::RS256,
    Algorithm::RS384,
    Algorithm::RS512,
    Algorithm::PS256,
    Algorithm::PS384,
    Algorithm::PS512,
];

/// Inline key material, else the contents of `file`, else `None`.
fn read_opt(inline: Option<&str>, file: Option<&Path>) -> anyhow::Result<Option<String>> {
    if let Some(s) = inline {
        return Ok(Some(s.to_owned()));
    }
    file.map(|p| {
        std::fs::read_to_string(p)
            .map_err(|e| anyhow::anyhow!("cannot read key file {}: {e}", p.display()))
    })
    .transpose()
}

impl OidcVerifier {
    /// Loads every configured key.
    ///
    /// # Errors
    ///
    /// Fails when no key is configured or a key cannot be parsed.
    pub fn new(config: &OidcConfig) -> anyhow::Result<Self> {
        let mut keys = Vec::with_capacity(4);
        if let Some(secret) = &config.hs256_secret {
            keys.push(KeyEntry::new(
                config.hs256_kid.clone(),
                DecodingKey::from_secret(secret.as_bytes()),
                vec![Algorithm::HS256],
            ));
        }
        if let Some(pem) = read_opt(config.rsa_pem.as_deref(), config.rsa_pem_file.as_deref())? {
            keys.push(KeyEntry::new(
                config.rsa_pem_kid.clone(),
                DecodingKey::from_rsa_pem(pem.as_bytes())
                    .map_err(|e| anyhow::anyhow!("bad RSA public key: {e}"))?,
                RSA_ALGS.to_vec(),
            ));
        }
        if let Some(pem) = read_opt(config.ec_pem.as_deref(), config.ec_pem_file.as_deref())? {
            keys.push(KeyEntry::new(
                config.ec_pem_kid.clone(),
                DecodingKey::from_ec_pem(pem.as_bytes())
                    .map_err(|e| anyhow::anyhow!("bad EC public key: {e}"))?,
                vec![Algorithm::ES256, Algorithm::ES384],
            ));
        }
        if let Some(jwks) = read_opt(config.jwks_json.as_deref(), config.jwks_file.as_deref())? {
            let set: JwkSet =
                serde_json::from_str(&jwks).map_err(|e| anyhow::anyhow!("bad JWKS: {e}"))?;
            keys.reserve(set.keys.len());
            for jwk in &set.keys {
                let key =
                    DecodingKey::from_jwk(jwk).map_err(|e| anyhow::anyhow!("bad JWK: {e}"))?;
                let declared = jwk
                    .common
                    .key_algorithm
                    .and_then(|ka| Algorithm::from_str(&format!("{ka:?}")).ok());
                let algorithms = match (declared, &jwk.algorithm) {
                    (Some(a), _) => vec![a],
                    (None, AlgorithmParameters::RSA(_)) => RSA_ALGS.to_vec(),
                    (None, AlgorithmParameters::EllipticCurve(_)) => {
                        vec![Algorithm::ES256, Algorithm::ES384]
                    }
                    (None, AlgorithmParameters::OctetKeyPair(_)) => vec![Algorithm::EdDSA],
                    (None, AlgorithmParameters::OctetKey(_)) => {
                        vec![Algorithm::HS256, Algorithm::HS384, Algorithm::HS512]
                    }
                };
                keys.push(KeyEntry::new(jwk.common.key_id.clone(), key, algorithms));
            }
        }
        if keys.is_empty() {
            anyhow::bail!(
                "OIDC needs at least one key: jwks_json, jwks_file, hs256_secret, rsa_pem(_file) or ec_pem(_file)"
            );
        }
        assign_ceilings(&mut keys, config)?;
        Ok(Self {
            config: config.clone(),
            keys,
        })
    }

    /// Verifies a JWT and maps its claims to an identity.
    ///
    /// # Errors
    ///
    /// `unauthenticated` on a bad signature, issuer, audience, expiry, a
    /// missing principal claim, a missing `kid` header when several keys are
    /// configured, a `kid` no key has, or claims beyond the signing key's
    /// grant ceiling.
    pub fn verify(&self, token: &str) -> Result<Identity, NormaError> {
        let header = jsonwebtoken::decode_header(token)
            .map_err(|e| unauthenticated(format!("bad JWT: {e}")))?;
        let kid = header.kid.as_deref();
        if kid.is_none() && self.keys.len() > 1 {
            return Err(unauthenticated(
                "JWT lacks a kid header, which is required when several keys are configured",
            ));
        }
        let kid_matches = |k: &&KeyEntry| match (kid, k.kid.as_deref()) {
            (Some(want), Some(have)) => want == have,
            _ => true,
        };
        if !self.keys.iter().any(|k| kid_matches(&k)) {
            tracing::warn!(kid = ?kid, "JWT kid matches no configured OIDC key");
            return Err(unauthenticated("JWT kid matches no configured key"));
        }
        let mut candidates = self
            .keys
            .iter()
            .filter(kid_matches)
            .filter(|k| k.algorithms.contains(&header.alg))
            .peekable();
        if candidates.peek().is_none() {
            return Err(unauthenticated(format!(
                "no configured key accepts JWT algorithm {:?}",
                header.alg
            )));
        }
        let mut validation = Validation::new(header.alg);
        validation.set_issuer(&[self.config.issuer.as_str()]);
        validation.set_audience(&self.config.audience);
        validation.leeway = self.config.leeway_secs;
        let mut last = None;
        for k in candidates {
            match jsonwebtoken::decode::<Value>(token, &k.key, &validation) {
                Ok(data) => return self.identity_within_ceiling(k, &data.claims),
                Err(e) => last = Some(e),
            }
        }
        Err(unauthenticated(match last {
            Some(e) => format!("JWT rejected: {e}"),
            None => "JWT rejected: no key".to_owned(),
        }))
    }

    fn identity_within_ceiling(
        &self,
        key: &KeyEntry,
        claims: &Value,
    ) -> Result<Identity, NormaError> {
        let identity = self.identity_of(claims)?;
        let excess = key
            .ceiling
            .as_ref()
            .and_then(|c| ceiling_excess(c, &identity));
        match excess {
            None => Ok(identity),
            Some(excess) => {
                tracing::warn!(
                    kid = ?key.kid,
                    principal = %identity.principal,
                    principal_class = %identity.principal_class,
                    excess = %excess,
                    "JWT claims exceed the grant ceiling of its signing key"
                );
                Err(unauthenticated(
                    "JWT claims exceed the grant ceiling of its signing key",
                ))
            }
        }
    }

    fn identity_of(&self, claims: &Value) -> Result<Identity, NormaError> {
        let c = &self.config;
        let principal = claims
            .get(&c.principal_claim)
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                unauthenticated(format!("JWT lacks the {:?} claim", c.principal_claim))
            })?;
        let class = claims
            .get(&c.principal_class_claim)
            .and_then(Value::as_str)
            .unwrap_or(&c.default_principal_class);
        let labels = string_list(claims.get(&c.labels_claim));
        let databases = string_list(claims.get(&c.databases_claim));
        let permissions = parse_permissions(&string_list(claims.get(&c.permissions_claim)));
        let grants = match &c.grants_claim {
            Some(claim) => grants_of_claim(claims.get(claim))
                .map_err(|e| unauthenticated(format!("JWT grants: {}", e.message())))?,
            None => Vec::new(),
        };
        Identity::new(principal, class, labels, databases, permissions)
            .and_then(|id| id.with_grants(grants))
            .map_err(|e| unauthenticated(format!("JWT identity: {}", e.message())))
    }
}

/// The known permissions among `names`; unknown names are ignored.
fn parse_permissions(names: &[String]) -> Vec<Permission> {
    let mut permissions = Vec::with_capacity(names.len());
    for p in names {
        let de: serde::de::value::StrDeserializer<'_, serde::de::value::Error> =
            p.as_str().into_deserializer();
        match Permission::deserialize(de) {
            Ok(perm) => permissions.push(perm),
            Err(_) => tracing::debug!(permission = %p, "ignoring unknown permission claim"),
        }
    }
    permissions
}

/// Permissions and optional labels of one grant pattern, merged across
/// claim entries.
type MergedGrant = (BTreeSet<Permission>, Option<BTreeSet<String>>);

fn merge_grant(
    merged: &mut BTreeMap<String, MergedGrant>,
    pattern: &str,
    permissions: Vec<Permission>,
    labels: Option<Vec<String>>,
) {
    let slot = merged.entry(pattern.to_owned()).or_default();
    slot.0.extend(permissions);
    if let Some(labels) = labels {
        slot.1.get_or_insert_with(BTreeSet::new).extend(labels);
    }
}

/// The per-database grants of a grants claim: an array of
/// `{"pattern" | "db", "permissions", "labels"?}` objects, or a map from
/// pattern to a permission list (or to `{"permissions", "labels"?}`).
/// Entries naming the same pattern are merged.
///
/// # Errors
///
/// `invalid_request` for an invalid pattern or label.
fn grants_of_claim(v: Option<&Value>) -> Result<Vec<DatabaseGrant>, NormaError> {
    let mut merged: BTreeMap<String, MergedGrant> = BTreeMap::new();
    match v {
        Some(Value::Array(items)) => {
            for item in items {
                let Some(o) = item.as_object() else {
                    tracing::debug!("ignoring a grants claim entry that is not an object");
                    continue;
                };
                let Some(pattern) = o
                    .get("pattern")
                    .or_else(|| o.get("db"))
                    .and_then(Value::as_str)
                else {
                    tracing::debug!("ignoring a grants claim entry without a pattern");
                    continue;
                };
                let permissions = parse_permissions(&string_list(o.get("permissions")));
                let labels = o.get("labels").map(|l| string_list(Some(l)));
                merge_grant(&mut merged, pattern, permissions, labels);
            }
        }
        Some(Value::Object(map)) => {
            for (pattern, value) in map {
                let (permissions, labels) = match value {
                    Value::Object(o) => (
                        parse_permissions(&string_list(o.get("permissions"))),
                        o.get("labels").map(|l| string_list(Some(l))),
                    ),
                    other => (parse_permissions(&string_list(Some(other))), None),
                };
                merge_grant(&mut merged, pattern, permissions, labels);
            }
        }
        _ => {}
    }
    merged
        .into_iter()
        .map(|(pattern, (permissions, labels))| {
            let grant = DatabaseGrant::new(pattern, permissions)?;
            match labels {
                Some(labels) => grant.with_labels(labels),
                None => Ok(grant),
            }
        })
        .collect()
}

/// A claim holding an array of strings or a space-separated string.
fn string_list(v: Option<&Value>) -> Vec<String> {
    match v {
        Some(Value::Array(a)) => a
            .iter()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect(),
        Some(Value::String(s)) => s.split_whitespace().map(str::to_owned).collect(),
        _ => Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use jsonwebtoken::{encode, EncodingKey, Header};
    use serde_json::json;

    #[expect(clippy::disallowed_methods, reason = "HTTP edge JWT expiration check")]
    fn now() -> i64 {
        chrono::Utc::now().timestamp()
    }

    #[test]
    fn static_tokens() {
        let v = Verifier::from_static_entries(&[StaticTokenEntry {
            token: "secret".into(),
            principal: "alice".into(),
            principal_class: "human".into(),
            labels: vec!["group:a".into()],
            databases: vec!["*".into()],
            permissions: vec![Permission::Read],
            grants: Vec::new(),
        }])
        .unwrap();
        let id = v.verify_token("secret").unwrap();
        assert!(id.labels.contains("public"));
        assert!(may_use_database(&id, "anything"));
        assert_eq!(
            v.verify_token("nope").unwrap_err().code(),
            ErrorCode::Unauthenticated
        );
        let mut h = HeaderMap::new();
        assert!(v.verify_headers(&h).is_err());
        h.insert("authorization", "Basic xyz".parse().unwrap());
        assert!(v.verify_headers(&h).is_err());
        h.insert("authorization", "Bearer secret".parse().unwrap());
        assert_eq!(v.verify_headers(&h).unwrap().principal, "alice");
    }

    #[test]
    fn oidc_hs256() {
        let cfg = OidcConfig::hs256("https://idp", "normad", "k");
        let v = OidcVerifier::new(&cfg).unwrap();
        let claims = json!({"iss": "https://idp", "aud": "normad", "sub": "bob",
            "exp": now() + 600, "labels": "group:x group:y", "databases": ["law"],
            "permissions": ["read", "bogus", "audit"]});
        let t = encode(&Header::default(), &claims, &EncodingKey::from_secret(b"k")).unwrap();
        let id = v.verify(&t).unwrap();
        assert_eq!(id.principal, "bob");
        assert_eq!(id.principal_class, "human");
        assert_eq!(id.labels.len(), 3);
        assert_eq!(id.permissions.len(), 2);
        let bad = encode(&Header::default(), &claims, &EncodingKey::from_secret(b"x")).unwrap();
        assert!(v.verify(&bad).is_err());
        let mut c2 = claims.clone();
        c2["aud"] = json!("other");
        let t2 = encode(&Header::default(), &c2, &EncodingKey::from_secret(b"k")).unwrap();
        assert!(v.verify(&t2).is_err());
        let mut c3 = claims;
        c3["exp"] = json!(now() - 3600);
        let t3 = encode(&Header::default(), &c3, &EncodingKey::from_secret(b"k")).unwrap();
        assert!(v.verify(&t3).is_err());
    }

    #[test]
    fn static_scoped_grants() {
        let v = Verifier::from_static_entries(&[StaticTokenEntry {
            token: "acme".into(),
            principal: "acme".into(),
            principal_class: "human".into(),
            labels: vec!["group:flat".into()],
            databases: vec!["public-law".into()],
            permissions: vec![Permission::Read],
            grants: vec![StaticGrantEntry {
                pattern: "tenant-acme-*".into(),
                permissions: vec![Permission::Read, Permission::Write, Permission::Erase],
                labels: Some(vec!["group:acme".into()]),
            }],
        }])
        .unwrap();
        let id = v.verify_token("acme").unwrap();
        assert!(may_use_database(&id, "public-law"));
        assert!(may_use_database(&id, "tenant-acme-1"));
        assert!(!may_use_database(&id, "tenant-globex"));
        assert!(!id
            .permissions_for("public-law")
            .contains(&Permission::Write));
        assert!(id
            .permissions_for("tenant-acme-1")
            .contains(&Permission::Erase));
        assert!(id
            .labels_for("tenant-acme-1")
            .unwrap()
            .contains("group:acme"));
        assert!(!id
            .labels_for("tenant-acme-1")
            .unwrap()
            .contains("group:flat"));
        assert!(id.labels_for("public-law").unwrap().contains("group:flat"));
        let dup = StaticGrantEntry {
            pattern: "x".into(),
            permissions: vec![Permission::Read],
            labels: None,
        };
        assert!(Verifier::from_static_entries(&[StaticTokenEntry {
            token: "d".into(),
            principal: "d".into(),
            principal_class: "human".into(),
            labels: Vec::new(),
            databases: Vec::new(),
            permissions: Vec::new(),
            grants: vec![dup.clone(), dup],
        }])
        .is_err());
    }

    #[test]
    fn oidc_grants_claim() {
        let mut cfg = OidcConfig::hs256("https://idp", "normad", "k");
        cfg.grants_claim = Some("grants".to_owned());
        let v = OidcVerifier::new(&cfg).unwrap();
        let sign = |claims: &Value| {
            encode(&Header::default(), claims, &EncodingKey::from_secret(b"k")).unwrap()
        };
        let as_array = json!({"iss": "https://idp", "aud": "normad", "sub": "acme",
        "exp": now() + 600,
        "grants": [
            {"pattern": "public-law", "permissions": ["read"]},
            {"db": "tenant-acme-*", "permissions": "read write", "labels": ["group:acme"]},
            {"pattern": "tenant-acme-*", "permissions": ["erase", "bogus"]}
        ]});
        let id = v.verify(&sign(&as_array)).unwrap();
        assert!(id.databases.is_empty());
        assert!(may_use_database(&id, "public-law"));
        assert!(!may_use_database(&id, "tenant-globex"));
        assert_eq!(
            id.permissions_for("tenant-acme-7"),
            BTreeSet::from([Permission::Read, Permission::Write, Permission::Erase])
        );
        assert_eq!(
            id.permissions_for("public-law"),
            BTreeSet::from([Permission::Read])
        );
        assert!(id
            .labels_for("tenant-acme-7")
            .unwrap()
            .contains("group:acme"));

        let as_map = json!({"iss": "https://idp", "aud": "normad", "sub": "acme",
            "exp": now() + 600,
            "grants": {"public-law": ["read"], "tenant-acme-*": {"permissions": ["write"]}}});
        let id = v.verify(&sign(&as_map)).unwrap();
        assert_eq!(id.grants().len(), 2);
        assert!(id
            .permissions_for("tenant-acme-1")
            .contains(&Permission::Write));

        let bad = json!({"iss": "https://idp", "aud": "normad", "sub": "acme",
            "exp": now() + 600, "grants": [{"pattern": "a/b", "permissions": ["read"]}]});
        assert_eq!(
            v.verify(&sign(&bad)).unwrap_err().code(),
            ErrorCode::Unauthenticated
        );
    }

    /// `obs-no-sensitive-data`: verifier `Debug` output and rejection
    /// messages never contain the token, its hash or the HMAC secret.
    #[test]
    fn debug_and_errors_never_print_secrets() {
        let token = "static-bearer-secret";
        let v = Verifier::from_static_entries(&[StaticTokenEntry {
            token: token.into(),
            principal: "alice".into(),
            principal_class: "human".into(),
            labels: Vec::new(),
            databases: vec!["*".into()],
            permissions: vec![Permission::Read],
            grants: Vec::new(),
        }])
        .unwrap();
        let hash = Sha256::digest(token.as_bytes()).to_string();
        let dbg = format!("{v:?} {v:#?}");
        assert!(!dbg.contains(token) && !dbg.contains(&hash), "{dbg}");
        let err = v.verify_token("wrong-bearer-secret").unwrap_err();
        assert!(!err.message().contains("wrong-bearer-secret"));

        let v = Verifier::from_config(&AuthConfig::Oidc(Box::new(OidcConfig::hs256(
            "https://idp",
            "normad",
            "hmac-secret-value",
        ))))
        .unwrap();
        let dbg = format!("{v:?} {v:#?}");
        assert!(!dbg.contains("hmac-secret-value"), "{dbg}");
        let jwt = encode(
            &Header::default(),
            &json!({"iss": "https://idp", "aud": "other", "sub": "bob", "exp": now() + 600}),
            &EncodingKey::from_secret(b"hmac-secret-value"),
        )
        .unwrap();
        let err = v.verify_token(&jwt).unwrap_err();
        assert!(!err.message().contains(&jwt), "{}", err.message());
    }

    fn within(pattern: &str, ceiling: &str) -> bool {
        validate_database_pattern(pattern).is_ok()
            && DbPattern::compile(ceiling).is_ok_and(|c| c.covers(DbPattern::of_valid(pattern)))
    }

    #[test]
    fn pattern_within_ceiling() {
        let inside = [
            ("law", "*"),
            ("*", "*"),
            ("tenant-*", "*"),
            ("law", "law"),
            ("tenant-acme-1", "tenant-acme-*"),
            ("tenant-acme-", "tenant-acme-*"),
            ("tenant-acme-*", "tenant-acme-*"),
            ("tenant-acme-eu-*", "tenant-acme-*"),
            ("tenant-acme-eu-*", "tenant-*"),
        ];
        for (pattern, ceiling) in inside {
            assert!(within(pattern, ceiling), "{pattern} within {ceiling}");
        }
        let outside = [
            ("*", "tenant-*"),
            ("*", "law"),
            ("tenant-*", "tenant-acme-*"),
            ("tenant-*", "tenant-"),
            ("tenant-acme-*", "tenant-acme-1"),
            ("tenant-acme", "tenant-acme-*"),
            ("tenant-globex-1", "tenant-acme-*"),
            ("Law", "law"),
            ("law2", "law"),
            ("la", "law"),
            ("a/b", "*"),
            ("", "*"),
            ("**", "*"),
            ("law", ""),
            ("law", "l*w"),
            ("law", "a/b*"),
        ];
        for (pattern, ceiling) in outside {
            assert!(!within(pattern, ceiling), "{pattern} not within {ceiling}");
        }
    }

    fn entry(
        dbs: &[&str],
        perms: &[Permission],
        labels: &[&str],
        classes: &[&str],
    ) -> CeilingEntry {
        let owned = |v: &[&str]| v.iter().map(|s| (*s).to_owned()).collect();
        CeilingEntry {
            databases: owned(dbs),
            permissions: perms.to_vec(),
            label_prefixes: owned(labels),
            principal_classes: owned(classes),
        }
    }

    fn compiled(entries: &[CeilingEntry]) -> Vec<CompiledEntry> {
        compile_ceiling("test", entries).unwrap()
    }

    fn grant(pattern: &str, perms: &[Permission], labels: Option<&[&str]>) -> DatabaseGrant {
        let g = DatabaseGrant::new(pattern, perms.iter().copied()).unwrap();
        match labels {
            Some(l) => g.with_labels(l.iter().copied()).unwrap(),
            None => g,
        }
    }

    fn ident(
        class: &str,
        labels: &[&str],
        dbs: &[&str],
        perms: &[Permission],
        grants: Vec<DatabaseGrant>,
    ) -> Identity {
        Identity::new(
            "p",
            class,
            labels.iter().copied(),
            dbs.iter().copied(),
            perms.iter().copied(),
        )
        .unwrap()
        .with_grants(grants)
        .unwrap()
    }

    #[test]
    fn ceiling_excess_fits_each_grant_in_one_entry() {
        use Permission::{Admin, Erase, Read, Write};
        let ceiling = compiled(&[
            entry(&["public-law"], &[Read], &[], &["automation"]),
            entry(
                &["tenant-acme-*"],
                &[Read, Write],
                &["group:acme:"],
                &["automation"],
            ),
        ]);
        let fits = [
            ident("automation", &[], &[], &[], Vec::new()),
            ident(
                "automation",
                &["group:acme:eng"],
                &["tenant-acme-1"],
                &[Read, Write],
                vec![
                    grant("public-law", &[Read], Some(&["public"])),
                    grant("tenant-acme-eu-*", &[Write], Some(&["group:acme:eu"])),
                ],
            ),
            ident(
                "automation",
                &[],
                &[],
                &[],
                vec![grant("public-law", &[Read], None)],
            ),
        ];
        for id in &fits {
            assert_eq!(ceiling_excess(&ceiling, id), None, "{id:?}");
        }
        let over = [
            ident("human", &[], &[], &[], Vec::new()),
            ident(
                "human",
                &[],
                &[],
                &[],
                vec![grant("public-law", &[Read], None)],
            ),
            ident("automation", &[], &["*"], &[], Vec::new()),
            ident("automation", &[], &["a/b"], &[], Vec::new()),
            ident("automation", &[], &["tenant-globex"], &[], Vec::new()),
            ident("automation", &[], &[], &[Admin], Vec::new()),
            ident("automation", &["group:acmecorp"], &[], &[], Vec::new()),
            ident(
                "automation",
                &[],
                &["public-law", "tenant-acme-1"],
                &[Read],
                Vec::new(),
            ),
            ident(
                "automation",
                &["group:acme:eng"],
                &[],
                &[],
                vec![grant("public-law", &[Read], None)],
            ),
            ident(
                "automation",
                &[],
                &[],
                &[],
                vec![grant("public-law", &[Read, Write], Some(&["public"]))],
            ),
            ident(
                "automation",
                &[],
                &[],
                &[],
                vec![grant("tenant-*", &[Read], None)],
            ),
            ident(
                "automation",
                &[],
                &[],
                &[],
                vec![grant("tenant-acme-1", &[Erase], None)],
            ),
            ident(
                "automation",
                &[],
                &[],
                &[],
                vec![grant("tenant-acme-1", &[], Some(&["group:globex:x"]))],
            ),
        ];
        for id in &over {
            assert!(ceiling_excess(&ceiling, id).is_some(), "{id:?}");
        }
    }

    #[test]
    fn ceiling_grant_fitting_two_entries_only_jointly_is_rejected() {
        use Permission::{Read, Write};
        let ceiling = compiled(&[
            entry(&["tenant-*"], &[Read], &["group:a:"], &["human"]),
            entry(&["tenant-*"], &[Write], &["group:b:"], &["human"]),
        ]);
        let joint_permissions = ident(
            "human",
            &[],
            &[],
            &[],
            vec![grant("tenant-x", &[Read, Write], None)],
        );
        let joint_labels = ident(
            "human",
            &[],
            &[],
            &[],
            vec![grant(
                "tenant-x",
                &[Read],
                Some(&["group:a:1", "group:b:1"]),
            )],
        );
        assert!(ceiling_excess(&ceiling, &joint_permissions).is_some());
        assert!(ceiling_excess(&ceiling, &joint_labels).is_some());
        let separate = ident(
            "human",
            &[],
            &[],
            &[],
            vec![
                grant("tenant-x", &[Read], Some(&["group:a:1"])),
                grant("tenant-x*", &[Write], Some(&["group:b:1"])),
            ],
        );
        assert_eq!(ceiling_excess(&ceiling, &separate), None);
        let nothing = compiled(&[]);
        assert!(ceiling_excess(&nothing, &ident("human", &[], &[], &[], Vec::new())).is_some());
        let all_labels = compiled(&[entry(&[], &[], &[""], &["human"])]);
        assert_eq!(
            ceiling_excess(
                &all_labels,
                &ident("human", &["team:x"], &[], &[], Vec::new())
            ),
            None
        );
    }

    const TENANT_JWK: &str = "dGVuYW50LWtleS1zZWNyZXQ";

    fn tenant_ceiling() -> Vec<CeilingEntry> {
        vec![entry(
            &["tenant-acme-*"],
            &[Permission::Read, Permission::Write],
            &["group:acme:"],
            &["automation"],
        )]
    }

    fn two_key_config() -> OidcConfig {
        let mut cfg = OidcConfig::hs256("https://idp", "normad", "admin-key-secret");
        cfg.hs256_kid = Some("admin".into());
        cfg.grants_claim = Some("grants".into());
        cfg.jwks_json = Some(format!(
            r#"{{"keys":[{{"kty":"oct","kid":"tenant","alg":"HS256","k":"{TENANT_JWK}"}}]}}"#
        ));
        cfg.key_ceilings.insert("tenant".into(), tenant_ceiling());
        cfg
    }

    fn sign_with(claims: &Value, alg: Algorithm, kid: Option<&str>, key: &EncodingKey) -> String {
        let header = Header {
            kid: kid.map(str::to_owned),
            ..Header::new(alg)
        };
        encode(&header, claims, key).unwrap()
    }

    fn sign_kid(claims: &Value, kid: Option<&str>, secret: &[u8]) -> String {
        sign_with(
            claims,
            Algorithm::HS256,
            kid,
            &EncodingKey::from_secret(secret),
        )
    }

    fn tenant_claims(grants: &Value) -> Value {
        json!({"iss": "https://idp", "aud": "normad", "sub": "acme",
            "principal_class": "automation", "exp": now() + 600, "grants": grants})
    }

    #[test]
    fn oidc_key_ceilings_and_kid() {
        let v = OidcVerifier::new(&two_key_config()).unwrap();
        let within = tenant_claims(
            &json!([{"pattern": "tenant-acme-1", "permissions": ["read"],
            "labels": ["group:acme:eng"]}]),
        );
        let id = v
            .verify(&sign_kid(&within, Some("tenant"), b"tenant-key-secret"))
            .unwrap();
        assert!(may_use_database(&id, "tenant-acme-1"));
        let err = v
            .verify(&sign_kid(&within, None, b"tenant-key-secret"))
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::Unauthenticated);
        assert!(err.message().contains("kid"), "{}", err.message());
        let err = v
            .verify(&sign_kid(&within, Some("rogue-kid"), b"tenant-key-secret"))
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::Unauthenticated);
        assert!(
            err.message().contains("kid matches no"),
            "{}",
            err.message()
        );
        assert!(!err.message().contains("rogue"), "{}", err.message());
        assert!(v
            .verify(&sign_kid(&within, Some("admin"), b"tenant-key-secret"))
            .is_err());
        let mut human = within.clone();
        human["principal_class"] = json!("human");
        let mut no_class = within;
        no_class.as_object_mut().unwrap().remove("principal_class");
        for over in [
            human,
            no_class,
            tenant_claims(&json!([{"pattern": "*", "permissions": ["read"]}])),
            tenant_claims(&json!([{"pattern": "tenant-globex-1", "permissions": ["read"]}])),
            tenant_claims(&json!([{"pattern": "tenant-acme-1", "permissions": ["admin"]}])),
            tenant_claims(
                &json!([{"pattern": "tenant-acme-1", "permissions": ["read"],
                "labels": ["group:globex:eng"]}]),
            ),
            json!({"iss": "https://idp", "aud": "normad", "sub": "acme",
                "principal_class": "automation", "exp": now() + 600, "databases": ["*"]}),
        ] {
            let err = v
                .verify(&sign_kid(&over, Some("tenant"), b"tenant-key-secret"))
                .unwrap_err();
            assert_eq!(err.code(), ErrorCode::Unauthenticated);
            assert!(err.message().contains("ceiling"), "{}", err.message());
        }
        let admin = tenant_claims(&json!([{"pattern": "*", "permissions": ["admin"]}]));
        assert!(v
            .verify(&sign_kid(&admin, Some("admin"), b"admin-key-secret"))
            .is_ok());
    }

    #[test]
    fn oidc_rsa_and_ec_key_ids_select_their_ceilings() {
        let mut cfg = OidcConfig::hs256("https://idp", "normad", "unused");
        cfg.hs256_secret = None;
        cfg.grants_claim = Some("grants".into());
        cfg.rsa_pem = Some(include_str!("../tests/fixtures/oidc-rsa-public.pem").into());
        cfg.rsa_pem_kid = Some("rsa".into());
        cfg.ec_pem = Some(include_str!("../tests/fixtures/oidc-ec-public.pem").into());
        cfg.ec_pem_kid = Some("ec".into());
        cfg.key_ceilings.insert("rsa".into(), tenant_ceiling());
        cfg.key_ceilings.insert(
            "ec".into(),
            vec![entry(
                &["public-law"],
                &[Permission::Read],
                &[],
                &["automation"],
            )],
        );
        let v = OidcVerifier::new(&cfg).unwrap();
        let rsa =
            EncodingKey::from_rsa_pem(include_bytes!("../tests/fixtures/oidc-rsa-private.pem"))
                .unwrap();
        let ec = EncodingKey::from_ec_pem(include_bytes!("../tests/fixtures/oidc-ec-private.pem"))
            .unwrap();
        let acme = tenant_claims(&json!([{"pattern": "tenant-acme-1", "permissions": ["write"]}]));
        let law = tenant_claims(&json!([{"pattern": "public-law", "permissions": ["read"]}]));
        assert!(v
            .verify(&sign_with(&acme, Algorithm::RS256, Some("rsa"), &rsa))
            .is_ok());
        assert!(v
            .verify(&sign_with(&law, Algorithm::ES256, Some("ec"), &ec))
            .is_ok());
        assert!(v
            .verify(&sign_with(&law, Algorithm::RS256, Some("rsa"), &rsa))
            .is_err());
        assert!(v
            .verify(&sign_with(&acme, Algorithm::ES256, Some("ec"), &ec))
            .is_err());
        assert!(v
            .verify(&sign_with(&law, Algorithm::ES256, Some("rsa"), &ec))
            .is_err());

        cfg.rsa_pem = None;
        cfg.key_ceilings.remove("rsa");
        let single = OidcVerifier::new(&cfg).unwrap();
        assert!(single
            .verify(&sign_with(&law, Algorithm::ES256, None, &ec))
            .is_ok());
        let err = single
            .verify(&sign_with(&acme, Algorithm::ES256, None, &ec))
            .unwrap_err();
        assert!(err.message().contains("ceiling"), "{}", err.message());
    }

    #[test]
    fn oidc_key_ids_and_ceilings_are_checked_at_start() {
        let mut no_kid = two_key_config();
        no_kid.hs256_kid = None;
        no_kid.key_ceilings.clear();
        assert!(OidcVerifier::new(&no_kid).is_err());
        let mut dup = two_key_config();
        dup.hs256_kid = Some("tenant".into());
        assert!(OidcVerifier::new(&dup).is_err());
        let mut unknown = two_key_config();
        unknown.key_ceilings.insert("typo".into(), Vec::new());
        assert!(OidcVerifier::new(&unknown).is_err());
        for bad in [
            entry(&["a/b"], &[], &[], &[]),
            entry(&[], &[], &["group"], &[]),
            entry(&[], &[], &[":x"], &[]),
        ] {
            let mut cfg = two_key_config();
            cfg.default_ceiling = Some(vec![bad]);
            assert!(OidcVerifier::new(&cfg).is_err());
        }
    }

    #[test]
    fn oidc_default_ceiling_covers_keys_without_entry() {
        let mut cfg = OidcConfig::hs256("https://idp", "normad", "k");
        cfg.default_ceiling = Some(vec![entry(&[], &[], &[], &["human"])]);
        let v = OidcVerifier::new(&cfg).unwrap();
        let bare = json!({"iss": "https://idp", "aud": "normad", "sub": "bob", "exp": now() + 600});
        assert!(v.verify(&sign_kid(&bare, None, b"k")).is_ok());
        assert!(v.verify(&sign_kid(&bare, Some("any"), b"k")).is_ok());
        let mut wide = bare;
        wide["databases"] = json!(["law"]);
        assert!(v.verify(&sign_kid(&wide, None, b"k")).is_err());
        cfg.default_ceiling = Some(Vec::new());
        let closed = OidcVerifier::new(&cfg).unwrap();
        let bare = json!({"iss": "https://idp", "aud": "normad", "sub": "bob", "exp": now() + 600});
        assert!(closed.verify(&sign_kid(&bare, None, b"k")).is_err());
    }
}
