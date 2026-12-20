//! Bearer-token verification (spec 08 §3): a static token map or OIDC JWTs
//! verified with locally configured keys.

#[expect(
    clippy::disallowed_types,
    reason = "O(1) token lookup by SHA-256; iteration order never affects output"
)]
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::Path;
use std::str::FromStr;
use std::time::Instant;

use axum::http::HeaderMap;
use jsonwebtoken::jwk::{AlgorithmParameters, JwkSet};
use jsonwebtoken::{Algorithm, DecodingKey, Validation};
use normadb_types::{DatabaseGrant, ErrorCode, Identity, NormaError, Permission, Sha256};
use serde::de::IntoDeserializer as _;
use serde::Deserialize as _;
use serde_json::Value;

use crate::config::{AuthConfig, OidcConfig, StaticGrantEntry, StaticTokenEntry, StaticTokenFile};

mod ceiling;
mod rejections;

use ceiling::{ceiling_excess, compile_ceiling, CompiledEntry};
use rejections::{Rejection, RejectionLog};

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
    rejections: RejectionLog,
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
            rejections: RejectionLog::default(),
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
            if let Some(suppressed) = self.rejections.admit(Rejection::UnknownKid, Instant::now()) {
                tracing::warn!(
                    kid = ?kid,
                    suppressed,
                    "JWT kid matches no configured OIDC key"
                );
            }
            return Err(unauthenticated("JWT kid matches no configured key"));
        }
        let mut candidates = self
            .keys
            .iter()
            .enumerate()
            .filter(|(_, k)| kid_matches(k) && k.algorithms.contains(&header.alg))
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
        for (i, k) in candidates {
            match jsonwebtoken::decode::<Value>(token, &k.key, &validation) {
                Ok(data) => return self.identity_within_ceiling(i, k, &data.claims),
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
        index: usize,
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
                let cause = Rejection::OverCeiling(index);
                if let Some(suppressed) = self.rejections.admit(cause, Instant::now()) {
                    tracing::warn!(
                        kid = ?key.kid,
                        principal = %identity.principal,
                        principal_class = %identity.principal_class,
                        excess = %excess,
                        suppressed,
                        "JWT claims exceed the grant ceiling of its signing key"
                    );
                }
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
mod tests;
