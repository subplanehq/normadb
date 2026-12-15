//! Bearer-token verification (spec 08 §3): a static token map or OIDC JWTs
//! verified with locally configured keys.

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
    AuthConfig, GrantCeiling, OidcConfig, StaticGrantEntry, StaticTokenEntry, StaticTokenFile,
};

/// The wildcard database grant.
pub const ANY_DATABASE: &str = "*";

/// Verifies bearer tokens and produces identities.
///
/// Its `Debug` output shows neither tokens nor their hashes, only how many
/// are configured (`obs-no-sensitive-data`).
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
    ceiling: Option<GrantCeiling>,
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

/// True when every database matched by `pattern` is matched by `ceiling`.
/// Both are grant patterns: `*`, a database name, or a name prefix followed
/// by `*`. An exact name lies within a pattern that matches it, a
/// `prefix*` within `*` or within a `shorter*` its prefix starts with, and
/// `*` only within `*`. Byte-wise and case-sensitive, as grant matching is;
/// an invalid pattern on either side is never within.
#[must_use]
pub fn pattern_within(pattern: &str, ceiling: &str) -> bool {
    if validate_database_pattern(pattern).is_err() || validate_database_pattern(ceiling).is_err() {
        return false;
    }
    if ceiling == ANY_DATABASE {
        return true;
    }
    match (pattern.strip_suffix('*'), ceiling.strip_suffix('*')) {
        (_, None) => pattern == ceiling,
        (Some(prefix), Some(bound)) => !prefix.is_empty() && prefix.starts_with(bound),
        (None, Some(bound)) => pattern.starts_with(bound),
    }
}

/// True when `label` is `public` or starts with one of `prefixes`.
#[must_use]
#[inline]
pub fn label_within(label: &str, prefixes: &[String]) -> bool {
    label == PUBLIC_LABEL || prefixes.iter().any(|p| label.starts_with(p.as_str()))
}

/// What `identity` claims beyond `ceiling`, or `None` when every flat
/// database, permission and label and every grant lies within it.
#[must_use]
pub fn ceiling_excess(ceiling: &GrantCeiling, identity: &Identity) -> Option<String> {
    let database_ok = |p: &str| ceiling.databases.iter().any(|c| pattern_within(p, c));
    let permission_ok = |p: &Permission| ceiling.permissions.contains(p);
    let label_ok = |l: &String| label_within(l, &ceiling.label_prefixes);
    if let Some(d) = identity.databases.iter().find(|d| !database_ok(d)) {
        return Some(format!("database {d:?}"));
    }
    if let Some(p) = identity.permissions.iter().find(|p| !permission_ok(p)) {
        return Some(format!("permission {p:?}"));
    }
    if let Some(l) = identity.labels.iter().find(|l| !label_ok(l)) {
        return Some(format!("label {l:?}"));
    }
    for g in identity.grants() {
        if !database_ok(g.pattern()) {
            return Some(format!("grant pattern {:?}", g.pattern()));
        }
        if let Some(p) = g.permissions().iter().find(|p| !permission_ok(p)) {
            return Some(format!("permission {p:?} in grant {:?}", g.pattern()));
        }
        if let Some(l) = g.labels().and_then(|ls| ls.iter().find(|l| !label_ok(l))) {
            return Some(format!("label {l:?} in grant {:?}", g.pattern()));
        }
    }
    None
}

fn check_ceiling(name: &str, ceiling: &GrantCeiling) -> anyhow::Result<()> {
    for p in &ceiling.databases {
        validate_database_pattern(p).map_err(|e| anyhow::anyhow!("{name}: {}", e.message()))?;
    }
    Ok(())
}

/// Checks key IDs and attaches each key's grant ceiling: several keys must
/// each have a distinct `kid`, and every `key_ceilings` entry must name one.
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
    for (kid, ceiling) in &config.key_ceilings {
        if !kids.contains(kid.as_str()) {
            anyhow::bail!("key_ceilings names key id {kid:?}, which no configured key has");
        }
        check_ceiling(&format!("key_ceilings.{kid}"), ceiling)?;
    }
    if let Some(ceiling) = &config.default_ceiling {
        check_ceiling("default_ceiling", ceiling)?;
    }
    for k in keys.iter_mut() {
        k.ceiling = k
            .kid
            .as_ref()
            .and_then(|kid| config.key_ceilings.get(kid))
            .or(config.default_ceiling.as_ref())
            .cloned();
        if k.ceiling.is_none() {
            tracing::warn!(
                kid = ?k.kid,
                "OIDC key has no grant ceiling: tokens it signs may claim any database, permission or label"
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
    /// configured, or claims beyond the signing key's grant ceiling.
    pub fn verify(&self, token: &str) -> Result<Identity, NormaError> {
        let header = jsonwebtoken::decode_header(token)
            .map_err(|e| unauthenticated(format!("bad JWT: {e}")))?;
        if header.kid.is_none() && self.keys.len() > 1 {
            return Err(unauthenticated(
                "JWT lacks a kid header, which is required when several keys are configured",
            ));
        }
        let mut candidates = self
            .keys
            .iter()
            .filter(|k| k.algorithms.contains(&header.alg))
            .filter(|k| match (&header.kid, &k.kid) {
                (Some(want), Some(have)) => want == have,
                _ => true,
            })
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

    #[test]
    fn pattern_within_ceiling() {
        let within = [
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
        for (pattern, ceiling) in within {
            assert!(
                pattern_within(pattern, ceiling),
                "{pattern} within {ceiling}"
            );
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
            assert!(
                !pattern_within(pattern, ceiling),
                "{pattern} not within {ceiling}"
            );
        }
    }

    #[test]
    fn ceiling_excess_checks_every_claim() {
        let ceiling = GrantCeiling {
            databases: vec!["tenant-acme-*".into(), "public-law".into()],
            permissions: vec![Permission::Read, Permission::Write],
            label_prefixes: vec!["group:acme:".into()],
        };
        let id =
            |labels: &[&str], dbs: &[&str], perms: &[Permission], grants: Vec<DatabaseGrant>| {
                Identity::new(
                    "p",
                    "human",
                    labels.iter().copied(),
                    dbs.iter().copied(),
                    perms.iter().copied(),
                )
                .unwrap()
                .with_grants(grants)
                .unwrap()
            };
        let grant = |pattern: &str, perms: &[Permission], labels: Option<&[&str]>| {
            let g = DatabaseGrant::new(pattern, perms.iter().copied()).unwrap();
            match labels {
                Some(l) => g.with_labels(l.iter().copied()).unwrap(),
                None => g,
            }
        };
        assert_eq!(
            ceiling_excess(&ceiling, &id(&[], &[], &[], Vec::new())),
            None
        );
        let ok = id(
            &["group:acme:eng", "public"],
            &["public-law", "tenant-acme-1"],
            &[Permission::Read],
            vec![grant(
                "tenant-acme-eu-*",
                &[Permission::Write],
                Some(&["group:acme:eu"]),
            )],
        );
        assert_eq!(ceiling_excess(&ceiling, &ok), None);
        let over = [
            id(&[], &["*"], &[], Vec::new()),
            id(&[], &["tenant-globex"], &[], Vec::new()),
            id(&[], &[], &[Permission::Admin], Vec::new()),
            id(&["group:acmecorp"], &[], &[], Vec::new()),
            id(&["group:other"], &[], &[], Vec::new()),
            id(
                &[],
                &[],
                &[],
                vec![grant("tenant-*", &[Permission::Read], None)],
            ),
            id(&[], &[], &[], vec![grant("*", &[], None)]),
            id(
                &[],
                &[],
                &[],
                vec![grant("tenant-acme-1", &[Permission::Erase], None)],
            ),
            id(
                &[],
                &[],
                &[],
                vec![grant("tenant-acme-1", &[], Some(&["group:globex:x"]))],
            ),
        ];
        for o in &over {
            assert!(ceiling_excess(&ceiling, o).is_some(), "{o:?}");
        }
        let nothing = GrantCeiling::default();
        assert_eq!(
            ceiling_excess(&nothing, &id(&[], &[], &[], Vec::new())),
            None
        );
        assert!(ceiling_excess(&nothing, &id(&[], &["law"], &[], Vec::new())).is_some());
        let all_labels = GrantCeiling {
            label_prefixes: vec![String::new()],
            ..GrantCeiling::default()
        };
        assert_eq!(
            ceiling_excess(&all_labels, &id(&["team:anything"], &[], &[], Vec::new())),
            None
        );
    }

    const TENANT_JWK: &str = "dGVuYW50LWtleS1zZWNyZXQ";

    fn two_key_config() -> OidcConfig {
        let mut cfg = OidcConfig::hs256("https://idp", "normad", "admin-key-secret");
        cfg.hs256_kid = Some("admin".into());
        cfg.grants_claim = Some("grants".into());
        cfg.jwks_json = Some(format!(
            r#"{{"keys":[{{"kty":"oct","kid":"tenant","alg":"HS256","k":"{TENANT_JWK}"}}]}}"#
        ));
        cfg.key_ceilings.insert(
            "tenant".into(),
            GrantCeiling {
                databases: vec!["tenant-acme-*".into()],
                permissions: vec![Permission::Read, Permission::Write],
                label_prefixes: vec!["group:acme:".into()],
            },
        );
        cfg
    }

    fn sign_kid(claims: &Value, kid: Option<&str>, secret: &[u8]) -> String {
        let header = Header {
            kid: kid.map(str::to_owned),
            ..Header::default()
        };
        encode(&header, claims, &EncodingKey::from_secret(secret)).unwrap()
    }

    #[test]
    fn oidc_key_ceilings_and_kid() {
        let v = OidcVerifier::new(&two_key_config()).unwrap();
        let claims = |grants: Value| {
            json!({"iss": "https://idp", "aud": "normad", "sub": "acme",
                "exp": now() + 600, "grants": grants})
        };
        let within = claims(json!([{"pattern": "tenant-acme-1", "permissions": ["read"],
            "labels": ["group:acme:eng"]}]));
        let id = v
            .verify(&sign_kid(&within, Some("tenant"), b"tenant-key-secret"))
            .unwrap();
        assert!(may_use_database(&id, "tenant-acme-1"));
        let err = v
            .verify(&sign_kid(&within, None, b"tenant-key-secret"))
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::Unauthenticated);
        assert!(err.message().contains("kid"), "{}", err.message());
        assert!(v
            .verify(&sign_kid(&within, Some("admin"), b"tenant-key-secret"))
            .is_err());
        for over in [
            claims(json!([{"pattern": "*", "permissions": ["read"]}])),
            claims(json!([{"pattern": "tenant-globex-1", "permissions": ["read"]}])),
            claims(json!([{"pattern": "tenant-acme-1", "permissions": ["admin"]}])),
            claims(json!([{"pattern": "tenant-acme-1", "permissions": ["read"],
                "labels": ["group:globex:eng"]}])),
            json!({"iss": "https://idp", "aud": "normad", "sub": "acme",
                "exp": now() + 600, "databases": ["*"]}),
        ] {
            let err = v
                .verify(&sign_kid(&over, Some("tenant"), b"tenant-key-secret"))
                .unwrap_err();
            assert_eq!(err.code(), ErrorCode::Unauthenticated);
            assert!(err.message().contains("ceiling"), "{}", err.message());
        }
        let admin = claims(json!([{"pattern": "*", "permissions": ["admin"]}]));
        assert!(v
            .verify(&sign_kid(&admin, Some("admin"), b"admin-key-secret"))
            .is_ok());
    }

    #[test]
    fn oidc_key_ids_are_checked_at_start() {
        let mut no_kid = two_key_config();
        no_kid.hs256_kid = None;
        no_kid.key_ceilings.clear();
        assert!(OidcVerifier::new(&no_kid).is_err());
        let mut dup = two_key_config();
        dup.hs256_kid = Some("tenant".into());
        assert!(OidcVerifier::new(&dup).is_err());
        let mut unknown = two_key_config();
        unknown
            .key_ceilings
            .insert("typo".into(), GrantCeiling::default());
        assert!(OidcVerifier::new(&unknown).is_err());
        let mut bad_pattern = two_key_config();
        bad_pattern.default_ceiling = Some(GrantCeiling {
            databases: vec!["a/b".into()],
            ..GrantCeiling::default()
        });
        assert!(OidcVerifier::new(&bad_pattern).is_err());
    }

    #[test]
    fn oidc_default_ceiling_covers_keys_without_entry() {
        let mut cfg = OidcConfig::hs256("https://idp", "normad", "k");
        cfg.default_ceiling = Some(GrantCeiling::default());
        let v = OidcVerifier::new(&cfg).unwrap();
        let bare = json!({"iss": "https://idp", "aud": "normad", "sub": "bob", "exp": now() + 600});
        assert!(v.verify(&sign_kid(&bare, None, b"k")).is_ok());
        let mut wide = bare;
        wide["databases"] = json!(["law"]);
        assert!(v.verify(&sign_kid(&wide, Some("any"), b"k")).is_err());
    }
}
