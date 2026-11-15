//! Bearer-token verification (spec 08 §3): a static token map or OIDC JWTs
//! verified with locally configured keys.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::Path;
use std::str::FromStr;

use axum::http::HeaderMap;
use jsonwebtoken::jwk::{AlgorithmParameters, JwkSet};
use jsonwebtoken::{Algorithm, DecodingKey, Validation};
use normadb_types::{DatabaseGrant, ErrorCode, Identity, NormaError, Permission, Sha256};
use serde::de::IntoDeserializer as _;
use serde::Deserialize as _;
use serde_json::Value;

use crate::config::{AuthConfig, OidcConfig, StaticGrantEntry, StaticTokenEntry, StaticTokenFile};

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
            keys.push(KeyEntry {
                kid: None,
                key: DecodingKey::from_secret(secret.as_bytes()),
                algorithms: vec![Algorithm::HS256],
            });
        }
        if let Some(pem) = read_opt(config.rsa_pem.as_deref(), config.rsa_pem_file.as_deref())? {
            keys.push(KeyEntry {
                kid: None,
                key: DecodingKey::from_rsa_pem(pem.as_bytes())
                    .map_err(|e| anyhow::anyhow!("bad RSA public key: {e}"))?,
                algorithms: RSA_ALGS.to_vec(),
            });
        }
        if let Some(pem) = read_opt(config.ec_pem.as_deref(), config.ec_pem_file.as_deref())? {
            keys.push(KeyEntry {
                kid: None,
                key: DecodingKey::from_ec_pem(pem.as_bytes())
                    .map_err(|e| anyhow::anyhow!("bad EC public key: {e}"))?,
                algorithms: vec![Algorithm::ES256, Algorithm::ES384],
            });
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
                keys.push(KeyEntry {
                    kid: jwk.common.key_id.clone(),
                    key,
                    algorithms,
                });
            }
        }
        if keys.is_empty() {
            anyhow::bail!(
                "OIDC needs at least one key: jwks_json, jwks_file, hs256_secret, rsa_pem(_file) or ec_pem(_file)"
            );
        }
        Ok(Self {
            config: config.clone(),
            keys,
        })
    }

    /// Verifies a JWT and maps its claims to an identity.
    ///
    /// # Errors
    ///
    /// `unauthenticated` on a bad signature, issuer, audience, expiry or a
    /// missing principal claim.
    pub fn verify(&self, token: &str) -> Result<Identity, NormaError> {
        let header = jsonwebtoken::decode_header(token)
            .map_err(|e| unauthenticated(format!("bad JWT: {e}")))?;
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
                Ok(data) => return self.identity_of(&data.claims),
                Err(e) => last = Some(e),
            }
        }
        Err(unauthenticated(match last {
            Some(e) => format!("JWT rejected: {e}"),
            None => "JWT rejected: no key".to_owned(),
        }))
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
}
