use super::ceiling::DbPattern;
use super::*;
use crate::config::CeilingEntry;
use jsonwebtoken::{encode, EncodingKey, Header};
use normadb_types::validate_database_pattern;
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

fn entry(dbs: &[&str], perms: &[Permission], labels: &[&str], classes: &[&str]) -> CeilingEntry {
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
        entry(&["tenant-a*"], &[Read], &["group:a:"], &["human"]),
        entry(&["tenant-b*"], &[Write], &["group:b:"], &["human"]),
    ]);
    let id = |grants| ident("human", &[], &[], &[], grants);
    let joint_permissions = id(vec![grant("tenant-a1", &[Read, Write], None)]);
    let joint_labels = id(vec![grant(
        "tenant-a1",
        &[Read],
        Some(&["group:a:1", "group:b:1"]),
    )]);
    let joint_databases = id(vec![grant("tenant-*", &[Read], None)]);
    for joint in [&joint_permissions, &joint_labels, &joint_databases] {
        assert!(ceiling_excess(&ceiling, joint).is_some(), "{joint:?}");
    }
    let separate = id(vec![
        grant("tenant-a1", &[Read], Some(&["group:a:1"])),
        grant("tenant-b*", &[Write], Some(&["group:b:1"])),
    ]);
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

#[test]
fn overlapping_ceiling_entries_must_be_nested() {
    use Permission::{Read, Write};
    let refused = [
        (["tenant-*"], ["tenant-*"]),
        (["tenant-a*"], ["tenant-ab*"]),
        (["law"], ["la*"]),
        (["*"], ["law"]),
        (["law"], ["law"]),
    ];
    for (a, b) in refused {
        let err = compile_ceiling(
            "key_ceilings.tenant",
            &[
                entry(&["x"], &[Read], &[], &["human"]),
                entry(&a, &[Read], &["group:a:"], &["human", "agent"]),
                entry(&b, &[Write], &["group:b:"], &["agent"]),
            ],
        )
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("key_ceilings.tenant[1] and key_ceilings.tenant[2] overlap")
                && err.contains("\"agent\"")
                && err.contains(&format!("{:?} and {:?}", a[0], b[0])),
            "{err}"
        );
    }
    let accepted = [
        vec![
            entry(&["tenant-a*"], &[Read], &["group:a:"], &["human"]),
            entry(&["tenant-b*", "law2"], &[Write], &["group:b:"], &["human"]),
            entry(&["law"], &[Write], &["group:b:"], &["human"]),
        ],
        vec![
            entry(&["*"], &[Read], &["group:a:"], &["agent"]),
            entry(&["*"], &[Write], &["group:b:"], &["human"]),
        ],
        vec![
            entry(&["tenant-*"], &[Read], &["group:a:"], &["human"]),
            entry(&["tenant-dev*"], &[Read, Write], &["group:"], &["human"]),
            entry(&["*"], &[Read, Write], &[""], &["human"]),
        ],
    ];
    for entries in &accepted {
        compile_ceiling("default_ceiling", entries).unwrap();
    }
    let nested = compiled(&accepted[2][..2]);
    let combined = ident(
        "human",
        &[],
        &[],
        &[],
        vec![
            grant("tenant-*", &[Read], Some(&["group:a:1"])),
            grant("tenant-dev1", &[Write], Some(&["group:b:1"])),
        ],
    );
    assert_eq!(ceiling_excess(&nested, &combined), None);
    assert!(combined
        .permissions_for("tenant-dev1")
        .is_superset(&[Read, Write].into_iter().collect()));

    let mut cfg = two_key_config();
    cfg.key_ceilings.get_mut("tenant").unwrap().push(entry(
        &["tenant-acme-eu-*"],
        &[Permission::Review],
        &["group:acme:"],
        &["automation"],
    ));
    let err = OidcVerifier::new(&cfg).unwrap_err().to_string();
    assert!(
        err.contains("key_ceilings.tenant[0] and key_ceilings.tenant[1] overlap"),
        "{err}"
    );
    let mut cfg = OidcConfig::hs256("https://idp", "normad", "k");
    cfg.default_ceiling = Some(vec![
        entry(&["*"], &[Read], &[], &["human"]),
        entry(&["law"], &[Write], &[], &["human"]),
    ]);
    let err = OidcVerifier::new(&cfg).unwrap_err().to_string();
    assert!(
        err.contains("default_ceiling[0] and default_ceiling[1] overlap"),
        "{err}"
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
    cfg.rsa_pem = Some(include_str!("../../tests/fixtures/oidc-rsa-public.pem").into());
    cfg.rsa_pem_kid = Some("rsa".into());
    cfg.ec_pem = Some(include_str!("../../tests/fixtures/oidc-ec-public.pem").into());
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
        EncodingKey::from_rsa_pem(include_bytes!("../../tests/fixtures/oidc-rsa-private.pem"))
            .unwrap();
    let ec = EncodingKey::from_ec_pem(include_bytes!("../../tests/fixtures/oidc-ec-private.pem"))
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

#[test]
fn rejected_token_warnings_are_rate_limited_per_cause() {
    let v = OidcVerifier::new(&two_key_config()).unwrap();
    let over = tenant_claims(&json!([{"pattern": "tenant-globex-1", "permissions": ["read"]}]));
    let over = sign_kid(&over, Some("tenant"), b"tenant-key-secret");
    let unknown = sign_kid(&tenant_claims(&json!([])), Some("nobody"), b"x");
    for _ in 0..3 {
        assert!(v.verify(&unknown).is_err());
        assert!(v.verify(&over).is_err());
    }
    let later = Instant::now() + rejections::REJECTION_WARN_INTERVAL;
    assert_eq!(v.rejections.admit(Rejection::UnknownKid, later), Some(2));
    assert_eq!(
        v.rejections.admit(Rejection::OverCeiling(1), later),
        Some(2)
    );
    assert_eq!(
        v.rejections.admit(Rejection::OverCeiling(0), later),
        Some(0)
    );
}
