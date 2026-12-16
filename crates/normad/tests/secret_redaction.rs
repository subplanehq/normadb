//! Secret-redaction sweep over `Debug` and `Display` across server, store, and protocol types.

use normad::{
    AuthConfig, DatabaseConfig, DbRootConfig, OidcConfig, ServerConfig, StaticTokenEntry, Verifier,
};
use normadb_protocol::{CreateDatabaseRequest, MountDatabaseRequest};
use normadb_store::{ObjectStoreClient, S3Config};

const CANARY_BEARER: &str = "CANARY_BEARER_TOKEN_9f8e7d";
const CANARY_URL_PASS: &str = "CANARY_URL_PASS_4c3b2a";
const CANARY_S3_SECRET: &str = "CANARY_S3_SECRET_1a2b3c";
const CANARIES: [&str; 3] = [CANARY_BEARER, CANARY_URL_PASS, CANARY_S3_SECRET];

fn assert_redacted(label: &str, rendered: &str) {
    for canary in CANARIES {
        assert!(
            !rendered.contains(canary),
            "{canary} leaked in {label}: {rendered}"
        );
    }
}

#[test]
fn debug_and_display_never_print_secret_canaries() {
    let token_entry = StaticTokenEntry {
        token: CANARY_BEARER.to_owned(),
        principal: "alice".to_owned(),
        principal_class: "human".to_owned(),
        labels: Vec::new(),
        databases: vec!["*".to_owned()],
        permissions: Vec::new(),
        grants: Vec::new(),
    };
    let dbg = format!("{token_entry:?} {token_entry:#?}");
    assert_redacted("StaticTokenEntry", &dbg);
    let static_auth = AuthConfig::Static {
        tokens: vec![token_entry],
        tokens_file: None,
    };
    let dbg = format!("{static_auth:?} {static_auth:#?}");
    assert_redacted("AuthConfig::Static", &dbg);
    let static_verifier = Verifier::from_config(&static_auth).unwrap();
    let dbg = format!("{static_verifier:?} {static_verifier:#?}");
    assert_redacted("static Verifier", &dbg);

    let storage = format!("https://user:{CANARY_URL_PASS}@minio:9000/law?token={CANARY_BEARER}");
    let db_config = DatabaseConfig::new(storage.clone());
    let dbg = format!("{db_config:?} {db_config:#?}");
    assert_redacted("DatabaseConfig", &dbg);
    let db_root = DbRootConfig::new(format!(
        "https://user:{CANARY_URL_PASS}@minio:9000/root?token={CANARY_BEARER}"
    ));
    let dbg = format!("{db_root:?} {db_root:#?}");
    assert_redacted("DbRootConfig", &dbg);
    let mut config = ServerConfig::default();
    config.databases.insert("law".to_owned(), db_config);
    config.db_root = Some(db_root);
    config.auth = static_auth;
    let dbg = format!("{config:?} {config:#?}");
    assert_redacted("ServerConfig", &dbg);
    let redacted = normad::config::redact_url(&storage);
    let dbg = format!("{redacted}");
    assert_redacted("redact_url display", &dbg);

    let mut oidc = OidcConfig::hs256("https://idp.example.org", "normad", CANARY_BEARER);
    let oidc_auth = AuthConfig::Oidc(Box::new(oidc.clone()));
    let oidc_verifier = Verifier::from_config(&oidc_auth).unwrap();
    let dbg = format!("{oidc_verifier:?} {oidc_verifier:#?}");
    assert_redacted("OidcVerifier", &dbg);
    let dbg = format!("{oidc_auth:?} {oidc_auth:#?}");
    assert_redacted("AuthConfig::Oidc", &dbg);
    let jwks = format!("{{\"keys\":[{{\"kty\":\"oct\",\"k\":\"{CANARY_BEARER}\"}}]}}");
    oidc.jwks_json = Some(jwks);
    let rsa = format!("-----BEGIN PUBLIC KEY-----\n{CANARY_BEARER}");
    oidc.rsa_pem = Some(rsa);
    oidc.ec_pem = Some(CANARY_BEARER.to_owned());
    let oidc_with_keys = AuthConfig::Oidc(Box::new(oidc));
    let oidc_server = ServerConfig {
        auth: oidc_with_keys.clone(),
        ..ServerConfig::default()
    };
    let dbg = format!("{oidc_with_keys:?} {oidc_with_keys:#?}");
    assert_redacted("OidcConfig with keys", &dbg);
    let dbg = format!("{oidc_server:?} {oidc_server:#?}");
    assert_redacted("ServerConfig with OidcConfig", &dbg);

    let s3 = S3Config::new("bucket")
        .with_endpoint("https://minio.example.org")
        .with_credentials("AKIDEXAMPLE", CANARY_S3_SECRET)
        .with_session_token(CANARY_BEARER);
    let dbg = format!("{s3:?} {s3:#?}");
    assert_redacted("S3Config", &dbg);
    let client = ObjectStoreClient::in_memory("tenant/db").unwrap();
    let dbg = format!("{client}");
    assert_redacted("ObjectStoreClient display", &dbg);
    let dbg = format!("{client:?} {client:#?}");
    assert_redacted("ObjectStoreClient debug", &dbg);

    let protocol_storage = format!("https://user:{CANARY_URL_PASS}@minio:9000/law");
    let create =
        CreateDatabaseRequest::new("law", CANARY_BEARER).storage_url(protocol_storage.clone());
    let dbg = format!("{create:?} {create:#?}");
    assert_redacted("CreateDatabaseRequest", &dbg);
    let mount = MountDatabaseRequest::new(protocol_storage.clone());
    let dbg = format!("{mount:?} {mount:#?}");
    assert_redacted("MountDatabaseRequest", &dbg);
    let proto_redacted = normadb_protocol::redact_url(&protocol_storage);
    let dbg = format!("{proto_redacted}");
    assert_redacted("protocol redact_url display", &dbg);
}
