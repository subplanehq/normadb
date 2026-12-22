use std::path::Path;

use normadb_maint::VerifyCheck;
use normadb_store::CacheConfig;
use normadb_types::Permission;

use super::*;

#[test]
fn parses_full_config() {
    let c = ServerConfig::from_toml(
        r#"
        listen = "0.0.0.0:9000"
        roles = ["query"]
        data_dir = "/tmp/x"
        [databases.law]
        storage = "memory:///law"
        cache_ring_blocks = 64
        ring_dir = "/tmp/ring"
        max_cached_commits = 4
        [auth]
        mode = "static"
        [[auth.tokens]]
        token = "t"
        principal = "alice"
        databases = ["*"]
        permissions = ["read", "admin"]
        "#,
    )
    .unwrap();
    assert_eq!(c.roles, vec![Role::Query]);
    assert_eq!(c.databases["law"].cache_ring_blocks, Some(64));
    assert_eq!(
        c.databases["law"].ring_dir.as_deref(),
        Some(Path::new("/tmp/ring"))
    );
    assert_eq!(c.databases["law"].max_cached_commits, Some(4));
    assert_eq!(c.lease_renew_secs, 60);
    assert!(c.metrics_enabled);
    assert_eq!(c.request_timeout_secs, 60);
    assert_eq!(c.max_open_databases, None);
    assert_eq!(c.read_max_staleness_ms, 0);
    assert!(c.background_adoption);
    assert!(!c.maintenance.any_enabled());
    match &c.auth {
        AuthConfig::Static { tokens, .. } => {
            assert_eq!(tokens[0].principal_class, "human");
            assert_eq!(tokens[0].permissions.len(), 2);
        }
        AuthConfig::Oidc(_) => panic!("static expected"),
    }
    assert!(ServerConfig::from_toml("bogus = 1").is_err());
    let d = ServerConfig::from_toml("").unwrap();
    assert_eq!(d.roles.len(), 4);
    assert_eq!(d.listen, super::server::default_listen());
}

#[test]
fn shared_and_dedicated_cache_configs() {
    let c = ServerConfig::from_toml(
        r#"
        cache_ring_blocks = 256
        cache_small_file_limit = 1024
        ring_dir = "/tmp/shared-ring"
        cache_ram_blocks = 32
        cache_resident_bytes = 4096
        [databases.law]
        storage = "memory:///law"
        [databases.tax]
        storage = "memory:///tax"
        cache_ring_blocks = 8
        [databases.pat]
        storage = "memory:///pat"
        cache_resident_bytes = 0
        "#,
    )
    .unwrap();
    let shared = c.shared_cache_config();
    assert_eq!(shared.ring_blocks, 256);
    assert_eq!(shared.small_file_limit, 1024);
    assert_eq!(
        shared.ring_dir.as_deref(),
        Some(Path::new("/tmp/shared-ring"))
    );
    assert_eq!((shared.ram_blocks, shared.resident_bytes), (32, 4096));
    assert_eq!(c.databases["law"].dedicated_cache_config(), None);
    let pat = c.databases["pat"].dedicated_cache_config().unwrap();
    assert_eq!(pat.resident_bytes, 0);
    assert_eq!(pat.ram_blocks, CacheConfig::default().ram_blocks);
    let tax = c.databases["tax"].dedicated_cache_config().unwrap();
    assert_eq!(tax.ring_blocks, 8);
    assert_eq!(
        tax.small_file_limit,
        CacheConfig::default().small_file_limit
    );
    assert_eq!(tax.ring_dir, None);
    assert_eq!(
        ServerConfig::default().shared_cache_config(),
        CacheConfig::default()
    );
}

#[test]
fn maintenance_config() {
    let c = ServerConfig::from_toml(
        r#"
        metrics_enabled = false
        request_timeout_secs = 0
        max_open_databases = 3
        [maintenance]
        compact_interval_secs = 300
        gc_interval_secs = 0
        verify_interval_ms = 250
        compact_min_segments = 4
        verify_checks = ["chain"]
        "#,
    )
    .unwrap();
    assert!(!c.metrics_enabled);
    assert_eq!(c.request_timeout_secs, 0);
    assert_eq!(c.max_open_databases, Some(3));
    let m = &c.maintenance;
    assert_eq!(
        m.compact_interval(),
        Some(std::time::Duration::from_secs(300))
    );
    assert_eq!(m.wal_flush_interval(), m.compact_interval());
    assert_eq!(m.gc_interval(), None, "0 disables");
    assert_eq!(
        m.verify_interval(),
        Some(std::time::Duration::from_millis(250))
    );
    assert_eq!(m.verify_checks, vec![VerifyCheck::Chain]);
    assert!(m.any_enabled());
    let e = MaintenanceConfig::every(std::time::Duration::from_millis(20));
    assert_eq!(e.gc_interval(), Some(std::time::Duration::from_millis(20)));
    assert!(!MaintenanceConfig::default().any_enabled());
    assert!(ServerConfig::from_toml("[maintenance]\nbogus = 1").is_err());
}

#[test]
fn redacts_storage_urls() {
    assert_eq!(redact_url("s3://bucket/prefix"), "s3://bucket/prefix");
    assert_eq!(redact_url("file:///data/law"), "file:///data/law");
    assert_eq!(
        redact_url("https://AKIA:s3cr3t@minio:9000/bucket"),
        "https://***@minio:9000/bucket"
    );
    assert_eq!(
        redact_url("https://host/bucket?X-Amz-Signature=abc"),
        "https://host/bucket?***"
    );
    assert_eq!(redact_url("s3://k:v@b"), "s3://***@b");
}

/// `obs-no-sensitive-data`: no `Debug` output of the configuration
/// shows a bearer token, an HMAC secret, inline key material or storage
/// credentials.
#[test]
fn debug_never_prints_secrets() {
    let mut c = ServerConfig::from_toml(
        r#"
        [databases.law]
        storage = "https://AKIAEXAMPLE:storage-secret-1@minio:9000/law?sig=presigned-2"
        [auth]
        mode = "static"
        [[auth.tokens]]
        token = "bearer-secret-3"
        principal = "alice"
        "#,
    )
    .unwrap();
    let dbg = format!("{c:?} {c:#?}");
    for secret in [
        "AKIAEXAMPLE",
        "storage-secret-1",
        "presigned-2",
        "bearer-secret-3",
    ] {
        assert!(!dbg.contains(secret), "{secret} leaked in {dbg}");
    }
    assert!(dbg.contains("alice") && dbg.contains("minio"));
    let mut oidc = OidcConfig::hs256("https://idp", "normad", "hmac-secret-4");
    oidc.jwks_json = Some(r#"{"keys":[{"kty":"oct","k":"jwk-secret-5"}]}"#.to_owned());
    oidc.rsa_pem = Some("pem-6".to_owned());
    oidc.ec_pem = Some("pem-7".to_owned());
    c.auth = AuthConfig::Oidc(Box::new(oidc));
    let dbg = format!("{c:?} {c:#?}");
    for secret in ["hmac-secret-4", "jwk-secret-5", "pem-6", "pem-7"] {
        assert!(!dbg.contains(secret), "{secret} leaked in {dbg}");
    }
    assert!(dbg.contains("https://idp"));
}

#[test]
fn oidc_and_roles() {
    let c = ServerConfig::from_toml(
        r#"
        [auth]
        mode = "oidc"
        issuer = "https://idp"
        audience = ["normad"]
        hs256_secret = "s"
        "#,
    )
    .unwrap();
    assert!(matches!(c.auth, AuthConfig::Oidc(ref o) if o.principal_claim == "sub"));
    assert_eq!(
        parse_roles("query, committer").unwrap(),
        vec![Role::Query, Role::Committer]
    );
    assert!(parse_roles("nope").is_err());
    assert!(validate_db_name("ny-law_1").is_ok());
    assert!(validate_db_name("a/b").is_err());
    assert!(validate_db_name("").is_err());
}

#[test]
fn oidc_key_ceilings_from_toml() {
    let c = ServerConfig::from_toml(
        r#"
        [auth]
        mode = "oidc"
        issuer = "https://idp"
        audience = ["normad"]
        hs256_secret = "s"
        hs256_kid = "tenant-acme"
        [[auth.key_ceilings.tenant-acme]]
        databases = ["public-law"]
        permissions = ["read"]
        principal_classes = ["automation"]
        [[auth.key_ceilings.tenant-acme]]
        databases = ["tenant-acme-*"]
        permissions = ["read", "write"]
        label_prefixes = ["group:acme:"]
        principal_classes = ["automation"]
        "#,
    )
    .unwrap();
    let AuthConfig::Oidc(o) = c.auth else {
        panic!("oidc expected")
    };
    assert_eq!(o.hs256_kid.as_deref(), Some("tenant-acme"));
    assert_eq!(
        o.key_ceilings["tenant-acme"],
        vec![
            CeilingEntry {
                databases: vec!["public-law".to_owned()],
                permissions: vec![Permission::Read],
                label_prefixes: Vec::new(),
                principal_classes: vec!["automation".to_owned()],
            },
            CeilingEntry {
                databases: vec!["tenant-acme-*".to_owned()],
                permissions: vec![Permission::Read, Permission::Write],
                label_prefixes: vec!["group:acme:".to_owned()],
                principal_classes: vec!["automation".to_owned()],
            },
        ]
    );
    assert_eq!(o.default_ceiling, None);
    let oidc = |ceiling: &str| {
        ServerConfig::from_toml(&format!(
            "[auth]\nmode = \"oidc\"\nissuer = \"i\"\naudience = [\"a\"]\nhs256_secret = \"s\"\n{ceiling}"
        ))
    };
    let AuthConfig::Oidc(o) = oidc("default_ceiling = []").unwrap().auth else {
        panic!("oidc expected")
    };
    assert_eq!(o.default_ceiling, Some(Vec::new()));
    assert!(oidc("[[auth.default_ceiling]]\nprefixes = [\"x\"]").is_err());
}

#[test]
fn db_root_and_pool_settings() {
    let c = ServerConfig::from_toml(
        r#"
        max_active_committers = 8
        committer_idle_secs = 300
        handle_idle_secs = 900
        lease_idle_secs = 180
        default_max_cached_commits = 4
        maintenance_concurrency = 2
        read_max_staleness_ms = 250
        background_adoption = false
        [db_root]
        storage = "s3://bucket/tenants/"
        allow_delete = true
        "#,
    )
    .unwrap();
    let root = c.db_root.as_ref().unwrap();
    assert!(root.auto_open && root.allow_create && root.allow_delete);
    assert_eq!(root.negative_cache_secs, 5);
    assert_eq!(c.max_active_committers, Some(8));
    assert_eq!(c.committer_idle_secs, Some(300));
    assert_eq!(c.handle_idle_secs, Some(900));
    assert_eq!(c.lease_idle_secs, Some(180));
    assert_eq!(c.default_max_cached_commits, Some(4));
    assert_eq!(c.read_max_staleness_ms, 250);
    assert!(!c.background_adoption);
    assert_eq!(c.effective_maintenance_concurrency(), 2);
    assert_eq!(
        c.effective_metrics_db_label_mode(),
        MetricsDbLabelMode::ConfiguredOnly
    );
    assert!(c.validate().is_ok());
    assert_eq!(
        c.db_root_storage_url("acme").as_deref(),
        Some("s3://bucket/tenants/acme")
    );
    assert_eq!(c.db_root_storage_url("a/b"), None);
    assert_eq!(ServerConfig::default().db_root_storage_url("acme"), None);
    assert_eq!(
        ServerConfig::default().effective_metrics_db_label_mode(),
        MetricsDbLabelMode::All
    );
    assert_eq!(
        ServerConfig::default().effective_maintenance_concurrency(),
        4
    );
    let aggregate = ServerConfig::from_toml("metrics_db_label_mode = \"aggregate\"").unwrap();
    assert_eq!(
        aggregate.effective_metrics_db_label_mode(),
        MetricsDbLabelMode::Aggregate
    );
    assert!(ServerConfig::from_toml("[db_root]\nstorage = \"x\"\nbogus = 1").is_err());
}

#[test]
fn db_root_urls_are_checked_and_joined() {
    assert!(DbRootConfig::new("file:///var/lib/normad")
        .validate()
        .is_ok());
    assert!(DbRootConfig::new("s3://bucket").validate().is_ok());
    assert!(DbRootConfig::new("memory:///x").validate().is_err());
    assert!(DbRootConfig::new("not a url").validate().is_err());
    assert!(DbRootConfig::new("file:///").validate().is_err());
    assert!(DbRootConfig::new("ftp://host/x").validate().is_err());
    assert_eq!(
        DbRootConfig::new("file:///data/tenants").storage_url_for("t1"),
        "file:///data/tenants/t1"
    );
    assert_eq!(
        DbRootConfig::new("https://k:s@host/bucket/?sig=abc").storage_url_for("t1"),
        "https://k:s@host/bucket/t1?sig=abc"
    );
    let secret = DbRootConfig::new("https://AKIAROOT:root-secret@host/b?sig=presigned-root");
    let dbg = format!("{secret:?}");
    for leaked in ["AKIAROOT", "root-secret", "presigned-root"] {
        assert!(!dbg.contains(leaked), "{leaked} leaked in {dbg}");
    }
    let err = DbRootConfig::new("memory://AKIAROOT:root-secret@x")
        .validate()
        .unwrap_err();
    assert!(!err.contains("root-secret"), "{err}");
}

#[test]
fn static_grants_parse() {
    let c = ServerConfig::from_toml(
        r#"
        [auth]
        mode = "static"
        [[auth.tokens]]
        token = "t"
        principal = "acme"
        databases = ["public-law"]
        permissions = ["read"]
        [[auth.tokens.grants]]
        pattern = "tenant-acme-*"
        permissions = ["read", "write", "erase"]
        labels = ["group:acme"]
        "#,
    )
    .unwrap();
    match &c.auth {
        AuthConfig::Static { tokens, .. } => {
            assert_eq!(tokens[0].grants.len(), 1);
            assert_eq!(tokens[0].grants[0].pattern, "tenant-acme-*");
            assert_eq!(tokens[0].grants[0].permissions.len(), 3);
        }
        AuthConfig::Oidc(_) => panic!("static expected"),
    }
}

#[test]
fn fence_timing_is_the_protocol_and_not_configurable() {
    let c = ServerConfig::from_toml("").unwrap();
    assert_eq!(c.fence_timing(), normadb_store::FenceTiming::protocol());
    assert_eq!(
        c.fence_timing().horizon(),
        std::time::Duration::from_secs(75)
    );
    assert_eq!(
        c.request_timeout(true),
        Some(std::time::Duration::from_secs(60 + 75))
    );
    assert!(ServerConfig::from_toml("permit_secs = 1").is_err());
}
