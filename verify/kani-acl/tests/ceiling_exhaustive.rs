use std::collections::BTreeSet;

use jsonwebtoken::{encode, EncodingKey, Header};
use normad::auth::OidcVerifier;
use normad::{CeilingEntry, OidcConfig};
use normadb_kani_acl::spec::{subsets, PUBLIC};
use normadb_types::model::Permission;
use serde_json::{json, Value};

const SECRET: &str = "kani-acl-ceiling-secret-0123456789abcdef";

const FLAT_LABELS: [&str; 5] = [
    "group:acme:eng",
    "group:acmex:x",
    "team:a",
    "teamx:a",
    "public",
];

const FLAT_DBS: [&str; 3] = ["acme-1", "acme-*", "*"];

const GRANT_PATTERNS: [&str; 4] = ["acme-1", "acme-*", "*", "law"];

const GRANT_LABELS: [Option<&[&str]>; 5] = [
    None,
    Some(&[]),
    Some(&["group:acme:eng"]),
    Some(&["team:a"]),
    Some(&["teamx:a"]),
];

const PROBE_DBS: [&str; 6] = ["acme-1", "acme-2", "acmex", "law", "law2", "other"];

struct SpecEntry {
    databases: &'static [&'static str],
    prefixes: &'static [&'static str],
}

fn pattern_covers_db(pattern: &str, db: &str) -> bool {
    match pattern.strip_suffix('*') {
        Some(prefix) => db.starts_with(prefix),
        None => pattern == db,
    }
}

fn ceiling_admits(ceiling: &[SpecEntry], db: &str, label: &str) -> bool {
    label == PUBLIC
        || ceiling.iter().any(|e| {
            e.databases.iter().any(|p| pattern_covers_db(p, db))
                && e.prefixes.iter().any(|p| label.starts_with(p))
        })
}

fn config(ceiling: &[SpecEntry]) -> OidcConfig {
    let mut c = OidcConfig::hs256("iss", "aud", SECRET);
    c.grants_claim = Some("grants".to_owned());
    c.default_ceiling = Some(
        ceiling
            .iter()
            .map(|e| CeilingEntry {
                databases: e.databases.iter().map(|s| (*s).to_owned()).collect(),
                permissions: vec![Permission::Read],
                label_prefixes: e.prefixes.iter().map(|s| (*s).to_owned()).collect(),
                principal_classes: vec!["human".to_owned()],
            })
            .collect(),
    );
    c
}

fn token(labels: &[&str], dbs: &[&str], grants: &[(&str, Option<&[&str]>)]) -> String {
    let grants: Vec<Value> = grants
        .iter()
        .map(|(p, l)| match l {
            Some(l) => json!({"pattern": p, "permissions": ["read"], "labels": l}),
            None => json!({"pattern": p, "permissions": ["read"]}),
        })
        .collect();
    let claims = json!({
        "iss": "iss",
        "aud": "aud",
        "exp": 4_000_000_000u64,
        "sub": "p",
        "labels": labels,
        "databases": dbs,
        "permissions": ["read"],
        "grants": grants,
    });
    encode(
        &Header::default(),
        &claims,
        &EncodingKey::from_secret(SECRET.as_bytes()),
    )
    .expect("encodable claims")
}

fn grant_lists() -> Vec<Vec<(&'static str, Option<&'static [&'static str]>)>> {
    let mut one = Vec::new();
    for p in GRANT_PATTERNS {
        for l in GRANT_LABELS {
            one.push((p, l));
        }
    }
    let mut out = vec![Vec::new()];
    for a in &one {
        out.push(vec![*a]);
        for b in &one {
            out.push(vec![*a, *b]);
        }
    }
    out
}

fn check(ceiling: &[SpecEntry]) -> (usize, usize) {
    let verifier = OidcVerifier::new(&config(ceiling)).expect("valid config");
    let grants = grant_lists();
    let (mut accepted, mut total) = (0usize, 0usize);
    for labels in subsets(&FLAT_LABELS) {
        for dbs in subsets(&FLAT_DBS) {
            for g in &grants {
                total += 1;
                let Ok(identity) = verifier.verify(&token(&labels, &dbs, g)) else {
                    continue;
                };
                accepted += 1;
                for db in PROBE_DBS {
                    if !identity.may_access_database(db) {
                        continue;
                    }
                    let held: BTreeSet<String> = identity.labels_for(db).expect("few labels");
                    for l in &held {
                        assert!(
                            ceiling_admits(ceiling, db, l),
                            "label {l:?} on {db:?} beyond the ceiling: labels {labels:?} dbs {dbs:?} grants {g:?}"
                        );
                    }
                }
            }
        }
    }
    (accepted, total)
}

#[test]
fn verified_identity_never_holds_a_label_beyond_its_ceiling() {
    let narrow = [
        SpecEntry {
            databases: &["acme-*"],
            prefixes: &["group:acme:"],
        },
        SpecEntry {
            databases: &["law"],
            prefixes: &["team:"],
        },
    ];
    let (accepted, total) = check(&narrow);
    assert!(accepted > 0 && accepted < total, "{accepted} of {total}");
    let open_one = [
        SpecEntry {
            databases: &["acme-1"],
            prefixes: &[""],
        },
        SpecEntry {
            databases: &["*"],
            prefixes: &[],
        },
    ];
    let (accepted, total) = check(&open_one);
    assert!(accepted > 0 && accepted < total, "{accepted} of {total}");
}
