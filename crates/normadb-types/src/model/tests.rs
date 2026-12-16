use std::collections::BTreeSet;

use crate::id::{NodeId, Sha256};
use crate::time::TimestampUs;

use super::*;

#[test]
fn lifecycle_codes_and_transitions() {
    for l in Lifecycle::ALL {
        assert_eq!(Lifecycle::from_u8(l.as_u8()).unwrap(), l);
    }
    assert!(Lifecycle::from_u8(4).is_err());
    use Lifecycle::*;
    let allowed = [
        (Proposed, Verified),
        (Proposed, Rejected),
        (Verified, Retracted),
        (Verified, Verified),
    ];
    for a in Lifecycle::ALL {
        for b in Lifecycle::ALL {
            assert_eq!(
                a.can_transition_to(b),
                allowed.contains(&(a, b)),
                "{a}->{b}"
            );
        }
    }
    assert_eq!(serde_json::to_string(&Retracted).unwrap(), "\"retracted\"");
}

#[test]
fn flags() {
    let f = Flags::EMPTY.with(FLAG_REVERIFY_NEEDED);
    assert!(f.reverify_needed());
    assert!(f.validate().is_ok());
    assert!(Flags(1 << 3).validate().is_err());
    assert_eq!(Flags::pack_flag_mask(8).unwrap(), 0x100);
    assert!(Flags::pack_flag_mask(7).is_err());
    assert!(Flags::pack_flag_mask(32).is_err());
    assert_eq!(Flags(0xFFFF_FFFF).pack_bits(), PACK_FLAGS_MASK);
    assert_eq!(f.without(FLAG_REVERIFY_NEEDED), Flags::EMPTY);
    assert_eq!(
        RESERVED_MASK | PACK_FLAGS_MASK | FLAG_REVERIFY_NEEDED,
        u32::MAX
    );
}

#[test]
fn enums_serde() {
    assert_eq!(
        serde_json::to_string(&NodeClass::Container).unwrap(),
        "\"container\""
    );
    assert_eq!(
        serde_json::to_string(&CommitKind::Compaction).unwrap(),
        "\"compaction\""
    );
    assert_eq!(
        serde_json::to_string(&TargetType::Mention).unwrap(),
        "\"mention\""
    );
    for t in TargetType::ALL {
        let wire = serde_json::to_string(&t).unwrap();
        assert_eq!(wire, format!("\"{}\"", t.as_str()));
        assert_eq!(serde_json::from_str::<TargetType>(&wire).unwrap(), t);
        assert_eq!(t.as_str().parse::<TargetType>().unwrap(), t);
        assert_eq!(t.to_string(), t.as_str());
    }
    assert_eq!(
        serde_json::to_string(&TargetType::NodeAttrs).unwrap(),
        "\"node_attrs\""
    );
    assert!("bogus".parse::<TargetType>().is_err());
    assert!(serde_json::from_str::<TargetType>("\"bogus\"").is_err());
    assert!(TargetType::V1.iter().all(|t| t.is_item()));
    assert!(TargetType::Node.is_node() && !TargetType::Node.is_item());
    assert_eq!(
        erased_node_uri(NodeId::new(42).unwrap()),
        "urn:normadb:erased:42"
    );
    assert_eq!(
        serde_json::to_string(&Verdict::Approve).unwrap(),
        "\"approve\""
    );
    assert_eq!(
        serde_json::to_string(&Permission::Audit).unwrap(),
        "\"audit\""
    );
    assert_eq!(
        serde_json::to_string(&HiddenContextMode::Flag).unwrap(),
        "\"flag\""
    );
}

#[test]
fn acl_sets() {
    let a = AclSet::new(["team:b", "team:a", "team:b"], ["wall:x"]).unwrap();
    assert_eq!(a.allow(), ["team:a", "team:b"]);
    assert_eq!(a, AclSet::new(["team:a", "team:b"], ["wall:x"]).unwrap());
    assert!(AclSet::new(Vec::<String>::new(), ["wall:x"]).is_err());
    assert!(AclSet::new(["bad"], Vec::<String>::new()).is_err());
    assert!(AclSet::new([":x"], Vec::<String>::new()).is_err());
    assert!(AclSet::new(["x:"], Vec::<String>::new()).is_err());
    assert!(AclSet::new([format!("a:{}", "v".repeat(255))], Vec::<String>::new()).is_err());
    assert!(AclSet::new([format!("a:{}", "v".repeat(254))], Vec::<String>::new()).is_ok());

    let c = |ls: &[&str]| ls.iter().map(|s| s.to_string()).collect::<BTreeSet<_>>();
    assert!(a.satisfies(&c(&["team:a"])));
    assert!(!a.satisfies(&c(&["team:a", "wall:x"])));
    assert!(!a.satisfies(&c(&["team:c"])));
    assert!(AclSet::public().satisfies(&BTreeSet::new()));
    let walled = AclSet::new(["public"], ["public"]).unwrap();
    assert!(!walled.satisfies(&BTreeSet::new()));

    let j = serde_json::to_string(&a).unwrap();
    assert_eq!(j, r#"{"allow":["team:a","team:b"],"deny":["wall:x"]}"#);
    let back: AclSet = serde_json::from_str(r#"{"allow":["team:b","team:a"]}"#).unwrap();
    assert_eq!(back.allow(), ["team:a", "team:b"]);
    assert!(serde_json::from_str::<AclSet>(r#"{"allow":[]}"#).is_err());
}

fn many_labels(n: usize) -> Vec<String> {
    (0..n).map(|i| format!("team:{i:05}")).collect()
}

#[test]
fn acl_set_label_limit() {
    assert!(AclSet::new(many_labels(MAX_ACL_LABELS), Vec::<String>::new()).is_ok());
    let e = AclSet::new(many_labels(MAX_ACL_LABELS + 1), Vec::<String>::new()).unwrap_err();
    assert_eq!(e.code(), crate::ErrorCode::InvalidRequest);
    let mut all = many_labels(MAX_ACL_LABELS + 1);
    let deny = all.split_off(MAX_ACL_LABELS / 2);
    let e = AclSet::new(all.clone(), deny.clone()).unwrap_err();
    assert_eq!(e.code(), crate::ErrorCode::InvalidRequest);
    assert!(AclSet::new(all, deny.into_iter().skip(1)).is_ok());
    let mut doubled = many_labels(MAX_ACL_LABELS);
    doubled.extend(many_labels(MAX_ACL_LABELS));
    assert_eq!(
        AclSet::new(doubled, Vec::<String>::new())
            .unwrap()
            .allow()
            .len(),
        MAX_ACL_LABELS
    );
    let json = |n: usize| {
        serde_json::json!({ "allow": many_labels(n), "deny": Vec::<String>::new() }).to_string()
    };
    assert!(serde_json::from_str::<AclSet>(&json(MAX_ACL_LABELS)).is_ok());
    assert!(serde_json::from_str::<AclSet>(&json(MAX_ACL_LABELS + 1)).is_err());
}

#[test]
fn identity_label_limit() {
    let id = |labels: Vec<String>| Identity::new("p", "c", labels, ["db"], [Permission::Read]);
    let ok = id(many_labels(MAX_ACL_LABELS - 1)).unwrap();
    assert_eq!(ok.labels.len(), MAX_ACL_LABELS);
    let mut with_public = many_labels(MAX_ACL_LABELS - 1);
    with_public.push(PUBLIC_LABEL.to_owned());
    assert_eq!(id(with_public).unwrap().labels.len(), MAX_ACL_LABELS);
    let e = id(many_labels(MAX_ACL_LABELS)).unwrap_err();
    assert_eq!(e.code(), crate::ErrorCode::InvalidRequest);
    let e = id(many_labels(MAX_ACL_LABELS + 1)).unwrap_err();
    assert_eq!(e.code(), crate::ErrorCode::InvalidRequest);
    assert!(check_label_count("x", MAX_ACL_LABELS).is_ok());
    assert!(check_label_count("x", MAX_ACL_LABELS + 1).is_err());

    let json = |n: usize| {
        serde_json::json!({
            "principal": "p",
            "principal_class": "c",
            "labels": many_labels(n),
            "databases": ["db"],
            "permissions": ["read"],
        })
        .to_string()
    };
    let back: Identity = serde_json::from_str(&json(MAX_ACL_LABELS - 1)).unwrap();
    assert_eq!(back, ok);
    assert!(serde_json::from_str::<Identity>(&json(MAX_ACL_LABELS)).is_err());
    assert!(serde_json::from_str::<Identity>(&json(MAX_ACL_LABELS + 1)).is_err());
    let round: Identity = serde_json::from_str(&serde_json::to_string(&ok).unwrap()).unwrap();
    assert_eq!(round, ok);
    let bad = r#"{"principal":"p","principal_class":"c","labels":["bad"],"databases":[],"permissions":[]}"#;
    assert!(serde_json::from_str::<Identity>(bad).is_err());
}

#[test]
fn version_key_order() {
    let n1 = NodeId::new(1).unwrap();
    let n2 = NodeId::new(2).unwrap();
    let mut keys = [
        VersionKey::new(n2, ""),
        VersionKey::new(n1, "en"),
        VersionKey::new(n1, ""),
    ];
    keys.sort();
    assert_eq!(
        keys,
        [
            VersionKey::new(n1, ""),
            VersionKey::new(n1, "en"),
            VersionKey::new(n2, "")
        ]
    );
}

#[test]
fn settings_defaults_and_serde() {
    let s = DbSettings::default();
    assert_eq!(s.retention_secs, 2_592_000);
    assert_eq!(s.grace_secs, 259_200);
    assert_eq!(s.erase_deadline_secs, 604_800);
    assert_eq!(s.compaction.fanout, 8);
    assert_eq!(s.compaction.max_segment_passages, 33_554_432);
    assert_eq!(s.compaction.max_patch_ratio_milli, 100);
    let m: DbSettings = serde_json::from_str(
        r#"{"retention_secs": 2592000, "grace_secs": 259200,
            "state_history": "forever", "hidden_context": "silent"}"#,
    )
    .unwrap();
    assert_eq!(m, s);
    let t: DbSettings = serde_json::from_str(r#"{"state_history": 86400}"#).unwrap();
    assert_eq!(t.state_history, StateHistoryPolicy::Seconds(86400));
    assert_eq!(
        serde_json::to_value(t.state_history).unwrap(),
        serde_json::json!(86400)
    );
    assert!(serde_json::from_str::<StateHistoryPolicy>("\"never\"").is_err());
    assert!(serde_json::from_str::<StateHistoryPolicy>("-1").is_err());
    let rt: DbSettings = serde_json::from_value(serde_json::to_value(&s).unwrap()).unwrap();
    assert_eq!(rt, s);
}

#[test]
fn identity_adds_public() {
    let id = Identity::new("alice", "human", ["team:a"], ["ny-law"], [Permission::Read]).unwrap();
    assert!(id.labels.contains("public"));
    assert!(id.has_permission(Permission::Read) && !id.has_permission(Permission::Admin));
    assert!(id.may_use_database("ny-law"));
    assert!(Identity::new("x", "human", ["bad"], ["d"], []).is_err());
}

#[test]
fn source_serde() {
    let s = Source {
        uri: "https://example.org/a".into(),
        locator: None,
        retrieved_at: Some(TimestampUs(5)),
        sha256: Some(Sha256([0; 32])),
        producer: "extractor".into(),
        producer_version: Some("3.1".into()),
    };
    let v = serde_json::to_value(&s).unwrap();
    assert!(v.get("locator").is_none());
    assert_eq!(serde_json::from_value::<Source>(v).unwrap(), s);
}

#[test]
fn wal_settings_defaults_and_validation() {
    let w = WalSettings::default();
    assert_eq!(w.flush_max_entries, 32);
    assert_eq!(w.flush_max_bytes, 16 * 1024 * 1024);
    assert_eq!(w.flush_max_passages, 32_768);
    assert_eq!(w.flush_max_age_secs, 30);
    assert_eq!(w.hard_max_entries, 64);
    assert_eq!(w.hard_max_bytes, 64 * 1024 * 1024);
    assert_eq!(w.group_coalesce_ms, 0);
    assert!(w.is_default());
    w.validate().unwrap();

    let bad = [
        WalSettings {
            flush_max_entries: 0,
            ..w
        },
        WalSettings {
            flush_max_bytes: 0,
            ..w
        },
        WalSettings {
            flush_max_passages: 0,
            ..w
        },
        WalSettings {
            flush_max_age_secs: 0,
            ..w
        },
        WalSettings {
            hard_max_entries: 31,
            ..w
        },
        WalSettings {
            hard_max_bytes: w.flush_max_bytes - 1,
            ..w
        },
        WalSettings {
            group_coalesce_ms: MAX_WAL_GROUP_COALESCE_MS + 1,
            ..w
        },
    ];
    for b in bad {
        assert_eq!(
            b.validate().unwrap_err().code(),
            crate::ErrorCode::InvalidRequest,
            "{b:?}"
        );
    }
    let edge = WalSettings {
        hard_max_entries: w.flush_max_entries,
        hard_max_bytes: w.flush_max_bytes,
        group_coalesce_ms: MAX_WAL_GROUP_COALESCE_MS,
        ..w
    };
    edge.validate().unwrap();
    assert!(!edge.is_default());

    let partial: WalSettings = serde_json::from_str(r#"{"group_coalesce_ms": 5}"#).unwrap();
    assert_eq!(
        partial,
        WalSettings {
            group_coalesce_ms: 5,
            ..w
        }
    );
    assert!(serde_json::from_str::<WalSettings>(r#"{"bogus": 1}"#).is_err());
    let rt: WalSettings = serde_json::from_value(serde_json::to_value(edge).unwrap()).unwrap();
    assert_eq!(rt, edge);
}

#[test]
fn db_settings_default_serialization_is_stable() {
    let s = DbSettings::default();
    assert_eq!(s.wal, WalSettings::default());
    assert_eq!(s.draft_ttl_secs, DEFAULT_DRAFT_TTL_SECS);
    assert!(s.changelog_uris);
    let v = serde_json::to_value(&s).unwrap();
    assert_eq!(
        v,
        serde_json::json!({
            "retention_secs": 2592000,
            "grace_secs": 259200,
            "state_history": "forever",
            "hidden_context": "silent",
            "erase_deadline_secs": 604800,
            "compaction": {
                "fanout": 8,
                "max_segment_passages": 33554432,
                "max_patch_ratio_milli": 100
            }
        })
    );
    assert_eq!(
        crate::jcs::to_jcs_bytes(&s).unwrap(),
        br#"{"compaction":{"fanout":8,"max_patch_ratio_milli":100,"max_segment_passages":33554432},"erase_deadline_secs":604800,"grace_secs":259200,"hidden_context":"silent","retention_secs":2592000,"state_history":"forever"}"#
    );

    let custom = DbSettings {
        wal: WalSettings {
            flush_max_entries: 8,
            ..WalSettings::default()
        },
        draft_ttl_secs: 60,
        changelog_uris: false,
        ..DbSettings::default()
    };
    let cv = serde_json::to_value(&custom).unwrap();
    assert_eq!(cv["wal"]["flush_max_entries"], 8);
    assert_eq!(cv["draft_ttl_secs"], 60);
    assert_eq!(cv["changelog_uris"], false);
    let back: DbSettings = serde_json::from_value(cv).unwrap();
    assert_eq!(back, custom);

    let only_ttl = DbSettings {
        draft_ttl_secs: 7,
        ..DbSettings::default()
    };
    let ov = serde_json::to_value(&only_ttl).unwrap();
    assert!(ov.get("wal").is_none());
    assert!(ov.get("changelog_uris").is_none());
    assert_eq!(ov["draft_ttl_secs"], 7);
    assert!(serde_json::from_str::<DbSettings>(r#"{"wal": {"nope": 1}}"#).is_err());
}

#[test]
fn database_patterns() {
    for ok in [
        "*",
        "law",
        "tenant-acme-*",
        "a*",
        "A_b-9",
        &"x".repeat(64),
        &format!("{}*", "x".repeat(63)),
    ] {
        validate_database_pattern(ok).unwrap();
    }
    for bad in [
        "",
        "**",
        "a**",
        "*a",
        "a*b",
        "a b",
        "a/b*",
        &"x".repeat(65),
        &format!("{}*", "x".repeat(64)),
        "é",
    ] {
        assert!(validate_database_pattern(bad).is_err(), "{bad:?}");
    }
    assert!(validate_database_name("*").is_err());
    let any = DatabaseGrant::new("*", [Permission::Read]).unwrap();
    let prefix = DatabaseGrant::new("tenant-acme-*", [Permission::Read]).unwrap();
    let exact = DatabaseGrant::new("public-law", [Permission::Read]).unwrap();
    assert!(any.matches("anything") && any.matches(""));
    assert!(prefix.matches("tenant-acme-") && prefix.matches("tenant-acme-eu"));
    assert!(!prefix.matches("tenant-acm") && !prefix.matches("tenant-globex"));
    assert!(exact.matches("public-law") && !exact.matches("public-law-2"));
    assert_eq!(exact.pattern(), "public-law");
    assert!(exact.labels().is_none());
}

#[test]
fn database_grant_labels() {
    let g = DatabaseGrant::new("t-*", [Permission::Write, Permission::Read])
        .unwrap()
        .with_labels(["org:acme", "org:acme", "public"])
        .unwrap();
    assert_eq!(
        g.labels()
            .unwrap()
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>(),
        ["org:acme", "public"]
    );
    assert_eq!(
        g.permissions().iter().copied().collect::<Vec<_>>(),
        [Permission::Read, Permission::Write]
    );
    assert!(DatabaseGrant::new("t-*", [])
        .unwrap()
        .with_labels(["bad"])
        .is_err());
    let base = || DatabaseGrant::new("*", [Permission::Read]).unwrap();
    assert!(base().with_labels(many_labels(MAX_ACL_LABELS - 1)).is_ok());
    let mut with_public = many_labels(MAX_ACL_LABELS - 1);
    with_public.push(PUBLIC_LABEL.to_owned());
    assert!(base().with_labels(with_public).is_ok());
    let e = base().with_labels(many_labels(MAX_ACL_LABELS)).unwrap_err();
    assert_eq!(e.code(), crate::ErrorCode::InvalidRequest);

    let j = serde_json::to_string(&g).unwrap();
    assert_eq!(
        j,
        r#"{"pattern":"t-*","permissions":["read","write"],"labels":["org:acme","public"]}"#
    );
    assert_eq!(serde_json::from_str::<DatabaseGrant>(&j).unwrap(), g);
    let no_labels = serde_json::to_string(&base()).unwrap();
    assert_eq!(no_labels, r#"{"pattern":"*","permissions":["read"]}"#);
    assert_eq!(
        serde_json::from_str::<DatabaseGrant>(&no_labels).unwrap(),
        base()
    );
    assert!(
        serde_json::from_str::<DatabaseGrant>(r#"{"pattern":"a**","permissions":[]}"#).is_err()
    );
    assert!(
        serde_json::from_str::<DatabaseGrant>(r#"{"pattern":"a","permissions":[],"x":1}"#).is_err()
    );
    assert!(serde_json::from_str::<DatabaseGrant>(
        r#"{"pattern":"a","permissions":[],"labels":["bad"]}"#
    )
    .is_err());
}

#[test]
fn identity_without_grants_matches_flat_behaviour() {
    let id = Identity::new(
        "alice",
        "human",
        ["team:a"],
        ["ny-law"],
        [Permission::Read, Permission::Write],
    )
    .unwrap();
    assert!(id.grants().is_empty());
    assert!(id.may_access_database("ny-law"));
    assert!(!id.may_access_database("other"));
    assert_eq!(id.permissions_for("ny-law"), id.permissions);
    assert!(id.permissions_for("other").is_empty());
    assert_eq!(id.labels_for("ny-law").unwrap(), id.labels);
    assert_eq!(
        id.labels_for("other").unwrap(),
        BTreeSet::from([PUBLIC_LABEL.to_owned()])
    );
    let star = Identity::new(
        "cli",
        "automated",
        Vec::<String>::new(),
        [ANY_DATABASE],
        [Permission::Admin],
    )
    .unwrap();
    assert!(star.may_access_database("whatever"));
    assert!(!star.may_use_database("whatever"));
    assert_eq!(
        star.permissions_for("whatever"),
        BTreeSet::from([Permission::Admin])
    );
    let v = serde_json::to_value(&id).unwrap();
    assert!(v.get("grants").is_none());
}

#[test]
fn identity_grants_scope_permissions_and_labels() {
    let grants = vec![
        DatabaseGrant::new("public-eu-law", [Permission::Read])
            .unwrap()
            .with_labels(["tier:pro"])
            .unwrap(),
        DatabaseGrant::new(
            "tenant-acme",
            [
                Permission::Read,
                Permission::Write,
                Permission::Review,
                Permission::Erase,
            ],
        )
        .unwrap()
        .with_labels(["org:acme", "matter:m42"])
        .unwrap(),
        DatabaseGrant::new("tenant-*", [Permission::Audit]).unwrap(),
        DatabaseGrant::new("shared-*", [Permission::Read])
            .unwrap()
            .with_labels(["team:x"])
            .unwrap(),
        DatabaseGrant::new("shared-a", [Permission::Write])
            .unwrap()
            .with_labels(["team:y"])
            .unwrap(),
    ];
    let id = Identity::new(
        "svc",
        "automated",
        ["team:flat"],
        ["flat-db"],
        [Permission::Admin],
    )
    .unwrap()
    .with_grants(grants.clone())
    .unwrap();
    assert_eq!(id.grants(), grants.as_slice());
    let set = |ls: &[&str]| ls.iter().map(|s| (*s).to_owned()).collect::<BTreeSet<_>>();

    assert!(id.may_access_database("public-eu-law"));
    assert_eq!(
        id.permissions_for("public-eu-law"),
        BTreeSet::from([Permission::Read])
    );
    assert_eq!(
        id.labels_for("public-eu-law").unwrap(),
        set(&["public", "tier:pro"])
    );

    assert_eq!(
        id.permissions_for("tenant-acme"),
        BTreeSet::from([
            Permission::Read,
            Permission::Write,
            Permission::Review,
            Permission::Erase,
            Permission::Audit
        ])
    );
    assert_eq!(
        id.labels_for("tenant-acme").unwrap(),
        set(&["matter:m42", "org:acme", "public"])
    );

    assert!(id.may_access_database("tenant-globex"));
    assert_eq!(
        id.permissions_for("tenant-globex"),
        BTreeSet::from([Permission::Audit])
    );
    assert_eq!(id.labels_for("tenant-globex").unwrap(), id.labels);

    assert_eq!(
        id.permissions_for("shared-a"),
        BTreeSet::from([Permission::Read, Permission::Write])
    );
    assert_eq!(
        id.labels_for("shared-a").unwrap(),
        set(&["public", "team:x", "team:y"])
    );

    assert!(id.may_access_database("flat-db"));
    assert_eq!(
        id.permissions_for("flat-db"),
        BTreeSet::from([Permission::Admin])
    );
    assert_eq!(
        id.labels_for("flat-db").unwrap(),
        set(&["public", "team:flat"])
    );

    assert!(!id.may_access_database("globex"));
    assert!(id.permissions_for("globex").is_empty());
    assert_eq!(id.labels_for("globex").unwrap(), set(&["public"]));

    let dup = vec![
        DatabaseGrant::new("a", [Permission::Read]).unwrap(),
        DatabaseGrant::new("a", [Permission::Write]).unwrap(),
    ];
    assert!(id.clone().with_grants(dup).is_err());

    let json = serde_json::to_string(&id).unwrap();
    let back: Identity = serde_json::from_str(&json).unwrap();
    assert_eq!(back, id);
    let dup_json = r#"{"principal":"p","principal_class":"c","labels":[],"databases":[],"permissions":[],
        "grants":[{"pattern":"a","permissions":[]},{"pattern":"a","permissions":[]}]}"#;
    assert!(serde_json::from_str::<Identity>(dup_json).is_err());
}

#[test]
fn identity_grant_label_union_is_capped() {
    let half = MAX_ACL_LABELS / 2;
    let a: Vec<String> = (0..half).map(|i| format!("a:{i:05}")).collect();
    let b: Vec<String> = (0..half).map(|i| format!("b:{i:05}")).collect();
    let id = Identity::new("p", "c", Vec::<String>::new(), Vec::<String>::new(), [])
        .unwrap()
        .with_grants(vec![
            DatabaseGrant::new("x-*", [Permission::Read])
                .unwrap()
                .with_labels(a.clone())
                .unwrap(),
            DatabaseGrant::new("x-1", [Permission::Read])
                .unwrap()
                .with_labels(b)
                .unwrap(),
            DatabaseGrant::new("x-2", [Permission::Read])
                .unwrap()
                .with_labels(a.into_iter().take(half - 1))
                .unwrap(),
        ])
        .unwrap();
    let e = id.labels_for("x-1").unwrap_err();
    assert_eq!(e.code(), crate::ErrorCode::InvalidRequest);
    assert_eq!(id.labels_for("x-2").unwrap().len(), half + 1);
    assert_eq!(id.labels_for("x-3").unwrap().len(), half + 1);
}
