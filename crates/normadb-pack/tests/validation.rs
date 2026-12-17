//! Every validation rule of spec 05 rejects a malformed pack.

mod common;

use common::{assert_rejects, edit, errors_of, LEGAL, MINIMAL};
use normadb_pack::DomainPack;
use normadb_types::ErrorCode;

#[test]
fn baseline_is_valid() {
    DomainPack::parse(MINIMAL).unwrap();
}

#[test]
fn unknown_keys_are_rejected() {
    assert_rejects(
        &edit(
            MINIMAL,
            "normadb = \"0.1\"",
            "normadb = \"0.1\"\nauthor = \"x\"",
        ),
        "author",
    );
    assert_rejects(
        &edit(MINIMAL, "authority = 80", "authority = 80\nweight = 1"),
        "weight",
    );
    assert_rejects(
        &format!("{MINIMAL}\n[unknown_section]\nx = 1\n"),
        "unknown_section",
    );
    assert_rejects(
        &edit(MINIMAL, "type = \"acyclic\"", "type = \"acyclic\"\nfoo = 1"),
        "foo",
    );
    assert_rejects(
        &edit(MINIMAL, "type = \"acyclic\"", "type = \"cyclic\""),
        "cyclic",
    );
    assert_rejects(
        &edit(
            MINIMAL,
            "when = \"valid_at_event\"",
            "when = \"valid_at_event\", hops = 2",
        ),
        "hops",
    );
}

#[test]
fn bad_enum_values_and_types_are_rejected() {
    assert_rejects(
        &edit(MINIMAL, "class = \"authority\"", "class = \"law\""),
        "law",
    );
    assert_rejects(
        &edit(MINIMAL, "text = \"optional\"", "text = \"maybe\""),
        "maybe",
    );
    assert_rejects(&edit(MINIMAL, "metric = \"dot\"", "metric = \"l2\""), "l2");
    assert_rejects(&edit(MINIMAL, "clip = 0.5", "clip = \"half\""), "half");
    assert_rejects(&edit(MINIMAL, "rank = 10", "rank = 300"), "rank");
    assert_rejects(
        &edit(MINIMAL, "authority = 80", "authority = -1"),
        "authority",
    );
    assert_rejects(
        &edit(MINIMAL, "excerpt = \"target_span\"", "excerpt = \"all\""),
        "all",
    );
}

#[test]
fn every_error_is_reported_not_only_the_first() {
    let text = edit(
        &edit(
            &edit(MINIMAL, "id = \"mini\"", "id = \"Mini\""),
            "version = \"0.1.0\"",
            "version = \"one\"",
        ),
        "tokenizer = \"unicode_v1\"",
        "tokenizer = \"icu\"",
    );
    let err = DomainPack::parse(&text).unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidRequest);
    assert_eq!(err.details().len(), 3, "{:#?}", err.details());
    for d in err.details() {
        assert_eq!(d.rule.as_deref(), Some("pack"));
        assert!(d.target.as_ref().unwrap()["path"].is_string());
    }
}

#[test]
fn identity() {
    assert_rejects(&edit(MINIMAL, "id = \"mini\"", "id = \"Mini\""), "pack.id");
    assert_rejects(
        &edit(MINIMAL, "version = \"0.1.0\"", "version = \"1.0\""),
        "pack.version",
    );
    assert_rejects(
        &edit(MINIMAL, "normadb = \"0.1\"", "normadb = \"0.2\""),
        "pack.normadb",
    );
    DomainPack::parse(&edit(
        MINIMAL,
        "version = \"0.1.0\"",
        "version = \"2.3.4-rc.1+b7\"",
    ))
    .unwrap();
}

#[test]
fn names_must_match_the_grammar() {
    assert_rejects(
        &edit(MINIMAL, "name = \"section\"", "name = \"Section\""),
        "node_kind[0].name",
    );
    assert_rejects(
        &edit(MINIMAL, "name = \"machine\"", "name = \"9machine\""),
        "tier[0].name",
    );
    assert_rejects(
        &edit(MINIMAL, "name = \"issuer\"", "name = \"is-suer\""),
        "facet[0].name",
    );
    let long = "a".repeat(65);
    assert_rejects(
        &edit(
            MINIMAL,
            "name = \"overrule_reopens\"",
            &format!("name = \"{long}\""),
        ),
        "trigger[0].name",
    );
    assert_rejects(
        &edit(MINIMAL, "name = \"definitions\"", "name = \"Defs\""),
        "rule[0].name",
    );
}

#[test]
fn tiers_classes_flags() {
    assert_rejects(
        &edit(MINIMAL, "name = \"expert\"", "name = \"machine\""),
        "duplicate tier name",
    );
    assert_rejects(
        &edit(MINIMAL, "rank = 30", "rank = 10"),
        "duplicate tier rank",
    );
    assert_rejects(
        &format!("{MINIMAL}\n[[principal_class]]\nname = \"human\"\n"),
        "duplicate principal_class name",
    );
    assert_rejects(&edit(MINIMAL, "bit = 8", "bit = 7"), "outside 8..=31");
    assert_rejects(&edit(MINIMAL, "bit = 8", "bit = 0"), "outside 8..=31");
    assert_rejects(&edit(MINIMAL, "bit = 8", "bit = 32"), "outside 8..=31");
    DomainPack::parse(&edit(MINIMAL, "bit = 8", "bit = 31")).unwrap();
    assert_rejects(
        &edit(MINIMAL, "name = \"disputed\"", "name = \"reverify_needed\""),
        "built in",
    );
    assert_rejects(
        &format!("{MINIMAL}\n[[flag]]\nname = \"other\"\nbit = 8\n"),
        "duplicate flag bit",
    );
}

#[test]
fn edge_kinds() {
    assert_rejects(&edit(MINIMAL, "id = 2", "id = 1"), "duplicate edge kind id");
    assert_rejects(
        &edit(MINIMAL, "to = [\"term\"]", "to = [\"nothing\"]"),
        "unknown node kind or class reference \"nothing\"",
    );
    assert_rejects(
        &edit(
            MINIMAL,
            "from = [\"class:authority\"]",
            "from = [\"class:law\"]",
        ),
        "class:law",
    );
    assert_rejects(
        &edit(MINIMAL, "from = [\"class:authority\"]", "from = []"),
        "at least one node kind",
    );
    assert_rejects(
        &edit(MINIMAL, "category = 0\n", ""),
        "required when negative = true",
    );
    assert_rejects(
        &edit(MINIMAL, "category = 0", "category = 64"),
        "outside 0..64",
    );
    DomainPack::parse(&edit(MINIMAL, "category = 0", "category = 63")).unwrap();
    assert_rejects(
        &edit(
            MINIMAL,
            "evidence = \"required\"",
            "evidence = \"required\"\ncategory = 1",
        ),
        "only allowed when negative = true",
    );
    assert_rejects(
        &edit(MINIMAL, "\"255\" = \"overruled\"", "\"256\" = \"x\""),
        "severity_labels",
    );
    assert_rejects(
        &edit(MINIMAL, "\"255\" = \"overruled\"", "\"high\" = \"x\""),
        "severity_labels",
    );
    assert_rejects(
        &edit(MINIMAL, "\"255\" = \"overruled\"", "\"007\" = \"x\""),
        "severity_labels",
    );
}

#[test]
fn graph_priority() {
    assert_rejects(
        &edit(
            MINIMAL,
            "\"authority_desc\", \"valid_from_desc\"]",
            "\"authority_desc\", \"valid_from_desc\", \"verified_first\"]",
        ),
        "duplicate priority component",
    );
    assert_rejects(
        &edit(
            MINIMAL,
            "\"valid_from_desc\"]",
            "\"valid_from_desc\", \"valid_from_asc\"]",
        ),
        "only once",
    );
    assert_rejects(
        &edit(MINIMAL, "\"severity_desc\"", "\"severity\""),
        "severity",
    );
}

#[test]
fn invariants() {
    assert_rejects(
        &edit(
            MINIMAL,
            "edge_kinds = [\"overrules\"]",
            "edge_kinds = [\"nope\"]",
        ),
        "invariant[0].edge_kinds",
    );
    assert_rejects(
        &edit(MINIMAL, "edge_kinds = [\"overrules\"]", "edge_kinds = []"),
        "at least one edge kind",
    );
    assert_rejects(
        &edit(
            MINIMAL,
            "edge_kinds = [\"overrules\"]",
            "edge_kinds = [\"overrules\"]\nmax_depth = 0",
        ),
        "max_depth",
    );
    assert_rejects(
        &edit(
            MINIMAL,
            "relation = \"src_le_dst\"",
            "relation = \"src_eq_dst\"",
        ),
        "src_eq_dst",
    );
    assert_rejects(
        &edit(
            MINIMAL,
            "edge_kind = \"defined_by\"\nrelation",
            "edge_kind = \"nope\"\nrelation",
        ),
        "invariant[1].edge_kind",
    );
    assert_rejects(
        &edit(MINIMAL, "scope = \"any_day\"", "scope = \"weekly\""),
        "weekly",
    );
    assert_rejects(
        &edit(MINIMAL, "endpoint = \"both\"", "endpoint = \"either\""),
        "either",
    );
    assert_rejects(&edit(MINIMAL, "min = 1", "min = 0"), "invariant[4].min");
    assert_rejects(
        &edit(
            MINIMAL,
            "node_kind = \"term\"\nedge_kind = \"defined_by\"\ndirection = \"out\"",
            "node_kind = \"term\"\nedge_kind = \"defined_by\"\ndirection = \"in\"",
        ),
        "can never have In edges",
    );
    assert_rejects(
        &edit(
            MINIMAL,
            "edge_kind = \"overrules\"\nkeys",
            "node_kind = \"section\"\nedge_kind = \"overrules\"\nkeys",
        ),
        "exactly one of node_kind and edge_kind",
    );
    assert_rejects(
        &edit(MINIMAL, "edge_kind = \"overrules\"\nkeys", "keys"),
        "exactly one of node_kind and edge_kind",
    );
    assert_rejects(
        &edit(MINIMAL, "keys = [\"reason\"]", "keys = []"),
        "at least one key",
    );
    assert_rejects(
        &edit(MINIMAL, "key = \"slug\"", "key = \"\""),
        "invariant[6].key",
    );
    assert_rejects(
        &edit(MINIMAL, "within = \"scope\"", "within = \"galaxy\""),
        "galaxy",
    );
}

#[test]
fn triggers() {
    let t0 = "event = \"edge_verified\"\nedge_kind = \"overrules\"\nanchor = \"dst\"";
    assert_rejects(
        &edit(MINIMAL, t0, "event = \"edge_verified\"\nanchor = \"dst\""),
        "required for edge events",
    );
    assert_rejects(
        &edit(
            MINIMAL,
            t0,
            "event = \"edge_retracted\"\nedge_kind = \"overrules\"",
        ),
        "trigger[0].anchor",
    );
    assert_rejects(
        &edit(MINIMAL, t0, "event = \"edge_verified\"\nedge_kind = \"overrules\"\nanchor = \"dst\"\nnode_kind = \"section\""),
        "not allowed for edge events",
    );
    let t1 = "event = \"version_ended\"\nnode_kind = \"section\"";
    assert_rejects(
        &edit(MINIMAL, t1, "event = \"version_retracted\""),
        "required for version events",
    );
    assert_rejects(
        &edit(
            MINIMAL,
            t1,
            "event = \"version_ended\"\nnode_kind = \"section\"\nanchor = \"src\"",
        ),
        "not allowed for version events",
    );
    assert_rejects(
        &edit(
            MINIMAL,
            t1,
            "event = \"version_ended\"\nnode_kind = \"section\"\nedge_kind = \"overrules\"",
        ),
        "not allowed for version events",
    );
    assert_rejects(
        &edit(MINIMAL, "set_flag = \"disputed\"", "set_flag = \"stale\""),
        "unknown flag",
    );
    assert_rejects(
        &edit(MINIMAL, "max_targets = 10", "max_targets = 0"),
        "max_targets",
    );
    assert_rejects(
        &edit(
            MINIMAL,
            "select = { edge_kind = \"uses_term\"",
            "select = { edge_kind = \"nope\"",
        ),
        "trigger[0].select.edge_kind",
    );
    assert_rejects(
        &edit(
            MINIMAL,
            "direction = \"out\", when = \"valid_at_event\"",
            "direction = \"in\", when = \"valid_at_event\"",
        ),
        "no anchor node can have",
    );
    assert_rejects(
        &edit(MINIMAL, "target = \"edges\"", "target = \"nodes\""),
        "nodes",
    );
}

#[test]
fn review_rules() {
    assert_rejects(
        &edit(
            MINIMAL,
            "kinds = [\"section\"]\ntier",
            "kinds = [\"uses_term\"]\ntier",
        ),
        "unknown node kind",
    );
    assert_rejects(
        &edit(MINIMAL, "kinds = [\"section\"]\ntier", "kinds = []\ntier"),
        "omit kinds",
    );
    assert_rejects(
        &edit(MINIMAL, "tier = \"expert\"", "tier = \"guru\""),
        "unknown tier",
    );
    assert_rejects(
        &edit(MINIMAL, "min_approvals = 2", "min_approvals = 0"),
        "min_approvals",
    );
    assert_rejects(
        &edit(
            MINIMAL,
            "allowed_classes = [\"human\"]",
            "allowed_classes = [\"robot\"]",
        ),
        "unknown principal class",
    );
    assert_rejects(
        &edit(
            MINIMAL,
            "allowed_classes = [\"human\"]",
            "allowed_classes = []",
        ),
        "allowed_classes",
    );
    assert_rejects(
        &edit(
            MINIMAL,
            "entity = \"edge\"\nmin_approvals = 1",
            "entity = \"edge\"\nkinds = [\"section\"]\nmin_approvals = 1",
        ),
        "unknown edge kind",
    );
    assert_rejects(
        &edit(MINIMAL, "entity = \"edge\"", "entity = \"node\""),
        "node",
    );
}

#[test]
fn facets() {
    assert_rejects(
        &edit(MINIMAL, "max_values = 16", "max_values = 0"),
        "max_values",
    );
    assert_rejects(
        &edit(MINIMAL, "key = \"issuer\"", "key = \"\""),
        "facet[0].key",
    );
    assert_rejects(
        &format!("{MINIMAL}\n[[facet]]\nname = \"issuer2\"\non = \"node\"\nkey = \"issuer\"\nmax_values = 4\n"),
        "already indexes",
    );
    assert_rejects(&edit(MINIMAL, "on = \"node\"", "on = \"edge\""), "edge");
}

#[test]
fn vector_spaces() {
    assert_rejects(&edit(MINIMAL, "dim = 64", "dim = 7"), "outside 8..=8192");
    assert_rejects(&edit(MINIMAL, "dim = 64", "dim = 8193"), "outside 8..=8192");
    DomainPack::parse(&edit(MINIMAL, "dim = 64", "dim = 8192")).unwrap();
    assert_rejects(
        &edit(MINIMAL, "clip = 0.5", "clip = \"auto\""),
        "requires metric = \"cosine\"",
    );
    assert_rejects(
        &edit(MINIMAL, "clip = 0.5", "clip = 0.0"),
        "finite and positive",
    );
    assert_rejects(
        &edit(MINIMAL, "clip = 0.5", "clip = -1"),
        "finite and positive",
    );
    assert_rejects(&edit(MINIMAL, "clip = 0.5", "clip = inf"), "non-finite");
    DomainPack::parse(&edit(MINIMAL, "clip = 0.5", "clip = 2")).unwrap();
    let mut many = MINIMAL.to_owned();
    for i in 0..7 {
        many.push_str(&format!(
            "\n[[vector_space]]\nname = \"v{i}\"\ndim = 8\nmetric = \"dot\"\nclip = 1.0\n"
        ));
    }
    assert_rejects(&many, "9 vector spaces declared");
}

#[test]
fn patterns() {
    let re = "regex = '(?i)sec\\.\\s*\\d+'";
    assert_rejects(&edit(MINIMAL, re, "regex = '(?m)^sec'"), "inline flag 'm'");
    assert_rejects(&edit(MINIMAL, re, "regex = '(?s).'"), "inline flag 's'");
    assert_rejects(&edit(MINIMAL, re, "regex = '(unclosed'"), "not valid RE2");
    assert_rejects(&edit(MINIMAL, re, "regex = '(?=look)ahead'"), "look-around");
    assert_rejects(
        &edit(MINIMAL, re, "regex = 'a*'"),
        "matches the empty string",
    );
    assert_rejects(&edit(MINIMAL, re, "regex = '(a)\\1'"), "not valid RE2");
    let long = "a".repeat(1025);
    assert_rejects(
        &edit(MINIMAL, re, &format!("regex = '{long}'")),
        "1025 bytes",
    );
    let ok = "a".repeat(1024);
    DomainPack::parse(&edit(MINIMAL, re, &format!("regex = '{ok}'"))).unwrap();
    assert_rejects(
        &edit(
            MINIMAL,
            "normalize = \"collapse_space\"",
            "normalize = \"trim\"",
        ),
        "trim",
    );
}

#[test]
fn analyzers() {
    assert_rejects(
        &edit(
            MINIMAL,
            "tokenizer = \"unicode_v1\"",
            "tokenizer = \"icu_v1\"",
        ),
        "unknown registry tokenizer",
    );
    assert_rejects(
        &edit(
            MINIMAL,
            "filters = [\"nfkc_v1\", \"lowercase_v1\"]",
            "filters = [\"nfkc_v1\", \"lowercase_v2\"]",
        ),
        "unknown registry filter \"lowercase_v2\"",
    );
    assert_rejects(
        &edit(MINIMAL, "atomic = [\"sec\"]", "atomic = [\"nope\"]"),
        "unknown pattern",
    );
    assert_rejects(
        &edit(MINIMAL, "atomic = [\"sec\"]", "atomic = [\"sec\", \"sec\"]"),
        "duplicate pattern",
    );
    assert_rejects(
        &edit(MINIMAL, "name = \"fr_stem\"", "name = \"exact\""),
        "duplicate analyzer name",
    );
    let all = "filters = [\"lowercase_v1\", \"nfkc_v1\", \"strip_marks_v1\", \"ascii_fold_v1\", \"ar_normalize_v1\", \"ar_light10_v1\", \"en_porter2_v1\", \"fr_snowball_v1\", \"de_snowball_v1\", \"es_snowball_v1\", \"da_snowball_v1\", \"no_snowball_v1\", \"sv_snowball_v1\", \"fi_snowball_v1\"]";
    DomainPack::parse(&edit(
        MINIMAL,
        "filters = [\"lowercase_v1\", \"fr_snowball_v1\"]",
        all,
    ))
    .unwrap();
    for tokenizer in ["whitespace_v1", "cjk_bigram_v1"] {
        DomainPack::parse(&edit(
            MINIMAL,
            "tokenizer = \"unicode_v1\"",
            &format!("tokenizer = \"{tokenizer}\""),
        ))
        .unwrap();
    }
}

#[test]
fn lexical_fields_and_bm25() {
    assert_rejects(
        &edit(
            MINIMAL,
            "analyzer = \"exact\"\nboost = 150",
            "analyzer = \"nope\"\nboost = 150",
        ),
        "unknown analyzer \"nope\"",
    );
    assert_rejects(
        &edit(MINIMAL, "{ fr = \"fr_stem\" }", "{ fr = \"de_stem\" }"),
        "analyzer_by_variant.fr",
    );
    assert_rejects(
        &edit(MINIMAL, "boost = 150", "boost = 1001"),
        "exceeds 1000",
    );
    DomainPack::parse(&edit(MINIMAL, "boost = 150", "boost = 1000")).unwrap();
    assert_rejects(
        &edit(MINIMAL, "source = \"title\"", "source = \"body\""),
        "body",
    );
    assert_rejects(
        &edit(MINIMAL, "k1_milli = 1200", "k1_milli = 10001"),
        "bm25.k1_milli",
    );
    assert_rejects(
        &edit(MINIMAL, "b_milli = 750", "b_milli = 1001"),
        "bm25.b_milli",
    );
    let mut many = MINIMAL.to_owned();
    for i in 0..7 {
        many.push_str(&format!(
            "\n[[lexical_field]]\nname = \"f{i}\"\nsource = \"passage\"\nanalyzer = \"exact\"\n"
        ));
    }
    assert_rejects(&many, "9 lexical fields declared");
}

#[test]
fn rerank() {
    assert_rejects(
        &edit(
            MINIMAL,
            "flag = \"reverify_needed\"\npenalty",
            "flag = \"stale\"\npenalty",
        ),
        "rerank.flag[0].flag",
    );
    assert_rejects(
        &edit(MINIMAL, "penalty = 100", "penalty = -1"),
        "rerank.negative.penalty",
    );
    assert_rejects(
        &edit(MINIMAL, "vector_weight = 1", "vector_weight = -1"),
        "rerank.vector_weight",
    );
    assert_rejects(
        &format!("{MINIMAL}\n[[rerank.authority]]\nlevel = 80\nbonus = 1\n"),
        "duplicate level",
    );
    assert_rejects(
        &edit(
            MINIMAL,
            "[[rerank.recency]]\nmax_age_days = 365",
            "[[rerank.recency]]\nmax_days = 365",
        ),
        "max_days",
    );
}

#[test]
fn closure_profiles() {
    let steps = "steps = [{ edge_kind = \"uses_term\", direction = \"out\" },\n         { edge_kind = \"defined_by\", direction = \"out\" }]";
    assert_rejects(
        &edit(
            MINIMAL,
            steps,
            "steps = [{ edge_kind = \"uses_term\", direction = \"out\" }, { edge_kind = \"defined_by\", direction = \"out\" }, { edge_kind = \"uses_term\", direction = \"in\" }]",
        ),
        "one or two steps, not 3",
    );
    assert_rejects(
        &edit(MINIMAL, steps, "steps = []"),
        "one or two steps, not 0",
    );
    assert_rejects(
        &edit(
            MINIMAL,
            steps,
            "steps = [{ edge_kind = \"nope\", direction = \"out\" }]",
        ),
        "steps[0].edge_kind",
    );
    assert_rejects(
        &edit(
            MINIMAL,
            steps,
            "steps = [{ edge_kind = \"uses_term\", direction = \"out\", hops = 1 }]",
        ),
        "hops",
    );
    assert_rejects(
        &edit(
            MINIMAL,
            "seed_kinds = [\"section\"]",
            "seed_kinds = [\"chapter\"]",
        ),
        "unknown node kind \"chapter\"",
    );
    assert_rejects(
        &edit(MINIMAL, "seed_kinds = [\"section\"]", "seed_kinds = []"),
        "seed_kinds",
    );
    assert_rejects(
        &edit(
            MINIMAL,
            "seed_kinds = [\"section\"]",
            "seed_kinds = [\"term\"]",
        ),
        "can never have Out edges",
    );
    assert_rejects(
        &edit(
            MINIMAL,
            steps,
            "steps = [{ edge_kind = \"uses_term\", direction = \"out\" }, { edge_kind = \"overrules\", direction = \"out\" }]",
        ),
        "no node reached by step 1",
    );
    assert_rejects(&edit(MINIMAL, "limit = 5", "limit = 0"), "limit");
    assert_rejects(
        &edit(MINIMAL, "max_nodes = 10", "max_nodes = 0"),
        "max_nodes",
    );
    assert_rejects(
        &format!("{MINIMAL}\n[[closure_profile]]\nname = \"default\"\nmax_nodes = 1\nnegative_per_seed = 0\n"),
        "duplicate closure_profile name",
    );
}

#[test]
fn reference_pack_mutations() {
    let three = edit(
        LEGAL,
        "steps = [{ edge_kind = \"implements\", direction = \"in\" }]",
        "steps = [{ edge_kind = \"implements\", direction = \"in\" }, { edge_kind = \"interprets\", direction = \"in\" }, { edge_kind = \"cites\", direction = \"in\" }]",
    );
    assert_rejects(&three, "one or two steps, not 3");
    let msgs = errors_of(&edit(LEGAL, "bit = 9", "bit = 3"));
    assert_eq!(msgs.len(), 1, "{msgs:?}");
}

#[test]
fn removed_keys_are_rejected() {
    assert_rejects(
        &edit(
            MINIMAL,
            "authority = 80",
            "authority = 80\nnon_overlap = true",
        ),
        "non_overlap",
    );
    assert_rejects(
        &edit(common::LEGAL, "supersession = false", "non_overlap = false"),
        "non_overlap",
    );
    assert_rejects(
        &edit(
            MINIMAL,
            "event = \"version_ended\"",
            "event = \"version_closed\"",
        ),
        "version_closed",
    );
    assert_rejects(
        &edit(
            common::CLINICAL,
            "event = \"version_ended\"",
            "event = \"version_closed\"",
        ),
        "version_closed",
    );
}

#[test]
fn assertion_keys() {
    assert_rejects(
        &edit(
            MINIMAL,
            "authority = 80",
            "authority = 80\nassertion = \"always\"",
        ),
        "always",
    );
    assert_rejects(
        &edit(MINIMAL, "category = 0", "category = 0\nassertion = true"),
        "assertion",
    );
    assert_rejects(
        &edit(
            MINIMAL,
            "authority = 80",
            "authority = 80\nsupersession = \"yes\"",
        ),
        "supersession",
    );
    let with = |body: &str| {
        edit(
            MINIMAL,
            "normadb = \"0.1\"\n",
            &format!("normadb = \"0.1\"\n\n[assertion]\n{body}\n"),
        )
    };
    assert!(DomainPack::parse(&with("label = \"published_at\"")).is_ok());
    assert_rejects(
        &with("label = \"published_at\"\nformat = \"iso\""),
        "format",
    );
    assert_rejects(&with("label = \"Published At\""), "assertion.label");
    assert_rejects(&with("label = \"\""), "assertion.label");
    assert_rejects(
        &with(&format!("label = \"{}\"", "a".repeat(65))),
        "assertion.label",
    );
    assert_rejects(&with("label = 3"), "label");
}

#[test]
fn asserted_at_priority_components() {
    let tuple = |t: &str| {
        edit(
            MINIMAL,
            "\"authority_desc\", \"valid_from_desc\"]",
            &format!("\"authority_desc\", \"valid_from_desc\"{t}]"),
        )
    };
    assert!(DomainPack::parse(&tuple(", \"asserted_at_desc\"")).is_ok());
    assert!(DomainPack::parse(&tuple(", \"asserted_at_asc\"")).is_ok());
    assert_rejects(
        &tuple(", \"asserted_at_desc\", \"asserted_at_asc\""),
        "asserted_at_desc and asserted_at_asc may appear only once",
    );
    assert_rejects(
        &tuple(", \"asserted_at_asc\", \"asserted_at_asc\""),
        "duplicate priority component",
    );
    assert_rejects(&tuple(", \"asserted_at\""), "asserted_at");
}

#[test]
fn variant_scoped_review_rules() {
    let rule = |kinds: &str, variants: &str, min: u32| {
        format!(
            "\n[[review_rule]]\nentity = \"version\"\nkinds = [{kinds}]\nvariants = [{variants}]\nmin_approvals = {min}\n"
        )
    };
    let scoped = format!("{MINIMAL}{}", rule("\"section\"", "\"ar\"", 1));
    let parsed = DomainPack::parse(&scoped).unwrap();
    assert_eq!(parsed.definition().review_rule.len(), 3);
    assert_eq!(
        parsed.definition().review_rule[2].variants.as_deref(),
        Some(["ar".to_owned()].as_slice())
    );

    let disjoint = format!(
        "{scoped}{}{}",
        rule("\"section\"", "\"fr\"", 2),
        rule("\"term\"", "\"ar\"", 3)
    );
    DomainPack::parse(&disjoint).unwrap();

    let themed = |tier: &str, min: u32| {
        rule("\"section\"", "\"ar\"", min).replace(
            &format!("min_approvals = {min}"),
            &format!("tier = \"{tier}\"\nmin_approvals = {min}"),
        )
    };
    let tiers = format!("{MINIMAL}{}{}", themed("machine", 1), themed("expert", 2));
    DomainPack::parse(&tiers).unwrap();

    let overlap = format!(
        "{scoped}{}",
        rule("\"section\", \"term\"", "\"ar\", \"fr\"", 2)
    );
    assert_rejects(&overlap, "same node kind and variant");

    let empty = format!("{MINIMAL}{}", rule("\"section\"", "", 1));
    assert_rejects(&empty, "variants");

    let edge = format!(
        "{MINIMAL}\n[[review_rule]]\nentity = \"edge\"\nvariants = [\"en\"]\nmin_approvals = 1\n"
    );
    assert_rejects(&edge, "variants");
}
