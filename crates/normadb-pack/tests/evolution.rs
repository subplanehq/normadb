//! Pack change classification (spec 05 §11).
#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use common::{edit, CLINICAL, LEGAL, MINIMAL};
use normadb_pack::{classify_pack_change, AffectedSidecars, DomainPack, PackChangeResult};
use normadb_types::ErrorCode;

fn classify(old: &str, new: &str) -> normadb_types::Result<PackChangeResult> {
    classify_pack_change(
        &DomainPack::parse(old).unwrap(),
        &DomainPack::parse(new).unwrap(),
    )
}

fn layout(old: &str, new: &str) -> AffectedSidecars {
    match classify(old, new).unwrap() {
        PackChangeResult::Layout { affected_sidecars } => affected_sidecars,
        PackChangeResult::Online => panic!("expected a layout change"),
    }
}

fn forbidden(old: &str, new: &str) -> Vec<String> {
    let err = classify(old, new).expect_err("expected a forbidden change");
    assert_eq!(err.code(), ErrorCode::PackChangeForbidden);
    assert_eq!(err.http_status(), 422);
    err.details().iter().map(|d| d.message.clone()).collect()
}

fn online(old: &str, new: &str) {
    assert_eq!(classify(old, new).unwrap(), PackChangeResult::Online);
}

#[test]
fn identical_pack_is_online() {
    online(LEGAL, LEGAL);
    online(CLINICAL, CLINICAL);
    online(MINIMAL, &format!("# a comment\n{MINIMAL}"));
}

#[test]
fn additions_are_online() {
    online(
        MINIMAL,
        &edit(MINIMAL, "version = \"0.1.0\"", "version = \"0.2.0\""),
    );
    online(
        MINIMAL,
        &format!("{MINIMAL}\n[[tier]]\nname = \"gold\"\nrank = 40\n"),
    );
    online(
        MINIMAL,
        &format!("{MINIMAL}\n[[flag]]\nname = \"stale\"\nbit = 9\n"),
    );
    online(
        MINIMAL,
        &format!("{MINIMAL}\n[[principal_class]]\nname = \"model\"\n"),
    );
    online(
        MINIMAL,
        &format!("{MINIMAL}\n[[node_kind]]\nname = \"chapter\"\nclass = \"container\"\nauthority = 0\ntext = \"none\"\n"),
    );
    online(
        MINIMAL,
        &format!("{MINIMAL}\n[[edge_kind]]\nname = \"cites\"\nid = 9\nfrom = [\"section\"]\nto = [\"section\"]\n"),
    );
    online(
        MINIMAL,
        &format!("{MINIMAL}\n[[vector_space]]\nname = \"small\"\ndim = 16\nmetric = \"cosine\"\nclip = \"auto\"\n"),
    );
}

#[test]
fn rules_and_ranking_changes_are_online() {
    online(MINIMAL, &edit(MINIMAL, "max = 1", "max = 2"));
    online(
        MINIMAL,
        &edit(MINIMAL, "max_targets = 10", "max_targets = 20"),
    );
    online(
        MINIMAL,
        &edit(MINIMAL, "min_approvals = 2", "min_approvals = 3"),
    );
    online(MINIMAL, &edit(MINIMAL, "limit = 5", "limit = 6"));
    online(MINIMAL, &edit(MINIMAL, "bonus = 3000000", "bonus = 1"));
    online(MINIMAL, &edit(MINIMAL, "penalty = 100", "penalty = 200"));
    online(MINIMAL, &edit(MINIMAL, "k1_milli = 1200", "k1_milli = 900"));
    online(MINIMAL, &edit(MINIMAL, "boost = 150", "boost = 120"));
    online(
        MINIMAL,
        &edit(MINIMAL, "max_values = 16", "max_values = 32"),
    );
    online(
        MINIMAL,
        &edit(
            MINIMAL,
            "evidence = \"required\"",
            "evidence = \"optional\"",
        ),
    );
    online(
        MINIMAL,
        &edit(MINIMAL, "text = \"optional\"", "text = \"required\""),
    );
    online(
        MINIMAL,
        &edit(
            MINIMAL,
            "\"255\" = \"overruled\"",
            "\"200\" = \"overruled\"",
        ),
    );
    let no_profile = &MINIMAL[..MINIMAL.find("[[closure_profile]]").unwrap()];
    online(MINIMAL, no_profile);
    online(MINIMAL, &edit(MINIMAL, "clip = \"auto\"", "clip = 0.5"));
}

#[test]
fn graph_priority_change_is_layout() {
    let a = layout(
        MINIMAL,
        &edit(
            MINIMAL,
            "\"verified_first\", \"negative_first\"",
            "\"negative_first\", \"verified_first\"",
        ),
    );
    assert!(a.graph && !a.hints && !a.bitmaps);
    assert!(a.lexical_fields.is_empty() && a.vector_spaces.is_empty());
}

#[test]
fn authority_change_is_layout() {
    let a = layout(MINIMAL, &edit(MINIMAL, "authority = 80", "authority = 85"));
    assert!(a.graph && a.bitmaps && !a.hints);
}

#[test]
fn negative_and_category_changes_are_layout() {
    let a = layout(MINIMAL, &edit(MINIMAL, "category = 0", "category = 5"));
    assert!(!a.graph && a.hints);
    let a = layout(
        MINIMAL,
        &edit(MINIMAL, "negative = true\ncategory = 0\n", ""),
    );
    assert!(a.graph && a.hints);
}

#[test]
fn facet_changes_are_layout() {
    let a = layout(MINIMAL, &format!("{MINIMAL}\n[[facet]]\nname = \"court\"\non = \"node\"\nkey = \"court\"\nmax_values = 8\n"));
    assert!(a.bitmaps && !a.graph);
    let removed = edit(
        MINIMAL,
        "[[facet]]\nname = \"issuer\"\non = \"node\"\nkey = \"issuer\"\nmax_values = 16\n",
        "",
    );
    assert!(layout(MINIMAL, &removed).bitmaps);
    assert!(
        layout(
            MINIMAL,
            &edit(MINIMAL, "key = \"issuer\"", "key = \"publisher\"")
        )
        .bitmaps
    );
}

#[test]
fn analyzer_pattern_and_field_changes_are_layout() {
    let a = layout(
        MINIMAL,
        &edit(
            MINIMAL,
            "normalize = \"collapse_space\"",
            "normalize = \"remove_space\"",
        ),
    );
    assert_eq!(
        a.lexical_fields
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>(),
        ["body", "title"]
    );
    assert!(!a.graph);
    let a = layout(
        MINIMAL,
        &edit(
            MINIMAL,
            "filters = [\"lowercase_v1\", \"fr_snowball_v1\"]",
            "filters = [\"lowercase_v1\"]",
        ),
    );
    assert_eq!(
        a.lexical_fields
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>(),
        ["body"]
    );
    let a = layout(MINIMAL, &format!("{MINIMAL}\n[[lexical_field]]\nname = \"extra\"\nsource = \"passage\"\nanalyzer = \"fr_stem\"\n"));
    assert_eq!(
        a.lexical_fields
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>(),
        ["extra"]
    );
    let a = layout(MINIMAL, &edit(MINIMAL, "[[lexical_field]]\nname = \"title\"\nsource = \"title\"\nanalyzer = \"exact\"\nboost = 150\n", ""));
    assert_eq!(
        a.lexical_fields
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>(),
        ["title"]
    );
    let unused = format!("{MINIMAL}\n[[analyzer]]\nname = \"spare\"\ntokenizer = \"unicode_v1\"\n");
    online(
        &unused,
        &edit(
            &unused,
            "name = \"spare\"\ntokenizer = \"unicode_v1\"",
            "name = \"spare\"\ntokenizer = \"whitespace_v1\"",
        ),
    );
}

#[test]
fn renamed_analyzers_and_patterns_are_online() {
    online(MINIMAL, &MINIMAL.replace("\"exact\"", "\"verbatim\""));
    online(MINIMAL, &MINIMAL.replace("\"sec\"", "\"section_number\""));
}

#[test]
fn source_variant_and_positions_changes_are_layout() {
    for (from, to) in [
        ("source = \"title\"", "source = \"passage\""),
        ("boost = 150", "boost = 150\npositions = true"),
        (
            "boost = 150",
            "boost = 150\nanalyzer_by_variant = { fr = \"fr_stem\" }",
        ),
    ] {
        let a = layout(MINIMAL, &edit(MINIMAL, from, to));
        assert_eq!(a.lexical_fields.into_iter().collect::<Vec<_>>(), ["title"]);
    }
}

#[test]
fn clip_change_is_layout() {
    let a = layout(MINIMAL, &edit(MINIMAL, "clip = 0.5", "clip = 0.25"));
    assert_eq!(
        a.vector_spaces
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>(),
        ["raw"]
    );
    let a = layout(MINIMAL, &edit(MINIMAL, "clip = \"auto\"", "clip = 0.4"));
    assert_eq!(
        a.vector_spaces
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>(),
        ["default"]
    );
}

#[test]
fn several_layout_changes_combine() {
    let new = edit(
        &edit(
            &edit(LEGAL, "authority = 60", "authority = 65"),
            "clip = \"auto\"",
            "clip = 0.2",
        ),
        "k1_milli = 1200",
        "k1_milli = 1000",
    );
    let a = layout(LEGAL, &new);
    assert!(a.graph && a.bitmaps && !a.hints);
    assert_eq!(a.vector_spaces.len(), 1);
    assert!(a.lexical_fields.is_empty());
}

#[test]
fn identity_and_permanent_ordinals_are_forbidden() {
    let m = forbidden(MINIMAL, &edit(MINIMAL, "id = \"mini\"", "id = \"maxi\""));
    assert!(m[0].contains("pack id changed"), "{m:?}");
    let m = forbidden(MINIMAL, &edit(MINIMAL, "id = 3", "id = 4"));
    assert!(m[0].contains("id changed from 3 to 4"), "{m:?}");
    let m = forbidden(MINIMAL, &edit(MINIMAL, "rank = 30", "rank = 40"));
    assert!(m[0].contains("rank changed"), "{m:?}");
    let m = forbidden(MINIMAL, &edit(MINIMAL, "bit = 8", "bit = 9"));
    assert!(m[0].contains("bit changed"), "{m:?}");
    let m = forbidden(
        MINIMAL,
        &edit(MINIMAL, "class = \"entity\"", "class = \"claim\""),
    );
    assert!(m[0].contains("class changed"), "{m:?}");
    let m = forbidden(MINIMAL, &edit(MINIMAL, "dim = 64", "dim = 128"));
    assert!(m[0].contains("dim changed"), "{m:?}");
    let m = forbidden(
        MINIMAL,
        &edit(
            MINIMAL,
            "metric = \"dot\"\nclip = 0.5",
            "metric = \"cosine\"\nclip = 0.5",
        ),
    );
    assert!(m[0].contains("metric changed"), "{m:?}");
}

#[test]
fn removals_and_renames_are_forbidden() {
    let m = forbidden(
        LEGAL,
        &edit(LEGAL, "name = \"transitional\"", "name = \"transition\""),
    );
    assert!(
        m[0].contains("flag \"transitional\" removed or renamed"),
        "{m:?}"
    );
    let no_auto = edit(
        &edit(LEGAL, "[[principal_class]]\nname = \"automated\"\n", ""),
        "allowed_classes = [\"human\", \"automated\"]",
        "allowed_classes = [\"human\"]",
    );
    let m = forbidden(LEGAL, &no_auto);
    assert!(m[0].contains("principal class \"automated\""), "{m:?}");
    let m = forbidden(
        MINIMAL,
        &edit(MINIMAL, "name = \"machine\"", "name = \"robot\""),
    );
    assert!(m[0].contains("tier \"machine\""), "{m:?}");
    let renamed_vs = edit(MINIMAL, "name = \"raw\"", "name = \"raw2\"");
    assert!(forbidden(MINIMAL, &renamed_vs)[0].contains("vector space \"raw\""));
    let renamed = MINIMAL.replace("\"overrules\"", "\"overturns\"");
    let m = forbidden(MINIMAL, &renamed);
    assert!(
        m[0].contains("edge kind \"overrules\" removed or renamed"),
        "{m:?}"
    );
    let renamed = MINIMAL.replace("\"term\"", "\"concept\"");
    let m = forbidden(MINIMAL, &renamed);
    assert!(
        m[0].contains("node kind \"term\" removed or renamed"),
        "{m:?}"
    );
}

#[test]
fn every_forbidden_change_is_listed() {
    let new = edit(
        &edit(
            &edit(
                &edit(MINIMAL, "id = \"mini\"", "id = \"other\""),
                "id = 3",
                "id = 7",
            ),
            "bit = 8",
            "bit = 12",
        ),
        "dim = 64",
        "dim = 32",
    );
    let new = edit(&new, "authority = 80", "authority = 1");
    let m = forbidden(MINIMAL, &new);
    assert_eq!(m.len(), 4, "{m:#?}");
    let err = classify(MINIMAL, &new).unwrap_err();
    for d in err.details() {
        assert_eq!(d.rule.as_deref(), Some("pack_change"));
        assert!(d.target.is_some());
    }
}

#[test]
fn legal_to_clinical_is_forbidden() {
    let m = forbidden(LEGAL, CLINICAL);
    assert!(m.iter().any(|x| x.contains("pack id changed")));
    assert!(m
        .iter()
        .any(|x| x.contains("node kind \"statute_section\"")));
    assert!(m
        .iter()
        .any(|x| x.contains("vector space \"default\" dim changed")));
}

#[test]
fn supersession_change_is_forbidden_both_ways() {
    let m = forbidden(
        MINIMAL,
        &edit(
            MINIMAL,
            "authority = 80",
            "authority = 80\nsupersession = false",
        ),
    );
    assert_eq!(m.len(), 1, "{m:?}");
    assert!(
        m[0].contains("\"section\" supersession changed from true to false"),
        "{m:?}"
    );
    online(
        MINIMAL,
        &edit(
            MINIMAL,
            "authority = 80",
            "authority = 80\nsupersession = true",
        ),
    );
    let m = forbidden(
        LEGAL,
        &edit(LEGAL, "supersession = false", "supersession = true"),
    );
    assert!(
        m[0].contains("\"judgment\" supersession changed from false to true"),
        "{m:?}"
    );
    let m = forbidden(
        CLINICAL,
        &edit(CLINICAL, "supersession = false", "supersession = true"),
    );
    assert!(
        m[0].contains("\"safety_communication\" supersession"),
        "{m:?}"
    );
    let both = edit(
        &edit(
            MINIMAL,
            "authority = 80",
            "authority = 80\nsupersession = false",
        ),
        "class = \"entity\"",
        "class = \"claim\"",
    );
    assert_eq!(forbidden(MINIMAL, &both).len(), 2);
}

#[test]
fn assertion_changes_are_online() {
    let required_node = edit(
        MINIMAL,
        "authority = 80",
        "authority = 80\nassertion = \"required\"",
    );
    online(MINIMAL, &required_node);
    online(&required_node, MINIMAL);
    let required_edge = edit(
        MINIMAL,
        "category = 0",
        "category = 0\nassertion = \"required\"",
    );
    online(MINIMAL, &required_edge);
    online(&required_edge, MINIMAL);
    online(
        LEGAL,
        &LEGAL.replace("assertion = \"required\"\n", "assertion = \"optional\"\n"),
    );
    let labelled = |l: &str| {
        edit(
            MINIMAL,
            "normadb = \"0.1\"\n",
            &format!("normadb = \"0.1\"\n\n[assertion]\nlabel = \"{l}\"\n"),
        )
    };
    online(MINIMAL, &labelled("published_at"));
    online(&labelled("published_at"), &labelled("filed_at"));
    online(&labelled("filed_at"), MINIMAL);
    online(
        LEGAL,
        &edit(LEGAL, "label = \"published_at\"", "label = \"enacted_at\""),
    );
}

#[test]
fn asserted_at_priority_change_is_layout() {
    let with = |t: &str| {
        edit(
            MINIMAL,
            "\"valid_from_desc\"]",
            &format!("\"valid_from_desc\"{t}]"),
        )
    };
    let a = layout(MINIMAL, &with(", \"asserted_at_desc\""));
    assert!(a.graph && !a.hints && !a.bitmaps, "{a:?}");
    let a = layout(
        &with(", \"asserted_at_desc\""),
        &with(", \"asserted_at_asc\""),
    );
    assert!(a.graph && !a.hints && !a.bitmaps, "{a:?}");
}
