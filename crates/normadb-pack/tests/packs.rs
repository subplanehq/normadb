//! The reference packs parse, validate and compile.

mod common;

use common::{CLINICAL, LEGAL, MINIMAL};
use normadb_pack::model::*;
use normadb_pack::DomainPack;
use normadb_types::ErrorCode;

fn edge_allows(p: &DomainPack, edge: &str, src: &str, dst: &str) -> bool {
    p.edge_allows_src(edge, src) && p.edge_allows_dst(edge, dst)
}

#[test]
fn legal_pack_parses_and_validates() {
    let p = DomainPack::parse(LEGAL).unwrap();
    assert_eq!(p.id(), "legal");
    assert_eq!(p.version(), "1.0.0");
    let d = p.definition();
    assert_eq!(d.tier.len(), 3);
    assert_eq!(d.principal_class.len(), 3);
    assert_eq!(d.node_kind.len(), 9);
    assert_eq!(d.edge_kind.len(), 16);
    assert_eq!(d.invariant.len(), 6);
    assert_eq!(d.trigger.len(), 3);
    assert_eq!(d.review_rule.len(), 4);
    assert_eq!(d.facet.len(), 3);
    assert_eq!(d.pattern.len(), 3);
    assert_eq!(d.analyzer.len(), 4);
    assert_eq!(d.lexical_field.len(), 3);
    assert_eq!(d.closure_profile.len(), 2);
    assert_eq!(d.closure_profile[0].rule.len(), 7);

    let judgment = p.node_kind_by_name("judgment").unwrap();
    assert!(!judgment.supersession);
    assert_eq!(judgment.text, TextRequirement::Required);
    let section = p.node_kind_by_name("statute_section").unwrap();
    assert!(section.supersession);
    assert_eq!(section.class, NodeClass::Authority);
    assert_eq!(section.authority, 80);
    assert_eq!(
        p.node_kind_by_name("court").unwrap().text,
        TextRequirement::None
    );
    assert_eq!(d.trigger[0].max_targets, 1_000_000);
    assert!(d.review_rule[3].distinct_principals);
    assert!(!d.edge_kind[0].negative);

    let overrules = p.edge_kind_by_name("overrules").unwrap();
    assert_eq!(overrules.id, 12);
    assert!(overrules.negative);
    assert_eq!(overrules.category, Some(1));
    assert_eq!(overrules.evidence, EvidenceRequirement::Required);
    assert_eq!(overrules.severity_labels["255"], "overruled");
    assert_eq!(p.edge_kind_by_id(16).unwrap().name, "cites");
    assert!(p.edge_kind_by_id(99).is_none());
    assert!(p.is_negative_kind_id(3));
    assert!(!p.is_negative_kind_id(1));
    assert_eq!(p.tier_by_name("counsel"), Some(30));
    assert_eq!(p.tier_by_rank(20).unwrap().name, "reviewed");
    assert!(p.tier_by_rank(25).is_none());
    assert_eq!(p.flag_mask("translation"), Some(1 << 8));
    assert_eq!(p.flag_mask("reverify_needed"), Some(1));
    assert_eq!(p.flag_name_by_bit(9), Some("transitional"));
    assert_eq!(p.flag_name_by_bit(0), Some("reverify_needed"));
    assert_eq!(p.flag_mask("transitional"), Some(1 << 9));
    assert_eq!(p.known_flags_mask(), 1 | (1 << 8) | (1 << 9));
    assert!(p.has_principal_class("automated"));
    assert_eq!(p.facet_by_name("court").unwrap().max_values, 16384);
    assert_eq!(
        p.lexical_field_by_name("body_stem")
            .unwrap()
            .analyzer_for("ar"),
        "ar_stem"
    );
    assert_eq!(
        p.lexical_field_by_name("body_stem")
            .unwrap()
            .analyzer_for("de"),
        "en_stem"
    );
    assert_eq!(p.analyzer_by_name("exact").unwrap().atomic.len(), 3);
    assert_eq!(
        p.pattern_by_name("usc_citation").unwrap().normalize,
        PatternNormalize::CollapseSpace
    );
    assert_eq!(
        p.closure_profile_by_name("statute_only").unwrap().max_nodes,
        20
    );
    assert_eq!(p.definition().bm25.k1_milli, 1200);

    let vs = p.vector_space_by_name("default").unwrap();
    assert_eq!(vs.clip, ClipSpec::Auto);
    assert_eq!(vs.resolved_clip().to_bits(), 0.125f32.to_bits());

    assert!(edge_allows(&p, "part_of", "statute_section", "instrument"));
    assert!(edge_allows(&p, "part_of", "judgment", "instrument"));
    assert!(edge_allows(&p, "part_of", "instrument", "instrument"));
    assert!(!edge_allows(&p, "part_of", "holding", "instrument"));
    assert!(!edge_allows(&p, "part_of", "statute_section", "court"));
    assert!(edge_allows(&p, "cites", "holding", "guidance"));
    assert!(!edge_allows(&p, "cites", "court", "guidance"));
    assert!(!edge_allows(&p, "nope", "holding", "guidance"));
    assert!(!edge_allows(&p, "cites", "nope", "guidance"));

    let r = &d.rerank;
    assert_eq!(r.authority_bonus(100), 4_000_000);
    assert_eq!(r.authority_bonus(90), 3_000_000);
    assert_eq!(r.authority_bonus(49), 0);
    assert_eq!(r.recency_bonus(10), 500_000);
    assert_eq!(r.recency_bonus(731), 0);

    assert_eq!(p.toml(), LEGAL);
}

#[test]
fn clinical_pack_parses_and_validates() {
    let p = DomainPack::parse(CLINICAL).unwrap();
    assert_eq!(p.id(), "clinical");
    let d = p.definition();
    assert_eq!(d.node_kind.len(), 10);
    assert_eq!(d.edge_kind.len(), 12);
    assert_eq!(d.invariant.len(), 5);
    assert!(matches!(
        &d.invariant[4],
        InvariantDef::UniqueAttr {
            within: UniqueScope::Database,
            ..
        }
    ));
    let t = &d.trigger[1];
    assert_eq!(t.event, TriggerEvent::VersionEnded);
    assert_eq!(t.node_kind.as_deref(), Some("label_section"));
    assert_eq!(t.anchor, None);
    assert_eq!(
        p.facet_by_name("population").unwrap().on,
        FacetTarget::Version
    );
    assert_eq!(
        p.pattern_by_name("dose").unwrap().normalize,
        PatternNormalize::RemoveSpace
    );
    let vs = p.vector_space_by_name("default").unwrap();
    assert_eq!(vs.dim, 768);
    assert_eq!(
        vs.resolved_clip().to_bits(),
        normadb_arith::vector::auto_clip(768).to_bits()
    );
    assert_eq!(d.rerank.recency_bonus(400), 500_000);
    assert_eq!(d.rerank.recency_bonus(365), 1_500_000);
    assert!(edge_allows(
        &p,
        "withdraws",
        "safety_communication",
        "product"
    ));
    assert_ne!(p.hash(), DomainPack::parse(LEGAL).unwrap().hash());
}

#[test]
fn minimal_pack_covers_every_section() {
    let p = DomainPack::parse(MINIMAL).unwrap();
    let d = p.definition();
    assert_eq!(d.invariant.len(), 7);
    let types: Vec<_> = d.invariant.iter().map(InvariantDef::type_name).collect();
    assert_eq!(
        types,
        [
            "acyclic",
            "authority_order",
            "cardinality",
            "edge_valid_within",
            "required_edge",
            "required_attr",
            "unique_attr"
        ]
    );
    assert!(matches!(
        d.invariant[0],
        InvariantDef::Acyclic { max_depth: 16, .. }
    ));
    assert_eq!(
        p.vector_space_by_name("raw").unwrap().clip,
        ClipSpec::Value(0.5)
    );
    assert_eq!(p.lexical_field_by_name("body").unwrap().boost, 100);
    assert!(AuthorityRelation::SrcLeDst.holds(3, 3));
    assert!(!AuthorityRelation::SrcLtDst.holds(3, 3));
    assert!(AuthorityRelation::SrcGtDst.holds(4, 3));
    assert!(AuthorityRelation::SrcGeDst.holds(3, 3));
}

#[test]
fn defaults_when_optional_sections_are_absent() {
    let text = r#"
[pack]
id = "tiny"
version = "1.0.0"
normadb = "0.1"
"#;
    let p = DomainPack::parse(text).unwrap();
    let d = p.definition();
    assert_eq!(d.bm25.k1_milli, 1200);
    assert_eq!(d.bm25.b_milli, 750);
    assert_eq!(d.rerank.rrf_k, 60);
    assert_eq!(d.rerank.vector_weight, 1);
    assert!(d.graph.priority.is_empty());
    assert!(d.pack.description.is_none());
}

#[test]
fn toml_syntax_error_is_invalid_request() {
    let err = DomainPack::parse("[pack\nid = 1").unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidRequest);
}

#[test]
fn reference_packs_declare_assertion() {
    let legal = DomainPack::parse(LEGAL).unwrap();
    let clinical = DomainPack::parse(CLINICAL).unwrap();
    assert_eq!(
        legal.definition().assertion.label.as_deref(),
        Some("published_at")
    );
    assert_eq!(
        clinical.definition().assertion.label.as_deref(),
        Some("published_at")
    );

    for e in &legal.definition().edge_kind {
        assert_eq!(
            legal.is_edge_assertion_required(&e.name),
            e.negative,
            "edge kind {}",
            e.name
        );
    }
    assert!(legal.is_edge_assertion_required("overrules"));
    assert!(!legal.is_edge_assertion_required("cites"));
    assert!(!legal.is_edge_assertion_required("nope"));

    for k in &legal.definition().node_kind {
        assert_eq!(k.assertion, AssertionRequirement::Optional);
        assert!(!legal.is_node_assertion_required(&k.name));
    }
    assert_eq!(legal.supersession("judgment"), Some(false));
    assert_eq!(legal.supersession("statute_section"), Some(true));
    assert_eq!(legal.supersession("nope"), None);
    assert_eq!(clinical.supersession("safety_communication"), Some(false));
    assert_eq!(clinical.supersession("label_section"), Some(true));
    assert!(!clinical.is_node_assertion_required("label_section"));
}

#[test]
fn assertion_table_and_kind_requirements_are_optional() {
    let p = DomainPack::parse(MINIMAL).unwrap();
    assert_eq!(p.definition().assertion.label.as_deref(), None);
    assert!(p.definition().assertion.is_default());
    assert!(!p.is_node_assertion_required("section"));
    assert!(!p.is_edge_assertion_required("overrules"));

    let text = common::edit(
        MINIMAL,
        "authority = 80\n",
        "authority = 80\nassertion = \"required\"\nsupersession = false\n",
    );
    let text = common::edit(
        &text,
        "category = 0\n",
        "category = 0\nassertion = \"required\"\n",
    );
    let text = common::edit(
        &text,
        "normadb = \"0.1\"\n",
        "normadb = \"0.1\"\n\n[assertion]\nlabel = \"filed_at\"\n",
    );
    let p = DomainPack::parse(&text).unwrap();
    assert_eq!(p.definition().assertion.label.as_deref(), Some("filed_at"));
    assert!(p.is_node_assertion_required("section"));
    assert!(!p.is_node_assertion_required("term"));
    assert_eq!(p.supersession("section"), Some(false));
    assert!(p.is_edge_assertion_required("overrules"));
    assert!(!p.is_edge_assertion_required("uses_term"));

    let empty = common::edit(
        MINIMAL,
        "normadb = \"0.1\"\n",
        "normadb = \"0.1\"\n\n[assertion]\n",
    );
    assert_eq!(
        DomainPack::parse(&empty)
            .unwrap()
            .definition()
            .assertion
            .label
            .as_deref(),
        None
    );
}

#[test]
fn a_parsed_pack_answers_with_compiled_analyzers() {
    let p = DomainPack::parse(LEGAL).unwrap();
    for (field, variant, want) in [
        ("body_stem", "ar", "ar_stem"),
        ("body_stem", "fr", "fr_stem"),
        ("body_stem", "en", "en_stem"),
        ("body_stem", "", "en_stem"),
        ("body", "ar", "exact"),
    ] {
        assert_eq!(p.field_analyzer(field, variant).unwrap().name(), want);
    }
    assert!(p.field_analyzer("nope", "en").is_none());
    let tokens = p
        .field_analyzer("body_stem", "en")
        .unwrap()
        .analyze("See 42 U.S.C. § 1983 and the running courts");
    assert!(tokens.iter().any(|t| t == "42 U.S.C. § 1983"), "{tokens:?}");
    assert!(tokens.iter().any(|t| t == "run"), "{tokens:?}");
}
