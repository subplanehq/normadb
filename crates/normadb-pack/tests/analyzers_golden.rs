//! Golden vectors for the analyzers declared by `packs/legal.pack.toml` and
//! `packs/clinical.pack.toml`, plus the cross-cutting rules of spec 04 §9
//! (255-byte tokens) and spec 09 §6.2 (64 query terms).
#![expect(
    clippy::expect_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

use std::collections::{BTreeMap, BTreeSet};

use normadb_pack::analyzers::{
    AnalyzerConfig, AtomicPatternSpec, CompiledAnalyzer, NormalizeMode, MAX_QUERY_TERMS,
    MAX_TOKEN_BYTES,
};

fn pattern(name: &str, regex: &str, normalize: NormalizeMode) -> AtomicPatternSpec {
    AtomicPatternSpec {
        name: name.into(),
        regex: regex.into(),
        normalize,
    }
}

fn analyzer(atomic: &[AtomicPatternSpec], filters: &[&str]) -> CompiledAnalyzer {
    CompiledAnalyzer::compile(&AnalyzerConfig {
        name: "test".into(),
        tokenizer: "unicode_v1".into(),
        atomic: atomic.to_vec(),
        filters: filters.iter().map(|s| s.to_string()).collect(),
    })
    .expect("analyzer compiles")
}

fn usc_citation() -> AtomicPatternSpec {
    pattern(
        "usc_citation",
        r"\d+\s+U\.S\.C\.\s+§+\s*\d+[A-Za-z]?(\([A-Za-z0-9]+\))*",
        NormalizeMode::CollapseSpace,
    )
}

fn article_number() -> AtomicPatternSpec {
    pattern(
        "article_number",
        r"(?i)(art(icle|\.)?|section|sec\.|§)\s*\d+([.\-]\d+)*(\s*(bis|ter|quater))?",
        NormalizeMode::CollapseSpace,
    )
}

fn ar_article_number() -> AtomicPatternSpec {
    pattern(
        "ar_article_number",
        r"(المادة|الفصل)\s+[0-9٠-٩]+",
        NormalizeMode::CollapseSpace,
    )
}

fn legal_exact() -> CompiledAnalyzer {
    analyzer(
        &[usc_citation(), article_number(), ar_article_number()],
        &["nfkc_v1", "lowercase_v1"],
    )
}

fn legal_en_stem() -> CompiledAnalyzer {
    analyzer(
        &[usc_citation(), article_number()],
        &["nfkc_v1", "lowercase_v1", "en_porter2_v1"],
    )
}

fn legal_fr_stem() -> CompiledAnalyzer {
    analyzer(
        &[article_number()],
        &["nfkc_v1", "lowercase_v1", "fr_snowball_v1"],
    )
}

fn legal_ar_stem() -> CompiledAnalyzer {
    analyzer(
        &[ar_article_number()],
        &["nfkc_v1", "ar_normalize_v1", "ar_light10_v1"],
    )
}

const EN_TEXT: &str = "Under 42 U.S.C. § 1983(a), see Article 12.3 bis and art. 5 of the Act.";

#[test]
fn legal_exact_english() {
    assert_eq!(
        legal_exact().analyze(EN_TEXT),
        [
            "under",
            "42 U.S.C. § 1983(a)",
            "42",
            "u.s.c",
            "1983",
            "a",
            "see",
            "Article 12.3 bis",
            "article",
            "12.3",
            "bis",
            "and",
            "art. 5",
            "art",
            "5",
            "of",
            "the",
            "act"
        ]
    );
}

#[test]
fn legal_atomic_tokens_collapse_space_and_are_not_filtered() {
    let text = "Pursuant to 42  U.S.C.\n§§ 1983 and Section 5-2 ter, the Courts held liability.";
    assert_eq!(
        legal_exact().analyze(text),
        [
            "pursuant",
            "to",
            "42 U.S.C. §§ 1983",
            "42",
            "u.s.c",
            "1983",
            "and",
            "Section 5-2 ter",
            "section",
            "5",
            "2",
            "ter",
            "the",
            "courts",
            "held",
            "liability"
        ]
    );
    assert_eq!(
        legal_en_stem().analyze(text),
        [
            "pursuant",
            "to",
            "42 U.S.C. §§ 1983",
            "42",
            "u.s.c",
            "1983",
            "and",
            "Section 5-2 ter",
            "section",
            "5",
            "2",
            "ter",
            "the",
            "court",
            "held",
            "liabil"
        ]
    );
}

#[test]
fn legal_usc_citation_wins_over_later_section_sign() {
    assert_eq!(
        legal_en_stem().analyze("42 U.S.C. § 1983"),
        ["42 U.S.C. § 1983", "42", "u.s.c", "1983"]
    );
    assert_eq!(legal_en_stem().analyze("§ 1983"), ["§ 1983", "1983"]);
    assert_eq!(legal_en_stem().analyze("§1983"), ["§1983", "1983"]);
}

#[test]
fn legal_article_number_matches_inside_words_as_written() {
    assert_eq!(
        legal_exact().analyze("The smart 5 rule"),
        ["the", "sm", "art 5", "art", "5", "rule"]
    );
}

#[test]
fn legal_fr_stem_golden() {
    assert_eq!(
        legal_fr_stem().analyze(
            "Les tribunaux ont jugé l'article 12 bis des contrats, conformément à la loi."
        ),
        [
            "le",
            "tribunal",
            "ont",
            "jug",
            "l",
            "article 12 bis",
            "articl",
            "12",
            "bis",
            "de",
            "contrat",
            "conform",
            "à",
            "la",
            "loi"
        ]
    );
}

const AR_TEXT: &str = "نصت المادة 15 من القانون على أنّ المحكمةَ تختص، وكذلك المادة ١٥.";

#[test]
fn legal_ar_stem_golden() {
    assert_eq!(
        legal_ar_stem().analyze(AR_TEXT),
        [
            "نصت",
            "المادة 15",
            "ماد",
            "15",
            "من",
            "قان",
            "عل",
            "ان",
            "محكم",
            "تختص",
            "كذلك",
            "المادة ١٥",
            "ماد",
            "١٥"
        ]
    );
}

#[test]
fn legal_exact_arabic() {
    assert_eq!(
        legal_exact().analyze(AR_TEXT),
        [
            "نصت",
            "المادة 15",
            "المادة",
            "15",
            "من",
            "القانون",
            "على",
            "أن\u{651}",
            "المحكمة\u{64e}",
            "تختص",
            "وكذلك",
            "المادة ١٥",
            "المادة",
            "١٥"
        ]
    );
}

#[test]
fn legal_ar_article_number_with_arabic_indic_digits_and_spacing() {
    assert_eq!(
        legal_ar_stem().analyze("الفصل \t\n ٣"),
        ["الفصل ٣", "فصل", "٣"]
    );
    assert_eq!(legal_ar_stem().analyze("الفصل\u{00A0}٣"), ["فصل", "٣"]);
    assert_eq!(legal_ar_stem().analyze("المادة١٥"), ["ماده١٥"]);
}

#[test]
fn atomic_components_match_clitic_prefixed_query() {
    let a = legal_ar_stem();
    let index_tokens = a.analyze("الفصل 337");
    assert_eq!(index_tokens, ["الفصل 337", "فصل", "337"]);
    let query = a.analyze_query_terms("للفصل 337");
    assert_eq!(query, ["فصل", "337"]);
    let number = a.analyze_query_terms("337");
    assert_eq!(number, ["337"]);
    let index: BTreeSet<String> = index_tokens.into_iter().collect();
    assert!(
        query.iter().all(|t| index.contains(t)),
        "index={index:?} query={query:?}"
    );
    assert!(
        number.iter().all(|t| index.contains(t)),
        "index={index:?} number={number:?}"
    );
}

#[test]
fn spanish_and_german_stems() {
    let de = analyzer(&[], &["nfkc_v1", "lowercase_v1", "de_snowball_v1"]);
    assert_eq!(
        de.analyze("Die Gerichte prüften die Verträge nach dem Bürgerlichen Gesetzbuch."),
        [
            "die",
            "gericht",
            "pruft",
            "die",
            "vertrag",
            "nach",
            "dem",
            "burg",
            "gesetzbuch"
        ]
    );
    let es = analyzer(&[], &["nfkc_v1", "lowercase_v1", "es_snowball_v1"]);
    assert_eq!(
        es.analyze("Los tribunales aplicaron las leyes y los contratos vigentes."),
        ["los", "tribunal", "aplic", "las", "ley", "y", "los", "contrat", "vigent"]
    );
}

#[test]
fn nordic_stems_after_normalization() {
    let stem = |filter: &str, text: &str| {
        analyzer(&[], &["nfkc_v1", "lowercase_v1", filter]).analyze(text)
    };
    assert_eq!(
        stem("da_snowball_v1", "Erstatningen DOMSTOLENE Lønmodtagere"),
        ["erstatning", "domstol", "lønmodtag"]
    );
    assert_eq!(
        stem("no_snowball_v1", "Rettighetene SØKNADENE Gården"),
        ["rett", "søknad", "gård"]
    );
    assert_eq!(
        stem("sv_snowball_v1", "Rättigheterna DOMSTOLARNA Åklagaren"),
        ["rätt", "domstol", "åklag"]
    );
    assert_eq!(
        stem("fi_snowball_v1", "Työnantajan TALOISSA Kansalaisille"),
        ["työnantaj", "talo", "kansalais"]
    );
}

#[test]
fn cjk_bigrams_with_atomic_patterns_and_normalization() {
    let a = CompiledAnalyzer::compile(&AnalyzerConfig {
        name: "cjk".into(),
        tokenizer: "cjk_bigram_v1".into(),
        atomic: vec![article_number()],
        filters: vec!["nfkc_v1".into(), "lowercase_v1".into()],
    })
    .expect("analyzer compiles");
    assert_eq!(
        a.analyze("GDPR Art. 5 第５条 個人情報"),
        ["gdpr", "Art. 5", "art", "5", "第", "5", "条", "個人", "人情", "情報"]
    );
    assert_eq!(a.analyze_query_terms("情報 情報 情"), ["情報", "情"]);
    let (len, tf) = a.analyze_with_tf("東京都 東京");
    assert_eq!(len, 3);
    assert_eq!(
        tf.into_iter().collect::<Vec<_>>(),
        [("京都".to_owned(), 1), ("東京".to_owned(), 2)]
    );
}

fn clinical_patterns() -> Vec<AtomicPatternSpec> {
    vec![
        pattern("atc_code", r"[A-Z]\d{2}[A-Z]{2}\d{2}", NormalizeMode::None),
        pattern("ndc_code", r"\d{4,5}-\d{3,4}-\d{1,2}", NormalizeMode::None),
        pattern(
            "dose",
            r"(?i)\d+([.,]\d+)?\s*(mg|mcg|µg|g|ml|iu|units?)(/(kg|m2|day|h|ml))?",
            NormalizeMode::RemoveSpace,
        ),
        pattern("trial_id", r"NCT\d{8}", NormalizeMode::None),
    ]
}

#[test]
fn clinical_exact() {
    let exact = analyzer(&clinical_patterns(), &["nfkc_v1", "lowercase_v1"]);
    assert_eq!(
        exact.analyze(
            "Atorvastatin (ATC C10AA05, NDC 00069-0154-30) 500 mg/day in trial NCT01234567."
        ),
        [
            "atorvastatin",
            "atc",
            "C10AA05",
            "c10aa05",
            "ndc",
            "00069-0154-30",
            "00069",
            "0154",
            "30",
            "500mg/day",
            "500",
            "mg",
            "day",
            "in",
            "trial",
            "NCT01234567",
            "nct01234567"
        ]
    );
}

#[test]
fn clinical_en_stem_doses() {
    let stem = analyzer(
        &clinical_patterns(),
        &["nfkc_v1", "lowercase_v1", "en_porter2_v1"],
    );
    assert_eq!(
        stem.analyze("Patients receiving 2.5 MG/KG or 250 µg/kg, then 10 Units daily."),
        [
            "patient",
            "receiv",
            "2.5MG/KG",
            "2.5",
            "mg",
            "kg",
            "or",
            "250µg/kg",
            "250",
            "μg",
            "kg",
            "then",
            "10Units",
            "10",
            "unit",
            "daili"
        ]
    );
    assert_eq!(stem.analyze("٥٠٠ mg"), ["٥٠٠", "mg"]);
}

#[test]
fn tokens_over_255_bytes_are_discarded() {
    let a = analyzer(&[], &["lowercase_v1"]);
    let max = "a".repeat(MAX_TOKEN_BYTES);
    let over = "b".repeat(MAX_TOKEN_BYTES + 1);
    assert_eq!(
        a.analyze(&format!("x {max} {over} y")),
        ["x", max.as_str(), "y"]
    );
    let e = "é".repeat(128);
    assert_eq!(a.analyze(&format!("{e} z")), ["z"]);
    let fold = analyzer(&[], &["ascii_fold_v1"]);
    assert!(fold
        .analyze(&"ß".repeat(127))
        .iter()
        .all(|t| t.len() == 254));
    assert!(fold.analyze(&"ß".repeat(128)).is_empty());
    let atomic = analyzer(&[pattern("x", "x+", NormalizeMode::None)], &[]);
    assert_eq!(atomic.analyze(&format!("{} q", "x".repeat(256))), ["q"]);
    assert_eq!(atomic.analyze(&"x".repeat(255)), ["x".repeat(255)]);
    let (len, tf) = a.analyze_with_tf(&format!("{over} {over} k"));
    assert_eq!((len, tf), (1, BTreeMap::from([("k".to_string(), 1)])));
}

#[test]
fn empty_text() {
    for a in [legal_exact(), legal_en_stem(), legal_ar_stem()] {
        assert!(a.analyze("").is_empty());
        assert!(a.analyze_query_terms("").is_empty());
        assert_eq!(a.analyze_with_tf(""), (0, BTreeMap::new()));
    }
}

#[test]
fn query_terms_are_capped_at_64_in_first_occurrence_order() {
    let a = legal_exact();
    let text: Vec<String> = (0..100).rev().map(|i| format!("w{i} w{i}")).collect();
    let terms = a.analyze_query_terms(&text.join(" "));
    assert_eq!(terms.len(), MAX_QUERY_TERMS);
    let want: Vec<String> = (36..100).rev().map(|i| format!("w{i}")).collect();
    assert_eq!(terms, want);
    let terms = a.analyze_query_terms("b a b a c");
    assert_eq!(terms, ["b", "a", "c"]);
}

#[test]
fn tf_map_is_in_byte_order() {
    let (len, tf) = legal_exact().analyze_with_tf(
        "Section 5 applies; section 5 and Section 5 differ. Zeta alpha Éclair éclair",
    );
    assert_eq!(len, 16);
    let got: Vec<(&str, u32)> = tf.iter().map(|(k, &v)| (k.as_str(), v)).collect();
    assert_eq!(
        got,
        [
            ("5", 3),
            ("Section 5", 2),
            ("alpha", 1),
            ("and", 1),
            ("applies", 1),
            ("differ", 1),
            ("section", 3),
            ("section 5", 1),
            ("zeta", 1),
            ("éclair", 2),
        ]
    );
}

#[test]
fn repeated_runs_are_identical() {
    let text = format!("{EN_TEXT} {AR_TEXT}");
    let a = legal_exact();
    let first = a.analyze(&text);
    for _ in 0..20 {
        assert_eq!(legal_exact().analyze(&text), first);
        assert_eq!(a.analyze(&text), first);
    }
}
