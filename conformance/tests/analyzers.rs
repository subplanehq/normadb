//! Analyzer vectors (spec 09 §9 part 3): for every built-in registry entry
//! (spec 05 §10.2) and every atomic pattern and analyzer of both reference
//! packs, input text and the exact expected token sequence, in every
//! supported language. Published in `vectors/analyzers.json`.
#![expect(
    clippy::unwrap_used,
    clippy::panic,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

use normadb_conformance::golden::{CLINICAL_PACK, LEGAL_PACK};
use normadb_conformance::vectors::check_vector_file;
use normadb_pack::analyzers::{
    AnalyzerConfig, AtomicPatternSpec, CompiledAnalyzer, NormalizeMode, FILTERS, TOKENIZERS,
    UNICODE_VERSION,
};
use normadb_pack::DomainPack;
use normadb_write::build::PackAnalyzers;
use serde_json::{json, Value};

const FILE: &str = "analyzers.json";

/// Text in every language of the reference packs, plus the edge cases the
/// registry must pin (case folding, compatibility forms, marks, digits,
/// punctuation, joiners, long tokens).
const COMMON: &[&str] = &[
    "The Employer SHALL NOT discriminate; employees' rights (Section 703).",
    "Aucune personne ne peut être écartée d'une procédure de recrutement.",
    "Die Arbeitgeber dürfen Bewerberinnen nicht benachteiligen; Straße, Maß.",
    "Ningún trabajador podrá ser discriminado por razón de sexo o religión.",
    "المادة ٣ العمل حقٌّ للمواطن، والمواطنون متساوون في حق العمل.",
    "ﬁnancial ＡＢＣ①² ｶﾀｶﾅ İstanbul ΣΊΣΥΦΟΣ naïve café coöperate",
    "e-mail co-operation 3.14 1,000 50% U.S.C. 42-2000e #tag @user",
    "Ｆｕｌｌｗｉｄｔｈ\u{00A0}nbsp\ttab\nnewline  double\u{200B}zwsp",
    "emoji 👩‍⚖️ ⚖ law 🇫🇷 flag",
    "",
];

fn per_entry_extra(entry: &str) -> &'static [&'static str] {
    match entry {
        "lowercase_v1" => &["ÀÉÎÕÜ ÆŒ ΑΒΓ ДЖЯ İI ẞ ǅ ﬀ"],
        "nfkc_v1" => &["ﬁ ﬂ ㎏ ½ Ⅻ ｱ ①②③ ℌ ⁵ ﬃ"],
        "strip_marks_v1" => &["résumé naïve Ångström façade crème brûlée مُحَمَّد"],
        "ascii_fold_v1" => &["Æsir Œuvre Łódź Ørsted straße þorn đuro ĳ"],
        "ar_normalize_v1" => &["أحمد إسلام آمال مدرسة يحيى ـــالعـــربيةـ ٱلله"],
        "ar_light10_v1" => &["والمعلمون بالكتاب للطالبات المكتبة كاتبون وسيارتها فالمدرسة"],
        "en_porter2_v1" => &[
            "running runs ran generously consigned conditional generalization \
             caresses ponies dying lying discriminated discrimination employers",
        ],
        "fr_snowball_v1" => &[
            "continuation continuelle discriminatoire recrutement salariés \
             licenciement procédures majestueusement",
        ],
        "de_snowball_v1" => &[
            "aufeinanderfolgenden Arbeitgebers Benachteiligung Kündigungen \
             Bewerberinnen häufigsten",
        ],
        "es_snowball_v1" => &["trabajadores discriminación despedidos contrataciones \
             religiosamente organizaciones"],
        "da_snowball_v1" => &[
            "arbejdsgiveren lønmodtagerne erstatningen bestemmelserne opsigelsen \
             domstolene rettighederne forældelsesfristen kærligheden søstrene",
        ],
        "no_snowball_v1" => &[
            "arbeidsgiveren arbeidstakerne erstatningen bestemmelsene oppsigelsen \
             domstolene rettighetene foreldelsesfristen søknadene grunnlovens",
        ],
        "sv_snowball_v1" => &[
            "arbetsgivaren arbetstagarna skadeståndet bestämmelserna uppsägningen \
             domstolarna rättigheterna preskriptionstiden kärleken åklagaren",
        ],
        "fi_snowball_v1" => &[
            "työnantajan työntekijöiden vahingonkorvauksen säännöksissä irtisanomisesta \
             tuomioistuimissa oikeuksiaan vanhentumisaika lainsäädännön kansalaisille",
        ],
        "cjk_bigram_v1" => &[
            "中华人民共和国刑法第12条规定，GDPR第5条。",
            "東京都の個人情報保護法（令和3年）に基づくデータ処理",
            "대한민국 헌법 제10조 개인정보 보호법 GDPR규정",
            "第12条 GDPR「個人データ」、ｶﾞｲﾄﾞ ＡＢＣ１２３ 日",
        ],
        "whitespace_v1" => &[
            "  leading and   trailing  ",
            "a\u{3000}ideographic\u{2028}line",
        ],
        _ => &[],
    }
}

fn compile(
    name: &str,
    tokenizer: &str,
    atomic: Vec<AtomicPatternSpec>,
    filters: &[&str],
) -> CompiledAnalyzer {
    CompiledAnalyzer::compile(&AnalyzerConfig {
        name: name.to_owned(),
        tokenizer: tokenizer.to_owned(),
        atomic,
        filters: filters.iter().map(|s| (*s).to_owned()).collect(),
    })
    .unwrap_or_else(|e| panic!("{name} compiles: {e:?}"))
}

fn cases(a: &CompiledAnalyzer, inputs: &[&str]) -> Vec<Value> {
    inputs
        .iter()
        .map(|t| json!({"text": t, "tokens": a.analyze(t)}))
        .collect()
}

fn pattern_spec(pack: &DomainPack, name: &str) -> AtomicPatternSpec {
    let p = pack.pattern_by_name(name).unwrap();
    let mode = serde_json::to_value(p.normalize).unwrap();
    AtomicPatternSpec {
        name: p.name.clone(),
        regex: p.regex.clone(),
        normalize: NormalizeMode::from_name(mode.as_str().unwrap()).unwrap(),
    }
}

fn pattern_inputs(name: &str) -> &'static [&'static str] {
    match name {
        "usc_citation" => &[
            "See 42 U.S.C. § 2000e-2(a)(1) and 42  U.S.C.  §§ 1981a(b)(3).",
            "Under 29 U.S.C. §206(d) equal pay applies.",
            "Not a citation: U.S.C. alone or 42 USC 2000e.",
        ],
        "article_number" => &[
            "Article 12, art. 3-1, Art 7 bis, ARTICLE 4.2.1 ter and section 703.",
            "Sec. 105 and § 2000e and article L1132 quater.",
            "articles without numbers are plain words",
        ],
        "ar_article_number" => &[
            "نصت المادة 3 والمادة ١٢ والفصل 77 على ذلك.",
            "المادة  ٤٥ و الفصل\t9",
            "لا يوجد رقم في هذه المادة",
        ],
        "atc_code" => &[
            "Warfarin has ATC code B01AA03; aspirin N02BA01.",
            "Lowercase b01aa03 and short B01A are not codes.",
        ],
        "ndc_code" => &[
            "NDC 0056-0169-70 and 12345-678-9 are product codes.",
            "Phone 555-1234 is not an NDC code.",
        ],
        "dose" => &[
            "Give 5 mg daily, 2.5mg at night, 0,5 ml/kg, 10 IU/day, 1 unit and 20 units.",
            "Dose 0.2 mg/kg initially; 100 mcg or 50 µg; 1 g/h.",
            "mg alone and 5 kg are not doses",
        ],
        "trial_id" => &[
            "Registered as NCT00000001 and NCT12345678.",
            "NCT123 is too short; nct00000001 is lowercase.",
        ],
        _ => &["no input for this pattern"],
    }
}

fn pack_texts(id: &str) -> &'static [&'static str] {
    match id {
        "legal" => &[
            "Section 703(a) It shall be an unlawful employment practice. See 42 U.S.C. § 2000e-2(a).",
            "Article L1132-1 Aucune personne ne peut être écartée d'une procédure de recrutement.",
            "المادة 3 العمل حق للمواطن، والمواطنون متساوون في حق العمل.",
            "Art. 7 bis of the Employers' Liability Acts, as amended in 1991.",
        ],
        _ => &[
            "The usual initial dose is 5 mg once daily (NDC 0056-0169-70, ATC B01AA03).",
            "Trial NCT00000001: warfarin 2.5mg versus placebo; 0.2 mg/kg in children.",
            "Posologie : la dose initiale habituelle de warfarine est de 5 mg par jour.",
            "Concomitant use of warfarin with aspirin increases bleeding risks.",
        ],
    }
}

#[test]
fn analyzer_vectors_match_the_published_file() {
    let mut registry = serde_json::Map::new();
    for tok in TOKENIZERS {
        let a = compile(tok, tok, vec![], &[]);
        let mut inputs: Vec<&str> = COMMON.to_vec();
        inputs.extend(per_entry_extra(tok));
        registry.insert(
            tok.to_owned(),
            json!({"kind": "tokenizer", "pipeline": [tok], "cases": cases(&a, &inputs)}),
        );
    }
    for f in FILTERS {
        let a = compile(f, "unicode_v1", vec![], &[f]);
        let mut inputs: Vec<&str> = COMMON.to_vec();
        inputs.extend(per_entry_extra(f));
        registry.insert(
            f.to_owned(),
            json!({"kind": "filter", "pipeline": ["unicode_v1", f], "cases": cases(&a, &inputs)}),
        );
    }
    assert_eq!(registry.len(), 17, "every registry entry is pinned");

    let mut patterns = serde_json::Map::new();
    let mut analyzers = serde_json::Map::new();
    for toml in [LEGAL_PACK, CLINICAL_PACK] {
        let pack = DomainPack::parse(toml).unwrap();
        for p in &pack.definition().pattern {
            let spec = pattern_spec(&pack, &p.name);
            let a = compile(&p.name, "unicode_v1", vec![spec], &[]);
            patterns.insert(
                format!("{}.{}", pack.id(), p.name),
                json!({"regex": p.regex, "normalize": serde_json::to_value(p.normalize).unwrap(),
                       "cases": cases(&a, pattern_inputs(&p.name))}),
            );
        }
        let compiled = PackAnalyzers::compile(&pack).unwrap();
        for def in &pack.definition().analyzer {
            let a = compiled.analyzer(&def.name).unwrap();
            analyzers.insert(
                format!("{}.{}", pack.id(), def.name),
                json!({"tokenizer": def.tokenizer, "atomic": def.atomic, "filters": def.filters,
                       "cases": cases(a, pack_texts(pack.id()))}),
            );
        }
    }
    assert_eq!(patterns.len(), 7, "3 legal + 4 clinical patterns");

    let doc = json!({
        "normadb": "0.1",
        "unicode": format!("{}.{}.{}", UNICODE_VERSION.0, UNICODE_VERSION.1, UNICODE_VERSION.2),
        "registry": registry,
        "patterns": patterns,
        "pack_analyzers": analyzers,
    });
    check_vector_file(FILE, &doc).unwrap();
}

/// Hand-checked expectations, independent of the published file.
#[test]
fn hand_checked_expectations() {
    let one =
        |filters: &[&str], text: &str| compile("t", "unicode_v1", vec![], filters).analyze(text);
    assert_eq!(one(&[], "Hello, World!"), vec!["Hello", "World"]);
    assert_eq!(
        one(&["lowercase_v1"], "ÉCOLE Straße"),
        vec!["école", "straße"]
    );
    assert_eq!(one(&["nfkc_v1"], "ﬁne"), vec!["fine"]);
    assert_eq!(one(&["strip_marks_v1"], "résumé"), vec!["resume"]);
    assert_eq!(one(&["en_porter2_v1"], "running"), vec!["run"]);
    assert_eq!(one(&["en_porter2_v1"], "generously"), vec!["generous"]);
    assert_eq!(one(&["fr_snowball_v1"], "continuelle"), vec!["continuel"]);
    assert_eq!(one(&["es_snowball_v1"], "trabajadores"), vec!["trabaj"]);
    assert_eq!(one(&["da_snowball_v1"], "erstatningen"), vec!["erstatning"]);
    assert_eq!(one(&["no_snowball_v1"], "domstolene"), vec!["domstol"]);
    assert_eq!(one(&["sv_snowball_v1"], "rättigheterna"), vec!["rätt"]);
    assert_eq!(one(&["fi_snowball_v1"], "taloissa"), vec!["talo"]);
    let cjk =
        |filters: &[&str], text: &str| compile("c", "cjk_bigram_v1", vec![], filters).analyze(text);
    assert_eq!(cjk(&[], "刑法典"), vec!["刑法", "法典"]);
    assert_eq!(cjk(&[], "法"), vec!["法"]);
    assert_eq!(
        cjk(&["nfkc_v1", "lowercase_v1"], "第１２条 ＧＤＰＲ"),
        vec!["第", "12", "条", "gdpr"]
    );
    assert_eq!(
        compile("w", "whitespace_v1", vec![], &[]).analyze("a,b  c"),
        vec!["a,b", "c"]
    );
    let legal = DomainPack::parse(LEGAL_PACK).unwrap();
    let a = PackAnalyzers::compile(&legal).unwrap();
    let exact = a.analyzer("exact").unwrap();
    let t = exact.analyze("See 42 U.S.C. § 1981a(b)(3) now");
    assert_eq!(
        t,
        vec![
            "see",
            "42 U.S.C. § 1981a(b)(3)",
            "42",
            "u.s.c",
            "1981a",
            "b",
            "3",
            "now"
        ]
    );
    let t = exact.analyze("42 U.S.C. § 2000e-2(a)");
    assert_eq!(
        t,
        vec!["42 U.S.C. § 2000e", "42", "u.s.c", "2000e", "2", "a"]
    );
    let ar = a.analyzer("ar_stem").unwrap();
    let t = ar.analyze("المادة  3 من النظام");
    assert_eq!(
        t,
        vec!["المادة 3", "ماد", "3", "من", "نظام"],
        "collapse_space keeps one space: {t:?}"
    );
    let clinical = DomainPack::parse(CLINICAL_PACK).unwrap();
    let c = PackAnalyzers::compile(&clinical).unwrap();
    let t = c.analyzer("exact").unwrap().analyze("Give 2.5 mg daily");
    assert!(t.contains(&"2.5mg".to_owned()), "remove_space: {t:?}");
}
