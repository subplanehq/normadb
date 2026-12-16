//! Property tests: analyzers never panic on arbitrary Unicode, and their
//! outputs always satisfy the token rules.
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

use std::collections::BTreeSet;

use normadb_pack::analyzers::{
    AnalyzerConfig, AtomicPatternSpec, CompiledAnalyzer, Filter, NormalizeMode, Tokenizer, FILTERS,
    MAX_QUERY_TERMS, MAX_TOKEN_BYTES, TOKENIZERS,
};
use proptest::prelude::*;

fn analyzers() -> Vec<CompiledAnalyzer> {
    let atomic = vec![
        AtomicPatternSpec {
            name: "usc".into(),
            regex: r"\d+\s+U\.S\.C\.\s+§+\s*\d+[A-Za-z]?(\([A-Za-z0-9]+\))*".into(),
            normalize: NormalizeMode::CollapseSpace,
        },
        AtomicPatternSpec {
            name: "dose".into(),
            regex: r"(?i)\d+([.,]\d+)?\s*(mg|mcg|µg|g|ml|iu|units?)(/(kg|m2|day|h|ml))?".into(),
            normalize: NormalizeMode::RemoveSpace,
        },
        AtomicPatternSpec {
            name: "ar".into(),
            regex: r"(المادة|الفصل)\s+[0-9٠-٩]+".into(),
            normalize: NormalizeMode::None,
        },
    ];
    let mut out = Vec::new();
    for tokenizer in TOKENIZERS {
        let mut chains: Vec<Vec<String>> = FILTERS.iter().map(|f| vec![f.to_string()]).collect();
        chains.push(FILTERS.iter().map(|f| f.to_string()).collect());
        for filters in chains {
            out.push(
                CompiledAnalyzer::compile(&AnalyzerConfig {
                    name: "p".into(),
                    tokenizer: tokenizer.into(),
                    atomic: atomic.clone(),
                    filters,
                })
                .unwrap(),
            );
        }
    }
    out
}

/// Text mixing arbitrary code points with the scripts and symbols the
/// patterns care about.
fn text() -> impl Strategy<Value = String> {
    let piece = prop_oneof![
        any::<char>().prop_map(String::from),
        "[a-zA-Z0-9 .,§()/-]{0,12}",
        "[\u{0600}-\u{06FF} ]{0,12}",
        "[\u{0300}-\u{036F}\u{00C0}-\u{024F}\u{0370}-\u{03FF}]{0,8}",
        Just("42 U.S.C. § 1983(a)".to_string()),
        Just("500 mg/day".to_string()),
        Just("المادة ١٥".to_string()),
        Just("\u{00A0}\u{3000}\t".to_string()),
        "[a-z]{250,260}",
    ];
    prop::collection::vec(piece, 0..24).prop_map(|v| v.concat())
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 256, ..ProptestConfig::default() })]

    #[test]
    fn analyzers_obey_token_rules(s in text()) {
        for a in analyzers() {
            let tokens = a.analyze(&s);
            for t in &tokens {
                prop_assert!(!t.is_empty() && t.len() <= MAX_TOKEN_BYTES);
            }
            prop_assert_eq!(a.analyze(&s), tokens.clone());

            let terms = a.analyze_query_terms(&s);
            prop_assert!(terms.len() <= MAX_QUERY_TERMS);
            let distinct: BTreeSet<&String> = terms.iter().collect();
            prop_assert_eq!(distinct.len(), terms.len());
            let mut expected = Vec::new();
            let mut seen = BTreeSet::new();
            for t in &tokens {
                if expected.len() < MAX_QUERY_TERMS && seen.insert(t) {
                    expected.push(t.clone());
                }
            }
            prop_assert_eq!(terms, expected);

            let (len, tf) = a.analyze_with_tf(&s);
            prop_assert_eq!(len as usize, tokens.len());
            prop_assert_eq!(tf.values().map(|&n| n as usize).sum::<usize>(), tokens.len());
        }
    }

    #[test]
    fn primitives_never_panic(s in "\\PC*", c in prop::collection::vec(any::<char>(), 0..64)) {
        let raw: String = c.into_iter().collect();
        for input in [s.as_str(), raw.as_str()] {
            for t in Tokenizer::ALL {
                for tok in t.tokenize(input) {
                    prop_assert!(!tok.is_empty());
                }
            }
            for f in Filter::ALL {
                if let Some(out) = f.apply(input) {
                    prop_assert!(!out.is_empty());
                }
            }
        }
    }

    #[test]
    fn lowercase_is_idempotent(s in any::<String>()) {
        let once = Filter::LowercaseV1.apply(&s);
        if let Some(o) = &once {
            let twice = Filter::LowercaseV1.apply(o);
            prop_assert_eq!(twice.as_ref(), Some(o));
            prop_assert_eq!(o.chars().count(), s.chars().count());
        }
    }

    #[test]
    fn ar_normalize_is_idempotent(s in "[\u{0600}-\u{06FF}a-z]{0,24}") {
        if let Some(o) = Filter::ArNormalizeV1.apply(&s) {
            prop_assert_eq!(Filter::ArNormalizeV1.apply(&o), Some(o));
        }
    }

    #[test]
    fn ascii_fold_output_of_latin_is_ascii(s in "[A-Za-z\u{00C0}-\u{00FF}\u{0100}-\u{017F}]{0,24}") {
        if let Some(o) = Filter::AsciiFoldV1.apply(&s) {
            prop_assert!(o.chars().all(|c| c.is_ascii() || c == '×' || c == '÷'), "{:?} -> {:?}", s, o);
        }
    }

    #[test]
    fn pattern_compilation_never_panics(re in "[\\\\()\\[\\]?*+|{}a-z0-9^$.:<>=!-]{0,24}") {
        let spec = AtomicPatternSpec { name: "p".into(), regex: re, normalize: NormalizeMode::None };
        if let Ok(p) = normadb_pack::analyzers::compile_pattern(&spec) {
            let a = CompiledAnalyzer::compile(&AnalyzerConfig {
                name: "p".into(),
                tokenizer: "unicode_v1".into(),
                atomic: vec![AtomicPatternSpec {
                    name: p.name().into(),
                    regex: spec.regex.clone(),
                    normalize: p.normalize(),
                }],
                filters: vec![],
            }).unwrap();
            for t in a.analyze("abc 123 (x) a.b:c <> -- zzz") {
                prop_assert!(!t.is_empty());
            }
        }
    }
}
