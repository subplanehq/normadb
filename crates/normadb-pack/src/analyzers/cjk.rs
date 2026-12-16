use std::iter::Peekable;

use unicode_segmentation::{GraphemeIndices, UWordBounds, UnicodeSegmentation};

use crate::analyzers::tokenizer::is_letter_or_digit;

/// Whether `c` starts a CJK unit for `cjk_bigram_v1`: Han (unified and
/// compatibility ideographs, every extension plane, radicals, ideographic
/// iteration and number marks), Hiragana, Katakana (with the halfwidth and
/// phonetic-extension forms and the kana supplements) or Hangul (syllables,
/// conjoining and compatibility jamo, halfwidth forms).
///
/// Punctuation is never CJK: `、` `。` `「` `」` `（` `）` `，` `；` `・` `゠`
/// and the spacing voiced sound marks `゛` `゜` all separate runs. The
/// ranges are fixed code point intervals, independent of the toolchain's
/// Unicode data.
#[inline]
#[must_use]
pub fn is_cjk(c: char) -> bool {
    matches!(
        c,
        '\u{1100}'..='\u{11FF}'
            | '\u{2E80}'..='\u{2FDF}'
            | '\u{3005}'..='\u{3007}'
            | '\u{3021}'..='\u{3029}'
            | '\u{3031}'..='\u{3035}'
            | '\u{3038}'..='\u{303C}'
            | '\u{3041}'..='\u{3096}'
            | '\u{309D}'..='\u{309F}'
            | '\u{30A1}'..='\u{30FA}'
            | '\u{30FC}'..='\u{30FF}'
            | '\u{3131}'..='\u{318E}'
            | '\u{31F0}'..='\u{31FF}'
            | '\u{3400}'..='\u{4DBF}'
            | '\u{4E00}'..='\u{9FFF}'
            | '\u{A960}'..='\u{A97F}'
            | '\u{AC00}'..='\u{D7A3}'
            | '\u{D7B0}'..='\u{D7FF}'
            | '\u{F900}'..='\u{FAFF}'
            | '\u{FF66}'..='\u{FF9D}'
            | '\u{FFA0}'..='\u{FFDC}'
            | '\u{1AFF0}'..='\u{1B16F}'
            | '\u{20000}'..='\u{2FFFD}'
            | '\u{30000}'..='\u{3FFFD}'
    )
}

#[inline]
fn begins_cjk(cluster: &str) -> bool {
    cluster.chars().next().is_some_and(is_cjk)
}

#[derive(Copy, Clone)]
struct Unit {
    start: usize,
    end: usize,
    paired: bool,
}

pub(crate) struct CjkBigrams<'a> {
    text: &'a str,
    clusters: Option<Box<Peekable<GraphemeIndices<'a>>>>,
    words: Option<UWordBounds<'a>>,
    last: Option<Unit>,
}

impl<'a> CjkBigrams<'a> {
    pub(crate) fn new(text: &'a str) -> Self {
        if text.chars().any(is_cjk) {
            Self {
                text,
                clusters: Some(Box::new(text.grapheme_indices(true).peekable())),
                words: None,
                last: None,
            }
        } else {
            Self {
                text,
                clusters: None,
                words: Some(text.split_word_bounds()),
                last: None,
            }
        }
    }
}

impl<'a> Iterator for CjkBigrams<'a> {
    type Item = &'a str;

    fn next(&mut self) -> Option<&'a str> {
        let text = self.text;
        loop {
            if let Some(words) = self.words.as_mut() {
                if let Some(word) = words.find(|w| w.chars().any(is_letter_or_digit)) {
                    return Some(word);
                }
                self.words = None;
            }
            let clusters = self.clusters.as_mut()?;
            if let Some((start, cluster)) = clusters.next_if(|&(_, c)| begins_cjk(c)) {
                let end = start + cluster.len();
                let previous = self.last.take();
                self.last = Some(Unit {
                    start,
                    end,
                    paired: previous.is_some(),
                });
                if let Some(previous) = previous {
                    return text.get(previous.start..end);
                }
                continue;
            }
            if let Some(unit) = self.last.take() {
                if !unit.paired {
                    return text.get(unit.start..unit.end);
                }
            }
            let (start, cluster) = clusters.next()?;
            let mut end = start + cluster.len();
            while let Some((piece_start, piece)) = clusters.next_if(|&(_, c)| !begins_cjk(c)) {
                end = piece_start + piece.len();
            }
            self.words = text
                .get(start..end)
                .map(UnicodeSegmentation::split_word_bounds);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::analyzers::{AnalyzerConfig, CompiledAnalyzer, Tokenizer};

    fn cjk(text: &str) -> Vec<&str> {
        Tokenizer::CjkBigramV1.tokenize(text)
    }

    fn spans(text: &str) -> Vec<(usize, usize)> {
        let base = text.as_ptr() as usize;
        cjk(text)
            .into_iter()
            .map(|t| {
                let start = t.as_ptr() as usize - base;
                (start, start + t.len())
            })
            .collect()
    }

    fn normalized(text: &str) -> Vec<String> {
        CompiledAnalyzer::compile(&AnalyzerConfig {
            name: "cjk".into(),
            tokenizer: "cjk_bigram_v1".into(),
            atomic: vec![],
            filters: vec!["nfkc_v1".into(), "lowercase_v1".into()],
        })
        .unwrap()
        .analyze(text)
    }

    #[test]
    fn empty_and_separator_only_text() {
        assert!(cjk("").is_empty());
        assert!(cjk("   \t\n").is_empty());
        assert!(cjk("。、「」（），；・").is_empty());
        assert!(cjk("!?§ -- ...").is_empty());
    }

    #[test]
    fn single_character_is_a_unigram() {
        assert_eq!(cjk("法"), ["法"]);
        assert_eq!(cjk("の"), ["の"]);
        assert_eq!(cjk("ア"), ["ア"]);
        assert_eq!(cjk("법"), ["법"]);
        assert_eq!(cjk(" 法 "), ["法"]);
        assert_eq!(cjk("法。"), ["法"]);
    }

    #[test]
    fn runs_emit_overlapping_bigrams() {
        assert_eq!(cjk("法律"), ["法律"]);
        assert_eq!(cjk("刑法典"), ["刑法", "法典"]);
        assert_eq!(
            cjk("中华人民共和国"),
            ["中华", "华人", "人民", "民共", "共和", "和国"]
        );
    }

    #[test]
    fn chinese() {
        assert_eq!(
            cjk("中华人民共和国刑法第12条规定，GDPR第5条。"),
            [
                "中华", "华人", "人民", "民共", "共和", "和国", "国刑", "刑法", "法第", "12",
                "条规", "规定", "GDPR", "第", "5", "条"
            ]
        );
    }

    #[test]
    fn japanese_kanji_hiragana_katakana() {
        assert_eq!(
            cjk("東京都の個人情報保護法（令和3年）に基づくデータ処理"),
            [
                "東京", "京都", "都の", "の個", "個人", "人情", "情報", "報保", "保護", "護法",
                "令和", "3", "年", "に基", "基づ", "づく", "くデ", "デー", "ータ", "タ処", "処理"
            ]
        );
        assert_eq!(cjk("ジョン・スミス"), ["ジョ", "ョン", "スミ", "ミス"]);
        assert_eq!(cjk("ｶﾀｶﾅ"), ["ｶﾀ", "ﾀｶ", "ｶﾅ"]);
        assert_eq!(cjk("ｶﾞｲﾄﾞ"), ["ｶﾞｲ", "ｲﾄﾞ"]);
        assert_eq!(cjk("か\u{3099}き"), ["か\u{3099}き"]);
        assert_eq!(cjk("人々"), ["人々"]);
    }

    #[test]
    fn korean_hangul() {
        assert_eq!(
            cjk("대한민국 헌법 제10조 개인정보 보호법"),
            [
                "대한", "한민", "민국", "헌법", "제", "10", "조", "개인", "인정", "정보", "보호",
                "호법"
            ]
        );
        assert_eq!(cjk("GDPR규정"), ["GDPR", "규정"]);
        assert_eq!(
            cjk("\u{1112}\u{1161}\u{11AB}\u{1100}\u{1173}\u{11AF}"),
            ["\u{1112}\u{1161}\u{11AB}\u{1100}\u{1173}\u{11AF}"]
        );
    }

    #[test]
    fn mixed_scripts_never_merge() {
        assert_eq!(cjk("第12条 GDPR"), ["第", "12", "条", "GDPR"]);
        assert_eq!(
            cjk("Art.5 GDPR第5条"),
            ["Art", "5", "GDPR", "第", "5", "条"]
        );
        assert_eq!(cjk("42 U.S.C. § 1983 法"), ["42", "U.S.C", "1983", "法"]);
        assert_eq!(
            cjk("第12条 GDPR「個人データ」、ｶﾞｲﾄﾞ ＡＢＣ１２３ 日"),
            [
                "第",
                "12",
                "条",
                "GDPR",
                "個人",
                "人デ",
                "デー",
                "ータ",
                "ｶﾞｲ",
                "ｲﾄﾞ",
                "ＡＢＣ１２３",
                "日"
            ]
        );
    }

    #[test]
    fn text_without_cjk_matches_unicode_v1() {
        for text in [
            "The Employer SHALL NOT discriminate; employees' rights (Section 703).",
            "e-mail co-operation 3.14 1,000 50% U.S.C. 42-2000e #tag @user",
            "Ｆｕｌｌｗｉｄｔｈ\u{00A0}nbsp\ttab\nnewline  double\u{200B}zwsp",
            "المادة ٣ العمل حقٌّ للمواطن",
            "emoji 👩\u{200D}⚖\u{FE0F} ⚖ law 🇫🇷 flag",
            "cafe\u{0301} ½ ²",
        ] {
            assert_eq!(cjk(text), Tokenizer::UnicodeV1.tokenize(text), "{text:?}");
        }
    }

    #[test]
    fn byte_spans_are_exact() {
        assert_eq!(spans("法"), [(0, 3)]);
        assert_eq!(spans("刑法典"), [(0, 6), (3, 9)]);
        assert_eq!(spans("第12条 GDPR"), [(0, 3), (3, 5), (5, 8), (9, 13)]);
        assert_eq!(spans("a 東京都。b"), [(0, 1), (2, 8), (5, 11), (14, 15)]);
        assert_eq!(spans("ｶﾞｲ"), [(0, 9)]);
        assert_eq!(spans("𠀀𠀁"), [(0, 8)]);
    }

    #[test]
    fn fullwidth_and_halfwidth_forms_normalize_through_filters() {
        assert_eq!(normalized("ＡＢＣ１２３"), ["abc123"]);
        assert_eq!(normalized("第１２条 ＧＤＰＲ"), ["第", "12", "条", "gdpr"]);
        assert_eq!(normalized("ｶﾀｶﾅ"), ["カタ", "タカ", "カナ"]);
        assert_eq!(normalized("ｶﾞｲﾄﾞ"), ["ガイ", "イド"]);
        assert_eq!(normalized("\u{2F94}語"), ["\u{8A00}語"]);
        assert_eq!(
            normalized("Datenschutz 個人情報"),
            ["datenschutz", "個人", "人情", "情報"]
        );
    }

    #[test]
    fn character_classes() {
        for c in [
            '法',
            '㐀',
            '𠀀',
            '𰀀',
            '豈',
            '々',
            '〆',
            '〇',
            'ぁ',
            'ゖ',
            'ゝ',
            'ァ',
            'ヺ',
            'ー',
            'ヿ',
            'ㇰ',
            'ｦ',
            'ﾝ',
            'ｰ',
            '가',
            '힣',
            'ㄱ',
            'ㆎ',
            '\u{1100}',
            '\u{11FF}',
            '\u{FFA0}',
            '\u{1B000}',
            '\u{2F00}',
        ] {
            assert!(is_cjk(c), "{c}");
        }
        for c in [
            'a', 'Z', '0', 'é', 'ا', ' ', '\u{3000}', '、', '。', '「', '」', '（', '）', '，',
            '；', '・', '･', '゠', '゛', '゜', '\u{3099}', '\u{FF9E}', '\u{FF9F}', 'Ａ', '１',
            '🎉', '㈱', '㌔',
        ] {
            assert!(!is_cjk(c), "{c:?}");
        }
    }

    #[test]
    fn deterministic_and_lazy() {
        let text = "東京 GDPR 서울 第5条 ｶﾀｶﾅ";
        let first = cjk(text);
        for _ in 0..8 {
            assert_eq!(cjk(text), first);
        }
        let lazy: Vec<&str> = Tokenizer::CjkBigramV1.tokens(text).collect();
        assert_eq!(lazy, first);
        assert_eq!(Tokenizer::CjkBigramV1.tokens(text).nth(1), Some("GDPR"));
    }

    fn mixed_text() -> impl proptest::strategy::Strategy<Value = String> {
        use proptest::prelude::*;
        let piece = prop_oneof![
            any::<char>().prop_map(String::from),
            "[a-zA-Z0-9 .,']{0,6}",
            "[\u{4E00}-\u{4E2F}\u{3041}-\u{3060}\u{30A1}-\u{30C0}\u{AC00}-\u{AC20}\u{FF66}-\u{FF9F}]{0,6}",
            "[\u{3001}\u{3002}\u{300C}\u{300D}\u{FF08}\u{FF09}\u{3099}\u{0301}\u{1100}-\u{1112}\u{1161}-\u{1175}\u{11A8}-\u{11C2}]{0,4}",
        ];
        proptest::collection::vec(piece, 0..12).prop_map(|v| v.concat())
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig {
            cases: 512,
            ..proptest::prelude::ProptestConfig::default()
        })]

        #[test]
        fn tokens_are_ordered_slices(s in mixed_text()) {
            let tokens = cjk(&s);
            let base = s.as_ptr() as usize;
            let mut previous: Option<usize> = None;
            for t in &tokens {
                proptest::prop_assert!(!t.is_empty());
                let start = t.as_ptr() as usize - base;
                proptest::prop_assert_eq!(s.get(start..start + t.len()), Some(*t));
                proptest::prop_assert!(previous.is_none_or(|p| p < start));
                previous = Some(start);
            }
            proptest::prop_assert_eq!(cjk(&s), tokens.clone());
            if !s.chars().any(is_cjk) {
                proptest::prop_assert_eq!(tokens, Tokenizer::UnicodeV1.tokenize(&s));
            }
        }

        #[test]
        fn pure_runs_are_character_windows(s in "[\u{4E00}-\u{4E2F}\u{3041}-\u{3060}\u{AC00}-\u{AC20}]{1,12}") {
            let chars: Vec<char> = s.chars().collect();
            let want: Vec<String> = if chars.len() == 1 {
                vec![s.clone()]
            } else {
                chars.windows(2).map(|w| w.iter().collect()).collect()
            };
            proptest::prop_assert_eq!(cjk(&s), want);
        }
    }
}
