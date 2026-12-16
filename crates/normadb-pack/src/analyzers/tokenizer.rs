//! Built-in tokenizers: `unicode_v1`, `whitespace_v1` and `cjk_bigram_v1`.

use unicode_segmentation::{UWordBounds, UnicodeSegmentation};

use crate::analyzers::cjk::CjkBigrams;
use crate::analyzers::tables::LETTER_OR_DIGIT;

/// A built-in tokenizer.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub enum Tokenizer {
    /// `unicode_v1`: the word boundaries of UAX #29 (Unicode 16.0); a
    /// segment containing no letter or digit (see [`is_letter_or_digit`]) is
    /// dropped.
    ///
    /// Examples: `"U.S.C."` → `["U.S.C"]`, `"§201"` → `["201"]`,
    /// `"12.3"` → `["12.3"]`, `"don't"` → `["don't"]`.
    UnicodeV1,
    /// `whitespace_v1`: split on Unicode `White_Space` (see
    /// [`is_white_space`]); empty pieces are dropped.
    WhitespaceV1,
    /// `cjk_bigram_v1`: a maximal run of extended grapheme clusters (UAX #29,
    /// Unicode 16.0) that each begin with a CJK character (see
    /// [`crate::analyzers::is_cjk`]) emits overlapping cluster bigrams, or the single
    /// cluster when the run has one; every stretch between runs is tokenized
    /// exactly as `unicode_v1`.
    ///
    /// Examples: `"刑法典"` → `["刑法", "法典"]`, `"法"` → `["法"]`,
    /// `"第12条 GDPR"` → `["第", "12", "条", "GDPR"]`.
    CjkBigramV1,
}

impl Tokenizer {
    /// Every tokenizer, in registry order.
    pub const ALL: [Self; 3] = [Self::UnicodeV1, Self::WhitespaceV1, Self::CjkBigramV1];

    /// Looks up a registry name.
    #[must_use]
    pub fn from_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|t| t.name() == name)
    }

    /// The registry name.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::UnicodeV1 => "unicode_v1",
            Self::WhitespaceV1 => "whitespace_v1",
            Self::CjkBigramV1 => "cjk_bigram_v1",
        }
    }

    /// Splits `text` into tokens, in order. Tokens are never empty.
    #[must_use]
    pub fn tokenize(self, text: &str) -> Vec<&str> {
        self.tokens(text).collect()
    }

    /// The tokens of `text`, lazily, exactly as [`Tokenizer::tokenize`]
    /// returns them (without collecting into a `Vec`).
    pub(crate) fn tokens(self, text: &str) -> Tokens<'_> {
        match self {
            Self::UnicodeV1 => Tokens::Unicode(text.split_word_bounds()),
            Self::WhitespaceV1 => {
                Tokens::Whitespace(text.split(is_white_space as fn(char) -> bool))
            }
            Self::CjkBigramV1 => Tokens::Cjk(CjkBigrams::new(text)),
        }
    }
}

/// The lazy token stream of a [`Tokenizer`].
pub(crate) enum Tokens<'a> {
    /// `unicode_v1`: UAX #29 segments containing a letter or digit.
    Unicode(UWordBounds<'a>),
    /// `whitespace_v1`: non-empty pieces between `White_Space`.
    Whitespace(std::str::Split<'a, fn(char) -> bool>),
    Cjk(CjkBigrams<'a>),
}

impl<'a> Iterator for Tokens<'a> {
    type Item = &'a str;

    #[inline]
    fn next(&mut self) -> Option<&'a str> {
        match self {
            Tokens::Unicode(it) => it.find(|s| s.chars().any(is_letter_or_digit)),
            Tokens::Whitespace(it) => it.find(|s| !s.is_empty()),
            Tokens::Cjk(it) => it.next(),
        }
    }
}

/// Whether `c` is a letter or digit for `unicode_v1`: Unicode 16.0
/// `General_Category` `L*` (Lu, Ll, Lt, Lm, Lo), or `Numeric_Type` `Decimal`,
/// `Digit` or `Numeric` (which covers Nd, Nl, No and numeric ideographs).
///
/// Uses a frozen table, independent of the toolchain's `char` tables.
#[inline]
#[must_use]
pub fn is_letter_or_digit(c: char) -> bool {
    let cp = u32::from(c);
    if cp < 0x80 {
        return c.is_ascii_alphanumeric();
    }
    LETTER_OR_DIGIT
        .binary_search_by(|&(lo, hi)| {
            if hi < cp {
                std::cmp::Ordering::Less
            } else if lo > cp {
                std::cmp::Ordering::Greater
            } else {
                std::cmp::Ordering::Equal
            }
        })
        .is_ok()
}

/// Whether `c` has the Unicode `White_Space` property (a frozen list of 25
/// code points: U+0009..U+000D, U+0020, U+0085, U+00A0, U+1680,
/// U+2000..U+200A, U+2028, U+2029, U+202F, U+205F, U+3000).
#[inline]
#[must_use]
pub fn is_white_space(c: char) -> bool {
    matches!(
        c,
        '\u{0009}'..='\u{000D}'
            | '\u{0020}'
            | '\u{0085}'
            | '\u{00A0}'
            | '\u{1680}'
            | '\u{2000}'..='\u{200A}'
            | '\u{2028}'
            | '\u{2029}'
            | '\u{202F}'
            | '\u{205F}'
            | '\u{3000}'
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn uni(s: &str) -> Vec<&str> {
        Tokenizer::UnicodeV1.tokenize(s)
    }

    #[test]
    fn unicode_v1_golden() {
        assert_eq!(uni(""), Vec::<&str>::new());
        assert_eq!(uni("  \t\n "), Vec::<&str>::new());
        assert_eq!(uni("!?§ -- ..."), Vec::<&str>::new());
        assert_eq!(
            uni("The 3rd Circuit held, in 2024, that"),
            ["The", "3rd", "Circuit", "held", "in", "2024", "that"]
        );
        assert_eq!(uni("42 U.S.C. § 1983(a)"), ["42", "U.S.C", "1983", "a"]);
        assert_eq!(uni("§201"), ["201"]);
        assert_eq!(uni("Article 12.3 bis"), ["Article", "12.3", "bis"]);
        assert_eq!(uni("don't stop"), ["don't", "stop"]);
        assert_eq!(uni("e-mail foo_bar"), ["e", "mail", "foo_bar"]);
        assert_eq!(uni("3,000.50 USD"), ["3,000.50", "USD"]);
        assert_eq!(uni("NCT01234567;C10AA05"), ["NCT01234567", "C10AA05"]);
        assert_eq!(
            uni("المادة 15 من القانون"),
            ["المادة", "15", "من", "القانون"]
        );
        assert_eq!(uni("المادة ١٥"), ["المادة", "١٥"]);
        assert_eq!(uni("Straße Übermaß"), ["Straße", "Übermaß"]);
        assert_eq!(uni("cafe\u{0301} au lait"), ["cafe\u{0301}", "au", "lait"]);
        assert_eq!(uni("東京 🎉 ok"), ["東", "京", "ok"]);
        assert_eq!(uni("½ ²"), ["½", "²"]);
    }

    #[test]
    fn whitespace_v1_golden() {
        let ws = |s| Tokenizer::WhitespaceV1.tokenize(s);
        assert_eq!(ws(""), Vec::<&str>::new());
        assert_eq!(ws("   "), Vec::<&str>::new());
        assert_eq!(ws("42 U.S.C. § 1983(a)"), ["42", "U.S.C.", "§", "1983(a)"]);
        assert_eq!(
            ws("a\u{00A0}b\u{3000}c\u{2028}d\te\r\nf\u{0085}g"),
            ["a", "b", "c", "d", "e", "f", "g"]
        );
        assert_eq!(ws("a\u{200B}b"), ["a\u{200B}b"]);
        assert_eq!(ws("!!! ..."), ["!!!", "..."]);
    }

    #[test]
    fn white_space_matches_the_property() {
        let n = (0..=0x10FFFF_u32)
            .filter_map(char::from_u32)
            .filter(|&c| is_white_space(c))
            .count();
        assert_eq!(n, 25);
        for c in (0..=0x10FFFF_u32).filter_map(char::from_u32) {
            assert_eq!(is_white_space(c), c.is_whitespace(), "{:04X}", u32::from(c));
        }
    }

    #[test]
    fn letter_or_digit_table() {
        for c in [
            'a', 'Z', '0', '9', 'é', 'ß', 'ا', '٥', '۵', '東', 'Ⅻ', '½', 'ǅ', 'ʰ', '\u{0640}',
        ] {
            assert!(is_letter_or_digit(c), "{c}");
        }
        for c in [' ', '_', '-', '.', '§', '¶', '\u{0301}', '\u{064E}', '🎉'] {
            assert!(!is_letter_or_digit(c), "{c:?}");
        }
        assert!(LETTER_OR_DIGIT.windows(2).all(|w| w[0].1 < w[1].0));
    }
}
