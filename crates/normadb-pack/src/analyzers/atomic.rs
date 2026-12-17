//! Atomic patterns (spec 05 §10.2): regexes matched against the raw text
//! before tokenization, each match yielding a normalized compound token and
//! the raw text its component tokens are tokenized from.

use std::borrow::Cow;

use regex::{Regex, RegexBuilder};

use crate::analyzers::error::{AnalyzerError, Result};
use crate::analyzers::tokenizer::is_white_space;
use crate::analyzers::MAX_PATTERN_BYTES;

/// How an atomic match is turned into its token.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Hash)]
pub enum NormalizeMode {
    /// `none`: the matched text, verbatim.
    #[default]
    None,
    /// `collapse_space`: every run of Unicode `White_Space` becomes one
    /// U+0020, and leading/trailing white space is removed.
    CollapseSpace,
    /// `remove_space`: every Unicode `White_Space` character is removed.
    RemoveSpace,
}

impl NormalizeMode {
    /// Every mode, in spec order.
    pub const ALL: [Self; 3] = [Self::None, Self::CollapseSpace, Self::RemoveSpace];

    /// The pack-file spelling.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::CollapseSpace => "collapse_space",
            Self::RemoveSpace => "remove_space",
        }
    }

    /// Parses the pack-file spelling.
    ///
    /// # Errors
    ///
    /// Returns [`AnalyzerError::UnknownNormalizeMode`] for any other string.
    pub fn from_name(name: &str) -> Result<Self> {
        Self::ALL
            .into_iter()
            .find(|m| m.name() == name)
            .ok_or_else(|| AnalyzerError::UnknownNormalizeMode(name.to_owned()))
    }

    /// Applies the mode to a matched text.
    #[must_use = "the normalized text is returned, the input is not modified"]
    pub fn apply(self, matched: &str) -> String {
        self.apply_cow(matched).into_owned()
    }

    /// [`NormalizeMode::apply`], borrowing `matched` whenever the mode
    /// leaves it unchanged.
    pub(crate) fn apply_cow(self, matched: &str) -> Cow<'_, str> {
        match self {
            Self::None => Cow::Borrowed(matched),
            Self::RemoveSpace => {
                if matched.chars().any(is_white_space) {
                    Cow::Owned(matched.chars().filter(|&c| !is_white_space(c)).collect())
                } else {
                    Cow::Borrowed(matched)
                }
            }
            Self::CollapseSpace => {
                if is_collapsed(matched) {
                    return Cow::Borrowed(matched);
                }
                let mut out = String::with_capacity(matched.len());
                for word in matched.split(is_white_space).filter(|w| !w.is_empty()) {
                    if !out.is_empty() {
                        out.push(' ');
                    }
                    out.push_str(word);
                }
                Cow::Owned(out)
            }
        }
    }
}

/// Whether `collapse_space` would return `s` unchanged: its only white
/// space is single U+0020 characters between non-space characters.
fn is_collapsed(s: &str) -> bool {
    let mut prev_is_space_or_start = true;
    for c in s.chars() {
        if is_white_space(c) {
            if c != ' ' || prev_is_space_or_start {
                return false;
            }
            prev_is_space_or_start = true;
        } else {
            prev_is_space_or_start = false;
        }
    }
    !prev_is_space_or_start || s.is_empty()
}

/// An atomic pattern as declared by a pack (`[[pattern]]`).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct AtomicPatternSpec {
    /// The pattern's name.
    pub name: String,
    /// The RE2-syntax regular expression.
    pub regex: String,
    /// How a match becomes a token.
    pub normalize: NormalizeMode,
}

/// A validated, compiled atomic pattern.
#[derive(Clone, Debug)]
pub struct CompiledPattern {
    name: String,
    regex: Regex,
    normalize: NormalizeMode,
}

impl CompiledPattern {
    /// The pattern's name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The normalize mode.
    #[must_use]
    pub fn normalize(&self) -> NormalizeMode {
        self.normalize
    }

    /// The leftmost-first non-empty match starting at or after byte `at`.
    fn first_match(&self, text: &str, mut at: usize) -> Option<(usize, usize)> {
        loop {
            let m = self.regex.find_at(text, at)?;
            if !m.is_empty() {
                return Some((m.start(), m.end()));
            }
            let next = text[m.end()..].chars().next()?;
            at = m.end() + next.len_utf8();
        }
    }
}

/// Validates and compiles one atomic pattern.
///
/// Rules (spec 05 §10.2):
/// * the source is at most [`MAX_PATTERN_BYTES`] bytes;
/// * it is RE2 syntax; the only inline flag allowed is `i` (in `(?i)`,
///   `(?-i)`, `(?i:…)`, `(?-i:…)`);
/// * it must not match the empty string.
///
/// RE2 semantics are kept where the `regex` crate differs: the Perl classes
/// `\d`, `\s`, `\w` (and their negations) are ASCII-only, as in RE2
/// (`[0-9]`, `[\t\n\f\r ]`, `[0-9A-Za-z_]`), and `\b`/`\B` use ASCII word
/// characters. Unicode classes (`\pL`, `\p{Arabic}`) and `(?i)` case
/// folding are Unicode-aware, as in RE2.
///
/// # Errors
///
/// Returns [`AnalyzerError::PatternTooLong`], [`AnalyzerError::DisallowedFlag`],
/// [`AnalyzerError::InvalidPattern`] or [`AnalyzerError::MatchesEmpty`] when
/// the corresponding rule above is violated.
pub fn compile_pattern(spec: &AtomicPatternSpec) -> Result<CompiledPattern> {
    let len = spec.regex.len();
    if len > MAX_PATTERN_BYTES {
        return Err(AnalyzerError::PatternTooLong {
            pattern: spec.name.clone(),
            len,
        });
    }
    let translated = translate_re2(&spec.name, &spec.regex)?;
    let regex = RegexBuilder::new(&translated)
        .size_limit(1 << 22)
        .dfa_size_limit(1 << 22)
        .nest_limit(64)
        .build()
        .map_err(|e| AnalyzerError::InvalidPattern {
            pattern: spec.name.clone(),
            message: e.to_string(),
        })?;
    if regex.is_match("") {
        return Err(AnalyzerError::MatchesEmpty {
            pattern: spec.name.clone(),
        });
    }
    Ok(CompiledPattern {
        name: spec.name.clone(),
        regex,
        normalize: spec.normalize,
    })
}

/// Rewrites RE2 syntax into equivalent `regex` crate syntax and rejects
/// inline flags other than `i`.
fn translate_re2(name: &str, src: &str) -> Result<String> {
    let chars: Vec<char> = src.chars().collect();
    let mut out = String::with_capacity(src.len() + 16);
    let mut class_depth = 0usize;
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        let in_class = class_depth > 0;
        if c == '\\' {
            let Some(&e) = chars.get(i + 1) else {
                out.push(c);
                break;
            };
            i += 2;
            let replacement = match (e, in_class) {
                ('d', false) => "[0-9]",
                ('d', true) => "0-9",
                ('D', false) => "[^0-9]",
                ('D', true) => r"\x00-\x2F\x3A-\x{10FFFF}",
                ('s', false) => r"[\t\n\x0C\r ]",
                ('s', true) => r"\t\n\x0C\r ",
                ('S', false) => r"[^\t\n\x0C\r ]",
                ('S', true) => r"\x00-\x08\x0B\x0E-\x1F\x21-\x{10FFFF}",
                ('w', false) => "[0-9A-Za-z_]",
                ('w', true) => "0-9A-Za-z_",
                ('W', false) => "[^0-9A-Za-z_]",
                ('W', true) => r"\x00-\x2F\x3A-\x40\x5B-\x5E\x60\x7B-\x{10FFFF}",
                ('b', false) => r"(?-u:\b)",
                ('B', false) => r"(?-u:\B)",
                _ => {
                    out.push('\\');
                    out.push(e);
                    if chars.get(i) == Some(&'{') {
                        while i < chars.len() {
                            out.push(chars[i]);
                            i += 1;
                            if chars[i - 1] == '}' {
                                break;
                            }
                        }
                    }
                    continue;
                }
            };
            out.push_str(replacement);
            continue;
        }
        if in_class {
            if c == '[' && chars.get(i + 1) == Some(&':') {
                let close = (i + 2..chars.len().saturating_sub(1))
                    .find(|&j| chars[j] == ':' && chars[j + 1] == ']');
                if let Some(j) = close {
                    out.extend(&chars[i..j + 2]);
                    i = j + 2;
                    continue;
                }
            }
            if c == '[' {
                class_depth += 1;
            } else if c == ']' {
                class_depth -= 1;
            }
            out.push(c);
            i += 1;
            continue;
        }
        match c {
            '[' => {
                class_depth = 1;
                out.push(c);
                i += 1;
                if chars.get(i) == Some(&'^') {
                    out.push('^');
                    i += 1;
                }
                if chars.get(i) == Some(&']') {
                    out.push(']');
                    i += 1;
                }
            }
            '(' if chars.get(i + 1) == Some(&'?') => {
                out.push_str("(?");
                i += 2;
                let named = chars.get(i) == Some(&'<')
                    || (chars.get(i) == Some(&'P') && chars.get(i + 1) == Some(&'<'));
                if named {
                    continue;
                }
                while let Some(&f) = chars.get(i) {
                    match f {
                        ':' | ')' => break,
                        'i' | '-' => out.push(f),
                        f if !f.is_ascii_alphabetic() => break,
                        _ => {
                            return Err(AnalyzerError::DisallowedFlag {
                                pattern: name.to_owned(),
                                flag: f,
                            })
                        }
                    }
                    i += 1;
                }
            }
            _ => {
                out.push(c);
                i += 1;
            }
        }
    }
    Ok(out)
}

/// A piece of analyzed text: either a gap to tokenize or an atomic match.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Segment<'a> {
    /// Text between atomic matches, to be tokenized and filtered.
    Gap(&'a str),
    /// An atomic match: the raw matched text its component tokens are
    /// tokenized from, and the normalized compound token (possibly empty or
    /// over-long; the caller applies the final length rule), borrowed from
    /// the text when the normalize mode leaves the match unchanged.
    Atomic {
        /// The raw matched text.
        matched: &'a str,
        /// The normalized compound token.
        token: Cow<'a, str>,
    },
}

/// Splits `text` into gaps and atomic matches, in source order.
///
/// Matching is leftmost-first and non-overlapping: from the current
/// position, the match with the smallest start byte wins; when several
/// patterns match at the same start byte, the one listed first in the
/// analyzer's `atomic` list wins (its own leftmost-first match decides the
/// length). Scanning resumes at the end of the winning match. Empty matches
/// are ignored.
pub(crate) fn segment<'a>(patterns: &[CompiledPattern], text: &'a str) -> Vec<Segment<'a>> {
    let mut out = Vec::new();
    if patterns.is_empty() {
        if !text.is_empty() {
            out.push(Segment::Gap(text));
        }
        return out;
    }
    let mut cache: Vec<Option<Option<(usize, usize)>>> = vec![None; patterns.len()];
    let mut pos = 0;
    loop {
        let mut best: Option<(usize, usize, &CompiledPattern)> = None;
        for (slot, p) in cache.iter_mut().zip(patterns) {
            let stale = matches!(*slot, Some(Some((start, _))) if start < pos);
            if slot.is_none() || stale {
                *slot = Some(p.first_match(text, pos));
            }
            if let Some(Some((start, end))) = *slot {
                if best.is_none_or(|(s, _, _)| start < s) {
                    best = Some((start, end, p));
                }
            }
        }
        let Some((start, end, p)) = best else { break };
        if start > pos {
            out.push(Segment::Gap(&text[pos..start]));
        }
        let matched = &text[start..end];
        out.push(Segment::Atomic {
            matched,
            token: p.normalize.apply_cow(matched),
        });
        pos = end;
    }
    if pos < text.len() {
        out.push(Segment::Gap(&text[pos..]));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec(name: &str, regex: &str, normalize: NormalizeMode) -> AtomicPatternSpec {
        AtomicPatternSpec {
            name: name.into(),
            regex: regex.into(),
            normalize,
        }
    }

    fn pat(regex: &str) -> CompiledPattern {
        compile_pattern(&spec("p", regex, NormalizeMode::None)).unwrap()
    }

    #[test]
    fn normalize_modes() {
        let s = " 42  U.S.C.\u{00A0}§\t\n1983 ";
        assert_eq!(NormalizeMode::None.apply(s), s);
        assert_eq!(NormalizeMode::CollapseSpace.apply(s), "42 U.S.C. § 1983");
        assert_eq!(NormalizeMode::RemoveSpace.apply(s), "42U.S.C.§1983");
        assert_eq!(NormalizeMode::CollapseSpace.apply("   "), "");
        for m in NormalizeMode::ALL {
            assert_eq!(NormalizeMode::from_name(m.name()), Ok(m));
        }
        assert!(NormalizeMode::from_name("collapse").is_err());
    }

    #[test]
    fn length_limit() {
        let ok = "a".repeat(MAX_PATTERN_BYTES);
        assert!(compile_pattern(&spec("p", &ok, NormalizeMode::None)).is_ok());
        let long = "a".repeat(MAX_PATTERN_BYTES + 1);
        assert_eq!(
            compile_pattern(&spec("p", &long, NormalizeMode::None)).unwrap_err(),
            AnalyzerError::PatternTooLong {
                pattern: "p".into(),
                len: 1025
            }
        );
        let arabic = "م".repeat(513);
        assert!(matches!(
            compile_pattern(&spec("p", &arabic, NormalizeMode::None)),
            Err(AnalyzerError::PatternTooLong { len: 1026, .. })
        ));
    }

    #[test]
    fn flags() {
        for ok in [
            "(?i)abc",
            "(?-i)abc",
            "(?i:abc)d",
            "(?-i:abc)",
            "a(?i)b",
            "(?:ab)+",
            "(?P<x>a)",
            "(?<x>a)",
        ] {
            assert!(
                compile_pattern(&spec("p", ok, NormalizeMode::None)).is_ok(),
                "{ok}"
            );
        }
        for (bad, flag) in [
            ("(?s).+", 's'),
            ("(?m)^a", 'm'),
            ("(?x) a", 'x'),
            ("(?U)a+", 'U'),
            ("(?u)a", 'u'),
            ("(?is)a", 's'),
            ("a(?R)", 'R'),
        ] {
            assert_eq!(
                compile_pattern(&spec("p", bad, NormalizeMode::None)).unwrap_err(),
                AnalyzerError::DisallowedFlag {
                    pattern: "p".into(),
                    flag
                },
                "{bad}"
            );
        }
        assert!(compile_pattern(&spec("p", r"[(?s]+", NormalizeMode::None)).is_ok());
        assert!(compile_pattern(&spec("p", r"\(\?s\)", NormalizeMode::None)).is_ok());
    }

    #[test]
    fn invalid_and_empty_patterns() {
        for bad in ["(", "a{2,1}", r"\1", "(?=a)", "(?<=a)b", "[z-a]", "\\"] {
            assert!(
                matches!(
                    compile_pattern(&spec("p", bad, NormalizeMode::None)),
                    Err(AnalyzerError::InvalidPattern { .. })
                ),
                "{bad}"
            );
        }
        for empty in ["", "a*", "(?i)x?", "(a|)"] {
            assert_eq!(
                compile_pattern(&spec("p", empty, NormalizeMode::None)).unwrap_err(),
                AnalyzerError::MatchesEmpty {
                    pattern: "p".into()
                },
                "{empty:?}"
            );
        }
    }

    #[test]
    fn perl_classes_are_ascii_like_re2() {
        let d = pat(r"\d+");
        assert!(d.regex.is_match("123"));
        assert!(!d.regex.is_match("١٢٣"));
        assert!(!d.regex.is_match("۱۲۳"));
        let w = pat(r"\w+");
        assert!(!w.regex.is_match("é"));
        let s = pat(r"a\sb");
        assert!(s.regex.is_match("a b"));
        assert!(!s.regex.is_match("a\u{00A0}b"));
        assert!(!s.regex.is_match("a\u{000B}b"));
        let cls = pat(r"[\d.]+");
        assert_eq!(cls.regex.find("x١2.3").map(|m| m.as_str()), Some("2.3"));
        let neg = pat(r"[\D]+");
        assert_eq!(neg.regex.find("12ab3").map(|m| m.as_str()), Some("ab"));
        let negs = pat(r"[\S]+");
        assert_eq!(negs.regex.find("  ab c").map(|m| m.as_str()), Some("ab"));
        let negw = pat(r"[\W]+");
        assert_eq!(negw.regex.find("ab-é_").map(|m| m.as_str()), Some("-é"));
        let b = pat(r"\bart\b");
        assert!(b.regex.is_match("an art piece"));
        assert!(!b.regex.is_match("smart"));
        assert!(pat(r"\p{Arabic}+").regex.is_match("المادة"));
        assert!(pat("[0-9٠-٩]+").regex.is_match("١٥"));
        assert!(pat(r"\x{0661}").regex.is_match("١"));
        assert!(pat("[[:digit:]]+").regex.is_match("7"));
        assert!(pat("(?i)straße").regex.is_match("STRAẞE"));
    }

    fn atomic(matched: &str) -> Segment<'_> {
        Segment::Atomic {
            matched,
            token: matched.into(),
        }
    }

    #[test]
    fn segmentation_is_leftmost_first_with_list_order_ties() {
        let a = compile_pattern(&spec("a", "ab", NormalizeMode::None)).unwrap();
        let b = compile_pattern(&spec("b", "abc", NormalizeMode::None)).unwrap();
        let c = compile_pattern(&spec("c", "bcd", NormalizeMode::None)).unwrap();
        assert_eq!(
            segment(&[a.clone(), b.clone()], "xabcd"),
            [Segment::Gap("x"), atomic("ab"), Segment::Gap("cd")]
        );
        assert_eq!(
            segment(&[b, a.clone()], "xabcd"),
            [Segment::Gap("x"), atomic("abc"), Segment::Gap("d")]
        );
        assert_eq!(
            segment(&[c, a.clone()], "abcd bcd"),
            [atomic("ab"), Segment::Gap("cd "), atomic("bcd")]
        );
        let alt = pat("a|ab");
        assert_eq!(segment(&[alt], "ab"), [atomic("a"), Segment::Gap("b")]);
        assert_eq!(segment(&[], "abc"), [Segment::Gap("abc")]);
        assert_eq!(segment(&[a], ""), []);
    }

    #[test]
    fn empty_matches_are_skipped() {
        let p = pat(r"x|\b");
        assert_eq!(segment(&[p], "ab x"), [Segment::Gap("ab "), atomic("x")]);
    }

    /// The original `NormalizeMode::apply`.
    fn reference_normalize(mode: NormalizeMode, matched: &str) -> String {
        match mode {
            NormalizeMode::None => matched.to_owned(),
            NormalizeMode::RemoveSpace => matched.chars().filter(|&c| !is_white_space(c)).collect(),
            NormalizeMode::CollapseSpace => matched
                .split(is_white_space)
                .filter(|w| !w.is_empty())
                .collect::<Vec<_>>()
                .join(" "),
        }
    }

    #[test]
    fn normalize_fast_paths_match_reference() {
        let cases = [
            "",
            " ",
            "a",
            "a b",
            "a  b",
            " a",
            "a ",
            "a\tb",
            "a\u{00A0}b",
            "a b c",
            "ab",
            "\u{3000}",
            "a \u{2028}b",
            "x y z ",
        ];
        for s in cases {
            for m in NormalizeMode::ALL {
                assert_eq!(m.apply(s), reference_normalize(m, s), "{} {s:?}", m.name());
                let borrowed = matches!(m.apply_cow(s), Cow::Borrowed(_));
                assert_eq!(borrowed, m.apply(s) == s, "{} {s:?}", m.name());
            }
        }
    }

    proptest::proptest! {
        #[test]
        fn normalize_matches_reference(s in "[ab \t\u{00A0}\u{3000}\u{2028}]{0,12}") {
            for m in NormalizeMode::ALL {
                proptest::prop_assert_eq!(m.apply(&s), reference_normalize(m, &s));
            }
        }
    }
}
