//! Built-in token filters.
//!
//! Every filter maps one token to at most one token; an empty result drops
//! the token. Filters never consult a locale or the toolchain's Unicode data.

use std::borrow::Cow;

use rust_stemmers::{Algorithm, Stemmer};
use unicode_normalization::char::is_combining_mark;
use unicode_normalization::{is_nfkc_quick, IsNormalized, UnicodeNormalization};

use crate::analyzers::tables::SIMPLE_CASE_FOLD;

/// A built-in filter.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub enum Filter {
    /// `lowercase_v1`: Unicode 16.0 simple case folding, see [`simple_case_fold`].
    LowercaseV1,
    /// `nfkc_v1`: NFKC normalisation, Unicode 16.0.
    NfkcV1,
    /// `strip_marks_v1`: remove combining marks after NFD, see [`strip_marks`].
    StripMarksV1,
    /// `ascii_fold_v1`: fold Latin letters with diacritics to ASCII, see [`ascii_fold`].
    AsciiFoldV1,
    /// `ar_normalize_v1`: Arabic orthographic normalisation, see [`ar_normalize`].
    ArNormalizeV1,
    /// `ar_light10_v1`: the Light10 Arabic stemmer, see [`ar_light10`].
    ArLight10V1,
    /// `en_porter2_v1`: Snowball English (Porter2), `rust-stemmers` 1.2.
    EnPorter2V1,
    /// `fr_snowball_v1`: Snowball French, `rust-stemmers` 1.2.
    FrSnowballV1,
    /// `de_snowball_v1`: Snowball German, `rust-stemmers` 1.2.
    DeSnowballV1,
    /// `es_snowball_v1`: Snowball Spanish, `rust-stemmers` 1.2.
    EsSnowballV1,
    /// `da_snowball_v1`: Snowball Danish, `rust-stemmers` 1.2.
    DaSnowballV1,
    /// `no_snowball_v1`: Snowball Norwegian (Bokmål), `rust-stemmers` 1.2.
    NoSnowballV1,
    /// `sv_snowball_v1`: Snowball Swedish, `rust-stemmers` 1.2.
    SvSnowballV1,
    /// `fi_snowball_v1`: Snowball Finnish, `rust-stemmers` 1.2.
    FiSnowballV1,
}

impl Filter {
    /// Every filter, in registry order.
    pub const ALL: [Self; 14] = [
        Self::LowercaseV1,
        Self::NfkcV1,
        Self::StripMarksV1,
        Self::AsciiFoldV1,
        Self::ArNormalizeV1,
        Self::ArLight10V1,
        Self::EnPorter2V1,
        Self::FrSnowballV1,
        Self::DeSnowballV1,
        Self::EsSnowballV1,
        Self::DaSnowballV1,
        Self::NoSnowballV1,
        Self::SvSnowballV1,
        Self::FiSnowballV1,
    ];

    /// Looks up a registry name.
    #[must_use]
    pub fn from_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|f| f.name() == name)
    }

    /// The registry name.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::LowercaseV1 => "lowercase_v1",
            Self::NfkcV1 => "nfkc_v1",
            Self::StripMarksV1 => "strip_marks_v1",
            Self::AsciiFoldV1 => "ascii_fold_v1",
            Self::ArNormalizeV1 => "ar_normalize_v1",
            Self::ArLight10V1 => "ar_light10_v1",
            Self::EnPorter2V1 => "en_porter2_v1",
            Self::FrSnowballV1 => "fr_snowball_v1",
            Self::DeSnowballV1 => "de_snowball_v1",
            Self::EsSnowballV1 => "es_snowball_v1",
            Self::DaSnowballV1 => "da_snowball_v1",
            Self::NoSnowballV1 => "no_snowball_v1",
            Self::SvSnowballV1 => "sv_snowball_v1",
            Self::FiSnowballV1 => "fi_snowball_v1",
        }
    }

    /// Applies the filter to one token. `None` means the token is dropped
    /// (the result was empty).
    #[must_use = "the filtered token is returned, the input is not modified"]
    pub fn apply(self, token: &str) -> Option<String> {
        let out = self.apply_cow(token);
        (!out.is_empty()).then(|| out.into_owned())
    }

    /// Applies the filter without the empty-token rule, borrowing `token`
    /// whenever the filter leaves it unchanged (or, for `ar_light10_v1`,
    /// returns a sub-slice of it). The text is always identical to
    /// [`Filter::apply`]'s.
    pub(crate) fn apply_cow(self, token: &str) -> Cow<'_, str> {
        match self {
            Self::LowercaseV1 => simple_case_fold_cow(token),
            Self::NfkcV1 => nfkc_cow(token),
            Self::StripMarksV1 => strip_marks_cow(token),
            Self::AsciiFoldV1 => ascii_fold_cow(token),
            Self::ArNormalizeV1 => ar_normalize_cow(token),
            Self::ArLight10V1 => Cow::Borrowed(ar_light10_str(token)),
            Self::EnPorter2V1 => snowball(Algorithm::English, token),
            Self::FrSnowballV1 => snowball(Algorithm::French, token),
            Self::DeSnowballV1 => snowball(Algorithm::German, token),
            Self::EsSnowballV1 => snowball(Algorithm::Spanish, token),
            Self::DaSnowballV1 => snowball(Algorithm::Danish, token),
            Self::NoSnowballV1 => snowball(Algorithm::Norwegian, token),
            Self::SvSnowballV1 => snowball(Algorithm::Swedish, token),
            Self::FiSnowballV1 => snowball(Algorithm::Finnish, token),
        }
    }
}

/// `rust-stemmers` returns the input borrowed when no rule fires.
/// `Stemmer::create` only stores a function pointer, so it is free.
fn snowball(algorithm: Algorithm, token: &str) -> Cow<'_, str> {
    Stemmer::create(algorithm).stem(token)
}

/// NFKC; a string the quick check proves normalised is returned borrowed
/// (normalisation is idempotent, so the result would be identical).
fn nfkc_cow(token: &str) -> Cow<'_, str> {
    if token.is_ascii() || is_nfkc_quick(token.chars()) == IsNormalized::Yes {
        Cow::Borrowed(token)
    } else {
        Cow::Owned(token.nfkc().collect())
    }
}

#[inline]
fn fold_char(c: char) -> char {
    let cp = u32::from(c);
    if cp < 0x80 {
        return c.to_ascii_lowercase();
    }
    SIMPLE_CASE_FOLD
        .binary_search_by_key(&cp, |&(from, _)| from)
        .ok()
        .and_then(|i| SIMPLE_CASE_FOLD.get(i))
        .and_then(|&(_, to)| char::from_u32(to))
        .unwrap_or(c)
}

/// [`simple_case_fold`], borrowing `token` when no character changes.
fn simple_case_fold_cow(token: &str) -> Cow<'_, str> {
    if token.is_ascii() {
        return if token.bytes().any(|b| b.is_ascii_uppercase()) {
            Cow::Owned(token.to_ascii_lowercase())
        } else {
            Cow::Borrowed(token)
        };
    }
    let Some((i, _)) = token.char_indices().find(|&(_, c)| fold_char(c) != c) else {
        return Cow::Borrowed(token);
    };
    let (head, tail) = token.split_at(i);
    let mut out = String::with_capacity(token.len());
    out.push_str(head);
    out.extend(tail.chars().map(fold_char));
    Cow::Owned(out)
}

/// Unicode 16.0 simple case folding (CaseFolding.txt statuses C and S),
/// character by character, with no locale and no context.
///
/// Every character maps to exactly one character, so the token's character
/// count never changes. Notable consequences of *simple* folding:
/// `ß` stays `ß`; `ẞ` → `ß`; `ς` → `σ`; `µ` (U+00B5) → `μ` (U+03BC);
/// `İ` (U+0130) stays `İ` (it has only full and Turkic foldings); `ſ` → `s`;
/// Cherokee small letters fold to the capitals.
#[must_use]
pub fn simple_case_fold(token: &str) -> String {
    simple_case_fold_cow(token).into_owned()
}

/// NFD, then remove every combining mark (`General_Category` `Mn`, `Mc`,
/// `Me`), then NFC to recompose what remains (this only re-joins
/// sequences such as Hangul jamo; no mark is left to compose).
///
/// `"Ångström"` → `"Angstrom"`, `"Ελληνικά"` → `"Ελληνικα"`,
/// `"مُحَمَّد"` → `"محمد"`.
#[must_use]
pub fn strip_marks(token: &str) -> String {
    strip_marks_cow(token).into_owned()
}

/// [`strip_marks`]; ASCII is its own NFD/NFC and has no marks, so it is
/// returned borrowed.
fn strip_marks_cow(token: &str) -> Cow<'_, str> {
    if token.is_ascii() {
        return Cow::Borrowed(token);
    }
    Cow::Owned(
        token
            .nfd()
            .filter(|&c| !is_combining_mark(c))
            .nfc()
            .collect(),
    )
}

/// The frozen `ascii_fold_v1` table for Latin letters without a canonical
/// decomposition. Sorted by code point.
const ASCII_FOLD: &[(char, &str)] = &[
    ('\u{00C6}', "AE"),
    ('\u{00D0}', "D"),
    ('\u{00D8}', "O"),
    ('\u{00DE}', "TH"),
    ('\u{00DF}', "ss"),
    ('\u{00E6}', "ae"),
    ('\u{00F0}', "d"),
    ('\u{00F8}', "o"),
    ('\u{00FE}', "th"),
    ('\u{0110}', "D"),
    ('\u{0111}', "d"),
    ('\u{0126}', "H"),
    ('\u{0127}', "h"),
    ('\u{0131}', "i"),
    ('\u{0132}', "IJ"),
    ('\u{0133}', "ij"),
    ('\u{0138}', "q"),
    ('\u{013F}', "L"),
    ('\u{0140}', "l"),
    ('\u{0141}', "L"),
    ('\u{0142}', "l"),
    ('\u{0149}', "n"),
    ('\u{014A}', "N"),
    ('\u{014B}', "n"),
    ('\u{0152}', "OE"),
    ('\u{0153}', "oe"),
    ('\u{0166}', "T"),
    ('\u{0167}', "t"),
    ('\u{017F}', "s"),
    ('\u{0180}', "b"),
    ('\u{0181}', "B"),
    ('\u{0187}', "C"),
    ('\u{0188}', "c"),
    ('\u{0189}', "D"),
    ('\u{018A}', "D"),
    ('\u{0191}', "F"),
    ('\u{0192}', "f"),
    ('\u{0193}', "G"),
    ('\u{0197}', "I"),
    ('\u{0198}', "K"),
    ('\u{0199}', "k"),
    ('\u{019A}', "l"),
    ('\u{019D}', "N"),
    ('\u{019E}', "n"),
    ('\u{01A4}', "P"),
    ('\u{01A5}', "p"),
    ('\u{01AB}', "t"),
    ('\u{01AC}', "T"),
    ('\u{01AD}', "t"),
    ('\u{01AE}', "T"),
    ('\u{01B2}', "V"),
    ('\u{01B3}', "Y"),
    ('\u{01B4}', "y"),
    ('\u{01B5}', "Z"),
    ('\u{01B6}', "z"),
    ('\u{01C4}', "DZ"),
    ('\u{01C5}', "Dz"),
    ('\u{01C6}', "dz"),
    ('\u{01C7}', "LJ"),
    ('\u{01C8}', "Lj"),
    ('\u{01C9}', "lj"),
    ('\u{01CA}', "NJ"),
    ('\u{01CB}', "Nj"),
    ('\u{01CC}', "nj"),
    ('\u{01E4}', "G"),
    ('\u{01E5}', "g"),
    ('\u{01F1}', "DZ"),
    ('\u{01F2}', "Dz"),
    ('\u{01F3}', "dz"),
    ('\u{0221}', "d"),
    ('\u{0234}', "l"),
    ('\u{0235}', "n"),
    ('\u{0236}', "t"),
    ('\u{0237}', "j"),
    ('\u{023A}', "A"),
    ('\u{023B}', "C"),
    ('\u{023C}', "c"),
    ('\u{023D}', "L"),
    ('\u{023E}', "T"),
    ('\u{023F}', "s"),
    ('\u{0240}', "z"),
    ('\u{0243}', "B"),
    ('\u{0244}', "U"),
    ('\u{0246}', "E"),
    ('\u{0247}', "e"),
    ('\u{0248}', "J"),
    ('\u{0249}', "j"),
    ('\u{024C}', "R"),
    ('\u{024D}', "r"),
    ('\u{024E}', "Y"),
    ('\u{024F}', "y"),
    ('\u{0253}', "b"),
    ('\u{0256}', "d"),
    ('\u{0257}', "d"),
    ('\u{0260}', "g"),
    ('\u{0268}', "i"),
    ('\u{026B}', "l"),
    ('\u{026C}', "l"),
    ('\u{026D}', "l"),
    ('\u{0271}', "m"),
    ('\u{0272}', "n"),
    ('\u{0273}', "n"),
    ('\u{027D}', "r"),
    ('\u{0282}', "s"),
    ('\u{0288}', "t"),
    ('\u{0289}', "u"),
    ('\u{028B}', "v"),
    ('\u{0290}', "z"),
    ('\u{0291}', "z"),
    ('\u{1E9E}', "SS"),
    ('\u{2C60}', "L"),
    ('\u{2C61}', "l"),
    ('\u{2C62}', "L"),
    ('\u{2C63}', "P"),
    ('\u{2C64}', "R"),
    ('\u{2C65}', "a"),
    ('\u{2C66}', "t"),
    ('\u{2C67}', "H"),
    ('\u{2C68}', "h"),
    ('\u{2C69}', "K"),
    ('\u{2C6A}', "k"),
    ('\u{2C6B}', "Z"),
    ('\u{2C6C}', "z"),
];

/// Folds Latin letters with diacritics to ASCII, preserving case.
///
/// 1. NFD, removing every combining mark (`é` → `e`, `Ç` → `C`, `ǖ` → `u`).
/// 2. Latin letters without a decomposition are replaced through a frozen
///    table (`ø` → `o`, `ł` → `l`, `đ`/`ð` → `d`, `ß` → `ss`, `æ` → `ae`,
///    `œ` → `oe`, `þ` → `th`, `ı` → `i`, `ħ` → `h`, `ĳ` → `ij`, …).
/// 3. NFC over the result, so non-Latin text loses its marks exactly as
///    with [`strip_marks`] and is otherwise kept unchanged.
#[must_use]
pub fn ascii_fold(token: &str) -> String {
    ascii_fold_cow(token).into_owned()
}

/// [`ascii_fold`]; ASCII input passes every step unchanged, so it is
/// returned borrowed.
fn ascii_fold_cow(token: &str) -> Cow<'_, str> {
    if token.is_ascii() {
        return Cow::Borrowed(token);
    }
    let mut out = String::with_capacity(token.len());
    for c in token.nfd() {
        if c.is_ascii() {
            out.push(c);
        } else if is_combining_mark(c) {
            continue;
        } else if let Some(&(_, to)) = ASCII_FOLD
            .binary_search_by_key(&c, |&(from, _)| from)
            .ok()
            .and_then(|i| ASCII_FOLD.get(i))
        {
            out.push_str(to);
        } else {
            out.push(c);
        }
    }
    if out.is_ascii() {
        Cow::Owned(out)
    } else {
        Cow::Owned(out.nfc().collect())
    }
}

/// `ar_normalize_v1`, character by character:
///
/// | From | To |
/// |---|---|
/// | U+0622 آ, U+0623 أ, U+0625 إ, U+0671 ٱ | U+0627 ا |
/// | U+0649 ى, U+06CC ی | U+064A ي |
/// | U+0629 ة | U+0647 ه |
/// | U+0640 ـ (tatweel) | removed |
/// | U+064B..U+065F (harakat, tanwin, shadda, sukun, …) | removed |
/// | U+0670 (superscript alef) | removed |
/// | U+0610..U+061A (Quranic honorific marks) | removed |
/// | U+06D6..U+06ED (Quranic annotation signs) | removed |
///
/// Every other character is kept.
#[must_use]
pub fn ar_normalize(token: &str) -> String {
    ar_normalize_cow(token).into_owned()
}

/// The `ar_normalize_v1` mapping of one character; `None` removes it.
#[inline]
fn ar_map(c: char) -> Option<char> {
    match c {
        '\u{0622}' | '\u{0623}' | '\u{0625}' | '\u{0671}' => Some('\u{0627}'),
        '\u{0649}' | '\u{06CC}' => Some('\u{064A}'),
        '\u{0629}' => Some('\u{0647}'),
        '\u{0640}'
        | '\u{064B}'..='\u{065F}'
        | '\u{0670}'
        | '\u{0610}'..='\u{061A}'
        | '\u{06D6}'..='\u{06ED}' => None,
        c => Some(c),
    }
}

/// [`ar_normalize`], borrowing `token` when no character is mapped or
/// removed (always the case for ASCII).
fn ar_normalize_cow(token: &str) -> Cow<'_, str> {
    if token.is_ascii() {
        return Cow::Borrowed(token);
    }
    let Some((i, _)) = token.char_indices().find(|&(_, c)| ar_map(c) != Some(c)) else {
        return Cow::Borrowed(token);
    };
    let (head, tail) = token.split_at(i);
    let mut out = String::with_capacity(token.len());
    out.push_str(head);
    out.extend(tail.chars().filter_map(ar_map));
    Cow::Owned(out)
}

/// Light10 prefixes, tried in this order; only the first that applies is removed.
const LIGHT10_PREFIXES: [&str; 7] = ["ال", "وال", "بال", "كال", "فال", "لل", "و"];

/// Light10 suffixes, each tried once in this order; every one that applies
/// is removed.
const LIGHT10_SUFFIXES: [&str; 10] = ["ها", "ان", "ات", "ون", "ين", "يه", "ية", "ه", "ة", "ي"];

/// The Light10 Arabic stemmer (Larkey, Ballesteros & Connell 2002/2007),
/// with the exact rules of Lucene's `ArabicStemmer`. Lengths are in
/// characters.
///
/// 1. **Prefix**: the first of `ال`, `وال`, `بال`, `كال`, `فال`, `لل`, `و`
///    that the token starts with is removed, provided at least 2 characters
///    remain; the single-letter `و` additionally needs a token of at least
///    4 characters (3 remain). At most one prefix is removed.
/// 2. **Suffixes**: for each of `ها`, `ان`, `ات`, `ون`, `ين`, `يه`, `ية`,
///    `ه`, `ة`, `ي` in that order, if the (current) token ends with it and
///    at least 2 characters would remain, it is removed.
///
/// Designed to run after [`ar_normalize`]. `"والكتاب"` → `"كتاب"`,
/// `"المعلمون"` → `"معلم"`, `"الماده"` → `"ماد"`.
#[must_use]
pub fn ar_light10(token: &str) -> String {
    ar_light10_str(token).to_owned()
}

/// [`ar_light10`] without allocating: stripping affixes only ever removes a
/// prefix and suffixes, so the stem is a sub-slice of `token`. Matching on
/// `str` is equivalent to matching on `char` sequences because UTF-8 is
/// prefix-free.
fn ar_light10_str(token: &str) -> &str {
    let mut s = token;
    let mut len = s.chars().count();
    for prefix in LIGHT10_PREFIXES {
        let plen = prefix.chars().count();
        let min_len = if plen == 1 { 4 } else { plen + 2 };
        if len >= min_len {
            if let Some(rest) = s.strip_prefix(prefix) {
                s = rest;
                len -= plen;
                break;
            }
        }
    }
    for suffix in LIGHT10_SUFFIXES {
        let slen = suffix.chars().count();
        if len >= slen + 2 {
            if let Some(rest) = s.strip_suffix(suffix) {
                s = rest;
                len -= slen;
            }
        }
    }
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    fn f(filter: Filter, s: &str) -> Option<String> {
        filter.apply(s)
    }

    fn all(filter: Filter, cases: &[(&str, &str)]) {
        for &(input, want) in cases {
            assert_eq!(
                filter.apply(input).as_deref(),
                Some(want),
                "{} {input:?}",
                filter.name()
            );
        }
    }

    #[test]
    fn every_filter_drops_empty() {
        for filter in Filter::ALL {
            assert_eq!(f(filter, ""), None, "{}", filter.name());
        }
        assert_eq!(f(Filter::StripMarksV1, "\u{0301}\u{0308}"), None);
        assert_eq!(f(Filter::AsciiFoldV1, "\u{0301}"), None);
        assert_eq!(f(Filter::ArNormalizeV1, "ـــ\u{064E}"), None);
    }

    #[test]
    fn lowercase_v1_golden() {
        all(
            Filter::LowercaseV1,
            &[
                ("HELLO", "hello"),
                ("Straße", "straße"),
                ("STRASSE", "strasse"),
                ("ẞ", "ß"),
                ("ΣΊΣΥΦΟΣ", "σίσυφοσ"),
                ("σίσυφος", "σίσυφοσ"),
                ("İstanbul", "İstanbul"),
                ("ISTANBUL", "istanbul"),
                ("ı", "ı"),
                ("µg", "μg"),
                ("ſ", "s"),
                ("ÉCOLE", "école"),
                ("Ǆ ǅ ǆ", "ǆ ǆ ǆ"),
                ("ᏸ", "Ᏸ"),
                ("ꭰ", "Ꭰ"),
                ("Ꭰ", "Ꭰ"),
                ("ＡＢＣ", "ａｂｃ"),
                ("ΑΘΗΝΑ", "αθηνα"),
                ("ПРАВО", "право"),
                ("المادة", "المادة"),
                ("U.S.C.", "u.s.c."),
                ("ᾈ", "ᾀ"),
                ("K", "k"),
                ("Å", "å"),
                ("\u{212A}", "k"),
                ("\u{212B}", "å"),
            ],
        );
    }

    #[test]
    fn simple_case_fold_preserves_char_count_and_is_idempotent() {
        for cp in 0..=0x10FFFF_u32 {
            let Some(c) = char::from_u32(cp) else {
                continue;
            };
            let once = fold_char(c);
            assert_eq!(fold_char(once), once, "{cp:04X}");
        }
        assert!(SIMPLE_CASE_FOLD.windows(2).all(|w| w[0].0 < w[1].0));
    }

    #[test]
    fn nfkc_v1_golden() {
        all(
            Filter::NfkcV1,
            &[
                ("ﬁnance", "finance"),
                ("ＡＢＣ１２３", "ABC123"),
                ("cafe\u{0301}", "café"),
                ("①", "1"),
                ("x²", "x2"),
                ("Å", "Å"),
                ("ﻻ", "لا"),
                ("ﷺ", "صلى الله عليه وسلم"),
                ("١٥", "١٥"),
                ("µ", "μ"),
                ("Straße", "Straße"),
            ],
        );
    }

    #[test]
    fn strip_marks_v1_golden() {
        all(
            Filter::StripMarksV1,
            &[
                ("Ångström", "Angstrom"),
                ("café", "cafe"),
                ("cafe\u{0301}", "cafe"),
                ("naïve", "naive"),
                ("Ελληνικά", "Ελληνικα"),
                ("مُحَمَّد", "محمد"),
                ("ø", "ø"),
                ("ß", "ß"),
                ("한국어", "한국어"),
                ("hello", "hello"),
                ("Ǖ", "U"),
            ],
        );
    }

    #[test]
    fn ascii_fold_v1_golden() {
        all(
            Filter::AsciiFoldV1,
            &[
                ("Crème Brûlée", "Creme Brulee"),
                ("Ærøskøbing", "AEroskobing"),
                ("Łódź", "Lodz"),
                ("Đorđe", "Dorde"),
                ("Straße", "Strasse"),
                ("ẞ", "SS"),
                ("Œuvre", "OEuvre"),
                ("þorn", "thorn"),
                ("ðe", "de"),
                ("ı", "i"),
                ("ĳs", "ijs"),
                ("Ħamrun", "Hamrun"),
                ("ŋ", "n"),
                ("São Paulo", "Sao Paulo"),
                ("Dvořák", "Dvorak"),
                ("Αθήνα", "Αθηνα"),
                ("المادة", "المادة"),
                ("한국어", "한국어"),
                ("plain", "plain"),
            ],
        );
        assert!(ASCII_FOLD.windows(2).all(|w| w[0].0 < w[1].0));
        for &(c, to) in ASCII_FOLD {
            assert!(to.is_ascii(), "{c}");
            assert_eq!(c.to_string().nfd().count(), 1, "{c} must not decompose");
        }
    }

    #[test]
    fn ar_normalize_v1_golden() {
        all(
            Filter::ArNormalizeV1,
            &[
                ("أحمد", "احمد"),
                ("إسلام", "اسلام"),
                ("آمن", "امن"),
                ("ٱلله", "الله"),
                ("مستشفى", "مستشفي"),
                ("فارسی", "فارسي"),
                ("المادة", "الماده"),
                ("كـــتـاب", "كتاب"),
                ("مُحَمَّدٌ", "محمد"),
                ("الْقَانُونِ", "القانون"),
                ("هٰذا", "هذا"),
                ("ﷺ", "ﷺ"),
                ("١٥", "١٥"),
                ("law", "law"),
            ],
        );
    }

    #[test]
    fn ar_light10_v1_golden() {
        all(
            Filter::ArLight10V1,
            &[
                ("الكتاب", "كتاب"),
                ("والكتاب", "كتاب"),
                ("بالقانون", "قان"),
                ("كالقانون", "قان"),
                ("فالقانون", "قان"),
                ("للقانون", "قان"),
                ("وقانون", "قان"),
                ("الماده", "ماد"),
                ("المعلمون", "معلم"),
                ("المعلمين", "معلم"),
                ("المحكمه", "محكم"),
                ("المحاكمات", "محاكم"),
                ("قوانينها", "قوان"),
                ("مكتبتها", "مكتبت"),
                ("الدستوريه", "دستور"),
                ("مصريين", "مصر"),
                ("ولد", "ولد"),
                ("وزير", "زير"),
                ("ال", "ال"),
                ("الي", "ال"),
                ("والمحكمة", "محكم"),
                ("كتب", "كتب"),
                ("من", "من"),
                ("في", "في"),
                ("هي", "هي"),
                ("مقررات", "مقرر"),
                ("law", "law"),
            ],
        );
    }

    #[test]
    fn en_porter2_v1_golden() {
        all(
            Filter::EnPorter2V1,
            &[
                ("running", "run"),
                ("generously", "generous"),
                ("consolidated", "consolid"),
                ("statutes", "statut"),
                ("statutory", "statutori"),
                ("liability", "liabil"),
                ("courts", "court"),
                ("jurisdiction", "jurisdict"),
                ("caresses", "caress"),
                ("ponies", "poni"),
                ("dying", "die"),
                ("news", "news"),
                ("1983", "1983"),
                ("administered", "administ"),
                ("tablets", "tablet"),
            ],
        );
    }

    #[test]
    fn fr_snowball_v1_golden() {
        all(
            Filter::FrSnowballV1,
            &[
                ("continuellement", "continuel"),
                ("majestueusement", "majestu"),
                ("juridiction", "juridict"),
                ("tribunaux", "tribunal"),
                ("contrats", "contrat"),
                ("responsabilité", "respons"),
                ("loi", "loi"),
                ("articles", "articl"),
            ],
        );
    }

    #[test]
    fn de_snowball_v1_golden() {
        all(
            Filter::DeSnowballV1,
            &[
                ("aufeinanderfolgenden", "aufeinanderfolg"),
                ("kategorischen", "kategor"),
                ("gesetze", "gesetz"),
                ("gerichte", "gericht"),
                ("verträge", "vertrag"),
                ("straße", "strass"),
                ("häuser", "haus"),
            ],
        );
    }

    #[test]
    fn es_snowball_v1_golden() {
        all(
            Filter::EsSnowballV1,
            &[
                ("corriendo", "corr"),
                ("leyes", "ley"),
                ("tribunales", "tribunal"),
                ("contratos", "contrat"),
                ("responsabilidad", "respons"),
                ("jurisdicción", "jurisdiccion"),
                ("artículos", "articul"),
            ],
        );
    }

    #[test]
    fn da_snowball_v1_golden() {
        all(
            Filter::DaSnowballV1,
            &[
                ("indtager", "indtag"),
                ("indtægter", "indtæg"),
                ("erstatningen", "erstatning"),
                ("domstolene", "domstol"),
                ("bestemmelserne", "bestem"),
                ("lønmodtagere", "lønmodtag"),
                ("rettighederne", "rettighed"),
                ("kærligheden", "kær"),
                ("søstrene", "søstr"),
                ("forældelsesfristen", "forældelsesfrist"),
                ("hjælpeløst", "hjælpeløs"),
                ("løst", "løst"),
                ("lovens", "lov"),
                ("love", "lov"),
                ("ærlig", "ærl"),
                ("ærligt", "ærl"),
                ("græsset", "græs"),
                ("øre", "øre"),
                ("åbne", "åbn"),
                ("1983", "1983"),
                ("...", "..."),
                ("ÆRLIGHED", "ÆRLIGHED"),
            ],
        );
    }

    #[test]
    fn no_snowball_v1_golden() {
        all(
            Filter::NoSnowballV1,
            &[
                ("erstatningen", "erstatning"),
                ("domstolene", "domstol"),
                ("bestemmelsene", "bestemm"),
                ("arbeidstakerne", "arbeidstakern"),
                ("rettighetene", "rett"),
                ("søknadene", "søknad"),
                ("grunnlovens", "grunn"),
                ("lovene", "lov"),
                ("havneanlegg", "havneanlegg"),
                ("rettferdighet", "rettferd"),
                ("bøkene", "bøk"),
                ("gården", "gård"),
                ("økonomiske", "økonomisk"),
                ("ærlige", "ærl"),
                ("sykehjemmene", "sykehjemm"),
                ("1983", "1983"),
                ("...", "..."),
                ("ÆRLIGHET", "ÆRLIGHET"),
            ],
        );
    }

    #[test]
    fn sv_snowball_v1_golden() {
        all(
            Filter::SvSnowballV1,
            &[
                ("jaktkarlarne", "jaktkarl"),
                ("klokheten", "klok"),
                ("domstolarna", "domstol"),
                ("bestämmelserna", "bestämm"),
                ("rättigheterna", "rätt"),
                ("skadeståndet", "skadeståndet"),
                ("åklagaren", "åklag"),
                ("uppsägningen", "uppsägning"),
                ("kärleken", "kärlek"),
                ("fullt", "fullt"),
                ("löst", "löst"),
                ("ögonblicket", "ögonblicket"),
                ("äktenskapet", "äktenskapet"),
                ("1983", "1983"),
                ("...", "..."),
                ("RÄTTIGHETER", "RÄTTIGHETER"),
            ],
        );
    }

    #[test]
    fn fi_snowball_v1_golden() {
        all(
            Filter::FiSnowballV1,
            &[
                ("työnantajan", "työnantaj"),
                ("työntekijöiden", "työntekijö"),
                ("vahingonkorvauksen", "vahingonkorvauks"),
                ("säännöksissä", "säännöks"),
                ("irtisanomisesta", "irtisanomis"),
                ("tuomioistuimissa", "tuomioistuim"),
                ("oikeuksiaan", "oikeuksia"),
                ("lainsäädännön", "lainsäädänö"),
                ("kansalaisille", "kansalais"),
                ("talossa", "talo"),
                ("taloissa", "talo"),
                ("kirjoittaa", "kirjoit"),
                ("kirjoitti", "kirjoit"),
                ("hyvää", "hyvä"),
                ("äidille", "äid"),
                ("1983", "1983"),
                ("...", ".."),
                ("TALOSSA", "TALOSSA"),
            ],
        );
    }

    #[test]
    fn nordic_stemmers_are_deterministic() {
        let words = [
            "erstatningen",
            "domstolene",
            "rättigheterna",
            "säännöksissä",
            "æøå",
            "ÅÄÖ",
            "",
            "日本",
        ];
        for filter in [
            Filter::DaSnowballV1,
            Filter::NoSnowballV1,
            Filter::SvSnowballV1,
            Filter::FiSnowballV1,
        ] {
            for word in words {
                let first = filter.apply(word);
                for _ in 0..4 {
                    assert_eq!(filter.apply(word), first, "{} {word:?}", filter.name());
                }
                assert_eq!(first, reference::apply(filter, word));
            }
        }
    }

    /// The original, allocation-per-step implementations. The fast paths
    /// above must match them bit for bit on every input.
    mod reference {
        use super::super::*;

        pub(super) fn apply(filter: Filter, token: &str) -> Option<String> {
            let out = match filter {
                Filter::LowercaseV1 => token.chars().map(fold_char).collect(),
                Filter::NfkcV1 => token.nfkc().collect(),
                Filter::StripMarksV1 => token
                    .nfd()
                    .filter(|&c| !is_combining_mark(c))
                    .nfc()
                    .collect(),
                Filter::AsciiFoldV1 => ascii_fold(token),
                Filter::ArNormalizeV1 => token.chars().filter_map(ar_map).collect(),
                Filter::ArLight10V1 => light10(token),
                Filter::EnPorter2V1 => stem(Algorithm::English, token),
                Filter::FrSnowballV1 => stem(Algorithm::French, token),
                Filter::DeSnowballV1 => stem(Algorithm::German, token),
                Filter::EsSnowballV1 => stem(Algorithm::Spanish, token),
                Filter::DaSnowballV1 => stem(Algorithm::Danish, token),
                Filter::NoSnowballV1 => stem(Algorithm::Norwegian, token),
                Filter::SvSnowballV1 => stem(Algorithm::Swedish, token),
                Filter::FiSnowballV1 => stem(Algorithm::Finnish, token),
            };
            (!out.is_empty()).then_some(out)
        }

        fn stem(algorithm: Algorithm, token: &str) -> String {
            Stemmer::create(algorithm).stem(token).into_owned()
        }

        fn ascii_fold(token: &str) -> String {
            let mut out = String::with_capacity(token.len());
            for c in token.nfd() {
                if c.is_ascii() {
                    out.push(c);
                } else if is_combining_mark(c) {
                    continue;
                } else if let Ok(i) = ASCII_FOLD.binary_search_by_key(&c, |&(from, _)| from) {
                    out.push_str(ASCII_FOLD[i].1);
                } else {
                    out.push(c);
                }
            }
            if out.is_ascii() {
                out
            } else {
                out.nfc().collect()
            }
        }

        fn light10(token: &str) -> String {
            let prefixes: Vec<Vec<char>> = LIGHT10_PREFIXES
                .iter()
                .map(|p| p.chars().collect())
                .collect();
            let suffixes: Vec<Vec<char>> = LIGHT10_SUFFIXES
                .iter()
                .map(|p| p.chars().collect())
                .collect();
            let mut s: Vec<char> = token.chars().collect();
            for prefix in &prefixes {
                let min_len = if prefix.len() == 1 {
                    4
                } else {
                    prefix.len() + 2
                };
                if s.len() >= min_len && s.starts_with(prefix) {
                    s.drain(..prefix.len());
                    break;
                }
            }
            for suffix in &suffixes {
                if s.len() >= suffix.len() + 2 && s.ends_with(suffix) {
                    s.truncate(s.len() - suffix.len());
                }
            }
            s.into_iter().collect()
        }
    }

    fn assert_matches_reference_for(filters: &[Filter], input: &str) {
        for &filter in filters {
            assert_eq!(
                filter.apply(input),
                reference::apply(filter, input),
                "{} {input:?}",
                filter.name()
            );
        }
    }

    fn assert_matches_reference(input: &str) {
        assert_matches_reference_for(&Filter::ALL, input);
    }

    /// Checks one filter's fast path against the reference on every code
    /// point, alone and between ASCII letters. One test per filter, so the
    /// sweeps run in parallel. (`ar_light10_v1` only reacts to Arabic
    /// letters and the Snowball stemmers only stopped copying
    /// `rust-stemmers`' result; both are covered by the property tests.)
    fn sweep_code_points(filter: Filter) {
        let mut padded = String::with_capacity(8);
        for cp in 0..=0x10FFFF_u32 {
            let Some(c) = char::from_u32(cp) else {
                continue;
            };
            let mut buf = [0u8; 4];
            assert_matches_reference_for(&[filter], c.encode_utf8(&mut buf));
            padded.clear();
            padded.push('A');
            padded.push(c);
            padded.push('b');
            assert_matches_reference_for(&[filter], &padded);
        }
    }

    #[test]
    fn lowercase_fast_path_matches_reference_on_every_code_point() {
        sweep_code_points(Filter::LowercaseV1);
    }

    #[test]
    fn nfkc_fast_path_matches_reference_on_every_code_point() {
        sweep_code_points(Filter::NfkcV1);
    }

    #[test]
    fn strip_marks_fast_path_matches_reference_on_every_code_point() {
        sweep_code_points(Filter::StripMarksV1);
    }

    #[test]
    fn ascii_fold_fast_path_matches_reference_on_every_code_point() {
        sweep_code_points(Filter::AsciiFoldV1);
    }

    #[test]
    fn ar_normalize_fast_path_matches_reference_on_every_code_point() {
        sweep_code_points(Filter::ArNormalizeV1);
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig {
            cases: 512,
            ..proptest::prelude::ProptestConfig::default()
        })]

        #[test]
        fn fast_paths_match_reference(s in "(\\PC|[A-Za-z0-9 ]|[\u{0600}-\u{06FF}]|[\u{0300}-\u{036F}\u{00C0}-\u{024F}])*") {
            assert_matches_reference(&s);
        }

        #[test]
        fn fast_paths_match_reference_on_any_string(s in proptest::prelude::any::<String>()) {
            assert_matches_reference(&s);
        }

        #[test]
        fn light10_matches_reference(s in "[\u{0627}\u{0644}\u{0648}\u{0628}\u{0643}\u{0641}\u{0647}\u{0646}\u{062A}\u{064A}\u{0629}a]{0,10}") {
            proptest::prop_assert_eq!(Filter::ArLight10V1.apply(&s), reference::apply(Filter::ArLight10V1, &s));
        }
    }
}
