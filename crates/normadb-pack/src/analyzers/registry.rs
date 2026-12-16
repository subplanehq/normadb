//! The built-in registry (spec 05 §10.2). Entries are frozen: the
//! behaviour of a name never changes; a change ships under a new name.

/// Every built-in tokenizer name, in registry order.
pub const TOKENIZERS: [&str; 3] = ["unicode_v1", "whitespace_v1", "cjk_bigram_v1"];

/// Every built-in filter name, in registry order.
pub const FILTERS: [&str; 14] = [
    "lowercase_v1",
    "nfkc_v1",
    "strip_marks_v1",
    "ascii_fold_v1",
    "ar_normalize_v1",
    "ar_light10_v1",
    "en_porter2_v1",
    "fr_snowball_v1",
    "de_snowball_v1",
    "es_snowball_v1",
    "da_snowball_v1",
    "no_snowball_v1",
    "sv_snowball_v1",
    "fi_snowball_v1",
];

/// Whether `name` is a built-in tokenizer.
#[must_use]
pub fn is_known_tokenizer(name: &str) -> bool {
    TOKENIZERS.contains(&name)
}

/// Whether `name` is a built-in filter.
#[must_use]
pub fn is_known_filter(name: &str) -> bool {
    FILTERS.contains(&name)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::analyzers::{Filter, Tokenizer};

    #[test]
    fn registry_names_round_trip() {
        for name in TOKENIZERS {
            assert!(is_known_tokenizer(name));
            assert_eq!(Tokenizer::from_name(name).map(Tokenizer::name), Some(name));
        }
        for name in FILTERS {
            assert!(is_known_filter(name));
            assert_eq!(Filter::from_name(name).map(Filter::name), Some(name));
        }
        assert_eq!(Filter::ALL.map(Filter::name), FILTERS);
        assert_eq!(Tokenizer::ALL.map(Tokenizer::name), TOKENIZERS);
    }

    #[test]
    fn unknown_names_are_rejected() {
        for name in [
            "",
            "unicode",
            "unicode_v2",
            "Unicode_v1",
            "lowercase",
            "porter2",
            "cjk",
            "cjk_bigram",
            "cjk_bigram_v2",
            "da_snowball",
            "nb_snowball_v1",
            "no_snowball_v2",
            "se_snowball_v1",
            "fi_snowball",
        ] {
            assert!(!is_known_tokenizer(name), "{name}");
            assert!(!is_known_filter(name), "{name}");
        }
        assert!(!is_known_filter("unicode_v1"));
        assert!(!is_known_tokenizer("lowercase_v1"));
    }
}
