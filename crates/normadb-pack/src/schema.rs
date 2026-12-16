//! Schema constants and syntactic checks shared by validation and
//! compilation: the name grammar, the built-in analyzer registry, limits,
//! semantic versions and the atomic-pattern dialect (spec 05).

use std::collections::{BTreeMap, BTreeSet};

use normadb_types::{NormaError, Result};

use crate::analyzers::{
    compile_pattern, AnalyzerError, AtomicPatternSpec, CompiledPattern, NormalizeMode,
};
use crate::model::{NodeClass, PackDefinition, CLASS_PREFIX};

/// The only `normadb` format version this crate accepts.
pub const NORMADB_FORMAT: &str = "0.1";

/// Maximum length of a pack name (`[a-z][a-z0-9_]{0,63}`).
pub const MAX_NAME_LEN: usize = 64;
/// Maximum number of node kinds.
pub const MAX_NODE_KINDS: usize = normadb_types::limits::MAX_NODE_KINDS;
/// Maximum number of edge kinds.
pub const MAX_EDGE_KINDS: usize = normadb_types::limits::MAX_EDGE_KINDS;
/// Number of negative-treatment categories (bits of the `u64` mask).
pub const MAX_NEGATIVE_CATEGORIES: u8 = 64;
/// Maximum number of pack-declared flags (bits 8 to 31).
pub const MAX_PACK_FLAGS: usize = 24;
/// Maximum number of vector spaces.
pub const MAX_VECTOR_SPACES: usize = normadb_types::limits::MAX_VECTOR_SPACES;
/// Maximum number of lexical fields.
pub const MAX_LEXICAL_FIELDS: usize = normadb_types::limits::MAX_LEXICAL_FIELDS;
/// Smallest vector dimension.
pub const MIN_VECTOR_DIM: u32 = 8;
/// Largest vector dimension.
pub const MAX_VECTOR_DIM: u32 = normadb_types::limits::MAX_VECTOR_DIM_U32;
/// Maximum size of an atomic pattern, in bytes (owned by the `analyzers`
/// module).
pub use crate::analyzers::MAX_PATTERN_BYTES;
/// Maximum lexical field boost.
pub const MAX_BOOST: u32 = 1000;
/// Maximum `k1_milli`.
pub const MAX_K1_MILLI: u32 = 10_000;
/// Maximum `b_milli`.
pub const MAX_B_MILLI: u32 = 1_000;
/// Maximum number of steps in a closure rule.
pub const MAX_CLOSURE_STEPS: usize = normadb_types::limits::MAX_CLOSURE_STEPS;
/// First bit available to pack flags.
pub const FIRST_PACK_FLAG_BIT: u8 = 8;
/// Last bit available to pack flags.
pub const LAST_PACK_FLAG_BIT: u8 = 31;
/// Name of the built-in flag at bit 0.
pub const REVERIFY_NEEDED: &str = "reverify_needed";
/// Bit of the built-in `reverify_needed` flag.
pub const REVERIFY_NEEDED_BIT: u8 = 0;

/// Tokenizers of the v0.1 built-in registry (spec 05 §10.2), as defined by
/// the `analyzers` module, the single source of truth.
pub const REGISTRY_TOKENIZERS: &[&str] = &crate::analyzers::TOKENIZERS;

/// Filters of the v0.1 built-in registry (spec 05 §10.2), as defined by the
/// `analyzers` module.
pub const REGISTRY_FILTERS: &[&str] = &crate::analyzers::FILTERS;

/// Whether `name` matches `[a-z][a-z0-9_]{0,63}`.
#[must_use]
#[inline]
pub fn is_valid_name(name: &str) -> bool {
    let b = name.as_bytes();
    let Some((first, rest)) = b.split_first() else {
        return false;
    };
    b.len() <= MAX_NAME_LEN
        && first.is_ascii_lowercase()
        && rest
            .iter()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == b'_')
}

/// Whether `name` is a built-in registry tokenizer.
#[must_use]
#[inline]
pub fn is_registry_tokenizer(name: &str) -> bool {
    crate::analyzers::is_known_tokenizer(name)
}

/// Whether `name` is a built-in registry filter.
#[must_use]
#[inline]
pub fn is_registry_filter(name: &str) -> bool {
    crate::analyzers::is_known_filter(name)
}

/// Parses a node class name (`authority`, `claim`, `entity`, `container`).
#[must_use]
pub fn parse_node_class(s: &str) -> Option<NodeClass> {
    match s {
        "authority" => Some(NodeClass::Authority),
        "claim" => Some(NodeClass::Claim),
        "entity" => Some(NodeClass::Entity),
        "container" => Some(NodeClass::Container),
        _ => None,
    }
}

/// A parsed semantic version (`SemVer` 2.0.0).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SemVer {
    /// Major version.
    pub major: u64,
    /// Minor version.
    pub minor: u64,
    /// Patch version.
    pub patch: u64,
    /// Pre-release identifiers, if any.
    pub pre: Vec<String>,
    /// Build metadata, if any.
    pub build: Vec<String>,
}

/// Parses `MAJOR.MINOR.PATCH[-pre][+build]` per `SemVer` 2.0.0.
///
/// # Errors
///
/// `invalid_request` when `s` is not a `SemVer` 2.0.0 version.
pub fn parse_semver(s: &str) -> Result<SemVer> {
    let bad =
        |why: &str| NormaError::invalid_request(format!("{s:?} is not a semantic version: {why}"));
    let (rest, build) = match s.split_once('+') {
        Some((r, b)) => (r, Some(b)),
        None => (s, None),
    };
    let (core, pre) = match rest.split_once('-') {
        Some((c, p)) => (c, Some(p)),
        None => (rest, None),
    };
    if core.split('.').count() != 3 {
        return Err(bad("expected MAJOR.MINOR.PATCH"));
    }
    let mut parsed = [0u64; 3];
    for (slot, n) in parsed.iter_mut().zip(core.split('.')) {
        if n.is_empty() || !n.bytes().all(|c| c.is_ascii_digit()) {
            return Err(bad("numeric component expected"));
        }
        if n.len() > 1 && n.starts_with('0') {
            return Err(bad("leading zero"));
        }
        *slot = n.parse().map_err(|_| bad("component too large"))?;
    }
    let idents = |part: &str, numeric_rule: bool| -> Result<Vec<String>> {
        part.split('.')
            .map(|id| {
                if id.is_empty() || !id.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'-') {
                    return Err(bad("bad identifier"));
                }
                if numeric_rule
                    && id.len() > 1
                    && id.starts_with('0')
                    && id.bytes().all(|c| c.is_ascii_digit())
                {
                    return Err(bad("leading zero in numeric pre-release identifier"));
                }
                Ok(id.to_owned())
            })
            .collect()
    };
    Ok(SemVer {
        major: parsed[0],
        minor: parsed[1],
        patch: parsed[2],
        pre: pre
            .map(|p| idents(p, true))
            .transpose()?
            .unwrap_or_default(),
        build: build
            .map(|b| idents(b, false))
            .transpose()?
            .unwrap_or_default(),
    })
}

/// Checks an atomic pattern with the analyzer compiler
/// ([`crate::analyzers::compile_pattern`]), so a pack validates exactly the
/// patterns the engine can compile: at most [`MAX_PATTERN_BYTES`] bytes,
/// RE2 syntax, no inline flag other than `i`, and no empty match.
///
/// Returns the compiled pattern, or a message for the validation report.
///
/// # Errors
///
/// A human-readable message when the pattern is too long, not RE2, uses a
/// disallowed inline flag, or can match the empty string.
pub fn check_pattern(src: &str) -> std::result::Result<CompiledPattern, String> {
    let spec = AtomicPatternSpec {
        name: String::new(),
        regex: src.to_owned(),
        normalize: NormalizeMode::None,
    };
    compile_pattern(&spec).map_err(|e| match e {
        AnalyzerError::PatternTooLong { len, .. } => {
            format!("pattern is {len} bytes; the limit is {MAX_PATTERN_BYTES}")
        }
        AnalyzerError::DisallowedFlag { flag, .. } => format!(
            "inline flag {flag:?} is not allowed; only case-insensitivity (?i) is supported"
        ),
        AnalyzerError::MatchesEmpty { .. } => "pattern matches the empty string".to_owned(),
        AnalyzerError::InvalidPattern { message, .. } => {
            format!("pattern is not valid RE2 syntax: {message}")
        }
        other => other.to_string(),
    })
}

/// Resolves an edge kind's `from` or `to` list to the set of node kind
/// indices (positions in `def.node_kind`) it admits.
///
/// Unknown references are reported in the second element.
pub fn resolve_endpoints(def: &PackDefinition, refs: &[String]) -> (BTreeSet<usize>, Vec<String>) {
    NodeKindIndex::new(def).resolve(refs)
}

/// Name and class lookups over `def.node_kind`, built once so endpoint
/// resolution is O(refs) instead of O(refs × node kinds).
///
/// For a duplicated name the *first* declaration wins, matching
/// `Iterator::position`, so invalid packs resolve as before.
#[derive(Debug)]
pub(crate) struct NodeKindIndex<'a> {
    by_name: BTreeMap<&'a str, usize>,
    by_class: BTreeMap<NodeClass, Vec<usize>>,
}

impl<'a> NodeKindIndex<'a> {
    /// Indexes the node kinds of `def`.
    pub(crate) fn new(def: &'a PackDefinition) -> Self {
        let mut by_name = BTreeMap::new();
        let mut by_class: BTreeMap<NodeClass, Vec<usize>> = BTreeMap::new();
        for (i, k) in def.node_kind.iter().enumerate() {
            by_name.entry(k.name.as_str()).or_insert(i);
            by_class.entry(k.class).or_default().push(i);
        }
        NodeKindIndex { by_name, by_class }
    }

    /// The position of the first node kind named `name`.
    #[inline]
    pub(crate) fn position(&self, name: &str) -> Option<usize> {
        self.by_name.get(name).copied()
    }

    /// See [`resolve_endpoints`].
    pub(crate) fn resolve(&self, refs: &[String]) -> (BTreeSet<usize>, Vec<String>) {
        let mut set = BTreeSet::new();
        let mut unknown = Vec::new();
        for r in refs {
            if let Some(class) = r.strip_prefix(CLASS_PREFIX) {
                match parse_node_class(class) {
                    Some(cls) => {
                        if let Some(kinds) = self.by_class.get(&cls) {
                            set.extend(kinds.iter().copied());
                        }
                    }
                    None => unknown.push(r.clone()),
                }
            } else {
                match self.position(r) {
                    Some(i) => {
                        set.insert(i);
                    }
                    None => unknown.push(r.clone()),
                }
            }
        }
        (set, unknown)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registry_is_the_analyzers_registry() {
        assert_eq!(REGISTRY_TOKENIZERS, crate::analyzers::TOKENIZERS);
        assert_eq!(REGISTRY_FILTERS, crate::analyzers::FILTERS);
        assert!(is_registry_tokenizer("unicode_v1"));
        assert!(is_registry_filter("en_porter2_v1"));
        assert!(!is_registry_filter("unicode_v1"));
        assert!(!is_registry_tokenizer("lowercase_v1"));
    }

    #[test]
    fn names() {
        assert!(is_valid_name("a"));
        assert!(is_valid_name("statute_section2"));
        assert!(is_valid_name(&"a".repeat(64)));
        assert!(!is_valid_name(&"a".repeat(65)));
        assert!(!is_valid_name(""));
        assert!(!is_valid_name("1abc"));
        assert!(!is_valid_name("_abc"));
        assert!(!is_valid_name("Abc"));
        assert!(!is_valid_name("a-b"));
        assert!(!is_valid_name("é"));
    }

    #[test]
    fn semver() {
        assert_eq!(parse_semver("1.0.0").unwrap().major, 1);
        let v = parse_semver("1.2.3-rc.1+build.5").unwrap();
        assert_eq!((v.minor, v.patch), (2, 3));
        assert_eq!(v.pre, vec!["rc", "1"]);
        assert_eq!(v.build, vec!["build", "5"]);
        for bad in [
            "1.0", "1.0.0.0", "01.0.0", "1.0.x", "", "1.0.0-", "1.0.0-01", "v1.0.0",
        ] {
            assert!(parse_semver(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn semver_component_count_error_takes_precedence() {
        let err = parse_semver("1.x").unwrap_err();
        assert!(
            err.message().contains("expected MAJOR.MINOR.PATCH"),
            "{err}"
        );
    }

    #[test]
    fn patterns() {
        assert!(check_pattern(r"NCT\d{8}").is_ok());
        assert!(check_pattern(r"(?i)abc").is_ok());
        assert!(check_pattern(r"(?i:abc)def").is_ok());
        assert!(check_pattern(r"(?:abc)+").is_ok());
        assert!(check_pattern(r"(?P<n>abc)").is_ok());
        assert!(check_pattern(r"[(?m)]").is_ok());
        assert!(check_pattern(r"\(?m\)").is_ok());
        assert!(check_pattern(r"(?m)^abc").is_err());
        assert!(check_pattern(r"(?s).").is_err());
        assert!(check_pattern(r"(?x) a b").is_err());
        assert!(check_pattern(r"(?U)a+").is_err());
        assert!(check_pattern(r"(?-i)a").is_ok());
        assert!(check_pattern(r"(?m)^abc")
            .unwrap_err()
            .contains("inline flag 'm'"));
        assert!(check_pattern(r"(?=a)").is_err());
        assert!(check_pattern(r"(?<=a)b").is_err());
        assert!(check_pattern(r"(a").is_err());
        assert!(check_pattern(r"(a)\1").is_err());
        assert!(check_pattern(&"a".repeat(1025)).is_err());
        assert!(check_pattern(&"a".repeat(1024)).is_ok());
        assert!(check_pattern("").is_err());
        assert!(check_pattern("a*").unwrap_err().contains("empty string"));
        assert!(check_pattern(r"(a").unwrap_err().contains("not valid RE2"));
        assert!(check_pattern(&"a".repeat(1025))
            .unwrap_err()
            .contains("1025 bytes"));
    }
}
