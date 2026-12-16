//! Analyzer compilation errors.

use normadb_types::NormaError;

/// The result type of this crate.
pub type Result<T> = std::result::Result<T, AnalyzerError>;

/// Why an analyzer or atomic pattern failed to compile.
///
/// Every variant is a pack validation failure; it converts into
/// [`NormaError`] with code `invalid_request`.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum AnalyzerError {
    /// The tokenizer is not in the built-in registry.
    #[error("analyzer `{analyzer}`: unknown tokenizer `{name}`")]
    UnknownTokenizer {
        /// The analyzer being compiled.
        analyzer: String,
        /// The unknown name.
        name: String,
    },
    /// A filter is not in the built-in registry.
    #[error("analyzer `{analyzer}`: unknown filter `{name}`")]
    UnknownFilter {
        /// The analyzer being compiled.
        analyzer: String,
        /// The unknown name.
        name: String,
    },
    /// The `normalize` value is not `none`, `collapse_space` or `remove_space`.
    #[error("unknown atomic pattern normalize mode `{0}`")]
    UnknownNormalizeMode(String),
    /// The pattern source exceeds [`crate::analyzers::MAX_PATTERN_BYTES`].
    #[error("pattern `{pattern}`: {len} bytes exceeds the limit of {max}", max = crate::analyzers::MAX_PATTERN_BYTES)]
    PatternTooLong {
        /// The pattern name.
        pattern: String,
        /// The pattern's length in bytes.
        len: usize,
    },
    /// The pattern uses an inline flag other than `i`.
    #[error("pattern `{pattern}`: inline flag `{flag}` is not allowed (only `i`)")]
    DisallowedFlag {
        /// The pattern name.
        pattern: String,
        /// The offending flag character.
        flag: char,
    },
    /// The pattern can match the empty string, so it cannot define a token.
    #[error("pattern `{pattern}`: matches the empty string")]
    MatchesEmpty {
        /// The pattern name.
        pattern: String,
    },
    /// The pattern is not valid RE2 syntax.
    #[error("pattern `{pattern}`: invalid regex: {message}")]
    InvalidPattern {
        /// The pattern name.
        pattern: String,
        /// The regex compiler's message.
        message: String,
    },
}

impl From<AnalyzerError> for NormaError {
    fn from(e: AnalyzerError) -> Self {
        Self::invalid_request(e.to_string())
    }
}
