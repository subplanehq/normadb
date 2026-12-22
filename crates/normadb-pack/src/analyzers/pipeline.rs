//! Analyzers: atomic patterns, a tokenizer and a filter chain.

use std::borrow::Cow;
use std::ops::ControlFlow;

use crate::analyzers::atomic::{
    compile_pattern, segment, AtomicPatternSpec, CompiledPattern, Segment,
};
use crate::analyzers::error::{AnalyzerError, Result};
use crate::analyzers::filters::Filter;
use crate::analyzers::tokenizer::Tokenizer;
use crate::analyzers::{MAX_QUERY_TERMS, MAX_TOKEN_BYTES};

/// An analyzer as declared by a pack (`[[analyzer]]`), with its atomic
/// pattern names already resolved to their declarations.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct AnalyzerConfig {
    /// The analyzer's name.
    pub name: String,
    /// The registry name of the tokenizer.
    pub tokenizer: String,
    /// Atomic patterns, in the analyzer's `atomic` order (which breaks ties
    /// between patterns matching at the same position).
    pub atomic: Vec<AtomicPatternSpec>,
    /// Registry names of the filters, applied in order.
    pub filters: Vec<String>,
}

/// A validated analyzer, ready to run.
#[derive(Clone, Debug)]
pub struct CompiledAnalyzer {
    name: String,
    tokenizer: Tokenizer,
    atomic: Vec<CompiledPattern>,
    filters: Vec<Filter>,
}

impl CompiledAnalyzer {
    /// Validates `config` against the registry and compiles its patterns.
    ///
    /// # Errors
    ///
    /// Returns an [`AnalyzerError`] if the tokenizer or a filter is not in
    /// the registry, or if an atomic pattern is too long, not RE2 syntax,
    /// uses a disallowed inline flag or can match the empty string.
    pub fn compile(config: &AnalyzerConfig) -> Result<Self> {
        let atomic = config
            .atomic
            .iter()
            .map(compile_pattern)
            .collect::<Result<Vec<_>>>()?;
        Self::with_patterns(&config.name, &config.tokenizer, atomic, &config.filters)
    }

    /// An analyzer over patterns that are already compiled.
    pub(crate) fn with_patterns(
        name: &str,
        tokenizer: &str,
        atomic: Vec<CompiledPattern>,
        filters: &[String],
    ) -> Result<Self> {
        let tokenizer =
            Tokenizer::from_name(tokenizer).ok_or_else(|| AnalyzerError::UnknownTokenizer {
                analyzer: name.to_owned(),
                name: tokenizer.to_owned(),
            })?;
        let filters = filters
            .iter()
            .map(|f| {
                Filter::from_name(f).ok_or_else(|| AnalyzerError::UnknownFilter {
                    analyzer: name.to_owned(),
                    name: f.clone(),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            name: name.to_owned(),
            tokenizer,
            atomic,
            filters,
        })
    }

    /// The analyzer's name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Calls `emit` with every token of `text`, in occurrence order, until
    /// it returns [`ControlFlow::Break`]. Tokens are borrowed from `text`
    /// whenever no step changed them, so callers allocate only what they
    /// keep.
    fn for_each_token(&self, text: &str, mut emit: impl FnMut(&str) -> ControlFlow<()>) {
        for seg in segment(&self.atomic, text) {
            match seg {
                Segment::Atomic { matched, token } => {
                    if !token.is_empty()
                        && token.len() <= MAX_TOKEN_BYTES
                        && emit(token.as_ref()).is_break()
                    {
                        return;
                    }
                    if self
                        .emit_filtered(matched, Some(token.as_ref()), &mut emit)
                        .is_break()
                    {
                        return;
                    }
                }
                Segment::Gap(gap) => {
                    if self.emit_filtered(gap, None, &mut emit).is_break() {
                        return;
                    }
                }
            }
        }
    }

    /// Tokenizes `text`, runs the filters over each token, and calls `emit`
    /// with every kept token other than one equal to `skip`.
    fn emit_filtered(
        &self,
        text: &str,
        skip: Option<&str>,
        emit: &mut impl FnMut(&str) -> ControlFlow<()>,
    ) -> ControlFlow<()> {
        for raw in self.tokenizer.tokens(text) {
            if let Some(t) = self.filter_chain(raw) {
                if skip.is_some_and(|s| s == t.as_ref()) {
                    continue;
                }
                if !t.is_empty() && t.len() <= MAX_TOKEN_BYTES && emit(t.as_ref()).is_break() {
                    return ControlFlow::Break(());
                }
            }
        }
        ControlFlow::Continue(())
    }

    /// Runs the filters over one token; `None` if a filter emptied it.
    /// Allocates only when a filter actually changes the text.
    fn filter_chain<'t>(&self, raw: &'t str) -> Option<Cow<'t, str>> {
        let mut token = Cow::Borrowed(raw);
        for f in &self.filters {
            token = match token {
                Cow::Borrowed(s) => f.apply_cow(s),
                Cow::Owned(s) => {
                    let changed = match f.apply_cow(&s) {
                        Cow::Borrowed(b) if b == s.as_str() => None,
                        Cow::Borrowed(b) => Some(b.to_owned()),
                        Cow::Owned(o) => Some(o),
                    };
                    Cow::Owned(changed.unwrap_or(s))
                }
            };
            if token.is_empty() {
                return None;
            }
        }
        Some(token)
    }

    /// Analyzes `text` into tokens, in occurrence order. Every token is
    /// 1..=255 UTF-8 bytes; duplicates are kept.
    #[must_use]
    pub fn analyze(&self, text: &str) -> Vec<String> {
        let mut out = Vec::new();
        self.for_each_token(text, |t| {
            out.push(t.to_owned());
            ControlFlow::Continue(())
        });
        out
    }

    /// Analyzes a query: distinct tokens in order of first occurrence,
    /// keeping at most the first [`MAX_QUERY_TERMS`] (spec 09 §6.2).
    #[must_use]
    pub fn analyze_query_terms(&self, text: &str) -> Vec<String> {
        let mut out: Vec<String> = Vec::new();
        self.for_each_token(text, |t| {
            if !out.iter().any(|o| o == t) {
                out.push(t.to_owned());
            }
            if out.len() < MAX_QUERY_TERMS {
                ControlFlow::Continue(())
            } else {
                ControlFlow::Break(())
            }
        });
        out
    }

    /// Analyzes a phrase query: its tokens in occurrence order, duplicates
    /// kept, at most the first [`MAX_QUERY_TERMS`].
    #[must_use]
    pub fn analyze_phrase(&self, text: &str) -> Vec<String> {
        let mut out: Vec<String> = Vec::new();
        self.for_each_token(text, |t| {
            out.push(t.to_owned());
            if out.len() < MAX_QUERY_TERMS {
                ControlFlow::Continue(())
            } else {
                ControlFlow::Break(())
            }
        });
        out
    }
}

/// Compile-time proof that compiled analyzers can be shared across
/// threads (they are built once per pack and used by every query).
const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<CompiledAnalyzer>();
    assert_send_sync::<AnalyzerConfig>();
};

#[cfg(test)]
mod tests {
    use super::*;
    use crate::analyzers::NormalizeMode;

    fn cfg(tokenizer: &str, filters: &[&str]) -> AnalyzerConfig {
        AnalyzerConfig {
            name: "a".into(),
            tokenizer: tokenizer.into(),
            atomic: vec![],
            filters: filters.iter().map(|s| s.to_string()).collect(),
        }
    }

    #[test]
    fn compile_errors() {
        assert_eq!(
            CompiledAnalyzer::compile(&cfg("unicode_v2", &[])).unwrap_err(),
            AnalyzerError::UnknownTokenizer {
                analyzer: "a".into(),
                name: "unicode_v2".into()
            }
        );
        assert_eq!(
            CompiledAnalyzer::compile(&cfg("unicode_v1", &["lowercase_v1", "porter"])).unwrap_err(),
            AnalyzerError::UnknownFilter {
                analyzer: "a".into(),
                name: "porter".into()
            }
        );
        let mut bad = cfg("unicode_v1", &[]);
        bad.atomic.push(AtomicPatternSpec {
            name: "p".into(),
            regex: "(?s).".into(),
            normalize: NormalizeMode::None,
        });
        assert!(matches!(
            CompiledAnalyzer::compile(&bad),
            Err(AnalyzerError::DisallowedFlag { .. })
        ));
    }

    #[test]
    fn empty_and_tokenless_text() {
        let a = CompiledAnalyzer::compile(&cfg("unicode_v1", &["lowercase_v1"])).unwrap();
        assert!(a.analyze("").is_empty());
        assert!(a.analyze(" ... !!! ").is_empty());
        assert!(a.analyze_query_terms("").is_empty());
    }

    #[test]
    fn query_terms_and_phrases() {
        let a = CompiledAnalyzer::compile(&cfg("unicode_v1", &["lowercase_v1"])).unwrap();
        assert_eq!(a.analyze_query_terms("b A a B c a"), ["b", "a", "c"]);
        assert_eq!(a.analyze_phrase("b A a B"), ["b", "a", "a", "b"]);
        let long = "x ".repeat(MAX_QUERY_TERMS + 5);
        assert_eq!(a.analyze_phrase(&long).len(), MAX_QUERY_TERMS);
    }
}
