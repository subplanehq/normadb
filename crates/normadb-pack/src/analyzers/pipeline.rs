//! Analyzers: atomic patterns, a tokenizer and a filter chain.

use std::borrow::Cow;
use std::collections::BTreeMap;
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
    /// the registry, or if an atomic pattern fails [`compile_pattern`].
    pub fn compile(config: &AnalyzerConfig) -> Result<Self> {
        let tokenizer = Tokenizer::from_name(&config.tokenizer).ok_or_else(|| {
            AnalyzerError::UnknownTokenizer {
                analyzer: config.name.clone(),
                name: config.tokenizer.clone(),
            }
        })?;
        let filters = config
            .filters
            .iter()
            .map(|f| {
                Filter::from_name(f).ok_or_else(|| AnalyzerError::UnknownFilter {
                    analyzer: config.name.clone(),
                    name: f.clone(),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let atomic = config
            .atomic
            .iter()
            .map(compile_pattern)
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            name: config.name.clone(),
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

    /// The tokenizer.
    #[must_use]
    pub fn tokenizer(&self) -> Tokenizer {
        self.tokenizer
    }

    /// The filters, in order.
    #[must_use]
    pub fn filters(&self) -> &[Filter] {
        &self.filters
    }

    /// The atomic patterns, in priority order.
    #[must_use]
    pub fn atomic(&self) -> &[CompiledPattern] {
        &self.atomic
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

    /// Analyzes a passage for the lexical sidecar: `(doc_len, term → tf)`,
    /// where `doc_len` is the token count and terms iterate in ascending
    /// UTF-8 byte order (the sidecar's dictionary order). Counts saturate
    /// at `u32::MAX`.
    #[must_use]
    pub fn analyze_with_tf(&self, text: &str) -> (u32, BTreeMap<String, u32>) {
        let mut len = 0u32;
        let mut tf: BTreeMap<String, u32> = BTreeMap::new();
        self.for_each_token(text, |t| {
            len = len.saturating_add(1);
            if let Some(n) = tf.get_mut(t) {
                *n = n.saturating_add(1);
            } else {
                tf.insert(t.to_owned(), 1);
            }
            ControlFlow::Continue(())
        });
        (len, tf)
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
        assert_eq!(a.analyze_with_tf(""), (0, BTreeMap::new()));
    }

    #[test]
    fn tf_and_query_terms() {
        let a = CompiledAnalyzer::compile(&cfg("unicode_v1", &["lowercase_v1"])).unwrap();
        let (len, tf) = a.analyze_with_tf("b A a B c a");
        assert_eq!(len, 6);
        assert_eq!(
            tf.into_iter().collect::<Vec<_>>(),
            [("a".into(), 3), ("b".into(), 2), ("c".into(), 1)]
        );
        assert_eq!(a.analyze_query_terms("b A a B c a"), ["b", "a", "c"]);
        assert_eq!(a.analyze_phrase("b A a B"), ["b", "a", "a", "b"]);
        let long = "x ".repeat(MAX_QUERY_TERMS + 5);
        assert_eq!(a.analyze_phrase(&long).len(), MAX_QUERY_TERMS);
    }
}
