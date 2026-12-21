//! The bridge from a [`DomainPack`] to compiled analyzers (spec 05 §10.2–§10.3).
//!
//! [`PackAnalyzers`] compiles every `[[analyzer]]` of a pack once, with its
//! atomic patterns resolved from `[[pattern]]`, and records for every
//! `[[lexical_field]]` which analyzer applies to which variant. It is
//! immutable after construction and therefore `Send + Sync`; one instance
//! can serve every thread of a build.

use std::collections::BTreeMap;
use std::sync::Arc;

use normadb_pack::analyzers::{AnalyzerConfig, AtomicPatternSpec, CompiledAnalyzer, NormalizeMode};
use normadb_pack::model::{LexicalSource, PatternNormalize};
use normadb_pack::DomainPack;
use normadb_sidecar::LexicalFormat;
use normadb_types::{NormaError, Result};

/// The analyzer assignment of one lexical field.
#[derive(Clone, Debug)]
pub struct LexicalFieldAnalyzers {
    /// The field name.
    pub name: String,
    /// What the field indexes: passage text or the version title.
    pub source: LexicalSource,
    /// Whether its sidecar stores token positions (`positions = true`).
    pub format: LexicalFormat,
    /// The default analyzer.
    default: Arc<CompiledAnalyzer>,
    /// Per-variant (or per query language) overrides.
    by_variant: BTreeMap<String, Arc<CompiledAnalyzer>>,
}

impl LexicalFieldAnalyzers {
    /// The analyzer for a version variant at index time, or a query `lang`
    /// at query time; the field default when the variant has no override.
    #[inline]
    #[must_use]
    pub fn analyzer_for(&self, variant_or_lang: &str) -> &CompiledAnalyzer {
        self.by_variant
            .get(variant_or_lang)
            .map_or(&*self.default, |a| &**a)
    }

    /// The default analyzer of the field.
    #[must_use]
    pub fn default_analyzer(&self) -> &CompiledAnalyzer {
        &self.default
    }
}

/// Every analyzer and lexical field of one pack, compiled.
#[derive(Clone, Debug)]
pub struct PackAnalyzers {
    analyzers: BTreeMap<String, Arc<CompiledAnalyzer>>,
    /// Fields in pack declaration order.
    fields: Vec<LexicalFieldAnalyzers>,
}

fn normalize_mode(n: PatternNormalize) -> NormalizeMode {
    match n {
        PatternNormalize::None => NormalizeMode::None,
        PatternNormalize::CollapseSpace => NormalizeMode::CollapseSpace,
        PatternNormalize::RemoveSpace => NormalizeMode::RemoveSpace,
    }
}

impl PackAnalyzers {
    /// Compiles the analyzers of `pack`.
    ///
    /// A pack that passed validation always compiles; an error here means
    /// the pack names a pattern, tokenizer or filter this build does not
    /// know.
    ///
    /// # Errors
    ///
    /// `invalid_request` if an analyzer names an unknown pattern or a field
    /// names an unknown analyzer; any analyzer compilation error.
    pub fn compile(pack: &DomainPack) -> Result<Self> {
        let def = pack.definition();
        let mut analyzers = BTreeMap::new();
        for a in &def.analyzer {
            let atomic = a
                .atomic
                .iter()
                .map(|name| {
                    let p = pack.pattern_by_name(name).ok_or_else(|| {
                        NormaError::invalid_request(format!(
                            "analyzer {:?} names unknown pattern {name:?}",
                            a.name
                        ))
                    })?;
                    Ok(AtomicPatternSpec {
                        name: p.name.clone(),
                        regex: p.regex.clone(),
                        normalize: normalize_mode(p.normalize),
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            let compiled = CompiledAnalyzer::compile(&AnalyzerConfig {
                name: a.name.clone(),
                tokenizer: a.tokenizer.clone(),
                atomic,
                filters: a.filters.clone(),
            })?;
            analyzers.insert(a.name.clone(), Arc::new(compiled));
        }
        let get = |field: &str, name: &str| -> Result<Arc<CompiledAnalyzer>> {
            analyzers.get(name).cloned().ok_or_else(|| {
                NormaError::invalid_request(format!(
                    "lexical field {field:?} names unknown analyzer {name:?}"
                ))
            })
        };
        let mut fields = Vec::with_capacity(def.lexical_field.len());
        for f in &def.lexical_field {
            let default = get(&f.name, &f.analyzer)?;
            let by_variant = f
                .analyzer_by_variant
                .iter()
                .map(|(v, a)| Ok((v.clone(), get(&f.name, a)?)))
                .collect::<Result<BTreeMap<_, _>>>()?;
            fields.push(LexicalFieldAnalyzers {
                name: f.name.clone(),
                source: f.source,
                format: if f.positions {
                    LexicalFormat::Positions
                } else {
                    LexicalFormat::Plain
                },
                default,
                by_variant,
            });
        }
        Ok(Self { analyzers, fields })
    }

    /// An analyzer by name.
    #[must_use]
    pub fn analyzer(&self, name: &str) -> Option<&CompiledAnalyzer> {
        self.analyzers.get(name).map(|a| &**a)
    }

    /// Every lexical field, in pack declaration order.
    #[must_use]
    pub fn fields(&self) -> &[LexicalFieldAnalyzers] {
        &self.fields
    }

    /// A lexical field by name.
    #[must_use]
    pub fn field(&self, name: &str) -> Option<&LexicalFieldAnalyzers> {
        self.fields.iter().find(|f| f.name == name)
    }

    /// The analyzer of `field_name` for a version variant (index time) or a
    /// query language (query time). `None` if the field is not declared.
    #[must_use]
    pub fn analyzer_for_field(
        &self,
        field_name: &str,
        variant_or_lang: &str,
    ) -> Option<&CompiledAnalyzer> {
        self.field(field_name)
            .map(|f| f.analyzer_for(variant_or_lang))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn legal() -> DomainPack {
        DomainPack::parse(include_str!("../../../../packs/legal.pack.toml")).unwrap()
    }

    #[test]
    fn compiles_the_legal_pack() {
        let a = PackAnalyzers::compile(&legal()).unwrap();
        let names: Vec<&str> = a.fields().iter().map(|f| f.name.as_str()).collect();
        assert_eq!(names, ["body", "body_stem", "title"]);
        assert_eq!(
            a.analyzer_for_field("body_stem", "ar").unwrap().name(),
            "ar_stem"
        );
        assert_eq!(
            a.analyzer_for_field("body_stem", "fr").unwrap().name(),
            "fr_stem"
        );
        assert_eq!(
            a.analyzer_for_field("body_stem", "en").unwrap().name(),
            "en_stem"
        );
        assert_eq!(
            a.analyzer_for_field("body_stem", "").unwrap().name(),
            "en_stem"
        );
        assert_eq!(a.analyzer_for_field("body", "ar").unwrap().name(), "exact");
        assert!(a.analyzer_for_field("nope", "en").is_none());
        let toks = a
            .analyzer("en_stem")
            .unwrap()
            .analyze("See 42 U.S.C. § 1983 and the running courts");
        assert!(toks.iter().any(|t| t == "42 U.S.C. § 1983"), "{toks:?}");
        assert!(toks.iter().any(|t| t == "run"), "{toks:?}");
    }

    #[test]
    fn is_send_and_sync() {
        fn check<T: Send + Sync>() {}
        check::<PackAnalyzers>();
    }
}
