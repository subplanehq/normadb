//! Phrase matching from canonical text (`query.phrase`).
//!
//! A passage matches a phrase in a lexical field with `positions = true`
//! when the phrase's tokens, analysed for the query language (at most the
//! first 64), occur consecutively among the field's tokens of the passage:
//! the passage's span of the version text (or the version title, for a
//! title field) analysed for the version's variant. This reads the text
//! from `versions`, `text_blocks` and `passages` and never a sidecar.

use std::collections::{BTreeMap, BTreeSet};

use normadb_pack::analyzers::{AnalyzerConfig, AtomicPatternSpec, CompiledAnalyzer, NormalizeMode};
use normadb_pack::model::{LexicalSource, PatternNormalize};
use normadb_pack::DomainPack;
use normadb_types::{NormaError, Result, VersionId};

use crate::SegmentTables;

/// Per lexical field with positions, the `(version, seq)` of every
/// passage that matches the phrase.
pub type PhraseMatches = BTreeMap<String, BTreeSet<(VersionId, u32)>>;

fn analyzer(pack: &DomainPack, name: &str) -> Result<CompiledAnalyzer> {
    let def = pack
        .analyzer_by_name(name)
        .ok_or_else(|| NormaError::invalid_request(format!("unknown analyzer {name:?}")))?;
    let mut atomic = Vec::with_capacity(def.atomic.len());
    for p in &def.atomic {
        let p = pack
            .pattern_by_name(p)
            .ok_or_else(|| NormaError::invalid_request(format!("unknown pattern {p:?}")))?;
        atomic.push(AtomicPatternSpec {
            name: p.name.clone(),
            regex: p.regex.clone(),
            normalize: match p.normalize {
                PatternNormalize::None => NormalizeMode::None,
                PatternNormalize::CollapseSpace => NormalizeMode::CollapseSpace,
                PatternNormalize::RemoveSpace => NormalizeMode::RemoveSpace,
            },
        });
    }
    CompiledAnalyzer::compile(&AnalyzerConfig {
        name: def.name.clone(),
        tokenizer: def.tokenizer.clone(),
        atomic,
        filters: def.filters.clone(),
    })
    .map_err(|e| NormaError::invalid_request(e.to_string()))
}

/// Whether `needle` occurs as a run of consecutive tokens of `hay`.
fn contains_run(hay: &[String], needle: &[String]) -> bool {
    !needle.is_empty() && hay.windows(needle.len()).any(|w| w == needle)
}

/// The text of every version of `tables`, from its blocks in `block_no`
/// order.
fn version_texts(tables: &[SegmentTables]) -> BTreeMap<VersionId, String> {
    let mut blocks: BTreeMap<VersionId, BTreeMap<u32, &str>> = BTreeMap::new();
    for b in tables.iter().flat_map(|t| &t.text_blocks) {
        blocks
            .entry(b.version_id)
            .or_default()
            .insert(b.block_no, &b.text);
    }
    blocks
        .into_iter()
        .map(|(v, parts)| (v, parts.into_values().collect()))
        .collect()
}

/// The passages of `tables` that match `phrase` in each lexical field with
/// positions, analysing the phrase for `lang` and each passage for its
/// version's variant.
///
/// # Errors
///
/// `invalid_request` when the pack names an unknown analyzer or pattern or
/// an analyzer does not compile; `corrupt` when a passage span is not a
/// valid range of its version's text.
pub fn phrase_passages(
    pack: &DomainPack,
    tables: &[SegmentTables],
    phrase: &str,
    lang: &str,
) -> Result<PhraseMatches> {
    let texts = version_texts(tables);
    let versions: BTreeMap<VersionId, (&str, Option<&str>)> = tables
        .iter()
        .flat_map(|t| &t.versions)
        .map(|v| (v.version_id, (v.variant.as_str(), v.title.as_deref())))
        .collect();
    let mut compiled: BTreeMap<&str, CompiledAnalyzer> = BTreeMap::new();
    for name in pack
        .definition()
        .lexical_field
        .iter()
        .flat_map(|f| f.analyzers())
    {
        if !compiled.contains_key(name) {
            compiled.insert(name, analyzer(pack, name)?);
        }
    }
    let get = |name: &str| {
        compiled
            .get(name)
            .ok_or_else(|| NormaError::invalid_request(format!("unknown analyzer {name:?}")))
    };
    let mut out = PhraseMatches::new();
    for field in pack
        .definition()
        .lexical_field
        .iter()
        .filter(|f| f.positions)
    {
        let needle = get(field.analyzer_for(lang))?.analyze_phrase(phrase);
        let matched = out.entry(field.name.clone()).or_default();
        for p in tables.iter().flat_map(|t| &t.passages) {
            let Some(&(variant, title)) = versions.get(&p.version_id) else {
                continue;
            };
            let a = get(field.analyzer_for(variant))?;
            let tokens = match field.source {
                LexicalSource::Title => title.map(|t| a.analyze(t)).unwrap_or_default(),
                LexicalSource::Passage => {
                    let text = texts.get(&p.version_id).map_or("", String::as_str);
                    let start = usize::try_from(p.byte_start).unwrap_or(usize::MAX);
                    let end = start.saturating_add(usize::try_from(p.byte_len).unwrap_or(0));
                    let span = text.get(start..end).ok_or_else(|| {
                        NormaError::corrupt(format!(
                            "passage {}:{} is not a span of its version text",
                            p.version_id, p.seq
                        ))
                    })?;
                    a.analyze(span)
                }
            };
            if contains_run(&tokens, &needle) {
                matched.insert((p.version_id, p.seq));
            }
        }
    }
    Ok(out)
}
