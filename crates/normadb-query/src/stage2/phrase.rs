//! Phrase matching for the lexical channel (`query.phrase`).
//!
//! A phrase query scores the phrase's distinct terms with the ordinary
//! BM25 of the lexical channel, field by field, but only in the passages
//! where the phrase's tokens occur at consecutive positions of that field.
//! Only the lexical fields with `positions = true` take part; their
//! sidecars store token positions. After the posting lists and positions
//! of the phrase terms are fetched, [`match_phrases`] computes, per
//! `(field, segment)`, the eligible passages that match, and the channel
//! scores over those instead of the segment's eligible passages.

use std::collections::BTreeMap;
use std::sync::Arc;

use normadb_sidecar::{FetchedRanges, TermInfo};
use normadb_store::offload::off_worker;
use normadb_types::{ErrorCode, ErrorDetail, NormaError, Result};
use roaring::RoaringBitmap;

use crate::stage1::Stage1;
use crate::types::QueryInput;
use crate::view::View;

use super::lexical::{LexicalMode, LexicalTerms};
use super::{map_ordered, Prefetched, PARALLEL_MIN_WORK};

/// The rule of the error on a phrase query the pack cannot answer.
pub(crate) const PHRASE_POSITIONS_RULE: &str = "phrase_positions";
/// The rule of the error on a query with both `text` and `phrase`.
pub(crate) const PHRASE_WITH_TEXT_RULE: &str = "phrase_with_text";

#[cold]
#[inline(never)]
fn phrase_error(rule: &str, message: &str, hint: &str) -> NormaError {
    NormaError::with_details(
        ErrorCode::InvalidRequest,
        message,
        vec![ErrorDetail::rule(rule, message)],
    )
    .with_param("query.phrase")
    .with_hint(hint)
}

/// Checks the lexical part of a query against the pack: `text` and
/// `phrase` are exclusive, and a phrase needs a lexical field with
/// positions (it never falls back to matching terms anywhere).
///
/// # Errors
///
/// `invalid_request` with rule [`PHRASE_WITH_TEXT_RULE`] or
/// [`PHRASE_POSITIONS_RULE`] and param `query.phrase`.
pub(crate) fn validate_lexical(view: &View, query: &QueryInput) -> Result<()> {
    let given = |t: &Option<String>| t.as_deref().is_some_and(|t| !t.is_empty());
    if !given(&query.phrase) {
        return Ok(());
    }
    if given(&query.text) {
        return Err(phrase_error(
            PHRASE_WITH_TEXT_RULE,
            "query.text and query.phrase are exclusive",
            "send either query.text or query.phrase",
        ));
    }
    if !view
        .pack()
        .definition()
        .lexical_field
        .iter()
        .any(|f| f.positions)
    {
        return Err(phrase_error(
            PHRASE_POSITIONS_RULE,
            "query.phrase needs a lexical field with positions; the pack has none",
            "set positions = true on a [[lexical_field]] of the pack",
        ));
    }
    Ok(())
}

/// One phrase to match in one segment: the phrase's terms, token by token.
type PhraseWork = (
    String,
    usize,
    Vec<TermInfo>,
    Arc<RoaringBitmap>,
    FetchedRanges,
);

/// Per `(field, segment)` of a phrase query, the eligible passages where
/// the field's phrase occurs; `None` for a terms query. A segment missing
/// a phrase term matches nothing and is left out. Large work runs on the
/// blocking pool, spread over rayon.
///
/// # Errors
///
/// `corrupt` when a sidecar stores no positions though the pack enables
/// them, or a posting list or its positions are malformed.
pub(super) async fn match_phrases(
    view: &View,
    s1: &Arc<Stage1>,
    terms: &LexicalTerms,
    pre: &Prefetched,
) -> Result<Option<BTreeMap<(String, usize), Arc<RoaringBitmap>>>> {
    if terms.mode != LexicalMode::Phrase {
        return Ok(None);
    }
    let mut work: Vec<PhraseWork> = Vec::new();
    let mut units = 0u64;
    for phrase in &terms.phrases {
        for e in s1.segs.iter().filter(|e| !e.passages.is_empty()) {
            let infos: Option<Vec<TermInfo>> = phrase
                .tokens
                .iter()
                .map(|&t| {
                    let term = terms.terms.get(t)?;
                    term.infos
                        .iter()
                        .find(|(si, _)| *si == e.seg)
                        .map(|&(_, info)| info)
                })
                .collect();
            let Some(infos) = infos else {
                continue;
            };
            units = infos
                .iter()
                .fold(units, |u, i| u.saturating_add(u64::from(i.df)));
            let fetched = pre.lexical(&phrase.field, e.seg).clone();
            work.push((
                phrase.field.clone(),
                e.seg,
                infos,
                Arc::clone(&e.passages),
                fetched,
            ));
        }
    }
    let commit = Arc::clone(&view.commit);
    let matched = move || {
        let found = map_ordered(&work, units, |(field, seg, infos, eligible, fetched)| {
            let lx = commit
                .segments
                .get(*seg)
                .and_then(|s| s.lexical_loaded(field))
                .ok_or_else(|| NormaError::corrupt("lexical sidecar not loaded before stage 2"))?;
            let matched = lx.phrase_passages(infos, eligible, fetched)?;
            Ok(((field.clone(), *seg), Arc::new(matched)))
        });
        found.into_iter().collect::<Result<BTreeMap<_, _>>>()
    };
    let found = if units < PARALLEL_MIN_WORK {
        matched()?
    } else {
        off_worker("stage 2 phrase matching", matched).await?
    };
    Ok(Some(found))
}
