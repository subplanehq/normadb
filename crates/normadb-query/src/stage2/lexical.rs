use std::borrow::Cow;
use std::cell::Cell;
use std::collections::BTreeMap;
use std::ops::{Range, RangeInclusive};

use normadb_sidecar::{
    Bm25Params, Bm25Stats, Bm25TermScorer, LazyLexicalSidecar, TermInfo, WalkedPostings,
};
use normadb_types::{NormaError, PassageOrd, Result};
use roaring::RoaringBitmap;

use crate::stage1::Stage1;
use crate::types::{QueryInput, RetrievalConfig};
use crate::view::View;

use super::{
    map_ordered, passage_ids, top_hits, Channel, PassageHit, Prefetched, PARALLEL_MIN_WORK,
};

/// Per `(field, segment)`, the posting-list ranges stage 2 scores over
/// (and, for a phrase, the positions ranges it matches with) and the
/// entries of the terms found, with their index in `terms`. A list whose
/// range cannot be computed is skipped: scoring or matching reports its
/// error. Runs inline.
pub(super) fn plan_lexical(view: &View, s1: &Stage1, terms: &LexicalTerms) -> LexicalPlans {
    let mut plan = LexicalPlans::new();
    let segments = &view.commit.segments;
    for (t, term) in terms.terms.iter().enumerate() {
        for &(si, info) in &term.infos {
            if s1.of(si).is_none_or(|e| e.passages.is_empty()) {
                continue;
            }
            let Some(lx) = segments.get(si).and_then(|s| s.lexical_loaded(&term.field)) else {
                continue;
            };
            let Ok(range) = lx.posting_fetch_range(&info) else {
                continue;
            };
            let (ranges, infos) = plan.entry((term.field.clone(), si)).or_default();
            ranges.extend(range);
            if terms.mode == LexicalMode::Phrase {
                ranges.extend(lx.positions_fetch_range(&info).ok().flatten());
            }
            infos.push((t, info));
        }
    }
    plan
}

pub(super) type LexicalPlans = BTreeMap<(String, usize), (Vec<Range<u64>>, Vec<(usize, TermInfo)>)>;

/// One analysed query term of one lexical field: its boost, scorer and
/// per-segment dictionary entries.
#[derive(Debug)]
pub(super) struct LexicalTerm {
    pub(super) field: String,
    boost: u64,
    /// Computed once per `(field, term)`; an error is raised only when a
    /// posting is actually scored, as per-posting scoring did.
    scorer: Result<Bm25TermScorer>,
    pub(super) infos: Vec<(usize, TermInfo)>,
}

/// What the lexical channel searches for.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(crate) enum LexicalMode {
    /// The distinct analysed query terms, in every lexical field.
    Terms,
    /// The analysed phrase, in the lexical fields with positions: only the
    /// passages where its tokens occur consecutively score.
    Phrase,
}

impl LexicalMode {
    /// The lexical search of a query and its text; `None` without one.
    pub(crate) fn of(query: &QueryInput) -> Option<(Self, &str)> {
        fn given(t: &Option<String>) -> Option<&str> {
            t.as_deref().filter(|t| !t.is_empty())
        }
        match (given(&query.text), given(&query.phrase)) {
            (Some(text), _) => Some((Self::Terms, text)),
            (None, Some(phrase)) => Some((Self::Phrase, phrase)),
            (None, None) => None,
        }
    }
}

/// The phrase of one lexical field: per phrase token, in order, the index
/// of its term in [`LexicalTerms::terms`].
#[derive(Debug)]
pub(super) struct FieldPhrase {
    pub(super) field: String,
    pub(super) tokens: Vec<usize>,
}

/// The analysed query: its terms in field then term order, and in phrase
/// mode the phrase of every field that can match it.
#[derive(Debug)]
pub(super) struct LexicalTerms {
    pub(super) mode: LexicalMode,
    pub(super) terms: Vec<LexicalTerm>,
    pub(super) phrases: Vec<FieldPhrase>,
}

/// One `(field, term)` to score in one segment.
struct TermWork<'a> {
    field: &'a str,
    boost: u64,
    scorer: &'a Result<Bm25TermScorer>,
    info: TermInfo,
    /// The eligible postings a paged-`dlen` plan already walked.
    walked: Option<&'a WalkedPostings>,
}

fn loaded_lexical<'v>(view: &'v View, si: usize, field: &str) -> Result<&'v LazyLexicalSidecar> {
    view.commit
        .segments
        .get(si)
        .and_then(|seg| seg.lexical_loaded(field))
        .ok_or_else(|| NormaError::corrupt("lexical sidecar not loaded before stage 2"))
}

/// The query's terms in every lexical field it searches, in field then
/// term order, with the dictionary entries of every segment holding them
/// (document frequencies are global). In phrase mode a field's terms are
/// the phrase's distinct tokens, and a field where one of them occurs
/// nowhere is left out, as no passage can match it.
pub(super) fn lexical_terms(
    view: &View,
    (mode, text): (LexicalMode, &str),
    lang: &str,
) -> Result<LexicalTerms> {
    let pack = view.pack();
    let bm = pack.definition().bm25;
    let params = Bm25Params {
        k1_milli: bm.k1_milli,
        b_milli: bm.b_milli,
    };
    let segments = &view.commit.segments;
    let mut out = LexicalTerms {
        mode,
        terms: Vec::new(),
        phrases: Vec::new(),
    };
    for field in &pack.definition().lexical_field {
        if mode == LexicalMode::Phrase && !field.positions {
            continue;
        }
        let Some(analyzer) = view.commit.analyzers.analyzer_for_field(&field.name, lang) else {
            continue;
        };
        let (terms, tokens) = match mode {
            LexicalMode::Terms => (analyzer.analyze_query_terms(text), Vec::new()),
            LexicalMode::Phrase => phrase_terms(analyzer.analyze_phrase(text)),
        };
        let stats = view
            .commit
            .lexical_stats
            .get(&field.name)
            .copied()
            .unwrap_or_default();
        if stats.docs == 0 || terms.is_empty() {
            continue;
        }
        let first = out.terms.len();
        let mut missing = false;
        for term in &terms {
            let mut df = 0u64;
            let mut infos = Vec::new();
            for (si, seg) in segments.iter().enumerate() {
                if !seg.heavy_has_lexical(&field.name) {
                    continue;
                }
                if let Some(info) =
                    loaded_lexical(view, si, &field.name)?.lookup_term(term.as_bytes())?
                {
                    df += u64::from(info.df);
                    infos.push((si, info));
                }
            }
            if df == 0 {
                missing = true;
                continue;
            }
            let st = Bm25Stats {
                docs: stats.docs,
                total_len: stats.total_len,
                df: df.min(stats.docs),
            };
            out.terms.push(LexicalTerm {
                field: field.name.clone(),
                boost: u64::from(field.boost),
                scorer: Bm25TermScorer::new(st, params),
                infos,
            });
        }
        if mode == LexicalMode::Phrase {
            if missing {
                out.terms.truncate(first);
            } else {
                out.phrases.push(FieldPhrase {
                    field: field.name.clone(),
                    tokens: tokens.iter().map(|t| first + t).collect(),
                });
            }
        }
    }
    Ok(out)
}

/// The distinct tokens of a phrase in order of first occurrence, and per
/// token the index of its distinct token.
fn phrase_terms(tokens: Vec<String>) -> (Vec<String>, Vec<usize>) {
    let mut terms: Vec<String> = Vec::with_capacity(tokens.len());
    let mut order = Vec::with_capacity(tokens.len());
    for t in tokens {
        match terms.iter().position(|d| *d == t) {
            Some(i) => order.push(i),
            None => {
                order.push(terms.len());
                terms.push(t);
            }
        }
    }
    (terms, order)
}

/// Per-passage score sums of one segment, sorted by passage. A term's
/// postings arrive in strictly increasing passage order, so each term is
/// merged in as it streams: the sums iterate like an ordered map, and an
/// overflow is raised at the same posting.
#[derive(Default)]
struct ScoreSums {
    sums: Vec<(u32, u64)>,
    next: Vec<(u32, u64)>,
    cursor: usize,
}

impl ScoreSums {
    fn begin_term(&mut self) {
        self.next.clear();
        self.next.reserve(self.sums.len());
        self.cursor = 0;
    }

    #[inline]
    fn add(&mut self, p: u32, score: u64) -> Result<()> {
        while let Some(&(q, sum)) = self.sums.get(self.cursor) {
            if q >= p {
                break;
            }
            self.next.push((q, sum));
            self.cursor += 1;
        }
        match self.sums.get(self.cursor) {
            Some(&(q, sum)) if q == p => {
                let sum = sum
                    .checked_add(score)
                    .ok_or_else(|| NormaError::arithmetic("lexical score overflow"))?;
                self.next.push((p, sum));
                self.cursor += 1;
            }
            _ => self.next.push((p, score)),
        }
        Ok(())
    }

    fn end_term(&mut self) {
        self.next
            .extend_from_slice(self.sums.get(self.cursor..).unwrap_or_default());
        std::mem::swap(&mut self.sums, &mut self.next);
    }
}

/// One passage range of one segment, scored over every term of the
/// segment.
struct Chunk<'a> {
    si: usize,
    terms: &'a [TermWork<'a>],
    passages: RangeInclusive<u32>,
}

/// Where a chunk's scoring failed: the segment's term index and the
/// passage it reached, which order its failures as a serial scan meets
/// them (term by term, each in passage order), and the error.
type ChunkError = (usize, u32, NormaError);

/// Most chunks one segment is cut into.
const MAX_CHUNKS: u64 = 64;

/// Cuts a segment's eligible passages into consecutive ranges holding
/// about the same number of eligible passages, one per
/// [`PARALLEL_MIN_WORK`] postings to score (at most [`MAX_CHUNKS`]), so a
/// large segment spreads over the pool like several small ones. The cut
/// depends only on the data, never on the pool.
fn passage_ranges(eligible: &RoaringBitmap, postings: u64) -> Vec<RangeInclusive<u32>> {
    let n = eligible.len();
    let per = crate::tuning::piece_work(PARALLEL_MIN_WORK);
    let chunks = (postings / per).clamp(1, MAX_CHUNKS).min(n.max(1));
    let mut out = Vec::new();
    let mut from = 0u32;
    for i in 1..chunks {
        let at = u32::try_from(i * n / chunks).ok();
        if let Some(cut) = at.and_then(|r| eligible.select(r)) {
            out.push(from..=cut - 1);
            from = cut;
        }
    }
    out.push(from..=u32::MAX);
    out
}

pub(super) fn lexical_channel(
    view: &View,
    s1: &Stage1,
    cfg: &RetrievalConfig,
    pre: &Prefetched,
) -> Result<Channel> {
    let terms: &[LexicalTerm] = match &pre.lexical_terms {
        Some(Ok(terms)) => &terms.terms,
        Some(Err(e)) => return Err(e.clone()),
        None => &[],
    };
    let mut per_seg: BTreeMap<usize, Vec<TermWork<'_>>> = BTreeMap::new();
    for (t, term) in terms.iter().enumerate() {
        for &(si, info) in &term.infos {
            if pre
                .eligible(s1, &term.field, si)
                .is_none_or(|e| e.is_empty())
            {
                continue;
            }
            per_seg.entry(si).or_default().push(TermWork {
                field: &term.field,
                boost: term.boost,
                scorer: &term.scorer,
                info,
                walked: pre.walked.get(&(t, si)),
            });
        }
    }
    let mut chunks = Vec::new();
    let mut units = 0u64;
    for (&si, terms) in &per_seg {
        let postings: u64 = terms.iter().map(|t| u64::from(t.info.df)).sum();
        units = units.saturating_add(postings);
        let Some(elig) = s1.of(si) else {
            continue;
        };
        for passages in passage_ranges(&elig.passages, postings) {
            chunks.push(Chunk {
                si,
                terms,
                passages,
            });
        }
    }
    let scored = map_ordered(&chunks, units, |c| score_chunk(view, s1, pre, c));
    let mut hits = Vec::with_capacity(scored.iter().map(|r| r.as_ref().map_or(0, Vec::len)).sum());
    let mut failed: Option<(usize, ChunkError)> = None;
    for (c, res) in chunks.iter().zip(scored) {
        match (res, &failed) {
            (Ok(h), _) => hits.extend(h),
            (Err(e), None) => failed = Some((c.si, e)),
            (Err(e), Some((si, first))) if *si == c.si && (e.0, e.1) < (first.0, first.1) => {
                failed = Some((c.si, e));
            }
            (Err(_), Some(_)) => {}
        }
    }
    if let Some((_, (_, _, err))) = failed {
        return Err(err);
    }
    top_hits(
        &mut hits,
        usize::try_from(cfg.candidates).unwrap_or(usize::MAX),
    );
    Ok(Channel {
        name: "lexical".to_owned(),
        weight: view.pack().definition().rerank.lexical_weight,
        hits,
        version_rank: BTreeMap::new(),
    })
}

/// The eligible passages of a segment within `passages`; borrowed when
/// the range holds them all.
fn eligible_within<'e>(
    eligible: &'e RoaringBitmap,
    passages: &RangeInclusive<u32>,
) -> Cow<'e, RoaringBitmap> {
    if *passages.start() == 0 && *passages.end() == u32::MAX {
        Cow::Borrowed(eligible)
    } else {
        Cow::Owned(eligible.range(passages.clone()).collect())
    }
}

/// Scores the postings of every term of a chunk's segment within its
/// passage range, term by term, and resolves the summed passages.
fn score_chunk(
    view: &View,
    s1: &Stage1,
    pre: &Prefetched,
    c: &Chunk<'_>,
) -> std::result::Result<Vec<PassageHit>, ChunkError> {
    let (si, start) = (c.si, *c.passages.start());
    let mut within: BTreeMap<Option<&str>, Cow<'_, RoaringBitmap>> = BTreeMap::new();
    let mut scores = ScoreSums::default();
    for (ti, t) in c.terms.iter().enumerate() {
        let elig = pre.eligible(s1, t.field, si).ok_or_else(|| {
            (
                ti,
                start,
                NormaError::corrupt("segment without eligibility"),
            )
        })?;
        let key = pre.phrase.as_ref().map(|_| t.field);
        let reached = Cell::new(start);
        let lx = loaded_lexical(view, si, t.field).map_err(|e| (ti, start, e))?;
        let dlen = pre.dlen(t.field, si);
        scores.begin_term();
        let mut memo = t
            .scorer
            .as_ref()
            .map(|s| s.memo(t.info.df))
            .map_err(Clone::clone);
        let add_posting = |p: PassageOrd, tf: u32| -> Result<()> {
            reached.set(p.get());
            let memo = memo.as_mut().map_err(|e| e.clone())?;
            let dl = lx
                .doc_len(p, dlen)?
                .ok_or_else(|| NormaError::corrupt("posting past the passage count"))?;
            let add = memo
                .score(tf, dl)?
                .checked_mul(t.boost)
                .ok_or_else(|| NormaError::arithmetic("lexical score overflow"))?;
            scores.add(p.get(), add)
        };
        let walked = match t.walked {
            Some(walked) => walked.replay(c.passages.clone(), add_posting),
            None => lx.for_each_eligible_posting(
                &t.info,
                within
                    .entry(key)
                    .or_insert_with(|| eligible_within(elig, &c.passages)),
                pre.lexical(t.field, si),
                add_posting,
            ),
        };
        walked.map_err(|e| (ti, reached.get(), e))?;
        scores.end_term();
    }
    let mut hits = Vec::with_capacity(scores.sums.len());
    for (p, score) in scores.sums {
        let (vid, vord, seqrank) = passage_ids(view, si, p).ok_or_else(|| {
            (
                c.terms.len(),
                p,
                NormaError::corrupt("posting outside the rows sidecar"),
            )
        })?;
        hits.push(PassageHit {
            seg: si,
            pord: p,
            vid,
            vord,
            seqrank,
            score: i128::from(score),
        });
    }
    Ok(hits)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::ScoreSums;

    fn next(state: &mut u64) -> u64 {
        *state ^= *state << 13;
        *state ^= *state >> 7;
        *state ^= *state << 17;
        *state
    }

    /// The streaming merge sums and orders exactly like the former
    /// `BTreeMap<u32, u64>` accumulator, overflow included.
    #[test]
    fn score_sums_equal_an_ordered_map() {
        let mut st = 0x5eed_u64;
        for round in 0..300u64 {
            let terms = next(&mut st) % 6;
            let universe = 1 + next(&mut st) % 400;
            let huge = round % 50 == 0;
            let mut sums = ScoreSums::default();
            let mut map: BTreeMap<u32, u64> = BTreeMap::new();
            let mut overflowed = false;
            for _ in 0..terms {
                let density = 1 + next(&mut st) % 4;
                sums.begin_term();
                for p in 0..universe {
                    if !next(&mut st).is_multiple_of(density) {
                        continue;
                    }
                    let p = u32::try_from(p).unwrap();
                    let score = if huge {
                        u64::MAX / 3 + next(&mut st) % 1000
                    } else {
                        next(&mut st) % 1_000_000
                    };
                    let slot = map.entry(p).or_insert(0);
                    let want = slot.checked_add(score);
                    let got = sums.add(p, score);
                    assert_eq!(got.is_err(), want.is_none());
                    match want {
                        Some(v) => *slot = v,
                        None => {
                            overflowed = true;
                            break;
                        }
                    }
                }
                if overflowed {
                    break;
                }
                sums.end_term();
                let flat: Vec<(u32, u64)> = map.iter().map(|(&p, &s)| (p, s)).collect();
                assert_eq!(sums.sums, flat, "round {round}");
            }
        }
    }
}
