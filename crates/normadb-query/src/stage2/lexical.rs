use std::collections::BTreeMap;
use std::ops::Range;

use normadb_sidecar::{
    Bm25Params, Bm25Stats, Bm25TermScorer, LazyLexicalSidecar, TermInfo, WalkedPostings,
};
use normadb_types::{NormaError, PassageOrd, Result};

use crate::stage1::Stage1;
use crate::types::RetrievalConfig;
use crate::view::View;

use super::{map_ordered, passage_ids, top_hits, Channel, PassageHit, Prefetched};

/// Per `(field, segment)`, the posting-list ranges stage 2 scores over
/// and the entries of the terms found, with their index in `terms`. A
/// posting list whose range cannot be computed is skipped: scoring reports
/// its error. Runs inline.
pub(super) fn plan_lexical(view: &View, s1: &Stage1, terms: &[LexicalTerm]) -> LexicalPlans {
    let mut plan = LexicalPlans::new();
    let segments = &view.commit.segments;
    for (t, term) in terms.iter().enumerate() {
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
    field: String,
    boost: u64,
    /// Computed once per `(field, term)`; an error is raised only when a
    /// posting is actually scored, as per-posting scoring did.
    scorer: Result<Bm25TermScorer>,
    infos: Vec<(usize, TermInfo)>,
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

/// The query's terms in every lexical field, in field then term order,
/// with the dictionary entries of every segment holding them (document
/// frequencies are global).
pub(super) fn lexical_terms(view: &View, text: &str, lang: &str) -> Result<Vec<LexicalTerm>> {
    let pack = view.pack();
    let bm = pack.definition().bm25;
    let params = Bm25Params {
        k1_milli: bm.k1_milli,
        b_milli: bm.b_milli,
    };
    let segments = &view.commit.segments;
    let mut out = Vec::new();
    for field in &pack.definition().lexical_field {
        let Some(analyzer) = view.commit.analyzers.analyzer_for_field(&field.name, lang) else {
            continue;
        };
        let terms = analyzer.analyze_query_terms(text);
        let stats = view
            .commit
            .lexical_stats
            .get(&field.name)
            .copied()
            .unwrap_or_default();
        if stats.docs == 0 || terms.is_empty() {
            continue;
        }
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
                continue;
            }
            let st = Bm25Stats {
                docs: stats.docs,
                total_len: stats.total_len,
                df: df.min(stats.docs),
            };
            out.push(LexicalTerm {
                field: field.name.clone(),
                boost: u64::from(field.boost),
                scorer: Bm25TermScorer::new(st, params),
                infos,
            });
        }
    }
    Ok(out)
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

pub(super) fn lexical_channel(
    view: &View,
    s1: &Stage1,
    cfg: &RetrievalConfig,
    pre: &Prefetched,
) -> Result<Channel> {
    let terms: &[LexicalTerm] = match &pre.lexical_terms {
        Some(Ok(terms)) => terms,
        Some(Err(e)) => return Err(e.clone()),
        None => &[],
    };
    let mut per_seg: BTreeMap<usize, Vec<TermWork<'_>>> = BTreeMap::new();
    for (t, term) in terms.iter().enumerate() {
        for &(si, info) in &term.infos {
            let Some(elig) = s1.of(si) else {
                continue;
            };
            if elig.passages.is_empty() {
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
    let work: Vec<(usize, Vec<TermWork<'_>>)> = per_seg.into_iter().collect();
    let units: u64 = work
        .iter()
        .flat_map(|(_, terms)| terms.iter().map(|t| u64::from(t.info.df)))
        .sum();
    let per_segment = map_ordered(&work, units, |(si, terms)| -> Result<Vec<PassageHit>> {
        let si = *si;
        let elig = &s1
            .of(si)
            .ok_or_else(|| NormaError::corrupt("segment without eligibility"))?
            .passages;
        let mut scores = ScoreSums::default();
        for t in terms {
            let lx = loaded_lexical(view, si, t.field)?;
            let dlen = pre.dlen(t.field, si);
            scores.begin_term();
            let mut memo = t
                .scorer
                .as_ref()
                .map(|s| s.memo(t.info.df))
                .map_err(Clone::clone);
            let add_posting = |p: PassageOrd, tf: u32| -> Result<()> {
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
            match t.walked {
                Some(walked) => walked.replay(add_posting)?,
                None => lx.for_each_eligible_posting(
                    &t.info,
                    elig,
                    pre.lexical(t.field, si),
                    add_posting,
                )?,
            }
            scores.end_term();
        }
        let mut hits = Vec::with_capacity(scores.sums.len());
        for (p, score) in scores.sums {
            let (vid, vord, seqrank) = passage_ids(view, si, p)
                .ok_or_else(|| NormaError::corrupt("posting outside the rows sidecar"))?;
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
    });
    let per_segment = per_segment.into_iter().collect::<Result<Vec<_>>>()?;
    let mut hits = Vec::with_capacity(per_segment.iter().map(Vec::len).sum());
    for h in per_segment {
        hits.extend(h);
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
