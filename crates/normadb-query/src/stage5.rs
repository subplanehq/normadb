//! Stage 5: evidence packing (spec 06 §7) and the presented items.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use normadb_canonical::PassageRow;
use normadb_types::jcs::to_jcs_bytes;
use normadb_types::{LocalSpan, NodeId, NormaError, Result, FLAG_REVERIFY_NEEDED};

use crate::stage2::Stage2;
use crate::stage3::{Candidate, Seed};
use crate::stage4::{Attached, Stage4, Target, Treatment};
use crate::types::{
    day_or_null, AttachedExcerpt, AttachedItem, ChannelScore, ClosureOut, EvidenceItem, ExcerptOut,
    OmittedClosure, OmittedInfo, OmittedItem, PassageOut, ScoresOut, TreatmentFrom, TreatmentOut,
    VariantOut, VersionProjection,
};
use crate::util::{cut_to_char_boundary, len32};
use crate::view::{VRef, View};

/// Treatment excerpts are cut to this many bytes.
const TREATMENT_EXCERPT_MAX: usize = 1_024;

/// The packed result.
#[derive(Clone, Debug, Default)]
pub(crate) struct Packed {
    pub items: Vec<EvidenceItem>,
    pub attached: Vec<AttachedItem>,
    pub omitted: OmittedInfo,
    pub used_bytes: u32,
}

/// A packed seed's treatment excerpts and passages.
type SeedBody = (Vec<Option<ExcerptOut>>, Vec<PassageOut>);

/// One text of a required group, with where it goes.
enum Piece {
    Treatment(usize),
    Closure(usize),
    Passage(usize),
}

fn scores(c: &Candidate) -> ScoresOut {
    ScoresOut {
        final_score: c.final_score,
        base: c.base,
        rrf: c.rrf,
        channels: c
            .channels
            .iter()
            .map(|(k, &(rank, score))| (k.clone(), ChannelScore { rank, score }))
            .collect(),
    }
}

async fn treatment_out(
    view: &View,
    t: &Treatment,
    excerpt: Option<ExcerptOut>,
) -> Result<TreatmentOut> {
    let from = view.node_out(t.from).await?;
    Ok(TreatmentOut {
        edge_id: t.entry.edge_id,
        kind: t.kind.clone(),
        category: t.category,
        severity: t.entry.severity,
        valid_from: t.entry.valid_from,
        valid_to: day_or_null(t.entry.valid_to),
        asserted_at: t.entry.asserted_at,
        end_asserted_at: t.entry.end_asserted_at,
        from: TreatmentFrom {
            uri: from.uri,
            kind: from.kind,
            version_id: t.from_version.as_ref().map(|(r, _)| r.vid),
        },
        excerpt,
    })
}

fn add_text(text: &mut String, remaining: &mut usize, cut: bool) -> Option<bool> {
    if text.len() <= *remaining {
        *remaining -= text.len();
        return Some(false);
    }
    if !cut {
        return None;
    }
    cut_to_char_boundary(text, *remaining);
    *remaining -= text.len();
    Some(true)
}

/// The bytes a returned version's attributes count toward the budget: the
/// length of the RFC 8785 (JCS) encoding of the `attrs` object the
/// projection returns for it, `0` without `include_attrs`.
async fn attrs_bytes(view: &View, vref: VRef, projection: &VersionProjection) -> Result<usize> {
    if projection.include_attrs.is_none() {
        return Ok(0);
    }
    let row = view.version_row(vref).await?;
    let attrs = projection.include_attrs.select(&row.attrs);
    Ok(to_jcs_bytes(&attrs.unwrap_or_default())?.len())
}

/// Passage texts of every seed, by seed: `(seq, span, text)`. Reads the
/// version rows of the seeds and of `also` (the attached versions whose
/// [`attrs_bytes`] packing needs), then the passage rows and their text
/// blocks, each with one `take` per segment.
async fn seed_passages(
    view: &View,
    s2: &Stage2,
    seeds: &[Seed],
    also: impl Iterator<Item = VRef>,
) -> Result<Vec<Vec<(u32, LocalSpan, String)>>> {
    let refs: Vec<VRef> = seeds.iter().map(|s| s.cand.vref).chain(also).collect();
    view.version_rows(&refs).await?;
    let mut by_seg: BTreeMap<usize, (Vec<usize>, Vec<u32>)> = BTreeMap::new();
    for (i, seed) in seeds.iter().enumerate() {
        if let Some(list) = s2.passages.get(&seed.cand.vref.vid) {
            let (owners, pords) = by_seg.entry(seed.cand.vref.seg).or_default();
            for &(p, _) in list {
                owners.push(i);
                pords.push(p);
            }
        }
    }
    let reads = by_seg.into_iter().map(|(seg, (owners, pords))| async move {
        let rows = view.passage_rows(seg, &pords).await?;
        Ok::<_, NormaError>(owners.into_iter().zip(rows))
    });
    let mut rows: Vec<Vec<Arc<PassageRow>>> = vec![Vec::new(); seeds.len()];
    for (i, row) in futures::future::try_join_all(reads)
        .await?
        .into_iter()
        .flatten()
    {
        if let Some(list) = rows.get_mut(i) {
            list.push(row);
        }
    }
    let spans: Vec<(VRef, u32, u32)> = seeds
        .iter()
        .zip(&rows)
        .flat_map(|(seed, list)| {
            list.iter()
                .map(move |r| (seed.cand.vref, r.byte_start, r.byte_len))
        })
        .collect();
    let mut texts = view.span_texts(&spans).await?.into_iter();
    let mut out = Vec::with_capacity(seeds.len());
    for list in rows {
        let mut passages = Vec::with_capacity(list.len());
        for r in list {
            let text = texts
                .next()
                .ok_or_else(|| NormaError::corrupt("passage span has no text"))?;
            passages.push((
                r.seq,
                LocalSpan {
                    byte_start: r.byte_start,
                    byte_len: r.byte_len,
                },
                text,
            ));
        }
        out.push(passages);
    }
    Ok(out)
}

/// Packs the seeds within `max_bytes` and builds the presented items.
pub(crate) async fn run(
    view: &View,
    s2: &Stage2,
    seeds: &[Seed],
    s4: &Stage4,
    max_bytes: u32,
    projection: &VersionProjection,
) -> Result<Packed> {
    let mut remaining = usize::try_from(max_bytes).unwrap_or(usize::MAX);
    let mut excess = 0usize;
    let mut out = Packed::default();
    let mut packed_attached: BTreeMap<usize, (String, bool)> = BTreeMap::new();
    let mut packed_seeds: Vec<usize> = Vec::new();
    let mut seed_bodies: Vec<Option<SeedBody>> = vec![None; seeds.len()];
    let attrs_of: &[Attached] = if projection.include_attrs.is_none() {
        &[]
    } else {
        &s4.attached
    };
    let mut seed_texts = seed_passages(view, s2, seeds, attrs_of.iter().map(|a| a.vref)).await?;

    for (i, (seed, sc)) in seeds.iter().zip(&s4.seeds).enumerate() {
        let mut treat_texts: Vec<Option<(String, bool)>> = sc
            .treatments
            .iter()
            .map(|t| {
                t.evidence.as_ref().map(|(_, text)| {
                    let mut s = text.clone();
                    let cut = cut_to_char_boundary(&mut s, TREATMENT_EXCERPT_MAX);
                    (s, cut)
                })
            })
            .collect();
        let mut closure_texts: Vec<(usize, String, bool, usize)> = Vec::new();
        let mut seen = BTreeSet::new();
        for l in &sc.links {
            if let (true, Target::Attached(a)) = (l.required, &l.target) {
                if !packed_attached.contains_key(a) && seen.insert(*a) {
                    let at = &s4.attached[*a];
                    let attrs = attrs_bytes(view, at.vref, projection).await?;
                    closure_texts.push((*a, at.text.clone(), false, attrs));
                }
            }
        }
        let mut passages = seed_texts
            .get_mut(i)
            .map(std::mem::take)
            .unwrap_or_default();
        let seed_attrs = attrs_bytes(view, seed.cand.vref, projection).await?;
        let total: usize = treat_texts
            .iter()
            .flatten()
            .map(|(t, _)| t.len())
            .chain(closure_texts.iter().map(|(_, t, _, attrs)| t.len() + attrs))
            .chain(passages.iter().map(|(_, _, t)| t.len()))
            .sum::<usize>()
            + seed_attrs;
        let truncating = if total <= remaining {
            false
        } else if !packed_seeds.is_empty() {
            break;
        } else {
            true
        };
        let mut order =
            Vec::with_capacity(treat_texts.len() + closure_texts.len() + passages.len());
        order.extend((0..treat_texts.len()).map(Piece::Treatment));
        order.extend((0..closure_texts.len()).map(Piece::Closure));
        order.extend((0..passages.len()).map(Piece::Passage));
        let mut passage_trunc = vec![false; passages.len()];
        let fits = seed_attrs.min(remaining);
        remaining -= fits;
        excess += seed_attrs - fits;
        for p in order {
            match p {
                Piece::Treatment(k) => {
                    if let Some((t, cut)) = treat_texts[k].as_mut() {
                        if add_text(t, &mut remaining, truncating) == Some(true) {
                            *cut = true;
                        }
                    }
                }
                Piece::Closure(k) => {
                    let (_, t, cut, attrs) = &mut closure_texts[k];
                    if *attrs > remaining {
                        t.clear();
                        continue;
                    }
                    remaining -= *attrs;
                    if add_text(t, &mut remaining, truncating) == Some(true) {
                        *cut = true;
                    }
                    if truncating && t.is_empty() {
                        remaining += *attrs;
                    }
                }
                Piece::Passage(k) => {
                    let (_, _, t) = &mut passages[k];
                    if add_text(t, &mut remaining, truncating) == Some(true) {
                        passage_trunc[k] = true;
                    }
                }
            }
        }
        for (a, t, cut, _) in closure_texts {
            if !(truncating && t.is_empty()) {
                packed_attached.insert(a, (t, cut));
            }
        }
        let treat_out = sc
            .treatments
            .iter()
            .zip(treat_texts)
            .map(|(t, x)| {
                let (text, cut) = x?;
                let (span, _) = t.evidence.as_ref()?;
                if truncating && text.is_empty() {
                    return None;
                }
                Some(ExcerptOut {
                    span: *span,
                    text,
                    truncated: cut,
                })
            })
            .collect();
        let passage_out = passages
            .into_iter()
            .zip(passage_trunc)
            .map(|((seq, span, text), truncated)| PassageOut {
                seq,
                span,
                text,
                truncated,
            })
            .collect();
        seed_bodies[i] = Some((treat_out, passage_out));
        packed_seeds.push(i);
    }

    let mut optional_full = false;
    let mut optional: Vec<(usize, usize, usize)> = Vec::new();
    for &i in &packed_seeds {
        for l in &s4.seeds[i].links {
            if let (false, Target::Attached(a)) = (l.required, &l.target) {
                optional.push((i, l.rule_index, *a));
            }
        }
    }
    optional.sort_by_key(|&(i, r, _)| (i, r));
    for (_, _, a) in optional {
        if packed_attached.contains_key(&a) || optional_full {
            continue;
        }
        let at = &s4.attached[a];
        let size = at.text.len() + attrs_bytes(view, at.vref, projection).await?;
        if size <= remaining {
            remaining -= size;
            packed_attached.insert(a, (at.text.clone(), false));
        } else {
            optional_full = true;
        }
    }

    let mut refs: BTreeMap<usize, String> = BTreeMap::new();
    for (n, a) in (0..s4.attached.len())
        .filter(|a| packed_attached.contains_key(a))
        .enumerate()
    {
        refs.insert(a, format!("a{}", n + 1));
    }

    let mut version_refs = Vec::with_capacity(packed_seeds.len() + refs.len());
    for &i in &packed_seeds {
        version_refs.push(seeds[i].cand.vref);
    }
    for a in refs.keys() {
        version_refs.push(s4.attached[*a].vref);
    }
    let shown: Vec<NodeId> = seeds
        .iter()
        .map(|s| s.cand.survivor)
        .chain(refs.keys().map(|&a| s4.attached[a].node))
        .collect();
    view.node_infos(&shown).await?;
    let version_rows = view.version_rows(&version_refs).await?;
    let version_details = view
        .version_details_batch(&version_rows, projection)
        .await?;
    let mut rows_by_vid = BTreeMap::new();
    for row in &version_rows {
        rows_by_vid.insert(row.version_id, Arc::clone(row));
    }

    let used = usize::try_from(max_bytes).unwrap_or(usize::MAX) - remaining + excess;
    out.used_bytes = len32(used);
    for (i, seed) in seeds.iter().enumerate() {
        let rank = len32(i + 1);
        let c = &seed.cand;
        let Some((treat_ex, passages)) = seed_bodies[i].take() else {
            let info = view.node_out(c.survivor).await?;
            out.omitted.items.push(OmittedItem {
                rank,
                uri: info.uri,
                node_id: info.node_id,
                version_id: c.vref.vid,
                scores: scores(c),
            });
            continue;
        };
        let Some(sc) = s4.seeds.get(i) else {
            return Err(normadb_types::NormaError::corrupt(
                "stage 4 has fewer closures than seeds",
            ));
        };
        let row = rows_by_vid.get(&c.vref.vid).ok_or_else(|| {
            normadb_types::NormaError::corrupt(format!("version {} has no row", c.vref.vid))
        })?;
        let mut treatment = Vec::with_capacity(sc.treatments.len());
        for (t, ex) in sc.treatments.iter().zip(treat_ex) {
            treatment.push(treatment_out(view, t, ex).await?);
        }
        let mut closure = Vec::with_capacity(sc.links.len());
        let mut context_omitted = sc.restricted;
        for l in &sc.links {
            let (reference, omitted_reason) = match &l.target {
                Target::Seed(r) => (Some(format!("s{r}")), None),
                Target::Attached(a) => match refs.get(a) {
                    Some(r) => (Some(r.clone()), None),
                    None => (
                        None,
                        Some(("budget", s4.attached[*a].node, s4.attached[*a].vref.vid)),
                    ),
                },
                Target::Omitted { node, vref } => (None, Some(("max_nodes", *node, vref.vid))),
            };
            if let Some((reason, node, vid)) = omitted_reason {
                if l.required {
                    context_omitted = true;
                }
                let info = view.node_out(node).await?;
                out.omitted.closure.push(OmittedClosure {
                    rank,
                    rule: l.rule.clone(),
                    required: l.required,
                    uri: info.uri,
                    node_id: info.node_id,
                    version_id: vid,
                    reason: reason.to_owned(),
                });
            }
            closure.push(ClosureOut {
                rule: l.rule.clone(),
                reference,
                required: l.required,
                via: l.via.clone(),
            });
        }
        let mut reasons = Vec::new();
        if !sc.treatments.is_empty() {
            reasons.push("negative_treatment".to_owned());
        }
        if c.state.flags & FLAG_REVERIFY_NEEDED != 0 {
            reasons.push("reverify_needed".to_owned());
        }
        if context_omitted {
            reasons.push("context_omitted".to_owned());
        }
        let variant_refs: Vec<VRef> = seed.variants.iter().map(|v| v.vref).collect();
        let variants = seed
            .variants
            .iter()
            .zip(view.version_rows(&variant_refs).await?)
            .map(|(v, row)| VariantOut {
                version_id: v.vref.vid,
                variant: row.variant.clone(),
                final_score: v.final_score,
            })
            .collect();
        out.items.push(EvidenceItem {
            rank,
            node: view.node_out(c.survivor).await?,
            version: view.version_out(
                &c.state,
                row,
                version_details
                    .get(&c.vref.vid)
                    .cloned()
                    .unwrap_or_default(),
            ),
            passages,
            scores: scores(c),
            verification_required: !reasons.is_empty(),
            reasons,
            treatment,
            closure,
            variants,
            restricted_context_omitted: sc.restricted,
        });
    }

    for (a, r) in &refs {
        let at: &Attached = &s4.attached[*a];
        let row = rows_by_vid.get(&at.vref.vid).ok_or_else(|| {
            normadb_types::NormaError::corrupt(format!("version {} has no row", at.vref.vid))
        })?;
        let (text, truncated) = packed_attached.remove(a).unwrap_or_default();
        let mut treatment = Vec::with_capacity(at.treatment.len());
        for t in &at.treatment {
            treatment.push(treatment_out(view, t, None).await?);
        }
        let mut reasons = Vec::new();
        if !at.treatment.is_empty() {
            reasons.push("negative_treatment".to_owned());
        }
        if at.state.flags & FLAG_REVERIFY_NEEDED != 0 {
            reasons.push("reverify_needed".to_owned());
        }
        out.attached.push(AttachedItem {
            reference: r.clone(),
            node: view.node_out(at.node).await?,
            version: view.version_out(
                &at.state,
                row,
                version_details
                    .get(&at.vref.vid)
                    .cloned()
                    .unwrap_or_default(),
            ),
            excerpt: AttachedExcerpt {
                mode: at.mode.to_owned(),
                span: at.span,
                text,
                truncated,
            },
            treatment,
            verification_required: !reasons.is_empty(),
            reasons,
        });
    }
    Ok(out)
}
