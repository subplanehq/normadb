//! Stage 4: negative treatment and mandatory closure (spec 06 §6).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering;

use normadb_pack::model::{ClosureProfileDef, ClosureRule, Direction, ExcerptMode};
use normadb_types::{EdgeId, HiddenContextMode, NodeId, NormaError, Result, Span};

use crate::stage3::Seed;
use crate::util::cut_to_char_boundary;
use crate::view::{EntryClass, Mode, RawEntry, VRef, VState, View};

/// Entries pulled from an adjacency cursor per round trip.
const PAGE: usize = 64;
/// Distinct intermediate nodes followed by a two-step rule.
const MAX_INTERMEDIATE: usize = 16;
/// Bytes of a `first_passage` fallback excerpt.
const FALLBACK_EXCERPT: usize = 4_096;

/// A negative treatment of a node.
#[derive(Clone, Debug)]
pub(crate) struct Treatment {
    pub entry: RawEntry,
    pub kind: String,
    pub category: u8,
    /// The treating node (survivor).
    pub from: NodeId,
    pub from_version: Option<(VRef, VState)>,
    /// The edge's evidence span and text, when the version holding the
    /// evidence is eligible.
    pub evidence: Option<(Span, String)>,
}

/// The attached version of a node: its eligible version with `variant`,
/// else the eligible version with the smallest ID.
async fn attached_version(
    view: &View,
    survivor: NodeId,
    variant: Option<&str>,
) -> Result<Option<(VRef, VState)>> {
    let elig = view.eligible_versions(survivor);
    if let Some(var) = variant {
        let refs: Vec<VRef> = elig.iter().map(|(r, _)| *r).collect();
        let rows = view.version_rows(&refs).await?;
        if let Some(i) = rows.iter().position(|row| row.variant == var) {
            return Ok(elig.into_iter().nth(i));
        }
    }
    Ok(elig.into_iter().next())
}

/// Reads the first `limit` traversable negative entries of each node of
/// `survivors` (spec 06 §6.1), counting for explain the nodes that have
/// none. The nodes are read together, a page of each per round, so each
/// round reads the edge rows and evidence texts of all of them at once.
pub(crate) async fn treatments(
    view: &View,
    survivors: &[NodeId],
    limit: usize,
) -> Result<Vec<Vec<Treatment>>> {
    let mut out: Vec<Vec<Treatment>> = survivors.iter().map(|_| Vec::new()).collect();
    if limit == 0 {
        return Ok(out);
    }
    read_treatments(view, survivors, limit, &mut out).await?;
    let untreated = out.iter().filter(|t| t.is_empty()).count();
    view.counters.untreated_nodes.fetch_add(
        u64::try_from(untreated).unwrap_or(u64::MAX),
        Ordering::Relaxed,
    );
    Ok(out)
}

/// A traversable negative entry taken for the treatments of `out[at]`.
struct Taken {
    at: usize,
    entry: RawEntry,
    from: NodeId,
    kind: String,
    category: u8,
}

async fn read_treatments(
    view: &View,
    survivors: &[NodeId],
    limit: usize,
    out: &mut [Vec<Treatment>],
) -> Result<()> {
    let kinds = view.negative_kinds();
    if kinds.is_empty() {
        return Ok(());
    }
    let mut open = Vec::with_capacity(survivors.len());
    for (at, &survivor) in survivors.iter().enumerate() {
        if matches!(view.mode, Mode::Index) && view.hints_exclude_treatment(survivor) {
            continue;
        }
        let cursor = view.adjacency(survivor, Direction::In, Some(kinds)).await?;
        open.push((at, survivor, cursor));
    }
    while !open.is_empty() {
        let mut todo = Vec::new();
        let mut reading = Vec::with_capacity(open.len());
        for (at, survivor, mut cursor) in open {
            let page = view.next_entries(survivor, &mut cursor, PAGE).await?;
            if page.is_empty() {
                continue;
            }
            let have = out.get(at).map_or(limit, Vec::len);
            let mut taken = 0usize;
            for (entry, class) in page {
                if have + taken >= limit {
                    break;
                }
                let EntryClass::Traversable(from) = class else {
                    continue;
                };
                view.counters
                    .graph_entries_read
                    .fetch_add(1, Ordering::Relaxed);
                let def = view.pack().edge_kind_by_id(entry.kind).ok_or_else(|| {
                    NormaError::corrupt(format!("unknown edge kind {}", entry.kind))
                })?;
                todo.push(Taken {
                    at,
                    entry,
                    from,
                    kind: def.name.clone(),
                    category: def.category.unwrap_or(0),
                });
                taken += 1;
            }
            reading.push((at, survivor, cursor));
        }
        let eids: Vec<EdgeId> = todo.iter().map(|t| t.entry.edge_id).collect();
        let rows = view.edge_rows(&eids).await?;
        let mut spans = Vec::new();
        let mut found = Vec::with_capacity(todo.len());
        for (t, row) in todo.iter().zip(&rows) {
            let mut evidence = None;
            let mut from_version = None;
            if let Some(span) = row.evidence {
                if let Some((vr, vs)) = view.find_eligible_version(span.version_id) {
                    let node = view
                        .commit
                        .segments
                        .get(vr.seg)
                        .and_then(|seg| seg.rows.node_id(vr.vord));
                    if node.map(|n| view.redirects.resolve(n)) == Some(t.from) {
                        from_version = Some((vr, vs));
                    }
                    evidence = Some((span, spans.len()));
                    spans.push((vr, span.byte_start, span.byte_len));
                }
            }
            found.push((evidence, from_version));
        }
        let mut texts: Vec<Option<String>> = view
            .span_texts(&spans)
            .await?
            .into_iter()
            .map(Some)
            .collect();
        for (t, (evidence, from_version)) in todo.into_iter().zip(found) {
            let evidence = match evidence {
                Some((span, k)) => {
                    let text = texts
                        .get_mut(k)
                        .and_then(Option::take)
                        .ok_or_else(|| NormaError::corrupt("evidence span has no text"))?;
                    Some((span, text))
                }
                None => None,
            };
            let from_version = match from_version {
                Some(v) => Some(v),
                None => attached_version(view, t.from, None).await?,
            };
            if let Some(list) = out.get_mut(t.at) {
                list.push(Treatment {
                    kind: t.kind,
                    category: t.category,
                    entry: t.entry,
                    from: t.from,
                    from_version,
                    evidence,
                });
            }
        }
        open = reading
            .into_iter()
            .filter(|(at, ..)| out.get(*at).is_some_and(|t| t.len() < limit))
            .collect();
    }
    Ok(())
}

/// Where a closure link points.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Target {
    /// A seed, by 1-based rank.
    Seed(u32),
    /// An attached node, by index in [`Stage4::attached`].
    Attached(usize),
    /// Not attached because `max_nodes` was reached.
    Omitted { node: NodeId, vref: VRef },
}

/// One closure link of a seed.
#[derive(Clone, Debug)]
pub(crate) struct Link {
    pub rule: String,
    pub rule_index: usize,
    pub required: bool,
    pub via: Vec<EdgeId>,
    pub target: Target,
}

/// An attached node.
#[derive(Clone, Debug)]
pub(crate) struct Attached {
    pub node: NodeId,
    pub vref: VRef,
    pub state: VState,
    pub mode: &'static str,
    pub span: Span,
    pub text: String,
    pub treatment: Vec<Treatment>,
}

/// The closure of one seed.
#[derive(Clone, Debug, Default)]
pub(crate) struct SeedClosure {
    pub treatments: Vec<Treatment>,
    pub links: Vec<Link>,
    pub restricted: bool,
}

/// The result of stage 4.
#[derive(Clone, Debug, Default)]
pub(crate) struct Stage4 {
    pub seeds: Vec<SeedClosure>,
    pub attached: Vec<Attached>,
}

/// A target found by a rule with the edges that reached it.
struct Found {
    node: NodeId,
    via: Vec<EdgeId>,
    last: RawEntry,
}

/// Reads the traversable far nodes of `source` along one step, calling
/// `want` until it returns false.
async fn step(
    view: &View,
    source: NodeId,
    kind: u16,
    dir: Direction,
    restricted: &mut bool,
    mut want: impl FnMut(NodeId, RawEntry) -> bool,
) -> Result<()> {
    let kinds = BTreeSet::from([kind]);
    let mut cursor = view.adjacency(source, dir, Some(&kinds)).await?;
    loop {
        let page = view.next_entries(source, &mut cursor, PAGE).await?;
        if page.is_empty() {
            return Ok(());
        }
        for (e, class) in page {
            match class {
                EntryClass::Traversable(far) => {
                    view.counters
                        .graph_entries_read
                        .fetch_add(1, Ordering::Relaxed);
                    if !want(far, e) {
                        return Ok(());
                    }
                }
                EntryClass::AclHidden => *restricted = true,
                EntryClass::No => {}
            }
        }
    }
}

/// Runs one rule from a seed and returns its targets in order.
async fn run_rule(
    view: &View,
    seed: NodeId,
    rule: &ClosureRule,
    restricted: &mut bool,
) -> Result<Vec<Found>> {
    let limit = usize::try_from(rule.limit).unwrap_or(usize::MAX);
    let mut steps = Vec::with_capacity(rule.steps.len());
    for s in &rule.steps {
        let k = view.pack().edge_kind_by_name(&s.edge_kind).ok_or_else(|| {
            NormaError::corrupt(format!(
                "closure rule uses unknown edge kind {}",
                s.edge_kind
            ))
        })?;
        steps.push((k.id, s.direction));
    }
    let mut hidden = false;
    let mut found: Vec<Found> = Vec::new();
    let mut seen: BTreeSet<NodeId> = BTreeSet::new();
    let has_version = |n: NodeId| view.has_eligible_version(n);
    match steps.as_slice() {
        [(k1, d1)] => {
            step(view, seed, *k1, *d1, &mut hidden, |far, e| {
                if found.len() >= limit {
                    return false;
                }
                if has_version(far) && seen.insert(far) {
                    found.push(Found {
                        node: far,
                        via: vec![e.edge_id],
                        last: e,
                    });
                }
                found.len() < limit
            })
            .await?;
        }
        [(k1, d1), (k2, d2)] => {
            let mut mids: Vec<(NodeId, EdgeId)> = Vec::new();
            let mut mid_seen = BTreeSet::new();
            step(view, seed, *k1, *d1, &mut hidden, |far, e| {
                if mid_seen.insert(far) {
                    mids.push((far, e.edge_id));
                }
                mids.len() < MAX_INTERMEDIATE
            })
            .await?;
            for (mid, e1) in mids {
                if found.len() >= limit {
                    break;
                }
                step(view, mid, *k2, *d2, &mut hidden, |far, e| {
                    if found.len() >= limit {
                        return false;
                    }
                    if far != mid && has_version(far) && seen.insert(far) {
                        found.push(Found {
                            node: far,
                            via: vec![e1, e.edge_id],
                            last: e,
                        });
                    }
                    found.len() < limit
                })
                .await?;
            }
        }
        _ => {
            return Err(NormaError::corrupt(format!(
                "closure rule {} has {} steps",
                rule.name,
                rule.steps.len()
            )))
        }
    }
    if hidden && rule.required {
        *restricted = true;
    }
    Ok(found)
}

/// Computes the excerpt of an attached version.
async fn excerpt(
    view: &View,
    vref: VRef,
    mode: ExcerptMode,
    last: &RawEntry,
) -> Result<(&'static str, Span, String)> {
    let row = view.version_row(vref).await?;
    if mode == ExcerptMode::Full {
        let (text, len) = view.full_text(vref).await?;
        return Ok(("full", Span::new(vref.vid, 0, len), text));
    }
    if mode == ExcerptMode::TargetSpan {
        if let Some(t) = view.edge_row(last.edge_id).await?.target_span {
            let end = u64::from(t.byte_start) + u64::from(t.byte_len);
            if t.version_id == vref.vid && end <= u64::from(row.text_len) {
                let text = view.span_text(vref, t.byte_start, t.byte_len).await?;
                return Ok(("target_span", t, text));
            }
        }
    }
    let range = view
        .commit
        .segments
        .get(vref.seg)
        .ok_or_else(|| NormaError::corrupt("attached version in an unknown segment"))?
        .rows
        .passage_range(vref.vord);
    if !range.is_empty() {
        let p = view.passage_rows(vref.seg, &[range.start]).await?;
        if let Some(p) = p.into_iter().next().filter(|p| p.seq == 0) {
            let text = view.span_text(vref, p.byte_start, p.byte_len).await?;
            return Ok((
                "first_passage",
                Span::new(vref.vid, p.byte_start, p.byte_len),
                text,
            ));
        }
    }
    let (mut text, _) = view.full_text(vref).await?;
    cut_to_char_boundary(&mut text, FALLBACK_EXCERPT);
    let len = u32::try_from(text.len()).unwrap_or(u32::MAX);
    Ok(("first_passage", Span::new(vref.vid, 0, len), text))
}

/// Runs stage 4 for the seeds.
pub(crate) async fn run(
    view: &View,
    seeds: &[Seed],
    profile: Option<&ClosureProfileDef>,
    negative_per_seed: usize,
) -> Result<Stage4> {
    let mut out = Stage4::default();
    let seed_rank: BTreeMap<NodeId, u32> = seeds
        .iter()
        .enumerate()
        .map(|(i, s)| (s.cand.survivor, u32::try_from(i + 1).unwrap_or(u32::MAX)))
        .collect();
    let mut attached_at: BTreeMap<NodeId, usize> = BTreeMap::new();
    let max_nodes = profile.map_or(0, |p| usize::try_from(p.max_nodes).unwrap_or(usize::MAX));
    let flag = view.hidden_context == HiddenContextMode::Flag;
    let survivors: Vec<NodeId> = seeds.iter().map(|s| s.cand.survivor).collect();
    let mut seed_treatments = treatments(view, &survivors, negative_per_seed)
        .await?
        .into_iter();
    let Some(profile) = profile else {
        out.seeds = seed_treatments
            .map(|treatments| SeedClosure {
                treatments,
                ..SeedClosure::default()
            })
            .collect();
        return Ok(out);
    };
    let infos = view.node_infos(&survivors).await?;
    let vrefs: Vec<VRef> = seeds.iter().map(|s| s.cand.vref).collect();
    let rows = view.version_rows(&vrefs).await?;
    for (seed, row) in seeds.iter().zip(&rows) {
        let mut sc = SeedClosure {
            treatments: seed_treatments.next().unwrap_or_default(),
            ..SeedClosure::default()
        };
        let info = infos
            .get(&seed.cand.survivor)
            .and_then(Option::as_ref)
            .ok_or_else(|| NormaError::corrupt("seed without a node row"))?;
        let variant = row.variant.clone();
        let mut restricted = false;
        for (ri, rule) in profile.rule.iter().enumerate() {
            if !rule.seed_kinds.iter().any(|k| *k == info.kind) {
                continue;
            }
            let found = run_rule(view, seed.cand.survivor, rule, &mut restricted).await?;
            for f in found {
                let target = if let Some(&r) = seed_rank.get(&f.node) {
                    Target::Seed(r)
                } else if let Some(&i) = attached_at.get(&f.node) {
                    Target::Attached(i)
                } else {
                    let Some((vref, state)) =
                        attached_version(view, f.node, Some(&variant)).await?
                    else {
                        continue;
                    };
                    if out.attached.len() >= max_nodes {
                        Target::Omitted { node: f.node, vref }
                    } else {
                        let (mode, span, text) = excerpt(view, vref, rule.excerpt, &f.last).await?;
                        attached_at.insert(f.node, out.attached.len());
                        out.attached.push(Attached {
                            node: f.node,
                            vref,
                            state,
                            mode,
                            span,
                            text,
                            treatment: Vec::new(),
                        });
                        Target::Attached(out.attached.len() - 1)
                    }
                };
                sc.links.push(Link {
                    rule: rule.name.clone(),
                    rule_index: ri,
                    required: rule.required,
                    via: f.via,
                    target,
                });
            }
        }
        sc.restricted = restricted && flag;
        out.seeds.push(sc);
    }
    let attached: Vec<NodeId> = out.attached.iter().map(|a| a.node).collect();
    for (a, t) in out
        .attached
        .iter_mut()
        .zip(treatments(view, &attached, 1).await?)
    {
        a.treatment = t;
    }
    Ok(out)
}

/// Whether each node of `survivors` has traversable negative treatment.
pub(crate) async fn has_negative(view: &View, survivors: &[NodeId]) -> Result<Vec<bool>> {
    Ok(treatments(view, survivors, 1)
        .await?
        .iter()
        .map(|t| !t.is_empty())
        .collect())
}
