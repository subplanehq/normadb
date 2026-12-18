#[expect(
    clippy::disallowed_types,
    reason = "mention index hot lookups by ID; iteration order never affects output"
)]
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use futures::{StreamExt, TryStreamExt};
use normadb_canonical::{ErasureRow, MentionRow, MentionStateRow, WithdrawalRow};
use normadb_pack::model::Direction;
use normadb_sidecar::PageSet;
use normadb_types::{
    EdgeId, EdgeOrd, Lifecycle, MentionId, NodeId, NormaError, Result, TargetType, Tx, VersionId,
};

use super::commit::LoadedCommit;
use super::load::{scan_table, FetchLimit, SEGMENT_LOAD_CONCURRENCY};
use super::segment::LoadedSegment;

/// The state of a mention as indexed graph reads gate on it (spec 01 §9.1).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct MentionGate {
    /// The node the mention resolves to at the commit.
    pub node: Option<NodeId>,
    /// Its lifecycle at the commit.
    pub lifecycle: Lifecycle,
    /// Erased, or created by a withdrawn batch.
    pub gone: bool,
}

/// The mentions of a commit that graph edges point at: which edge targets
/// which mention, and each mention's state at the commit.
#[derive(Clone, Debug, Default)]
#[expect(
    clippy::disallowed_types,
    reason = "mention index hot lookups by ID; iteration order never affects output"
)]
pub struct MentionIndex {
    edge_mention: HashMap<EdgeId, MentionId>,
    state: HashMap<MentionId, MentionGate>,
}

impl MentionIndex {
    /// Whether any edge targets a mention.
    #[must_use]
    #[inline]
    pub fn has_edge_mentions(&self) -> bool {
        !self.edge_mention.is_empty()
    }

    /// The mention an edge targets, if any.
    #[must_use]
    #[inline]
    pub fn edge_mention(&self, edge: EdgeId) -> Option<MentionId> {
        self.edge_mention.get(&edge).copied()
    }

    /// A mention's state at the commit (`None`: no state row).
    #[must_use]
    #[inline]
    pub fn gate(&self, mention: MentionId) -> Option<MentionGate> {
        self.state.get(&mention).copied()
    }
}

/// The `mentions` rows of one segment, reduced to what a mention scan
/// filters on, with the segment's `mention_state`, `withdrawals` and
/// mention `erasures` rows.
#[derive(Debug, Default)]
pub(crate) struct SegmentMentions {
    content: Vec<MentionContent>,
    states: Vec<MentionStateHead>,
    batches: Vec<String>,
    withdrawn: Vec<String>,
    erased: Vec<MentionId>,
}

#[derive(Copy, Clone, Debug)]
struct MentionContent {
    id: MentionId,
    pos: u64,
    version: VersionId,
    kind: Option<u16>,
}

#[derive(Copy, Clone, Debug)]
struct MentionStateHead {
    id: MentionId,
    tx: Tx,
    node: Option<NodeId>,
    lifecycle: Lifecycle,
    confidence: u16,
    batch: usize,
}

/// A mention as a mention scan filters it: the version its span lies in,
/// the pack position of its `expected_kind`, and its state at the commit.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(crate) struct MentionHead {
    pub id: MentionId,
    pub version: VersionId,
    pub kind: Option<u16>,
    pub node: Option<NodeId>,
    pub lifecycle: Lifecycle,
    pub confidence: u16,
}

/// A mention of a commit with the segment and row of its content.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(crate) struct CatalogMention {
    pub head: MentionHead,
    pub seg: usize,
    pub pos: u64,
}

fn build_mention_catalog(tables: &[&SegmentMentions]) -> Box<[CatalogMention]> {
    let mut content: BTreeMap<MentionId, (usize, MentionContent)> = BTreeMap::new();
    let mut first: BTreeMap<MentionId, (Tx, usize, &str)> = BTreeMap::new();
    let mut latest: BTreeMap<MentionId, (Tx, usize, MentionStateHead)> = BTreeMap::new();
    let mut withdrawn: BTreeSet<&str> = BTreeSet::new();
    let mut erased: BTreeSet<MentionId> = BTreeSet::new();
    for (si, t) in tables.iter().enumerate() {
        for c in &t.content {
            content.entry(c.id).or_insert((si, *c));
        }
        for r in &t.states {
            let batch = t.batches.get(r.batch).map_or("", String::as_str);
            let f = first.entry(r.id).or_insert((r.tx, si, batch));
            if (r.tx, si) < (f.0, f.1) {
                *f = (r.tx, si, batch);
            }
            let l = latest.entry(r.id).or_insert((r.tx, si, *r));
            if (r.tx, si) >= (l.0, l.1) {
                *l = (r.tx, si, *r);
            }
        }
        withdrawn.extend(t.withdrawn.iter().map(String::as_str));
        erased.extend(t.erased.iter().copied());
    }
    content
        .into_iter()
        .filter_map(|(id, (seg, c))| {
            let &(_, _, st) = latest.get(&id)?;
            if erased.contains(&id) || first.get(&id).is_some_and(|f| withdrawn.contains(f.2)) {
                return None;
            }
            Some(CatalogMention {
                head: MentionHead {
                    id,
                    version: c.version,
                    kind: c.kind,
                    node: st.node,
                    lifecycle: st.lifecycle,
                    confidence: st.confidence,
                },
                seg,
                pos: c.pos,
            })
        })
        .collect()
}

impl LoadedCommit {
    /// The mention index (spec 01 §9.1), built on first use from the `ment`
    /// sections of `graph.out` and, only when some edge targets a mention,
    /// the `mention_state`, `withdrawals` and `erasures` rows. `None` when
    /// no live edge targets a mention.
    ///
    /// # Errors
    ///
    /// Fails when a `graph.out` sidecar or a mention table cannot be read
    /// or holds an invalid record.
    pub async fn mention_index(&self) -> Result<Option<&MentionIndex>> {
        let idx = self
            .mentions
            .get_or_try_init(|| self.build_mention_index())
            .await?;
        Ok(idx.as_deref())
    }

    /// The mention index, if already built.
    #[must_use]
    pub fn mention_index_cached(&self) -> Option<&MentionIndex> {
        self.mentions.get().and_then(|o| o.as_deref())
    }

    #[expect(
        clippy::disallowed_types,
        reason = "mention index hot lookups by ID; iteration order never affects output"
    )]
    async fn build_mention_index(&self) -> Result<Option<Arc<MentionIndex>>> {
        self.ensure_graph(Direction::Out).await?;
        let limit = FetchLimit::default();
        let mut plans = Vec::with_capacity(self.segments.len());
        for s in &self.segments {
            let g = s
                .heavy
                .graph_out
                .get()
                .ok_or_else(|| NormaError::corrupt("graph.out not loaded"))?;
            let ords = g
                .mention_records()
                .chunks_exact(12)
                .filter_map(|rec| rec.last_chunk::<4>())
                .map(|o| EdgeOrd::new(u32::from_le_bytes(*o)))
                .filter(|_| s.rows.is_paged());
            plans.push(s.rows.edge_id_pages(ords));
        }
        let mut reads = Vec::with_capacity(plans.len());
        for (si, plan) in plans.iter().enumerate() {
            let limit = &limit;
            reads.push(async move { self.eid_pages(si, plan, limit).await });
        }
        let pages: Vec<PageSet> = futures::stream::iter(reads)
            .buffered(SEGMENT_LOAD_CONCURRENCY)
            .try_collect()
            .await?;
        let mut edge_mention = HashMap::new();
        for (s, pages) in self.segments.iter().zip(&pages) {
            let g = s
                .heavy
                .graph_out
                .get()
                .ok_or_else(|| NormaError::corrupt("graph.out not loaded"))?;
            for rec in g.mention_records().chunks_exact(12) {
                let (Some(&m), Some(&o)) = (rec.first_chunk::<8>(), rec.last_chunk::<4>()) else {
                    return Err(NormaError::corrupt("short ment record in graph.out"));
                };
                let mention = MentionId::new(u64::from_le_bytes(m))
                    .ok_or_else(|| NormaError::corrupt("mention 0 in graph.out"))?;
                let ord = EdgeOrd::new(u32::from_le_bytes(o));
                let eid = s.rows.edge_id(ord, pages)?.ok_or_else(|| {
                    NormaError::corrupt(format!("ment entry with unknown EdgeOrd {}", ord.get()))
                })?;
                edge_mention.insert(eid, mention);
            }
        }
        if edge_mention.is_empty() {
            return Ok(None);
        }
        let wanted: BTreeSet<MentionId> = edge_mention.values().copied().collect();
        let mut first: BTreeMap<MentionId, (Tx, usize, String)> = BTreeMap::new();
        let mut latest: BTreeMap<MentionId, (Tx, usize, MentionStateRow)> = BTreeMap::new();
        let mut withdrawn: BTreeSet<String> = BTreeSet::new();
        let mut erased: BTreeSet<u64> = BTreeSet::new();
        let mut scans = Vec::with_capacity(self.segments.len());
        for s in &self.segments {
            let store = &self.store;
            scans.push(async move {
                futures::future::try_join3(
                    scan_table::<MentionStateRow>(store, s, "mention_state"),
                    scan_table::<WithdrawalRow>(store, s, "withdrawals"),
                    scan_table::<ErasureRow>(store, s, "erasures"),
                )
                .await
            });
        }
        let tables: Vec<(Vec<MentionStateRow>, Vec<WithdrawalRow>, Vec<ErasureRow>)> =
            futures::stream::iter(scans)
                .buffered(SEGMENT_LOAD_CONCURRENCY)
                .try_collect()
                .await?;
        for (si, (rows, ws, es)) in tables.into_iter().enumerate() {
            for r in rows {
                if !wanted.contains(&r.mention_id) {
                    continue;
                }
                let f = first
                    .entry(r.mention_id)
                    .or_insert_with(|| (r.tx, si, r.batch_id.clone()));
                if (r.tx, si) < (f.0, f.1) {
                    *f = (r.tx, si, r.batch_id.clone());
                }
                match latest.get(&r.mention_id) {
                    Some(l) if (l.0, l.1) > (r.tx, si) => {}
                    _ => {
                        latest.insert(r.mention_id, (r.tx, si, r));
                    }
                }
            }
            withdrawn.extend(ws.into_iter().map(|w| w.batch_id));
            erased.extend(
                es.into_iter()
                    .filter(|e| e.target_type == "mention")
                    .map(|e| e.target_id),
            );
        }
        let state = latest
            .into_iter()
            .map(|(m, (_, _, row))| {
                let gone = erased.contains(&m.get())
                    || first.get(&m).is_some_and(|f| withdrawn.contains(&f.2));
                (
                    m,
                    MentionGate {
                        node: row.node_id,
                        lifecycle: row.lifecycle,
                        gone,
                    },
                )
            })
            .collect();
        Ok(Some(Arc::new(MentionIndex {
            edge_mention,
            state,
        })))
    }

    async fn segment_mentions<'a>(&self, seg: &'a LoadedSegment) -> Result<&'a SegmentMentions> {
        seg.heavy
            .mentions
            .get_or_try_init(|| async {
                let (content, states, ws, es) = futures::future::try_join4(
                    scan_table::<MentionRow>(&self.store, seg, "mentions"),
                    scan_table::<MentionStateRow>(&self.store, seg, "mention_state"),
                    scan_table::<WithdrawalRow>(&self.store, seg, "withdrawals"),
                    scan_table::<ErasureRow>(&self.store, seg, "erasures"),
                )
                .await?;
                let kind = |name: Option<&str>| {
                    name.and_then(|k| self.pack.node_kind_index(k))
                        .and_then(|i| u16::try_from(i).ok())
                };
                let mut batch_ids: BTreeMap<String, usize> = BTreeMap::new();
                let mut heads = Vec::with_capacity(states.len());
                for r in states {
                    let next = batch_ids.len();
                    heads.push(MentionStateHead {
                        id: r.mention_id,
                        tx: r.tx,
                        node: r.node_id,
                        lifecycle: r.lifecycle,
                        confidence: r.confidence,
                        batch: *batch_ids.entry(r.batch_id).or_insert(next),
                    });
                }
                let mut batches = vec![String::new(); batch_ids.len()];
                for (b, i) in batch_ids {
                    if let Some(slot) = batches.get_mut(i) {
                        *slot = b;
                    }
                }
                Ok::<_, NormaError>(SegmentMentions {
                    content: (0u64..)
                        .zip(content)
                        .map(|(pos, r)| MentionContent {
                            id: r.mention_id,
                            pos,
                            version: r.span.version_id,
                            kind: kind(r.expected_kind.as_deref()),
                        })
                        .collect(),
                    states: heads,
                    batches,
                    withdrawn: ws.into_iter().map(|w| w.batch_id).collect(),
                    erased: es
                        .into_iter()
                        .filter(|e| e.target_type == TargetType::Mention.as_str())
                        .filter_map(|e| MentionId::new(e.target_id))
                        .collect(),
                })
            })
            .await
    }

    /// Every mention of the commit with its state (spec 01 §9.1), sorted
    /// by ID, built on first use from the `mentions`, `mention_state`,
    /// `withdrawals` and `erasures` rows of every segment; each segment's
    /// rows are read once and kept, reduced, with the segment.
    pub(crate) async fn mention_catalog(&self) -> Result<&[CatalogMention]> {
        let c = self
            .mention_catalog
            .get_or_try_init(|| async {
                let mut reads = Vec::with_capacity(self.segments.len());
                for s in &self.segments {
                    reads.push(self.segment_mentions(s));
                }
                let tables: Vec<&SegmentMentions> = futures::stream::iter(reads)
                    .buffered(SEGMENT_LOAD_CONCURRENCY)
                    .try_collect()
                    .await?;
                Ok::<_, NormaError>(build_mention_catalog(&tables))
            })
            .await?;
        Ok(c)
    }
}
