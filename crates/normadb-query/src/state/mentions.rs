#[expect(
    clippy::disallowed_types,
    reason = "mention index hot lookups by ID; iteration order never affects output"
)]
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use futures::{StreamExt, TryStreamExt};
use normadb_canonical::{ErasureRow, MentionRow, MentionStateRow, WithdrawalRow};
use normadb_pack::model::Direction;
use normadb_pack::DomainPack;
use normadb_sidecar::PageSet;
use normadb_types::{
    EdgeId, EdgeOrd, Lifecycle, MentionId, NodeId, NormaError, Result, TargetType, Tx, VersionId,
};

use super::commit::LoadedCommit;
use super::load::{scan_table, FetchLimit, SEGMENT_LOAD_CONCURRENCY};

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
/// filters on.
#[derive(Debug, Default)]
pub(crate) struct MentionContents {
    rows: Vec<MentionContent>,
    /// The `expected_kind`s `rows` name, sorted: commits with different
    /// packs share the segment, and a pack may add a node kind anywhere.
    kinds: Vec<String>,
}

/// The `mention_state`, `withdrawals` and mention `erasures` rows of one
/// segment, reduced to what the state of a mention derives from.
#[derive(Debug, Default)]
pub(crate) struct MentionStates {
    heads: Vec<MentionStateHead>,
    /// The batches `heads` name, sorted.
    batches: Vec<String>,
    withdrawn: Vec<String>,
    erased: Vec<MentionId>,
}

#[derive(Copy, Clone, Debug)]
struct MentionContent {
    id: MentionId,
    pos: u64,
    version: VersionId,
    kind: Option<usize>,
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

/// The distinct `names`, sorted.
fn distinct<'a>(names: impl Iterator<Item = &'a str>) -> Vec<String> {
    let names: BTreeSet<&str> = names.collect();
    names.into_iter().map(str::to_owned).collect()
}

/// The position of `name` in the sorted `names` that hold it.
fn position(names: &[String], name: &str) -> usize {
    names.partition_point(|n| n.as_str() < name)
}

impl MentionContents {
    fn new(rows: &[MentionRow]) -> Self {
        let kinds = distinct(rows.iter().filter_map(|r| r.expected_kind.as_deref()));
        Self {
            rows: (0u64..)
                .zip(rows)
                .map(|(pos, r)| MentionContent {
                    id: r.mention_id,
                    pos,
                    version: r.span.version_id,
                    kind: r.expected_kind.as_deref().map(|k| position(&kinds, k)),
                })
                .collect(),
            kinds,
        }
    }
}

impl MentionStates {
    fn new(
        rows: &[MentionStateRow],
        withdrawals: Vec<WithdrawalRow>,
        erasures: &[ErasureRow],
    ) -> Self {
        let batches = distinct(rows.iter().map(|r| r.batch_id.as_str()));
        Self {
            heads: rows
                .iter()
                .map(|r| MentionStateHead {
                    id: r.mention_id,
                    tx: r.tx,
                    node: r.node_id,
                    lifecycle: r.lifecycle,
                    confidence: r.confidence,
                    batch: position(&batches, &r.batch_id),
                })
                .collect(),
            batches,
            withdrawn: withdrawals.into_iter().map(|w| w.batch_id).collect(),
            erased: erasures
                .iter()
                .filter(|e| e.target_type == TargetType::Mention.as_str())
                .filter_map(|e| MentionId::new(e.target_id))
                .collect(),
        }
    }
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

/// The state at a commit of every mention that `wanted` accepts and a
/// segment holds a state row of: its latest row, by commit then segment,
/// and whether it is gone (erased, or created by a withdrawn batch).
fn merge_states(
    segments: &[&MentionStates],
    wanted: impl Fn(MentionId) -> bool,
) -> BTreeMap<MentionId, (MentionStateHead, bool)> {
    struct Merged<'a> {
        first: ((Tx, usize), &'a str),
        latest: ((Tx, usize), MentionStateHead),
    }
    let mut merged: BTreeMap<MentionId, Merged<'_>> = BTreeMap::new();
    let mut withdrawn: BTreeSet<&str> = BTreeSet::new();
    let mut erased: BTreeSet<MentionId> = BTreeSet::new();
    for (si, s) in segments.iter().enumerate() {
        for r in s.heads.iter().filter(|r| wanted(r.id)) {
            let at = (r.tx, si);
            let batch = s.batches.get(r.batch).map_or("", String::as_str);
            let m = merged.entry(r.id).or_insert(Merged {
                first: (at, batch),
                latest: (at, *r),
            });
            if at < m.first.0 {
                m.first = (at, batch);
            }
            if at >= m.latest.0 {
                m.latest = (at, *r);
            }
        }
        withdrawn.extend(s.withdrawn.iter().map(String::as_str));
        erased.extend(s.erased.iter().copied());
    }
    merged
        .into_iter()
        .map(|(id, m)| {
            let gone = erased.contains(&id) || withdrawn.contains(m.first.1);
            (id, (m.latest.1, gone))
        })
        .collect()
}

fn build_mention_catalog(
    pack: &DomainPack,
    contents: &[&MentionContents],
    states: &[&MentionStates],
) -> Box<[CatalogMention]> {
    let mut content: BTreeMap<MentionId, (usize, MentionContent, Option<u16>)> = BTreeMap::new();
    for (seg, s) in contents.iter().enumerate() {
        let kinds: Vec<Option<u16>> = s
            .kinds
            .iter()
            .map(|k| pack.node_kind_index(k).and_then(|i| u16::try_from(i).ok()))
            .collect();
        for c in &s.rows {
            let kind = c.kind.and_then(|k| kinds.get(k).copied().flatten());
            content.entry(c.id).or_insert((seg, *c, kind));
        }
    }
    let states = merge_states(states, |_| true);
    content
        .into_iter()
        .filter_map(|(id, (seg, c, kind))| {
            let &(st, gone) = states.get(&id)?;
            (!gone).then_some(CatalogMention {
                head: MentionHead {
                    id,
                    version: c.version,
                    kind,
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
        let state = merge_states(&self.mention_states().await?, |m| wanted.contains(&m))
            .into_iter()
            .map(|(m, (st, gone))| {
                let gate = MentionGate {
                    node: st.node,
                    lifecycle: st.lifecycle,
                    gone,
                };
                (m, gate)
            })
            .collect();
        Ok(Some(Arc::new(MentionIndex {
            edge_mention,
            state,
        })))
    }

    /// The mention state rows of every segment, each read once and kept
    /// with its segment, which later commits share.
    async fn mention_states(&self) -> Result<Vec<&MentionStates>> {
        let mut reads = Vec::with_capacity(self.segments.len());
        for s in &self.segments {
            reads.push(s.heavy.mention_states.get_or_try_init(move || async move {
                let (heads, withdrawals, erasures) = futures::future::try_join3(
                    scan_table::<MentionStateRow>(&self.store, s, "mention_state"),
                    scan_table::<WithdrawalRow>(&self.store, s, "withdrawals"),
                    scan_table::<ErasureRow>(&self.store, s, "erasures"),
                )
                .await?;
                Ok::<_, NormaError>(MentionStates::new(&heads, withdrawals, &erasures))
            }));
        }
        futures::stream::iter(reads)
            .buffered(SEGMENT_LOAD_CONCURRENCY)
            .try_collect()
            .await
    }

    /// The mentions of every segment, each read once and kept with its
    /// segment.
    async fn mention_contents(&self) -> Result<Vec<&MentionContents>> {
        let mut reads = Vec::with_capacity(self.segments.len());
        for s in &self.segments {
            reads.push(s.heavy.mentions.get_or_try_init(move || async move {
                let rows = scan_table::<MentionRow>(&self.store, s, "mentions").await?;
                Ok::<_, NormaError>(MentionContents::new(&rows))
            }));
        }
        futures::stream::iter(reads)
            .buffered(SEGMENT_LOAD_CONCURRENCY)
            .try_collect()
            .await
    }

    /// Every mention of the commit with its state (spec 01 §9.1), sorted
    /// by ID, built on first use from the `mentions`, `mention_state`,
    /// `withdrawals` and `erasures` rows of every segment.
    pub(crate) async fn mention_catalog(&self) -> Result<&[CatalogMention]> {
        let c = self
            .mention_catalog
            .get_or_try_init(|| async {
                let (contents, states) =
                    futures::future::try_join(self.mention_contents(), self.mention_states())
                        .await?;
                Ok::<_, NormaError>(build_mention_catalog(&self.pack, &contents, &states))
            })
            .await?;
        Ok(c)
    }
}
