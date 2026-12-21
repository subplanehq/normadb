use std::collections::BTreeMap;
use std::sync::Arc;

use futures::{StreamExt, TryStreamExt};
use normadb_pack::DomainPack;
use normadb_store::{DatabaseStore, LexicalFieldStats, Manifest};
use normadb_types::{
    AclSet, AclSetId, BatchId, DbSettings, NodeId, NormaError, Result, Sha256, Tx,
};
use normadb_write::build::PackAnalyzers;
use tokio::sync::OnceCell;

use crate::acl::AclIndex;

use super::carriers::{empty_cells, CarrierCells};
use super::load::{load_segment, repatch_segment, repin, SEGMENT_LOAD_CONCURRENCY};
use super::mentions::{CatalogMention, MentionIndex};
use super::removals::Removals;
use super::resolve::RedirectTable;
use super::row_cache::RowCache;
use super::segment::{LoadedSegment, SegmentKey};

pub(crate) type NodeAttrs = BTreeMap<String, String>;

/// The URI aliases of each node, sorted.
pub(crate) type NodeAliases = BTreeMap<NodeId, Vec<String>>;

/// One adopted commit, ready to serve reads.
#[derive(Clone, Debug)]
pub struct LoadedCommit {
    /// The manifest.
    pub manifest: Arc<Manifest>,
    /// Its hash.
    pub manifest_sha256: Sha256,
    /// The pack in force.
    pub pack: Arc<DomainPack>,
    /// The pack's compiled analyzers.
    pub analyzers: Arc<PackAnalyzers>,
    /// Live segments, in manifest order.
    pub segments: Vec<Arc<LoadedSegment>>,
    /// Every ACL set.
    pub acl_sets: BTreeMap<AclSetId, AclSet>,
    pub(super) acl_index: Arc<AclIndex>,
    /// The merged redirect table.
    pub redirects: Arc<RedirectTable>,
    /// Lexical statistics (the manifest's, plus an overlay's delta).
    pub lexical_stats: BTreeMap<String, LexicalFieldStats>,
    /// The overlay this commit view includes, if any.
    pub overlay: Option<BatchId>,
    /// The mention index, built on the first graph read.
    pub(super) mentions: Arc<OnceCell<Option<Arc<MentionIndex>>>>,
    /// Every mention with its state, built on the first mention scan.
    pub(super) mention_catalog: Arc<OnceCell<Arc<[CatalogMention]>>>,
    /// What the commit's erasures and purges remove, read from the
    /// `erasures` and `withdrawals` rows on first use.
    pub(super) removals: Arc<OnceCell<Arc<Removals>>>,
    /// The URI aliases of each node, read from the `uri_aliases` rows on
    /// first use.
    pub(super) node_aliases: Arc<OnceCell<Arc<NodeAliases>>>,
    pub(super) store: Arc<DatabaseStore>,
    /// Carrier vectors per vector space, loaded on first use.
    pub(super) carrier_spaces: Arc<CarrierCells>,
    /// Decoded canonical rows, shared with every commit of the same engine.
    pub(super) row_cache: Arc<RowCache>,
}

/// The pack and analyzers of an earlier commit, reused when the pack hash
/// is unchanged.
pub type PriorPack = (Arc<DomainPack>, Arc<PackAnalyzers>);

impl LoadedCommit {
    /// Adopts `manifest`: reads the pack, verifies and pins the light
    /// sidecars of every live segment under the manifest's hash, decodes
    /// the ACL sets and merges the redirect table. Heavy sidecars are read
    /// on first use.
    ///
    /// # Errors
    ///
    /// Fails when the pack, a sidecar or a canonical table cannot be read,
    /// verified or decoded.
    pub async fn load(
        store: Arc<DatabaseStore>,
        manifest: Arc<Manifest>,
        manifest_sha256: Sha256,
    ) -> Result<Self> {
        Self::load_incremental(
            store,
            manifest,
            manifest_sha256,
            &BTreeMap::new(),
            None,
            Arc::new(RowCache::default()),
        )
        .await
    }

    /// Adopts `manifest`, reusing every segment of `prior_segments` whose
    /// `(id, patch hash, layout epoch)` is unchanged (its files are pinned
    /// again under the new manifest's hash, so releasing the old manifest
    /// never drops them), and `prior_pack` when the pack hash is unchanged.
    /// Only new or newly patched segments are read and decoded; a segment
    /// whose only change is its patch keeps its sidecars and reads the new
    /// patch alone. Canonical rows are cached in `row_cache`, which the
    /// commits of one engine share.
    ///
    /// # Errors
    ///
    /// As [`LoadedCommit::load`].
    pub async fn load_incremental(
        store: Arc<DatabaseStore>,
        manifest: Arc<Manifest>,
        manifest_sha256: Sha256,
        prior_segments: &BTreeMap<SegmentKey, Arc<LoadedSegment>>,
        prior_pack: Option<PriorPack>,
        row_cache: Arc<RowCache>,
    ) -> Result<Self> {
        let (pack, analyzers, pack_reused) = match prior_pack {
            Some((p, a)) if p.hash() == manifest.pack.sha256 => (p, a, true),
            _ => {
                let pack = Arc::new(store.read_pack(&manifest.pack).await?);
                let analyzers = Arc::new(PackAnalyzers::compile(&pack)?);
                (pack, analyzers, false)
            }
        };
        let epoch = manifest.layout_epoch;
        let mut loads = Vec::with_capacity(manifest.segments.len());
        for entry in &manifest.segments {
            let (store, pack) = (&store, &pack);
            loads.push(async move {
                let key = (entry.id, entry.patch.as_ref().map(|p| p.sha256), epoch);
                Ok::<_, NormaError>(match prior_segments.get(&key) {
                    Some(prior) if prior.entry == *entry && !prior.is_in_memory() => {
                        repin(store, manifest_sha256, prior).await?;
                        Arc::clone(prior)
                    }
                    _ => {
                        let same_files = prior_segments.values().find(|p| {
                            p.entry.id == entry.id
                                && p.layout_epoch == epoch
                                && !p.is_in_memory()
                                && p.entry.index == entry.index
                                && p.entry.canonical == entry.canonical
                        });
                        match same_files {
                            Some(prior) => Arc::new(
                                repatch_segment(store, manifest_sha256, prior, entry).await?,
                            ),
                            None => Arc::new(
                                load_segment(store, pack, manifest_sha256, epoch, entry).await?,
                            ),
                        }
                    }
                })
            });
        }
        let segments: Vec<Arc<LoadedSegment>> = futures::stream::iter(loads)
            .buffered(SEGMENT_LOAD_CONCURRENCY)
            .try_collect()
            .await?;
        let carrier_spaces = Arc::new(empty_cells(&pack));
        let mut commit = Self {
            lexical_stats: manifest.lexical_stats.clone(),
            manifest,
            manifest_sha256,
            pack,
            analyzers,
            segments,
            acl_sets: BTreeMap::new(),
            acl_index: Arc::new(AclIndex::default()),
            redirects: Arc::new(RedirectTable::default()),
            overlay: None,
            mentions: Arc::new(OnceCell::new()),
            mention_catalog: Arc::new(OnceCell::new()),
            removals: Arc::new(OnceCell::new()),
            node_aliases: Arc::new(OnceCell::new()),
            store,
            carrier_spaces,
            row_cache,
        };
        let wal = commit.manifest.wal.clone();
        for w in &wal {
            let key = (w.id, Some(w.data.sha256), epoch);
            let seg = match prior_segments.get(&key) {
                Some(prior) if pack_reused && prior.is_wal() => Arc::clone(prior),
                _ => Arc::new(Box::pin(commit.adopt_wal(w)).await?),
            };
            let pos = commit.segments.partition_point(|s| s.entry.id < w.id);
            commit.segments.insert(pos, seg);
        }
        if !wal.is_empty() {
            Box::pin(commit.layer_wal_patches()).await?;
        }
        commit.acl_sets = commit.merge_acl_sets()?;
        commit.acl_index = Arc::new(AclIndex::new(&commit.acl_sets));
        commit.redirects = Arc::new(commit.merge_redirects());
        Ok(commit)
    }

    /// The store.
    #[must_use]
    pub fn store(&self) -> &Arc<DatabaseStore> {
        &self.store
    }

    /// The database settings of the manifest.
    #[must_use]
    pub fn settings(&self) -> &DbSettings {
        &self.manifest.settings
    }

    /// The pinned commit.
    #[must_use]
    pub fn tx(&self) -> Tx {
        self.manifest.tx
    }

    /// The label → ACL-set inverted index of [`LoadedCommit::acl_sets`].
    #[must_use]
    #[inline]
    pub fn acl_index(&self) -> &AclIndex {
        &self.acl_index
    }

    /// The reuse keys of the live segments built from store files.
    pub fn segment_map(&self) -> impl Iterator<Item = (SegmentKey, &Arc<LoadedSegment>)> + '_ {
        self.segments
            .iter()
            .filter(|s| !s.is_in_memory() || s.is_wal())
            .map(|s| (s.key(), s.layering.as_ref().map_or(s, |l| &l.base)))
    }

    /// The live write-ahead log entries, as adopted.
    pub fn wal_segments(&self) -> impl Iterator<Item = &Arc<LoadedSegment>> + '_ {
        self.segments.iter().filter(|s| s.is_wal())
    }
}

impl LoadedCommit {
    pub(crate) fn merge_acl_sets(&self) -> Result<BTreeMap<AclSetId, AclSet>> {
        let mut out = BTreeMap::new();
        for seg in &self.segments {
            for r in seg.acl_rows.iter() {
                let set = AclSet::new(r.allow.clone(), r.deny.clone())?;
                out.insert(r.acl_set_id, set);
            }
        }
        Ok(out)
    }

    pub(crate) fn merge_redirects(&self) -> RedirectTable {
        let mut latest: BTreeMap<NodeId, (Tx, Option<NodeId>)> = BTreeMap::new();
        for seg in &self.segments {
            for r in seg.rows.redirects() {
                let slot = latest.entry(r.node_id).or_insert((r.tx, r.redirect_to));
                if r.tx >= slot.0 {
                    *slot = (r.tx, r.redirect_to);
                }
            }
        }
        let targets = latest
            .into_iter()
            .filter_map(|(n, (_, to))| to.map(|t| (n, t)))
            .collect();
        RedirectTable::from_targets(&targets)
    }
}
