//! Sidecar build context for a write-ahead log flush, read from the
//! committer's cached head snapshot restricted to the live segments as of
//! the flush output's build commit.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};

use normadb_canonical::{
    batches_to_rows, EdgeRow, EdgeStateRow, ErasureRow, FormatRegistry, MentionStateRow, NodeRow,
    ScanPredicate, TableKind, VersionStateRow,
};
use normadb_store::{CanonicalFileRef, DatabaseStore, FileRef, Manifest, SegmentEntry};
use normadb_types::{
    erased_node_uri, EdgeId, MentionId, NodeId, NormaError, Result, SegmentId, TargetType, Tx,
    VersionId, VersionKey,
};
use normadb_write::build::snapshot::{parse_target_type, Located};
use normadb_write::build::{ContextSource, KeyVersion, SegmentData, SnapshotView};

pub(crate) struct SegmentsContext<'a> {
    snap: &'a dyn SnapshotView,
    head: &'a Manifest,
    segments: BTreeSet<SegmentId>,
    as_of: Tx,
    nodes: BTreeMap<NodeId, NodeRow>,
}

fn file_ref(f: &CanonicalFileRef) -> FileRef {
    FileRef::new(f.path.clone(), f.size, f.sha256)
}

fn canonical_file<'a>(seg: &'a SegmentEntry, table: &TableKind) -> Option<&'a CanonicalFileRef> {
    seg.canonical
        .iter()
        .find(|f| TableKind::parse(&f.table).ok().as_ref() == Some(table))
}

fn latest_visible<T: Clone>(
    states: &[Located<T>],
    segments: &BTreeSet<SegmentId>,
    as_of: Tx,
    tx: impl Fn(&T) -> Tx,
) -> Option<T> {
    states
        .iter()
        .filter(|s| segments.contains(&s.segment) && tx(&s.row) <= as_of)
        .max_by_key(|s| tx(&s.row))
        .map(|s| s.row.clone())
}

async fn scan_file<R: normadb_canonical::CanonicalRow>(
    store: &DatabaseStore,
    f: &CanonicalFileRef,
    predicate: Option<&ScanPredicate>,
) -> Result<Vec<R>> {
    let registry = FormatRegistry::default();
    let format = registry.get(&f.format)?;
    let current_thread = tokio::runtime::Handle::try_current()
        .is_ok_and(|h| h.runtime_flavor() == tokio::runtime::RuntimeFlavor::CurrentThread);
    let batches = if current_thread {
        let bytes = store.read_file(&file_ref(f)).await?;
        format.scan(&bytes, None, predicate)?
    } else {
        let reader = store.reader(file_ref(f));
        format.scan(&reader, None, predicate)?
    };
    Ok(batches_to_rows(&batches)?)
}

async fn load_node_row(
    store: &DatabaseStore,
    seg: &SegmentEntry,
    id: NodeId,
) -> Result<Option<NodeRow>> {
    let f = canonical_file(seg, &TableKind::Nodes).ok_or_else(|| {
        NormaError::corrupt(format!(
            "segment {} has no nodes table for node {id}",
            seg.id
        ))
    })?;
    let predicate = ScanPredicate::new().equals("node_id", id.get())?;
    let rows: Vec<NodeRow> = scan_file(store, f, Some(&predicate)).await?;
    Ok(rows.into_iter().find(|r| r.node_id == id))
}

async fn load_erasures(store: &DatabaseStore, seg: &SegmentEntry) -> Result<Vec<ErasureRow>> {
    let Some(f) = canonical_file(seg, &TableKind::Erasures) else {
        return Ok(Vec::new());
    };
    scan_file(store, f, None).await
}

impl<'a> SegmentsContext<'a> {
    pub(crate) fn new(snap: &'a dyn SnapshotView, head: &'a Manifest, as_of: Tx) -> Self {
        Self {
            snap,
            head,
            segments: head.segments.iter().map(|s| s.id).collect(),
            as_of,
            nodes: BTreeMap::new(),
        }
    }

    fn latest_mention_state(&self, id: MentionId) -> Option<Cow<'_, MentionStateRow>> {
        let entry = self.snap.mention(id)?;
        latest_visible(&entry.states, &self.segments, self.as_of, |s| s.tx).map(Cow::Owned)
    }

    pub(crate) async fn prepare_nodes(
        &mut self,
        store: &DatabaseStore,
        data: &SegmentData,
    ) -> Result<()> {
        let own_nodes: BTreeSet<NodeId> = data.nodes.iter().map(|n| n.node_id).collect();
        let mut wanted: BTreeSet<NodeId> = data.versions.iter().map(|v| v.node_id).collect();
        let own_edges: BTreeMap<EdgeId, EdgeRow> =
            data.edges.iter().map(|e| (e.edge_id, e.clone())).collect();
        let mut own_ms: BTreeMap<MentionId, (Tx, Option<NodeId>)> = BTreeMap::new();
        for s in &data.mention_state {
            let slot = own_ms.entry(s.mention_id).or_insert((s.tx, s.node_id));
            if s.tx >= slot.0 {
                *slot = (s.tx, s.node_id);
            }
        }
        for s in &data.edge_state {
            let edge = own_edges
                .get(&s.edge_id)
                .cloned()
                .or_else(|| self.snap.edge_content(s.edge_id).map(Cow::into_owned));
            let Some(edge) = edge else { continue };
            wanted.insert(edge.src_node);
            wanted.extend(edge.dst_node);
            if let Some(m) = edge.dst_mention {
                let other = self.latest_mention_state(m);
                let node = match (own_ms.get(&m).copied(), other.as_deref()) {
                    (Some((tx, node)), Some(o)) => {
                        if o.tx > tx {
                            o.node_id
                        } else {
                            node
                        }
                    }
                    (Some((_, node)), None) => node,
                    (None, Some(o)) => o.node_id,
                    (None, None) => None,
                };
                wanted.extend(node);
            }
        }
        wanted.retain(|id| !own_nodes.contains(id));
        let mut erasures: BTreeMap<SegmentId, Vec<ErasureRow>> = BTreeMap::new();
        for id in wanted {
            let key = u64::from(id.get());
            let has_erasure = self.snap.erasure(TargetType::Node, key).is_some()
                || self.snap.erasure(TargetType::NodeAttrs, key).is_some();
            if !has_erasure {
                continue;
            }
            let Some(entry) = self.snap.node(id) else {
                continue;
            };
            if !self.segments.contains(&entry.segment) {
                continue;
            }
            let Some(seg) = self.head.segment(entry.segment) else {
                continue;
            };
            let Some(mut row) = load_node_row(store, seg, id).await? else {
                return Err(NormaError::corrupt(format!(
                    "node {id} is missing from segment {}",
                    entry.segment
                )));
            };
            let rows = match erasures.entry(seg.id) {
                std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::btree_map::Entry::Vacant(slot) => {
                    let loaded = load_erasures(store, seg).await?;
                    slot.insert(loaded)
                }
            };
            let node_erased = rows.iter().any(|e| {
                e.tx <= self.as_of
                    && e.target_id == key
                    && parse_target_type(&e.target_type) == Some(TargetType::Node)
            });
            let attrs_erased = rows.iter().any(|e| {
                e.tx <= self.as_of
                    && e.target_id == key
                    && parse_target_type(&e.target_type) == Some(TargetType::NodeAttrs)
            });
            if node_erased {
                row.uri = erased_node_uri(id);
                row.attrs.clear();
            } else if attrs_erased {
                row.attrs.clear();
            }
            self.nodes.insert(id, row);
        }
        Ok(())
    }
}

impl ContextSource for SegmentsContext<'_> {
    fn node_row(&self, id: NodeId) -> Option<Cow<'_, NodeRow>> {
        if let Some(row) = self.nodes.get(&id) {
            return Some(Cow::Owned(row.clone()));
        }
        let entry = self.snap.node(id)?;
        if !self.segments.contains(&entry.segment) || entry.row.created_tx > self.as_of {
            return None;
        }
        Some(Cow::Owned(entry.row.clone()))
    }

    fn latest_version_state(&self, id: VersionId) -> Option<Cow<'_, VersionStateRow>> {
        let entry = self.snap.version(id)?;
        latest_visible(&entry.states, &self.segments, self.as_of, |s| s.tx).map(Cow::Owned)
    }

    fn edge_row(&self, id: EdgeId) -> Option<Cow<'_, EdgeRow>> {
        let entry = self.snap.edge(id)?;
        let content = entry.content.as_ref()?;
        if !self.segments.contains(&content.segment) || content.row.created_tx > self.as_of {
            return None;
        }
        Some(Cow::Owned(content.row.clone()))
    }

    fn latest_edge_state(&self, id: EdgeId) -> Option<Cow<'_, EdgeStateRow>> {
        let entry = self.snap.edge(id)?;
        latest_visible(&entry.states, &self.segments, self.as_of, |s| s.tx).map(Cow::Owned)
    }

    fn latest_mention_state(&self, id: MentionId) -> Option<Cow<'_, MentionStateRow>> {
        SegmentsContext::latest_mention_state(self, id)
    }

    fn key_versions(&self, key: &VersionKey) -> Vec<KeyVersion<'_>> {
        let mut out = Vec::new();
        for id in self.snap.versions_of_key(key) {
            let Some(entry) = self.snap.version(id) else {
                continue;
            };
            let Some(content) = entry.content.as_ref() else {
                continue;
            };
            if !self.segments.contains(&content.segment) || content.row.created_tx > self.as_of {
                continue;
            }
            let Some(state) = latest_visible(&entry.states, &self.segments, self.as_of, |s| s.tx)
            else {
                continue;
            };
            let created = entry
                .states
                .iter()
                .filter(|s| self.segments.contains(&s.segment) && s.row.tx <= self.as_of)
                .find(|s| s.row.tx == content.row.created_tx)
                .map(|s| Cow::Owned(s.row.batch_id.clone()));
            out.push(KeyVersion {
                row: Cow::Owned(content.row.clone()),
                state: Cow::Owned(state),
                created_batch: created,
            });
        }
        out
    }

    fn batch_withdrawn(&self, batch_id: &str) -> bool {
        self.snap
            .withdrawal(batch_id)
            .is_some_and(|w| w.tx <= self.as_of)
    }
}
