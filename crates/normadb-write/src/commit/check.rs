//! The check of a commit's rows against a state, shared by every write
//! path: group commits through the write-ahead log, bulk commits, overlay
//! reads and the dry run of a sync.

use std::collections::{BTreeMap, BTreeSet};

use crate::build::segment::load_wal_data;
use crate::build::{
    load_version_texts, IdReservation, MapFamily, SegmentData, Snapshot, SnapshotView,
};
use normadb_pack::DomainPack;
use normadb_store::offload::in_place;
use normadb_store::{DatabaseStore, Manifest};
use normadb_types::{NormaError, Result, SegmentId, Tx, VersionId};

use crate::commit::attrs::AttrIndex;
use crate::commit::context::{load_existing_passages, Adjacency};
use crate::commit::triggers::{run_triggers, TriggerOutput};
use crate::commit::validate::{validate, ValidationInput, ValidationMode};

/// The state new rows are checked against, and under which rules.
pub(crate) struct RowCheck<'a, M: MapFamily> {
    pub(crate) pack: &'a DomainPack,
    pub(crate) head: &'a Manifest,
    /// The state at `head` with the rows of `pending`, under the
    /// supersession policy of `pack`.
    pub(crate) pre: &'a Snapshot<M>,
    /// The adjacency of `pre`.
    pub(crate) pre_adj: &'a Adjacency,
    /// The attribute index of `pre` for the keys of `pack`.
    pub(crate) pre_attrs: &'a AttrIndex,
    /// The rows earlier operations of the same commit added to `head`.
    pub(crate) pending: Option<&'a SegmentData>,
    pub(crate) mode: ValidationMode,
    pub(crate) reservation: Option<&'a IdReservation>,
    pub(crate) batch_id: &'a str,
}

/// The state after rows that passed their check.
pub(crate) struct CheckedRows<M: MapFamily> {
    /// The committing transaction (`head.tx + 1`).
    pub(crate) tx: Tx,
    /// `pre` (shared) plus the rows, without those of `trig`.
    pub(crate) post: Snapshot<M>,
    /// The adjacency of `post`. Trigger rows only give existing items a new
    /// state, so it is also that of `post` with them applied.
    pub(crate) adj: Adjacency,
    /// The attribute index of `post`, with or without the trigger rows.
    pub(crate) attrs: AttrIndex,
    /// The rows the commit's triggers and mention re-indexing add.
    pub(crate) trig: TriggerOutput,
}

impl<M: MapFamily> RowCheck<'_, M> {
    /// `pre` at `tx` with `data` applied as segment `id`. The clone of `pre`
    /// is shallow, so this costs O(`data`).
    pub(crate) fn state_with(
        &self,
        tx: Tx,
        id: SegmentId,
        data: &SegmentData,
    ) -> Result<Snapshot<M>> {
        let mut s = self.pre.clone();
        s.advance_as_of(tx)?;
        s.apply_segment_data(id, data);
        Ok(s)
    }

    /// Validates `data` as segment `id` of the commit after `head` and runs
    /// the commit triggers. Reads the texts and passages of older versions
    /// that `data` refers to; writes nothing.
    pub(crate) async fn run(
        &self,
        store: &DatabaseStore,
        id: SegmentId,
        data: &SegmentData,
    ) -> Result<CheckedRows<M>> {
        let (pack, head, pre) = (self.pack, self.head, self.pre);
        let tx = head
            .tx
            .checked_next()
            .ok_or_else(|| NormaError::invalid_request("tx overflow"))?;
        let older_texts = load_older_texts(store, pre, head, self.pending, data).await?;
        let existing = load_existing_passages(store, head, self.pending, data).await?;
        in_place(|| {
            let post = self.state_with(tx, id, data)?;
            let adj = self.pre_adj.advanced(pre, &post, &[data]);
            let attrs = self.pre_attrs.advanced(pre, &post, &[data]);
            validate(&ValidationInput {
                pack,
                pre,
                post: &post,
                adj: &adj,
                pre_attrs: self.pre_attrs,
                attrs: &attrs,
                data,
                tx,
                head_next: &head.next,
                reservation: self.reservation,
                segment_id: id,
                older_texts: &older_texts,
                existing: &existing,
                mode: self.mode,
            })?;
            let trig = if self.mode.full() {
                run_triggers(pack, pre, &post, &adj, data, tx, self.batch_id)?
            } else {
                TriggerOutput::default()
            };
            Ok(CheckedRows {
                tx,
                post,
                adj,
                attrs,
                trig,
            })
        })
    }
}

/// Texts of the versions the spans of `data` point into without `data`
/// holding them: from the rows of earlier operations of the same group
/// commit (`pending`), or read point-wise from the canonical `text_blocks`
/// of `head` (see [`load_version_texts`]), decoding only the blocks of the
/// requested versions. Versions without a live content row are skipped.
async fn load_older_texts(
    store: &DatabaseStore,
    snap: &dyn SnapshotView,
    head: &Manifest,
    pending: Option<&SegmentData>,
    data: &SegmentData,
) -> Result<BTreeMap<VersionId, String>> {
    let evidence = data.versions.iter().flat_map(|v| &v.evidence);
    let mut versions: BTreeSet<VersionId> = evidence
        .chain(data.edges.iter().flat_map(|e| e.evidence.iter()))
        .chain(data.edges.iter().flat_map(|e| e.target_span.iter()))
        .chain(data.mentions.iter().map(|m| &m.span))
        .map(|s| s.version_id)
        .collect();
    for v in &data.versions {
        versions.remove(&v.version_id);
    }
    let mut by_segment: BTreeMap<SegmentId, Vec<VersionId>> = BTreeMap::new();
    for v in versions {
        if let Some(seg) = snap.version(v).and_then(|e| e.segment()) {
            by_segment.entry(seg).or_default().push(v);
        }
    }
    let mut out = BTreeMap::new();
    for (seg, vids) in by_segment {
        if let Some(entry) = head.segment(seg) {
            out.extend(load_version_texts(store, entry, &vids).await?);
            continue;
        }
        let mut texts = if let Some(entry) = head.wal_entry(seg) {
            load_wal_data(store, entry).await?.version_texts()?
        } else if let Some(d) = pending {
            d.version_texts()?
        } else {
            continue;
        };
        for v in vids {
            if let Some(t) = texts.remove(&v) {
                out.insert(v, t);
            }
        }
    }
    Ok(out)
}
