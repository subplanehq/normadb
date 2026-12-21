//! Version metadata projections for read responses.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use normadb_canonical::{EdgeRow, ReviewRow, VersionRow};
use normadb_pack::model::FacetTarget;
use normadb_types::{EdgeId, NodeId, NormaError, Result, TargetType, Tx, Verdict, VersionId};

use normadb_write::build::blank_review;

use crate::state::{CommitStamps, Created, NodeAttrs};
use crate::types::{
    day_or_null, EdgeDetails, VersionDetails, VersionOut, VersionProjection, VersionReviewOut,
};
use crate::view::{VState, View};

fn review_out(row: &ReviewRow) -> Result<VersionReviewOut> {
    let verdict = match row.verdict.as_str() {
        "approve" => Verdict::Approve,
        "reject" => Verdict::Reject,
        other => {
            return Err(NormaError::corrupt(format!(
                "review {} has unknown verdict {other:?}",
                row.review_id
            )))
        }
    };
    Ok(VersionReviewOut {
        review_id: row.review_id,
        principal: row.principal.clone(),
        principal_class: row.principal_class.clone(),
        verdict,
        tier: row.tier.clone(),
        note: row.note.clone(),
        tx: row.tx,
        committed_at: None,
    })
}

/// The reviews, commit times and creating batches of the items of one
/// response.
struct ItemMeta {
    projection: VersionProjection,
    target: TargetType,
    reviews: BTreeMap<u64, Vec<VersionReviewOut>>,
    stamps: CommitStamps,
}

impl ItemMeta {
    /// The projected metadata of item `id`, created in `created_tx` by
    /// `author`.
    fn details(&mut self, id: u64, created_tx: Tx, author: &str) -> EdgeDetails {
        let p = &self.projection;
        EdgeDetails {
            reviews: p
                .include_reviews
                .then(|| self.reviews.remove(&id).unwrap_or_default()),
            created_by: p.include_created_by.then(|| author.to_owned()),
            committed_at: p
                .include_committed_at
                .then(|| self.stamps.committed_at(created_tx))
                .flatten(),
            batch_id: p
                .include_batch_id
                .then(|| self.stamps.batch_id(self.target, id))
                .flatten(),
        }
    }
}

impl View {
    /// The presented version with the requested metadata projection.
    pub(crate) fn version_out(
        &self,
        s: &VState,
        row: &VersionRow,
        details: VersionDetails,
    ) -> VersionOut {
        let (ef, et) = self.effective_around(s);
        VersionOut {
            version_id: row.version_id,
            variant: row.variant.clone(),
            title: row.title.clone(),
            valid_from: s.valid_from,
            valid_to: s.valid_to,
            asserted_at: s.asserted_at,
            effective_from: day_or_null(ef),
            effective_to: day_or_null(et),
            lifecycle: s.lifecycle,
            tier: s.tier.clone(),
            flags: self.flag_names(s.flags),
            text_sha256: row.text_sha256,
            source: row.source.clone(),
            details,
        }
    }

    /// The reviews, commit times and creating batches of the `items` (ID and
    /// `created_tx`) of `target` in one response, as `projection` asks: one
    /// targeted review read, then one commit-metadata resolution.
    async fn item_meta(
        &self,
        target: TargetType,
        items: &[(u64, Tx)],
        projection: &VersionProjection,
    ) -> Result<ItemMeta> {
        let raw = if projection.include_reviews {
            let wanted: BTreeSet<u64> = items.iter().map(|&(id, _)| id).collect();
            self.reviews(target, &wanted).await?
        } else {
            BTreeMap::new()
        };
        let mut times = BTreeSet::new();
        if projection.include_committed_at {
            times.extend(items.iter().map(|&(_, tx)| tx));
            times.extend(raw.values().flatten().map(|r| r.tx));
        }
        let created: Vec<Created> = if projection.include_batch_id {
            items
                .iter()
                .map(|&(id, tx)| Created { target, id, tx })
                .collect()
        } else {
            Vec::new()
        };
        let stamps = if times.is_empty() && created.is_empty() {
            CommitStamps::default()
        } else {
            self.commit.commit_stamps(&times, &created).await?
        };
        let mut reviews = BTreeMap::new();
        for (id, list) in raw {
            let mut out = Vec::with_capacity(list.len());
            for r in &list {
                let mut review = review_out(r)?;
                review.committed_at = stamps.committed_at(r.tx);
                out.push(review);
            }
            reviews.insert(id, out);
        }
        Ok(ItemMeta {
            projection: projection.clone(),
            target,
            reviews,
            stamps,
        })
    }

    /// The requested metadata fields for every row in one response: one
    /// targeted review read, one batched node-attribute read and one
    /// commit-metadata resolution at most.
    pub(crate) async fn version_details_batch(
        &self,
        rows: &[Arc<VersionRow>],
        projection: &VersionProjection,
    ) -> Result<BTreeMap<VersionId, VersionDetails>> {
        if projection.is_default() || rows.is_empty() {
            return Ok(BTreeMap::new());
        }
        let items: Vec<(u64, Tx)> = rows
            .iter()
            .map(|r| (r.version_id.get(), r.created_tx))
            .collect();
        let mut meta = self
            .item_meta(TargetType::Version, &items, projection)
            .await?;
        let node_attrs = if projection.include_facets
            && self
                .pack()
                .definition()
                .facet
                .iter()
                .any(|f| f.on == FacetTarget::Node)
        {
            let nodes: BTreeSet<NodeId> = rows.iter().map(|r| r.node_id).collect();
            self.node_attrs_batch(&nodes).await?
        } else {
            BTreeMap::new()
        };
        let mut out = BTreeMap::new();
        for row in rows {
            if out.contains_key(&row.version_id) {
                continue;
            }
            let facets = projection.include_facets.then(|| {
                let mut values = BTreeMap::new();
                for (name, value) in self
                    .pack()
                    .version_facets(node_attrs.get(&row.node_id), &row.attrs)
                {
                    values.insert(name.to_owned(), value.to_owned());
                }
                values
            });
            let item = meta.details(row.version_id.get(), row.created_tx, row.author());
            let details = VersionDetails {
                attrs: projection.include_attrs.select(&row.attrs),
                facets,
                reviews: item.reviews,
                created_by: item.created_by,
                created_tx: projection.include_created_tx.then_some(row.created_tx),
                committed_at: item.committed_at,
                batch_id: item.batch_id,
            };
            out.insert(row.version_id, details);
        }
        Ok(out)
    }

    /// The requested metadata fields of every edge in one response, as
    /// [`View::version_details_batch`] for versions.
    pub(crate) async fn edge_details_batch(
        &self,
        rows: &[Arc<EdgeRow>],
        projection: &VersionProjection,
    ) -> Result<BTreeMap<EdgeId, EdgeDetails>> {
        if projection.is_default() || rows.is_empty() {
            return Ok(BTreeMap::new());
        }
        let items: Vec<(u64, Tx)> = rows
            .iter()
            .map(|r| (r.edge_id.get(), r.created_tx))
            .collect();
        let mut meta = self.item_meta(TargetType::Edge, &items, projection).await?;
        let mut out = BTreeMap::new();
        for row in rows {
            out.entry(row.edge_id)
                .or_insert_with(|| meta.details(row.edge_id.get(), row.created_tx, row.author()));
        }
        Ok(out)
    }

    async fn reviews(
        &self,
        target: TargetType,
        wanted: &BTreeSet<u64>,
    ) -> Result<BTreeMap<u64, Vec<ReviewRow>>> {
        let Some(snap) = self.snapshot() else {
            return self.commit.reviews(target, wanted).await;
        };
        let mut out = BTreeMap::new();
        for &id in wanted {
            let mut rows = snap.reviews(target, id).to_vec();
            if self.removed.erased(target, id) {
                rows.iter_mut().for_each(blank_review);
            }
            if !rows.is_empty() {
                out.insert(id, rows);
            }
        }
        Ok(out)
    }

    async fn node_attrs_batch(
        &self,
        wanted: &BTreeSet<NodeId>,
    ) -> Result<BTreeMap<NodeId, NodeAttrs>> {
        let Some(snap) = self.snapshot() else {
            return self.commit.node_attrs_batch(wanted).await;
        };
        let mut out = BTreeMap::new();
        let erased = self.removed.nodes();
        for &id in wanted {
            if let Some(node) = snap.node(id) {
                let attrs = if erased.contains_key(&id) {
                    NodeAttrs::new()
                } else {
                    node.row.attrs.clone()
                };
                out.insert(id, attrs);
            }
        }
        Ok(out)
    }
}
