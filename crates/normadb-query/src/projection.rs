//! Version metadata projections for read responses.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use normadb_canonical::{ReviewRow, VersionRow};
use normadb_pack::model::FacetTarget;
use normadb_types::{NodeId, NormaError, Result, TargetType, Verdict, VersionId};

use crate::state::NodeAttrs;
use crate::types::{day_or_null, VersionDetails, VersionOut, VersionProjection, VersionReviewOut};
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
    })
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

    /// The requested metadata fields for every row in one response: one
    /// targeted review read and one batched node-attribute read at most.
    pub(crate) async fn version_details_batch(
        &self,
        rows: &[Arc<VersionRow>],
        projection: VersionProjection,
    ) -> Result<BTreeMap<VersionId, VersionDetails>> {
        if projection.is_default() || rows.is_empty() {
            return Ok(BTreeMap::new());
        }
        let wanted: BTreeSet<VersionId> = rows.iter().map(|r| r.version_id).collect();
        let mut reviews = if projection.include_reviews {
            let raw = self.version_reviews(&wanted).await?;
            let mut converted = BTreeMap::new();
            for (id, list) in raw {
                converted.insert(id, list.iter().map(review_out).collect::<Result<Vec<_>>>()?);
            }
            converted
        } else {
            BTreeMap::new()
        };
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
            let details = VersionDetails {
                attrs: projection.include_attrs.then(|| row.attrs.clone()),
                facets,
                reviews: projection
                    .include_reviews
                    .then(|| reviews.remove(&row.version_id).unwrap_or_default()),
                created_by: projection
                    .include_created_by
                    .then(|| row.author().to_owned()),
                created_tx: projection.include_created_tx.then_some(row.created_tx),
            };
            out.insert(row.version_id, details);
        }
        Ok(out)
    }

    async fn version_reviews(
        &self,
        wanted: &BTreeSet<VersionId>,
    ) -> Result<BTreeMap<VersionId, Vec<ReviewRow>>> {
        let Some(snap) = self.snapshot() else {
            return self.commit.version_reviews(wanted).await;
        };
        let mut out = BTreeMap::new();
        for &vid in wanted {
            let rows = snap.reviews(TargetType::Version, vid.get());
            if !rows.is_empty() {
                out.insert(vid, rows.to_vec());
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
        for &id in wanted {
            if let Some(node) = snap.node(id) {
                out.insert(id, node.row.attrs.clone());
            }
        }
        Ok(out)
    }
}
