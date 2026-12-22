//! Content removal (spec 01 §11, spec 03 §10): what erasures and purging
//! withdrawals hide from every read context.

use std::collections::BTreeSet;

use normadb_types::{EdgeId, Sha256, VersionId};

use crate::{CanonicalOracle, SegmentTables};

/// The `source.uri` an erased row keeps (W9).
const ERASED_SOURCE: &str = "urn:normadb:erased";

impl CanonicalOracle {
    /// Whether any commit of the manifest erases an item.
    pub(crate) fn erased(&self, ty: &str, id: u64) -> bool {
        self.erasures.get(ty).is_some_and(|m| m.contains_key(&id))
    }

    /// Hides the content of every version and edge erased, or created by a
    /// batch withdrawn with `purge = true`, at any commit of the manifest
    /// (spec 01 §11, spec 03 §10): logical erasure hides content at every
    /// read context from the removing commit on, whether or not a later
    /// compaction has scrubbed it from the files yet.
    pub(crate) fn remove_content(&mut self, segments: &[SegmentTables]) {
        let purged: BTreeSet<&str> = segments
            .iter()
            .flat_map(|t| &t.withdrawals)
            .filter(|w| w.purge)
            .map(|w| w.batch_id.as_str())
            .collect();
        let versions: Vec<(VersionId, bool)> = self
            .versions
            .keys()
            .map(|&v| (v, self.erased("version", v.get())))
            .filter(|&(v, e)| {
                e || self
                    .version_created_batch(v)
                    .is_some_and(|b| purged.contains(b))
            })
            .collect();
        let edges: Vec<(EdgeId, bool)> = self
            .edges
            .keys()
            .map(|&e| (e, self.erased("edge", e.get())))
            .filter(|&(e, x)| {
                x || self
                    .edge_created_batch(e)
                    .is_some_and(|b| purged.contains(b))
            })
            .collect();
        for (v, whole) in versions {
            if let Some((_, row)) = self.versions.get_mut(&v) {
                row.title = None;
                row.text_len = 0;
                row.text_sha256 = Sha256::digest(b"");
                row.attrs.clear();
                row.evidence.clear();
                if whole {
                    ERASED_SOURCE.clone_into(&mut row.source.uri);
                    row.source.locator = None;
                    row.source.sha256 = None;
                }
            }
        }
        for (e, whole) in edges {
            if let Some(row) = self.edges.get_mut(&e) {
                row.attrs.clear();
                row.evidence = None;
                row.target_span = None;
                if whole {
                    ERASED_SOURCE.clone_into(&mut row.source.uri);
                    row.source.locator = None;
                    row.source.sha256 = None;
                }
            }
        }
    }
}
