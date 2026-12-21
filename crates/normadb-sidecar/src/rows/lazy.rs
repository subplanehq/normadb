use std::ops::Range;

use bytes::Bytes;
use normadb_types::{EdgeId, EdgeOrd, NodeId, Result, VersionId, VersionOrd};

use super::{Redirect, RowsCore};
use crate::container::SidecarKind;
use crate::lazy::{FetchedRanges, NrmxSections};
use crate::paged::{PagePlan, PageSet, PagedU64, Search};

/// A rows sidecar whose per-edge sections `eid` and `eck` may stay in the
/// file ([`crate::paged`]); every per-version section is resident. Reading
/// an `edge_id` by ordinal takes three steps: plan the pages, fetch their
/// ranges, load them into a [`PageSet`]. Finding an edge by `edge_id` is a
/// [`Search`] of the sorted section.
#[derive(Clone, Debug)]
pub struct LazyRowsSidecar {
    core: RowsCore,
    eid: PagedU64,
    eck: PagedU64,
}

impl LazyRowsSidecar {
    /// A reader over a partially resident container: every section but
    /// `eid` and `eck` must be resident and is validated here; `eid` and
    /// `eck` are validated whole when resident, and page by page as they
    /// are loaded otherwise.
    ///
    /// # Errors
    ///
    /// `corrupt` when the container is of another kind, a needed section is
    /// not resident, or any resident section fails validation.
    pub fn from_sections(s: &NrmxSections) -> Result<Self> {
        s.expect_kind(SidecarKind::Rows)?;
        Ok(Self {
            core: RowsCore::validate(|n| s.resident(n))?,
            eid: PagedU64::new(s, "eid")?,
            eck: PagedU64::new(s, "eck")?,
        })
    }

    /// Opens and validates a whole file, every section resident.
    ///
    /// # Errors
    ///
    /// As [`super::RowsSidecar::open`].
    pub fn open(bytes: impl Into<Bytes>) -> Result<Self> {
        Self::from_sections(&NrmxSections::open(bytes)?)
    }

    /// Whether `eid` or `eck` stays in the file.
    #[must_use]
    #[inline]
    pub fn is_paged(&self) -> bool {
        !self.eid.is_resident() || !self.eck.is_resident()
    }

    /// The bytes held in memory: the resident sections.
    #[must_use]
    pub fn resident_bytes(&self) -> u64 {
        self.core
            .resident_bytes()
            .saturating_add(self.eid.resident_bytes())
            .saturating_add(self.eck.resident_bytes())
    }

    /// `V`: the number of versions.
    #[must_use]
    #[inline]
    pub fn version_count(&self) -> usize {
        self.core.v
    }

    /// `E`: the number of indexed edges.
    #[must_use]
    #[inline]
    pub fn edge_count(&self) -> usize {
        self.eid.count()
    }

    /// The number of canonical `edges` rows.
    #[must_use]
    #[inline]
    pub fn canonical_edge_count(&self) -> usize {
        self.eck.count()
    }

    /// As [`super::RowsSidecar::version_id`].
    #[must_use]
    #[inline]
    pub fn version_id(&self, vord: VersionOrd) -> Option<VersionId> {
        self.core.version_id(vord)
    }

    /// As [`super::RowsSidecar::node_id`].
    #[must_use]
    #[inline]
    pub fn node_id(&self, vord: VersionOrd) -> Option<NodeId> {
        self.core.node_id(vord)
    }

    /// As [`super::RowsSidecar::passage_range`].
    #[must_use]
    pub fn passage_range(&self, vord: VersionOrd) -> Range<u32> {
        self.core.passage_range(vord)
    }

    /// As [`super::RowsSidecar::block_range`].
    #[must_use]
    pub fn block_range(&self, vord: VersionOrd) -> Range<u32> {
        self.core.block_range(vord)
    }

    /// As [`super::RowsSidecar::version_of_passage`].
    #[must_use]
    pub fn version_of_passage(&self, pord: u32) -> Option<VersionOrd> {
        self.core.version_of_passage(pord)
    }

    /// As [`super::RowsSidecar::find_version_ord`].
    #[must_use]
    #[inline]
    pub fn find_version_ord(&self, vid: VersionId) -> Option<VersionOrd> {
        self.core.find_version_ord(vid)
    }

    /// As [`super::RowsSidecar::may_contain_node`].
    #[must_use]
    #[inline]
    pub fn may_contain_node(&self, nid: NodeId) -> bool {
        self.core.may_contain_node(nid)
    }

    /// As [`super::RowsSidecar::find_node_versions`].
    #[must_use]
    pub fn find_node_versions(&self, nid: NodeId) -> Vec<VersionOrd> {
        self.core.find_node_versions(nid)
    }

    /// As [`super::RowsSidecar::redirects`].
    #[must_use]
    pub fn redirects(&self) -> Vec<Redirect> {
        self.core.redirects()
    }

    /// As [`super::RowsSidecar::find_redirect`].
    #[must_use]
    pub fn find_redirect(&self, nid: NodeId) -> Option<Redirect> {
        self.core.find_redirect(nid)
    }

    /// The `eid` pages holding the `edge_id`s of `ords`; ordinals past `E`
    /// need none.
    #[must_use]
    pub fn edge_id_pages(&self, ords: impl IntoIterator<Item = EdgeOrd>) -> PagePlan {
        let mut plan = PagePlan::new();
        for o in ords {
            self.eid.plan_index(&mut plan, o.index());
        }
        plan
    }

    /// The file ranges of planned `eid` pages; empty when `eid` is resident.
    ///
    /// # Errors
    ///
    /// `corrupt` when a planned page does not exist.
    pub fn eid_fetch_ranges(&self, plan: &PagePlan) -> Result<Vec<Range<u64>>> {
        self.eid.fetch_ranges(plan)
    }

    /// The planned `eid` pages, from `fetched`, each checked to be strictly
    /// ascending.
    ///
    /// # Errors
    ///
    /// `corrupt` when a page was not fetched or is not ascending.
    pub fn load_eid_pages(&self, plan: &PagePlan, fetched: &FetchedRanges) -> Result<PageSet> {
        self.eid.load(plan, fetched)
    }

    /// The `edge_id` of an indexed edge, from loaded `eid` pages.
    ///
    /// # Errors
    ///
    /// `corrupt` when the page was not loaded.
    pub fn edge_id(&self, eord: EdgeOrd, pages: &PageSet) -> Result<Option<EdgeId>> {
        Ok(self.eid.get(eord.index(), pages)?.and_then(EdgeId::new))
    }

    /// The `EdgeOrd` of each of `eids`, searched in `eid`: from its
    /// resident bytes or `known`, else the `granule`-aligned ranges to
    /// fetch first.
    ///
    /// # Errors
    ///
    /// `corrupt` when a key read lies outside the section.
    pub fn find_edge_ords(
        &self,
        eids: &[EdgeId],
        known: &FetchedRanges,
        granule: u64,
    ) -> Result<Search<Vec<Option<EdgeOrd>>>> {
        Ok(self
            .eid
            .find_all(eids.iter().map(|e| e.get()), known, granule)?
            .map(|found| {
                found
                    .into_iter()
                    .map(|i| i.and_then(|i| u32::try_from(i).ok()).map(EdgeOrd::new))
                    .collect()
            }))
    }

    /// The row of the canonical `edges` file that holds each of `eids`,
    /// searched in `eck` as [`Self::find_edge_ords`] searches `eid`.
    ///
    /// # Errors
    ///
    /// `corrupt` when a key read lies outside the section.
    pub fn find_canonical_edge_rows(
        &self,
        eids: &[EdgeId],
        known: &FetchedRanges,
        granule: u64,
    ) -> Result<Search<Vec<Option<u32>>>> {
        Ok(self
            .eck
            .find_all(eids.iter().map(|e| e.get()), known, granule)?
            .map(|found| {
                found
                    .into_iter()
                    .map(|i| i.and_then(|i| u32::try_from(i).ok()))
                    .collect()
            }))
    }
}

#[cfg(test)]
mod tests;
