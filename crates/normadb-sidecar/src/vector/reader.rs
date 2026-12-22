use bytes::Bytes;
use normadb_types::{PassageOrd, Result, VersionId};
use roaring::RoaringBitmap;

use crate::container::SidecarKind;
use crate::lazy::{FetchedRanges, NrmxSections, Section};
use crate::le::{corrupt, to_u64};

use super::head::{VectorHead, VectorSearchPlan};
use super::types::{VectorHit, VectorSearchOptions, VectorSpaceParams, SQ8_CODE_NEVER_WRITTEN};

/// A vector sidecar whose `codes` section may stay in the file
/// ([`crate::lazy`]): `meta`, `pord`, `slot`, `cent` and `loff` are
/// resident, and a search range-reads the codes of the slots it scores (the
/// eligible slots of the probed IVF lists, or of the exact scan).
///
/// A search is three calls: [`Self::plan`] decides which slots it scores,
/// [`Self::plan_fetch_ranges`] names the file ranges holding their codes,
/// and, once the caller has fetched them, [`Self::search_planned`] scores
/// over those bytes. One plan drives both the fetch and the scoring.
///
/// Opening validates the resident sections fully, but of a remote `codes`
/// only its length: a malformed code (the value -128) is detected when a
/// search scores it, and codes no search reads are never examined. That is
/// safe, as every byte a caller fetches has already been checked against
/// the file's manifest SHA-256 (through per-block digests), so a code that
/// is never read cannot affect any result.
#[derive(Clone, Debug)]
pub struct LazyVectorSidecar {
    pub(super) head: VectorHead,
    pub(super) codes: Section,
}

impl LazyVectorSidecar {
    /// A reader over a partially resident container. Every section but
    /// `codes` must be resident; `codes` may be.
    ///
    /// # Errors
    ///
    /// `corrupt` when the container is of another kind, a needed section
    /// is not resident, or any section fails validation.
    pub fn from_sections(s: &NrmxSections) -> Result<Self> {
        s.expect_kind(SidecarKind::Vector)?;
        let codes = s.section("codes")?;
        let resident_codes = match &codes {
            Section::Resident(b) => Some(&b[..]),
            Section::Remote { .. } => None,
        };
        let head = VectorHead::validate(
            &s.resident("meta")?,
            s.resident("pord")?,
            codes.len(),
            resident_codes,
            s.resident("slot")?,
            s.resident("cent")?,
            s.resident("loff")?,
        )?;
        Ok(Self { head, codes })
    }

    /// Opens and validates a whole file, every section resident.
    ///
    /// # Errors
    ///
    /// As [`NrmxSections::open`] and [`Self::from_sections`].
    pub fn open(bytes: impl Into<Bytes>) -> Result<Self> {
        Self::from_sections(&NrmxSections::open(bytes)?)
    }

    /// The space parameters stored in `meta`.
    #[must_use]
    #[inline]
    pub fn space(&self) -> VectorSpaceParams {
        self.head.space
    }

    /// `n`: passages with a vector.
    #[must_use]
    #[inline]
    pub fn len(&self) -> usize {
        self.head.n
    }

    /// True if no passage has a vector.
    #[must_use]
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.head.n == 0
    }

    /// `k`: the number of IVF lists (0 for flat).
    #[must_use]
    #[inline]
    pub fn list_count(&self) -> usize {
        self.head.k
    }

    /// `P`: passages in the segment.
    #[must_use]
    #[inline]
    pub fn passage_count(&self) -> usize {
        self.head.p
    }

    /// The bytes held in memory.
    #[must_use]
    pub fn resident_bytes(&self) -> u64 {
        let h = &self.head;
        [&h.pord, &h.slot, &h.cent, &h.loff]
            .iter()
            .map(|b| to_u64(b.len()))
            .sum::<u64>()
            + 32
            + self.codes.resident_len()
    }

    /// Plans one search (spec 04 §8.3) from resident sections only: an
    /// exact scan when the sidecar is flat, when asked, or when at most
    /// `options.exact_threshold` eligible passages have a vector; else the
    /// best `nprobe` IVF lists by centroid score. This is the CPU-heavy part
    /// of a search that needs no fetched byte.
    ///
    /// # Errors
    ///
    /// `invalid_request` when `query_code` does not have `dim` components.
    pub fn plan(
        &self,
        query_code: &[i8],
        eligible: &RoaringBitmap,
        candidate_count: usize,
        options: VectorSearchOptions,
    ) -> Result<VectorSearchPlan> {
        self.head.check_query(query_code)?;
        Ok(VectorSearchPlan {
            slots: self
                .head
                .plan(query_code, eligible, candidate_count, options),
            candidate_count,
        })
    }

    /// Cuts `plan` into consecutive plans scoring about `slots_per_part`
    /// slots each: an exact scan by passage range, an IVF probe by runs of
    /// lists. Searching every part with [`Self::search_planned`] scores
    /// exactly the slots of `plan`, part by part in its scoring order, and
    /// reads only bytes [`Self::plan_fetch_ranges`] named for `plan`; each
    /// part keeps its own best `candidate_count`, so the best of all the
    /// parts' hits are the hits of `plan`. The cut depends only on `plan`
    /// and `eligible`.
    #[must_use]
    pub fn split_plan(
        &self,
        plan: &VectorSearchPlan,
        eligible: &RoaringBitmap,
        slots_per_part: u64,
    ) -> Vec<VectorSearchPlan> {
        self.head
            .split(&plan.slots, eligible, slots_per_part)
            .into_iter()
            .map(|slots| VectorSearchPlan {
                slots,
                candidate_count: plan.candidate_count,
            })
            .collect()
    }

    /// The file ranges [`Self::search_planned`] reads for `plan`: the codes
    /// of every slot it scores, adjacent slots merged. Empty when `codes` is
    /// resident.
    ///
    /// # Errors
    ///
    /// `corrupt` when a slot's code lies outside `codes`.
    pub fn plan_fetch_ranges(
        &self,
        plan: &VectorSearchPlan,
        eligible: &RoaringBitmap,
    ) -> Result<Vec<std::ops::Range<u64>>> {
        if matches!(self.codes, Section::Resident(_)) {
            return Ok(Vec::new());
        }
        let mut out: Vec<std::ops::Range<u64>> = Vec::new();
        self.head.for_each_slot(&plan.slots, eligible, |slot| {
            if let Some(r) = self.codes.fetch_range(self.head.code_range(slot))? {
                match out.last_mut() {
                    Some(last) if last.end == r.start => last.end = r.end,
                    _ => out.push(r),
                }
            }
            Ok(())
        })?;
        Ok(out)
    }

    /// Runs a planned search: scores the slots of `plan`, reading a remote
    /// `codes` section from `fetched` (the ranges of
    /// [`Self::plan_fetch_ranges`], verified by the caller), and keeps the
    /// best `candidate_count` hits by `(score desc, version_id asc, seq
    /// asc)`. `passage_ids` maps a passage to its `(version_id, seq)`.
    /// `query_code` and `eligible` must be those the plan was made with.
    ///
    /// # Errors
    ///
    /// `invalid_request` when `query_code` does not have `dim` components;
    /// `corrupt` when a needed code was not fetched, or a scored code is
    /// outside the SQ8 range.
    pub fn search_planned(
        &self,
        plan: &VectorSearchPlan,
        query_code: &[i8],
        eligible: &RoaringBitmap,
        fetched: &FetchedRanges,
        passage_ids: impl Fn(PassageOrd) -> (VersionId, u32),
    ) -> Result<VectorSearchResult> {
        self.head.check_query(query_code)?;
        let remote = matches!(self.codes, Section::Remote { .. });
        self.head.search(
            &plan.slots,
            query_code,
            eligible,
            plan.candidate_count,
            passage_ids,
            |slot| {
                let code = self.codes.get(self.head.code_range(slot), fetched)?;
                if remote && code.contains(&SQ8_CODE_NEVER_WRITTEN) {
                    return Err(corrupt("vector code -128 is outside the SQ8 range"));
                }
                Ok(code)
            },
        )
    }
}

/// The result of [`LazyVectorSidecar::search_planned`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VectorSearchResult {
    /// The best hits, best first.
    pub hits: Vec<VectorHit>,
    /// IVF lists probed: 0 for a flat sidecar or an exact scan.
    pub lists_probed: u64,
}
