use bytes::Bytes;
use normadb_arith::vector::bytes_as_i8;
use normadb_types::{PassageOrd, Result, VersionId};
use roaring::RoaringBitmap;

use crate::container::{NrmxReader, SidecarKind};
use crate::lazy::{FetchedRanges, NrmxSections, Section};
use crate::le::{corrupt, to_u64};

use super::head::{VectorHead, VectorSearchPlan};
use super::types::{VectorHit, VectorSearchOptions, VectorSpaceParams, SQ8_CODE_NEVER_WRITTEN};

/// A validated vector sidecar.
#[derive(Clone, Debug)]
pub struct VectorSidecar {
    head: VectorHead,
    codes: Bytes,
}

fn as_i8(b: &[u8]) -> Vec<i8> {
    bytes_as_i8(b).to_vec()
}

impl VectorSidecar {
    /// Opens and validates a whole file.
    ///
    /// # Errors
    ///
    /// `corrupt` when `bytes` is not a valid container of this kind or any section fails validation.
    pub fn open(bytes: impl Into<Bytes>) -> Result<Self> {
        Self::from_reader(&NrmxReader::open(bytes)?)
    }

    /// Validates the sections of an opened container.
    ///
    /// # Errors
    ///
    /// `corrupt` when the container is of another kind or any section fails validation.
    pub fn from_reader(reader: &NrmxReader) -> Result<Self> {
        reader.expect_kind(SidecarKind::Vector)?;
        let meta = reader.section("meta")?;
        let codes = reader.section("codes")?;
        let head = VectorHead::validate(
            &meta,
            reader.section("pord")?,
            codes.len(),
            Some(&codes),
            reader.section("slot")?,
            reader.section("cent")?,
            reader.section("loff")?,
        )?;
        Ok(Self { head, codes })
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

    /// The stored code bytes of a slot, in place (`slot < n`, validated by
    /// every caller; `get` keeps a logic error from panicking).
    #[inline]
    fn code_bytes(&self, slot: usize) -> &[u8] {
        self.codes
            .get(self.head.code_range(slot))
            .unwrap_or_default()
    }

    fn code_at(&self, slot: usize) -> Vec<i8> {
        as_i8(self.code_bytes(slot))
    }

    /// The slot of a passage, if it has a vector.
    #[must_use]
    pub fn slot_of(&self, p: PassageOrd) -> Option<usize> {
        self.head.slot_of(p)
    }

    /// The code of a passage, if it has a vector.
    #[must_use]
    #[inline]
    pub fn code(&self, p: PassageOrd) -> Option<Vec<i8>> {
        self.slot_of(p).map(|s| self.code_at(s))
    }

    /// The passage of a slot.
    #[must_use]
    #[inline]
    pub fn passage_at(&self, slot: usize) -> Option<PassageOrd> {
        self.head.passage_at(slot)
    }

    /// The centroid codes (empty when flat).
    #[must_use]
    #[inline]
    pub fn centroids(&self) -> Vec<i8> {
        as_i8(&self.head.cent)
    }

    /// The slots of list `j`.
    #[must_use]
    #[inline]
    pub fn list_slots(&self, j: usize) -> std::ops::Range<usize> {
        self.head.list_slots(j)
    }

    /// Searches one segment (spec 04 §8.3) and returns the best
    /// `candidate_count` eligible passages by `(score desc, version_id asc,
    /// seq asc)`. `passage_ids` maps a passage to its `(version_id, seq)`.
    ///
    /// [`Self::search_with_stats`] without the statistics.
    ///
    /// # Errors
    ///
    /// `invalid_request` when `query_code` does not have `dim` components.
    pub fn search(
        &self,
        query_code: &[i8],
        eligible: &RoaringBitmap,
        candidate_count: usize,
        options: VectorSearchOptions,
        passage_ids: impl Fn(PassageOrd) -> (VersionId, u32),
    ) -> Result<Vec<VectorHit>> {
        let res =
            self.search_with_stats(query_code, eligible, candidate_count, options, passage_ids)?;
        Ok(res.hits)
    }

    /// [`Self::search`], also reporting how many IVF lists were probed: 0
    /// for a flat sidecar or an exact scan, else the effective `nprobe`.
    ///
    /// # Errors
    ///
    /// `invalid_request` when `query_code` does not have `dim` components.
    pub fn search_with_stats(
        &self,
        query_code: &[i8],
        eligible: &RoaringBitmap,
        candidate_count: usize,
        options: VectorSearchOptions,
        passage_ids: impl Fn(PassageOrd) -> (VersionId, u32),
    ) -> Result<VectorSearchResult> {
        self.head.check_query(query_code)?;
        let plan = self
            .head
            .plan(query_code, eligible, candidate_count, options);
        self.head.search(
            &plan,
            query_code,
            eligible,
            candidate_count,
            passage_ids,
            |slot| Ok(self.code_bytes(slot)),
        )
    }
}

/// A vector sidecar whose `codes` section may stay in the file
/// ([`crate::lazy`]): `meta`, `pord`, `slot`, `cent` and `loff` are
/// resident, and a search range-reads the codes of the slots it scores (the
/// eligible slots of the probed IVF lists, or of the exact scan).
///
/// A search is three calls: [`Self::plan`] decides which slots it scores,
/// [`Self::plan_fetch_ranges`] names the file ranges holding their codes,
/// and, once the caller has fetched them, [`Self::search_planned`] scores
/// over those bytes. One plan drives both the fetch and the scoring, and
/// the scoring is [`VectorSidecar`]'s, so results are identical to a
/// whole-file search. [`Self::search_fetch_ranges`] and
/// [`Self::search_with_stats`] do the same, each making its own plan.
///
/// Opening validates the resident sections fully, but of a remote `codes`
/// only its length: a malformed code (the value -128) is detected when a
/// search scores it, and codes no search reads are never examined. That is
/// safe, as every byte a caller fetches has already been checked against
/// the file's manifest SHA-256 (through per-block digests), so a code that
/// is never read cannot affect any result.
#[derive(Clone, Debug)]
pub struct LazyVectorSidecar {
    head: VectorHead,
    codes: Section,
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
    /// As [`VectorSidecar::open`].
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
    /// best `candidate_count` hits as [`VectorSidecar::search`] does.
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

    /// The file ranges [`Self::search_with_stats`] reads for the same
    /// arguments ([`Self::plan`], then [`Self::plan_fetch_ranges`]). Empty
    /// when `codes` is resident, or when the arguments are invalid (the
    /// search reports the error).
    ///
    /// # Errors
    ///
    /// `corrupt` when a slot's code lies outside `codes`.
    pub fn search_fetch_ranges(
        &self,
        query_code: &[i8],
        eligible: &RoaringBitmap,
        candidate_count: usize,
        options: VectorSearchOptions,
    ) -> Result<Vec<std::ops::Range<u64>>> {
        if matches!(self.codes, Section::Resident(_)) {
            return Ok(Vec::new());
        }
        let Ok(plan) = self.plan(query_code, eligible, candidate_count, options) else {
            return Ok(Vec::new());
        };
        self.plan_fetch_ranges(&plan, eligible)
    }

    /// [`VectorSidecar::search_with_stats`], reading the codes of a remote
    /// `codes` section from `fetched` (the ranges of
    /// [`Self::search_fetch_ranges`], verified by the caller):
    /// [`Self::plan`], then [`Self::search_planned`].
    ///
    /// # Errors
    ///
    /// `invalid_request` when `query_code` does not have `dim` components;
    /// `corrupt` when a needed code was not fetched, or a scored code is
    /// outside the SQ8 range.
    pub fn search_with_stats(
        &self,
        query_code: &[i8],
        eligible: &RoaringBitmap,
        candidate_count: usize,
        options: VectorSearchOptions,
        fetched: &FetchedRanges,
        passage_ids: impl Fn(PassageOrd) -> (VersionId, u32),
    ) -> Result<VectorSearchResult> {
        let plan = self.plan(query_code, eligible, candidate_count, options)?;
        self.search_planned(&plan, query_code, eligible, fetched, passage_ids)
    }
}

/// The result of [`VectorSidecar::search_with_stats`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VectorSearchResult {
    /// The best hits, as [`VectorSidecar::search`] returns them.
    pub hits: Vec<VectorHit>,
    /// IVF lists probed: 0 for a flat sidecar or an exact scan.
    pub lists_probed: u64,
}
