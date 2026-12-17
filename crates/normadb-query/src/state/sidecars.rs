use std::ops::Range;

use futures::{StreamExt, TryStreamExt};
use normadb_pack::model::Direction;
use normadb_sidecar::container::LEXICAL_KIND_VERSION;
use normadb_sidecar::{
    is_stale_sidecar, stale_error, FetchedRanges, LazyGraphSidecar, LazyLexicalSidecar,
    LazyVectorSidecar, NrmxSections, PagePlan, PageSet,
};
use normadb_types::{NormaError, Result};

use super::commit::LoadedCommit;
use super::load::{
    file_ref, index_file, open_paged, open_sections, FetchLimit, SEGMENT_LOAD_CONCURRENCY,
};
use super::segment::LoadedSegment;

impl LoadedCommit {
    async fn open_index(&self, seg: &LoadedSegment, name: &str) -> Result<NrmxSections> {
        let f = file_ref(index_file(&seg.entry, name)?);
        open_sections(&self.store, &f, false).await
    }

    /// The verified `eid` pages of segment `seg` that `plan` names.
    ///
    /// # Errors
    ///
    /// `corrupt` when a page cannot be read or fails verification, and
    /// store errors.
    pub async fn eid_pages(
        &self,
        seg: usize,
        plan: &PagePlan,
        limit: &FetchLimit,
    ) -> Result<PageSet> {
        let s = self.segment(seg)?;
        let ranges = s.rows.eid_fetch_ranges(plan)?;
        let fetched = self.fetch_ranges(seg, "rows", ranges, limit).await?;
        s.rows.load_eid_pages(plan, &fetched)
    }

    /// The verified `eck` pages of segment `seg` that `plan` names.
    ///
    /// # Errors
    ///
    /// `corrupt` when a page cannot be read or fails verification, and
    /// store errors.
    pub async fn eck_pages(
        &self,
        seg: usize,
        plan: &PagePlan,
        limit: &FetchLimit,
    ) -> Result<PageSet> {
        let s = self.segment(seg)?;
        let ranges = s.rows.eck_fetch_ranges(plan)?;
        let fetched = self.fetch_ranges(seg, "rows", ranges, limit).await?;
        s.rows.load_eck_pages(plan, &fetched)
    }

    /// The verified `ustr` pages of segment `seg` that `plan` names.
    ///
    /// # Errors
    ///
    /// `corrupt` when a page cannot be read or fails verification, and
    /// store errors.
    pub async fn uri_pages(
        &self,
        seg: usize,
        plan: &PagePlan,
        limit: &FetchLimit,
    ) -> Result<PageSet> {
        let s = self.segment(seg)?;
        let ranges = s.uri.fetch_ranges(plan)?;
        let fetched = self.fetch_ranges(seg, "uri", ranges, limit).await?;
        s.uri.load_pages(plan, &fetched)
    }

    /// The verified `dlen` pages of the lexical sidecar of `field` in
    /// segment `seg` that `plan` names (none when its `dlen` is resident).
    ///
    /// # Errors
    ///
    /// `corrupt` when the sidecar is not loaded or a page cannot be read or
    /// fails verification, and store errors.
    pub async fn dlen_pages(
        &self,
        seg: usize,
        field: &str,
        plan: &PagePlan,
        limit: &FetchLimit,
    ) -> Result<PageSet> {
        let lx = self
            .segment(seg)?
            .lexical_loaded(field)
            .ok_or_else(|| NormaError::corrupt("lexical sidecar not loaded"))?;
        let ranges = lx.dlen_fetch_ranges(plan)?;
        let fetched = self
            .fetch_ranges(seg, &format!("lexical.{field}"), ranges, limit)
            .await?;
        lx.load_dlen_pages(plan, &fetched)
    }

    /// Reads verified byte ranges of the heavy sidecar `name` (`graph.out`,
    /// `vector.<space>`, …) of segment `seg`, for a lazy reader: neighbouring
    /// ranges are coalesced, and every byte is checked against the file's
    /// SHA-256 through the cache
    /// ([`Verification::FullFile`](normadb_store::Verification::FullFile)) before it is
    /// returned. No ranges, no read (always the case for a segment built in
    /// memory, whose sidecars are resident). Every read waits for its
    /// permits from `limit`, the calling query's bound on concurrent reads.
    ///
    /// # Errors
    ///
    /// `corrupt` when the segment has no such sidecar or the bytes fail
    /// verification, `invalid_request` for a range outside the file, and
    /// store errors.
    pub async fn fetch_ranges(
        &self,
        seg: usize,
        name: &str,
        ranges: Vec<Range<u64>>,
        limit: &FetchLimit,
    ) -> Result<FetchedRanges> {
        if ranges.is_empty() {
            return Ok(FetchedRanges::new());
        }
        let s = self.segment(seg)?;
        let f = file_ref(index_file(&s.entry, name)?);
        super::load::fetch_ranges(&self.store, &f, ranges, limit).await
    }

    /// A graph sidecar of segment `seg`, read and decoded on first use.
    ///
    /// Concurrent first uses share one read: later callers wait for the
    /// first (`OnceCell::get_or_try_init`) instead of each reading and
    /// decoding the sidecar. A failed read leaves the cell empty, so a later
    /// call retries.
    ///
    /// # Errors
    ///
    /// Fails when `seg` is out of range or the sidecar cannot be read or
    /// decoded.
    pub async fn graph(&self, seg: usize, dir: Direction) -> Result<&LazyGraphSidecar> {
        let s = self.segment(seg)?;
        let (cell, name) = match dir {
            Direction::Out => (&s.heavy.graph_out, "graph.out"),
            Direction::In => (&s.heavy.graph_in, "graph.in"),
        };
        cell.get_or_try_init(|| async {
            LazyGraphSidecar::from_sections(&self.open_index(s, name).await?)
        })
        .await
    }

    /// Loads the graph sidecars of every segment in direction `dir`,
    /// at most `SEGMENT_LOAD_CONCURRENCY` reads at a time.
    ///
    /// # Errors
    ///
    /// Fails when a sidecar cannot be read or decoded.
    pub async fn ensure_graph(&self, dir: Direction) -> Result<()> {
        let mut loads = Vec::with_capacity(self.segments.len());
        for i in 0..self.segments.len() {
            loads.push(async move { self.graph(i, dir).await.map(drop) });
        }
        futures::stream::iter(loads)
            .buffer_unordered(SEGMENT_LOAD_CONCURRENCY)
            .try_collect::<Vec<()>>()
            .await?;
        Ok(())
    }

    /// The vector sidecar of `space` in segment `seg`, read on first use;
    /// `None` when the pack has no such space or the segment predates an
    /// online pack addition of the space and has no sidecar for it.
    ///
    /// # Errors
    ///
    /// Fails when `seg` is out of range or the sidecar cannot be read or
    /// decoded.
    pub async fn vector(&self, seg: usize, space: &str) -> Result<Option<&LazyVectorSidecar>> {
        let s = self.segment(seg)?;
        let Some(cell) = s.heavy.vectors.get(space) else {
            return Ok(None);
        };
        if let Some(v) = cell.get() {
            return Ok(Some(v));
        }
        let name = format!("vector.{space}");
        if !s.entry.index.iter().any(|f| f.name == name) {
            return Ok(None);
        }
        cell.get_or_try_init(|| async {
            LazyVectorSidecar::from_sections(&self.open_index(s, &name).await?)
        })
        .await
        .map(Some)
    }

    /// The lexical sidecar of `field` in segment `seg`, read on first use;
    /// `None` when the pack has no such field.
    ///
    /// # Errors
    ///
    /// Fails when `seg` is out of range or the sidecar cannot be read or
    /// decoded.
    pub async fn lexical(&self, seg: usize, field: &str) -> Result<Option<&LazyLexicalSidecar>> {
        let s = self.segment(seg)?;
        let Some(cell) = s.heavy.lexical.get(field) else {
            return Ok(None);
        };
        cell.get_or_try_init(|| async {
            let f = file_ref(index_file(&s.entry, &format!("lexical.{field}"))?);
            let page = f.size > self.store.cache().config().small_file_limit;
            let opened = async {
                let sections = open_sections(&self.store, &f, page).await?;
                open_paged(&self.store, &f, LazyLexicalSidecar::opener(&sections)?).await
            }
            .await;
            opened.map_err(|e| {
                if is_stale_sidecar(&e) {
                    stale_lexical_error(s.entry.id)
                } else {
                    e
                }
            })
        })
        .await
        .map(Some)
    }

    pub(super) fn segment(&self, seg: usize) -> Result<&LoadedSegment> {
        self.segments
            .get(seg)
            .map(AsRef::as_ref)
            .ok_or_else(|| NormaError::corrupt("segment index out of range"))
    }
}

#[cold]
#[inline(never)]
fn stale_lexical_error(segment: normadb_types::SegmentId) -> NormaError {
    stale_error(format!(
        "lexical index of segment {segment} is being rebuilt to kind version {LEXICAL_KIND_VERSION}"
    ))
}
