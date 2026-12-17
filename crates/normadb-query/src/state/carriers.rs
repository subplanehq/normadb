//! Carrier vectors: vectors a later segment or write-ahead log entry holds
//! for passages of an earlier segment (`ids.added_vectors`), served in
//! queries before rehome compaction moves them into their home segment.
//!
//! Carrier vectors use the sidecar's SQ8 quantization parameters and dot
//! product, so their scores and tie-breaking equal the flat sidecar a
//! small segment gets after compaction. They are scored exactly (the
//! carrier set is bounded by compaction policy), even when the home
//! segment's own sidecar uses IVF probing; an IVF home after compaction
//! may skip the carrier's list, while before compaction it is always
//! scored.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use normadb_arith::vector::{dot_i8, quantize_sq8};
use normadb_canonical::{
    batch_to_vector_rows, FormatRegistry, PassageRow, ScanPredicate, TableKind, VectorRow,
};
use normadb_pack::DomainPack;
use normadb_types::{ErrorCode, NormaError, PassageOrd, Result, VersionId};
use roaring::RoaringBitmap;
use tokio::sync::OnceCell;

use super::commit::LoadedCommit;
use super::segment::LoadedSegment;

/// Per-space carrier overlays of a commit, loaded on first use.
pub(super) type CarrierCells = BTreeMap<String, OnceCell<Arc<CarrierSpace>>>;

/// The carrier cells of a pack's vector spaces.
#[must_use]
pub(super) fn empty_cells(pack: &DomainPack) -> CarrierCells {
    pack.definition()
        .vector_space
        .iter()
        .map(|s| (s.name.clone(), OnceCell::new()))
        .collect()
}

/// Carrier vectors of one space, grouped by the segment holding their
/// passages (its home segment index).
#[derive(Clone, Debug, Default)]
pub(crate) struct CarrierSpace {
    homes: BTreeMap<usize, CarrierVectors>,
}

impl CarrierSpace {
    /// The carrier vectors of home segment `seg`, if any.
    #[must_use]
    pub(crate) fn get(&self, seg: usize) -> Option<&CarrierVectors> {
        self.homes.get(&seg)
    }
}

/// Exact-scanned carrier vectors for one home segment.
#[derive(Clone, Debug, Default)]
pub(crate) struct CarrierVectors {
    points: Vec<(PassageOrd, Box<[i8]>)>,
}

impl CarrierVectors {
    /// Number of carrier vectors.
    #[must_use]
    pub(crate) fn point_count(&self) -> usize {
        self.points.len()
    }

    /// Scores every eligible carrier passage against `query_code` with the
    /// same SQ8 dot product a vector sidecar uses. Carrier vectors are
    /// always scored exactly (see the module documentation).
    #[must_use]
    pub(crate) fn hits(
        &self,
        query_code: &[i8],
        eligible: &RoaringBitmap,
    ) -> Vec<(PassageOrd, i32)> {
        let mut out = Vec::new();
        for (pord, code) in &self.points {
            if eligible.contains(pord.get()) {
                out.push((*pord, dot_i8(query_code, code)));
            }
        }
        out
    }
}

impl LoadedCommit {
    /// Loads the carrier vectors of `space` if any live segment carries
    /// vectors for passages of another segment.
    ///
    /// # Errors
    ///
    /// Store, verification and decoding errors, or `corrupt` when a carrier
    /// vector names a version no live segment holds or has the wrong
    /// dimension.
    pub(crate) async fn load_carriers(&self, space: &str) -> Result<()> {
        let Some(cell) = self.carrier_spaces.get(space) else {
            return Ok(());
        };
        cell.get_or_try_init(|| async { load_space(self, space).await.map(Arc::new) })
            .await
            .map(drop)
    }

    /// The loaded carrier vectors of `space`; `None` before
    /// [`Self::load_carriers`] or when the pack has no such space.
    #[must_use]
    pub(crate) fn carrier_vectors(&self, space: &str) -> Option<&CarrierSpace> {
        self.carrier_spaces
            .get(space)
            .and_then(OnceCell::get)
            .map(Arc::as_ref)
    }
}

async fn load_space(commit: &LoadedCommit, space: &str) -> Result<CarrierSpace> {
    let Some(def) = commit.pack.vector_space_by_name(space) else {
        return Ok(CarrierSpace::default());
    };
    let dim = usize::try_from(def.dim)
        .map_err(|_| NormaError::corrupt("vector dimension exceeds usize"))?;
    let clip = def.resolved_clip();
    let carriers: Vec<usize> = commit
        .segments
        .iter()
        .enumerate()
        .filter_map(|(i, s)| s.entry.ids.added_vectors.map(|_| i))
        .collect();
    if carriers.is_empty() {
        return Ok(CarrierSpace::default());
    }
    let mut home_of: BTreeMap<VersionId, Option<usize>> = BTreeMap::new();
    let mut collected: BTreeMap<usize, Vec<(VersionId, u32, Vec<i8>)>> = BTreeMap::new();
    for ci in carriers {
        let seg = &commit.segments[ci];
        let Some([lo, hi]) = seg.entry.ids.added_vectors else {
            continue;
        };
        let rows = carrier_codes(commit, seg, space, lo, hi, dim, clip).await?;
        for (version_id, seq, code) in rows {
            let home = match home_of.get(&version_id) {
                Some(h) => *h,
                None => {
                    let h = home_segment(commit, ci, version_id);
                    home_of.insert(version_id, h);
                    h
                }
            };
            let Some(home) = home else {
                return Err(NormaError::corrupt(format!(
                    "segment {} carries a vector for version {version_id} that no live segment holds",
                    seg.entry.id
                )));
            };
            collected
                .entry(home)
                .or_default()
                .push((version_id, seq, code));
        }
    }
    let mut homes = BTreeMap::new();
    for (home, rows) in collected {
        let home_seg = &commit.segments[home];
        let versions: BTreeSet<VersionId> = rows.iter().map(|(v, _, _)| *v).collect();
        let pords = load_passage_pords(commit, home, home_seg, &versions).await?;
        let mut points: Vec<(PassageOrd, Box<[i8]>)> = Vec::with_capacity(rows.len());
        for (vid, seq, code) in rows {
            if let Some(&pord) = pords.get(&(vid, seq)) {
                points.push((PassageOrd::new(pord), code.into_boxed_slice()));
            }
        }
        points.sort_unstable_by_key(|(pord, _)| *pord);
        if !points.is_empty() {
            homes.insert(home, CarrierVectors { points });
        }
    }
    Ok(CarrierSpace { homes })
}

#[must_use]
fn home_segment(commit: &LoadedCommit, carrier: usize, version: VersionId) -> Option<usize> {
    commit.segments.iter().enumerate().find_map(|(i, seg)| {
        if i == carrier {
            return None;
        }
        let [lo, hi] = seg.entry.ids.version?;
        if version.get() < lo || version.get() > hi {
            return None;
        }
        seg.rows.find_version_ord(version).map(|_| i)
    })
}

async fn carrier_codes(
    commit: &LoadedCommit,
    seg: &LoadedSegment,
    space: &str,
    lo: u64,
    hi: u64,
    dim: usize,
    clip: f32,
) -> Result<Vec<(VersionId, u32, Vec<i8>)>> {
    let raw: Vec<VectorRow> = if let Some(data) = &seg.memory {
        data.vectors.get(space).cloned().unwrap_or_default()
    } else {
        let table = TableKind::vectors(space.to_owned())?.name().into_owned();
        let Some((file, format)) = seg.canonical_file(&table) else {
            return Ok(Vec::new());
        };
        let bytes = commit.store.read_file(&file).await?;
        let predicate = ScanPredicate::new().range("version_id", Some(lo), Some(hi))?;
        off_worker("carrier vector decoding", move || {
            let fmt = FormatRegistry::default().get(&format)?;
            let batches = fmt.scan(&bytes, None, Some(&predicate))?;
            let mut out = Vec::new();
            for batch in &batches {
                out.extend(batch_to_vector_rows(batch)?);
            }
            Ok(out)
        })
        .await?
    };
    let rows = seg.rows.clone();
    let segment = seg.entry.id;
    off_worker("carrier vector quantization", move || {
        let mut out = Vec::with_capacity(raw.len());
        for r in raw {
            if rows.find_version_ord(r.version_id).is_some() {
                continue;
            }
            if r.vector.len() != dim {
                return Err(NormaError::corrupt(format!(
                    "segment {segment}: vector of version {} seq {} has {} dimensions; expected {dim}",
                    r.version_id,
                    r.seq,
                    r.vector.len()
                )));
            }
            let code = quantize_sq8(&r.vector, clip).map_err(|e| {
                NormaError::corrupt(format!(
                    "segment {segment}: vector of version {} seq {}: {}",
                    r.version_id,
                    r.seq,
                    e.message()
                ))
            })?;
            out.push((r.version_id, r.seq, code));
        }
        Ok(out)
    })
    .await
}

async fn off_worker<T: Send + 'static>(
    what: &str,
    f: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    match tokio::task::spawn_blocking(f).await {
        Ok(r) => r,
        Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
        Err(e) => Err(NormaError::new(
            ErrorCode::Unavailable,
            format!("{what} was cancelled: {e}"),
        )),
    }
}

async fn load_passage_pords(
    commit: &LoadedCommit,
    home: usize,
    seg: &LoadedSegment,
    versions: &BTreeSet<VersionId>,
) -> Result<BTreeMap<(VersionId, u32), u32>> {
    let mut wanted: Vec<(u32, VersionId)> = Vec::new();
    for &vid in versions {
        let Some(vord) = seg.rows.find_version_ord(vid) else {
            continue;
        };
        for pord in seg.rows.passage_range(vord) {
            wanted.push((pord, vid));
        }
    }
    if wanted.is_empty() {
        return Ok(BTreeMap::new());
    }
    wanted.sort_unstable_by_key(|(pord, _)| *pord);
    let positions: Vec<u64> = wanted.iter().map(|(pord, _)| u64::from(*pord)).collect();
    let rows: Vec<PassageRow> = commit.take_rows(home, "passages", &positions).await?;
    if rows.len() != wanted.len() {
        return Err(NormaError::corrupt(format!(
            "segment {}: asked for {} passages, read {}",
            seg.entry.id,
            wanted.len(),
            rows.len()
        )));
    }
    let mut out = BTreeMap::new();
    for ((pord, expected), row) in wanted.into_iter().zip(rows) {
        if row.version_id != expected {
            return Err(NormaError::corrupt(format!(
                "segment {}: passage ordinal {pord} belongs to version {}, not {expected}",
                seg.entry.id, row.version_id
            )));
        }
        out.insert((row.version_id, row.seq), pord);
    }
    Ok(out)
}
