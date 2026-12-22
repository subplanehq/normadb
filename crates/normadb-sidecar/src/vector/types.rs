use normadb_arith::vector::quantize_sq8;
use normadb_types::{PassageOrd, Result, VersionId};

use crate::le::{corrupt, invalid, ux};

/// `n` from which IVF is used (spec 04 §8).
pub(crate) const IVF_THRESHOLD: usize = 65_536;
/// Largest IVF training sample.
pub(crate) const IVF_SAMPLE_MAX: usize = 262_144;
/// IVF training iterations.
pub(crate) const IVF_ITERATIONS: usize = 10;
/// Smallest number of IVF lists.
pub(crate) const IVF_MIN_K: usize = 64;
/// Largest number of IVF lists.
pub(crate) const IVF_MAX_K: usize = 65_536;
/// Vectors per parallel work item in IVF training and assignment.
pub(super) const IVF_PAR_CHUNK: usize = 256;
pub(super) const SQ8_CODE_NEVER_WRITTEN: u8 = 0x80;
/// Default `exact_threshold` (spec 04 §8.3).
pub(crate) const DEFAULT_EXACT_THRESHOLD: usize = 8_192;
/// `slot` value of a passage with no vector.
pub(crate) const NO_SLOT: u32 = u32::MAX;

/// The metric of a vector space.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum VectorMetric {
    /// Cosine (unit-norm vectors).
    Cosine = 0,
    /// Dot product.
    Dot = 1,
}

impl VectorMetric {
    pub(super) fn from_code(c: u8) -> Result<Self> {
        match c {
            0 => Ok(Self::Cosine),
            1 => Ok(Self::Dot),
            _ => Err(corrupt(format!("unknown vector metric {c}"))),
        }
    }
}

/// The parameters of a vector space.
#[derive(Copy, Clone, Debug, PartialEq)]
pub struct VectorSpaceParams {
    /// Dimensions.
    pub dim: u32,
    /// The quantization clip.
    pub clip: f32,
    /// The metric.
    pub metric: VectorMetric,
}

impl VectorSpaceParams {
    /// Quantizes a canonical vector for this space (spec 04 §8.1).
    ///
    /// # Errors
    ///
    /// `invalid_request` when `v` does not have `dim` components, or as `quantize_sq8`.
    pub fn quantize(&self, v: &[f32]) -> Result<Vec<i8>> {
        if v.len() != ux(self.dim) {
            return Err(invalid("vector length does not match the space"));
        }
        quantize_sq8(v, self.clip)
    }
}

/// SQ8 codes in strictly ascending `PassageOrd` order that can be scanned
/// more than once with the same result: the input of
/// [`build_vector_streaming`](crate::vector::build_vector_streaming).
pub trait VectorCodeSource {
    /// The number of codes one scan yields.
    fn len(&self) -> usize;

    /// Whether a scan yields no code.
    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Calls `visit` on every code, in strictly ascending `PassageOrd`
    /// order.
    ///
    /// # Errors
    ///
    /// The first error of `visit` or of producing a code.
    fn scan(&self, visit: &mut dyn FnMut(PassageOrd, &[i8]) -> Result<()>) -> Result<()>;
}

impl VectorCodeSource for [(PassageOrd, Vec<i8>)] {
    fn len(&self) -> usize {
        <[(PassageOrd, Vec<i8>)]>::len(self)
    }

    fn scan(&self, visit: &mut dyn FnMut(PassageOrd, &[i8]) -> Result<()>) -> Result<()> {
        for (p, code) in self {
            visit(*p, code.as_slice())?;
        }
        Ok(())
    }
}

/// One search result.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct VectorHit {
    /// The passage.
    pub passage: PassageOrd,
    /// The passage's version.
    pub version_id: VersionId,
    /// The passage's `seq` within its version.
    pub seq: u32,
    /// The `i32` dot product.
    pub score: i32,
}

/// Options of a one-segment search (spec 04 §8.3).
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct VectorSearchOptions {
    /// `vector_mode = "exact"`: always score every eligible passage.
    pub exact_mode: bool,
    /// Score exactly when at most this many eligible passages have a vector.
    pub exact_threshold: usize,
    /// Lists to probe; `None` for `clamp(k div 16, 8, 256)`.
    pub nprobe: Option<usize>,
}

impl Default for VectorSearchOptions {
    fn default() -> Self {
        Self {
            exact_mode: false,
            exact_threshold: DEFAULT_EXACT_THRESHOLD,
            nprobe: None,
        }
    }
}
