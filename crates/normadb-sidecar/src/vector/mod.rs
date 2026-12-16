//! The vector sidecar (spec 04 §8, kind 6): one file per vector space.
//!
//! | Section | Content |
//! |---|---|
//! | `meta` | `dim: u32, n: u32, k: u32, clip: f32, metric: u8`, padded to 32 bytes |
//! | `pord` | `u32[n]`: `PassageOrd` of each slot, in storage order |
//! | `codes` | `i8[n × dim]`: quantized vectors, in storage order |
//! | `slot` | `u32[P]`: slot of each `PassageOrd`, `0xFFFFFFFF` if it has no vector |
//! | `cent` | `i8[k × dim]`: centroids (empty if `k = 0`) |
//! | `loff` | `u32[k+1]`: first slot of each list (empty if `k = 0`) |
//!
//! Flat mode (`k = 0`) is used when `n < 65,536`; otherwise the codes are
//! clustered by the integer IVF training of spec 04 §8.2. Scores are `i32`
//! dot products of SQ8 codes (spec 09 §5).

mod build;
mod head;
mod ivf;
mod reader;
mod stream;
mod types;

#[cfg(test)]
mod tests;

pub use build::{build_vector, build_vector_with_ivf_threshold};
pub use head::VectorSearchPlan;
pub use ivf::{ivf_k, ivf_sample_len, ivf_sample_position, train_ivf};
pub use reader::{LazyVectorSidecar, VectorSearchResult, VectorSidecar};
pub use stream::{build_vector_streaming, build_vector_streaming_with_ivf_threshold};
pub use types::{
    VectorCodeSource, VectorHit, VectorMetric, VectorSearchOptions, VectorSpaceParams,
    DEFAULT_EXACT_THRESHOLD, IVF_ITERATIONS, IVF_MAX_K, IVF_MIN_K, IVF_SAMPLE_MAX, IVF_THRESHOLD,
    NO_SLOT,
};
