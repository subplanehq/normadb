//! Reciprocal-rank fusion (spec 09 §7).

use normadb_types::{NormaError, Result};

use crate::int::checked_mul_i64;

/// `2^32 div (rrf_k + rank)`: the unweighted RRF contribution of 1-based
/// rank `rank`.
///
/// # Errors
///
/// [`NormaError::arithmetic`] if `rrf_k + rank = 0`.
#[inline]
pub fn rrf_unit(rrf_k: u32, rank: u32) -> Result<i64> {
    let denom = u64::from(rrf_k) + u64::from(rank);
    let Some(q) = (1u64 << 32).checked_div(denom) else {
        return Err(zero_denominator());
    };
    i64::try_from(q).map_err(|_| quotient_overflow())
}

#[cold]
#[inline(never)]
fn zero_denominator() -> NormaError {
    NormaError::arithmetic("rrf: rrf_k + rank is 0")
}

#[cold]
#[inline(never)]
fn quotient_overflow() -> NormaError {
    NormaError::arithmetic("rrf: quotient exceeds i64")
}

/// The RRF score of one channel: `weight × (2^32 div (rrf_k + rank))`,
/// failing on overflow.
///
/// # Errors
///
/// [`NormaError::arithmetic`] if `rrf_k + rank = 0` or the product
/// overflows `i64`.
#[inline]
pub fn rrf_channel_score(weight: i64, rrf_k: u32, rank: u32) -> Result<i64> {
    checked_mul_i64(weight, rrf_unit(rrf_k, rank)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spec_vectors() {
        for (rank, expected) in [
            (1, 70_409_299),
            (2, 69_273_666),
            (3, 68_174_084),
            (10, 61_356_675),
            (200, 16_519_104),
        ] {
            assert_eq!(rrf_unit(60, rank).unwrap(), expected, "rank {rank}");
            assert_eq!(rrf_channel_score(1, 60, rank).unwrap(), expected);
            assert_eq!(rrf_channel_score(3, 60, rank).unwrap(), 3 * expected);
            assert_eq!(rrf_channel_score(-2, 60, rank).unwrap(), -2 * expected);
        }
    }

    #[test]
    fn edges() {
        assert!(rrf_unit(0, 0).is_err());
        assert_eq!(rrf_unit(0, 1).unwrap(), 1 << 32);
        assert_eq!(rrf_unit(u32::MAX, u32::MAX).unwrap(), 0);
        assert!(rrf_channel_score(i64::MAX, 0, 1).is_err());
    }
}
