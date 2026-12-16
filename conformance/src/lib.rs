//! The `NormaDB` conformance suite: golden databases, queries and vectors.
//!
//! Runs the reference vectors under `conformance/` against the workspace
//! crates. Every check here is a normative statement from `spec/`; the six
//! parts of spec 09 §9 map onto this crate as follows:
//!
//! | Part | Where |
//! |---|---|
//! | 1. Golden databases | [`golden`], [`sidecars`], `vectors/golden_hashes.json`, `tests/golden.rs` |
//! | 2. Golden queries | [`queries`], `vectors/golden_queries.json`, `tests/queries.rs`; `vectors/golden_scans.json`, `tests/scans.rs` |
//! | 3. Analyzer vectors | `vectors/analyzers.json`, `tests/analyzers.rs` |
//! | 4. Arithmetic vectors | `vectors/arithmetic.json`, `tests/arithmetic.rs` |
//! | 5. Commit scenarios | `tests/commits.rs` |
//! | 6. Property tests | [`oracle`], `tests/oracle.rs` |
//!
//! The validation gates of spec 10 §4 that can be asserted in-process are in
//! `tests/gates.rs`.
//!
//! Layering: this crate may depend only on the `NormaDB` crates listed in its
//! `Cargo.toml`; see `ARCHITECTURE.md` for the repository layout.

pub mod golden;
pub use normadb_oracle as oracle;
pub mod queries;
pub mod sidecars;
pub mod vectors;

/// The version of this crate, as set in the workspace manifest.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// Compile-time proof that the suite's shared types can cross threads
/// (`api-types-send`): the oracle and query fixtures are used from
/// multi-threaded test runtimes and `rayon` pools.
const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<oracle::CanonicalOracle>();
    assert_send_sync::<oracle::SegmentTables>();
    assert_send_sync::<oracle::OracleContext>();
    assert_send_sync::<oracle::OracleEdge>();
    assert_send_sync::<oracle::OracleScan>();
    assert_send_sync::<oracle::OracleScanRow>();
    assert_send_sync::<golden::GoldenBatch>();
    assert_send_sync::<golden::GoldenKind>();
    assert_send_sync::<golden::GoldenDb>();
    assert_send_sync::<queries::GoldenQuery>();
};

#[cfg(test)]
mod tests {
    use normadb_types::Day;

    use crate::golden::{golden_today, GOLDEN_TODAY};

    #[test]
    fn golden_day_matches_golden_today_string() {
        assert_eq!(Day::parse_iso(GOLDEN_TODAY).ok(), Some(golden_today()));
    }

    #[test]
    fn golden_batch_ids_are_canonical_ulids() {
        for kind in crate::golden::GoldenKind::ALL {
            for n in [0, 1, 42, u32::MAX] {
                assert!(
                    crate::golden::batch_id(kind, n).is_ok(),
                    "{kind:?} batch {n}"
                );
            }
        }
    }

    #[test]
    fn golden_db_ids_parse() {
        for kind in crate::golden::GoldenKind::ALL {
            assert!(kind.db_id().is_ok(), "{kind:?}");
        }
    }
}
