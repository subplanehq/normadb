//! Kani bounded proofs and bounded exhaustive checks that the ACL label
//! checks of NormaDB match the rule of spec 01 §8.1. See `README.md`.

pub mod spec;

#[cfg(kani)]
mod types;
