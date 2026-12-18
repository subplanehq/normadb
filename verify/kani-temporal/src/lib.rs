//! Kani bounded proofs that NormaDB's supersession and visibility functions
//! match their reference definitions. See `README.md`.

pub mod spec;

#[cfg(kani)]
mod arb;
#[cfg(kani)]
mod shadows;
#[cfg(kani)]
mod visibility;
#[cfg(kani)]
mod time;
