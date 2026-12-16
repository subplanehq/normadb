//! The write path: segment building and atomic manifest commits.
//!
//! [`build`] turns staged batches into canonical delta segments and sidecars;
//! [`commit`] validates and applies them to the manifest log atomically,
//! enforcing kernel and domain-pack invariants.
//!
//! Layering: this crate may depend only on the workspace crates listed in its
//! `Cargo.toml`.

#[cfg(test)]
extern crate self as normadb_write;

pub mod build;
pub mod commit;
