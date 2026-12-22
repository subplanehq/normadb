//! Domain Pack parser, validator and canonical hash.
//!
//! Parses a pack's TOML, validates it against the pack schema (spec 05) and
//! computes the canonical pack hash that pins a database to a pack version.
//!
//! Layering: this crate may depend only on the NormaDB crates listed in its
//! `Cargo.toml`; see `ARCHITECTURE.md` for the repository layout.
//!
//! Modules:
//!
//! * [`analyzers`]: the frozen built-in tokenizers, filters and atomic patterns;
//! * [`model`]: the serde model of the TOML document;
//! * [`hash`]: the canonical pack hash (spec 05 §1);
//! * [`compiled`]: [`DomainPack`], whose parser reports every violation of
//!   the semantic rules (§12), lookup maps and graph priority (§5);
//! * [`evolution`]: classification of pack changes (§11).
//!
//! ```
//! let text = include_str!("../../../packs/legal.pack.toml");
//! let pack = normadb_pack::DomainPack::parse(text).unwrap();
//! assert_eq!(pack.id(), "legal");
//! assert_eq!(pack.edge_kind_by_name("overrules").unwrap().id, 12);
//! ```

pub mod analyzers;
pub mod compiled;
pub mod evolution;
pub mod hash;
pub mod model;
mod review_rules;
mod schema;
mod validate;

pub use compiled::{DomainPack, GraphPriorityInput, GraphPriorityKey};
pub use evolution::{classify_pack_change, AffectedSidecars, PackChangeResult};
pub use hash::pack_hash;
pub use model::PackDefinition;

/// The version of this crate, as set in the workspace manifest.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");
