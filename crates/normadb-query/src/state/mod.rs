//! A loaded commit: one adopted manifest with its sidecars, ACL sets and
//! redirect table, plus point reads of canonical rows and text
//! (spec 02 §8 "Point reads", spec 04 §3–§11).

mod carriers;
mod commit;
mod load;
mod mentions;
mod overlay;
mod reads;
mod removals;
mod resolve;
mod row_cache;
mod segment;
mod sidecars;
mod stamps;

#[cfg(test)]
mod tests;

#[cfg(test)]
mod paged_tests;

pub(crate) use commit::NodeAttrs;
pub use commit::{LoadedCommit, PriorPack};
pub use load::{FetchLimit, QUERY_RANGE_FETCH_CONCURRENCY};
pub use mentions::{MentionGate, MentionIndex};
pub use reads::SpanRead;
pub(crate) use removals::Removals;
pub use resolve::{EffectivePatch, RedirectTable, StateBitmaps};
pub use row_cache::{RowCache, ROW_CACHE_BYTES};
pub use segment::{LoadedSegment, SegmentKey};

pub(crate) use carriers::CarrierVectors;
pub(crate) use mentions::{CatalogMention, MentionHead};
pub(crate) use segment::EdgeHead;
pub(crate) use stamps::{CommitStamps, Created};
