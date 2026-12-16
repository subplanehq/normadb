//! Resolution sets and the pack's supersession rule (spec 01 §5.6), shared
//! by [`crate::build::snapshot::DatabaseSnapshot`] and
//! [`crate::build::segment::SidecarBuildContext`].
//!
//! For one version key `(node_id, variant)` of a node kind with
//! `supersession = true`, the **resolution set** is every version whose
//! latest state is `verified` and whose creating batch is not withdrawn
//! (`verified && !withdrawn`). Erased versions stay in the set: erasure
//! never brings a predecessor back. Shadow records are derived from the set
//! with [`normadb_types::compute_shadows`].

use std::collections::BTreeSet;

use normadb_canonical::{VersionRow, VersionStateRow};
use normadb_pack::DomainPack;
use normadb_types::{Lifecycle, ResolutionMember};

/// Which node kinds use supersession (spec 05 §3).
///
/// Stores the kinds declared with `supersession = false`; every other kind,
/// including one the pack does not declare, uses supersession (the pack
/// default). [`SupersessionPolicy::default`] exempts no kind.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SupersessionPolicy {
    exempt: BTreeSet<String>,
}

impl SupersessionPolicy {
    /// Every kind uses supersession.
    #[must_use]
    pub fn all() -> Self {
        Self::default()
    }

    /// The rule of `pack`: kinds with `supersession = false` are exempt.
    #[must_use]
    pub fn from_pack(pack: &DomainPack) -> Self {
        Self {
            exempt: pack
                .definition()
                .node_kind
                .iter()
                .filter(|k| !k.supersession)
                .map(|k| k.name.clone())
                .collect(),
        }
    }

    /// Exempts the given kinds and no other.
    #[must_use]
    pub fn exempting(kinds: impl IntoIterator<Item = impl Into<String>>) -> Self {
        Self {
            exempt: kinds.into_iter().map(Into::into).collect(),
        }
    }

    /// Whether versions of `node_kind` have resolution sets.
    #[inline]
    #[must_use]
    pub fn applies(&self, node_kind: &str) -> bool {
        !self.exempt.contains(node_kind)
    }

    /// The exempt kinds, sorted.
    pub fn exempt_kinds(&self) -> impl Iterator<Item = &str> + '_ {
        self.exempt.iter().map(String::as_str)
    }
}

/// Whether a version with this latest state, created by a batch for which
/// `withdrawn` holds, belongs to its key's resolution set (when the kind
/// uses supersession). Erasure is deliberately not an input.
#[inline]
#[must_use]
pub fn is_resolution_member(state: &VersionStateRow, created_batch_withdrawn: bool) -> bool {
    state.lifecycle == Lifecycle::Verified && !created_batch_withdrawn
}

/// The [`ResolutionMember`] of a version: its latest validity and assertion
/// day, and its immutable `void` flag.
#[inline]
#[must_use]
pub fn resolution_member(row: &VersionRow, state: &VersionStateRow) -> ResolutionMember {
    ResolutionMember {
        version_id: row.version_id,
        valid_from: state.valid_from,
        valid_to: state.valid_to,
        asserted_at: state.asserted_at,
        void: row.void,
    }
}
