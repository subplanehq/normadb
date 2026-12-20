//! `MutationOutcome`: the synchronous result of an interactive write, with
//! handles from local refs to assigned IDs and state hashes.

use crate::changeset::{EdgeRef, VersionRef};
use crate::error::{NormaError, Result};
use normadb_protocol::{EdgeId, NodeId, VersionId};

/// A version written by a commit: its ID and new state hash, ready for a
/// follow-up `expect_state_hash`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VersionHandle {
    /// The permanent version ID.
    pub id: VersionId,
    /// Its state hash after the commit.
    pub state_hash: String,
}

/// An edge written by a commit: its ID and new state hash.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EdgeHandle {
    /// The permanent edge ID.
    pub id: EdgeId,
    /// Its state hash after the commit.
    pub state_hash: String,
}

/// The synchronous result of an interactive write (spec 08 §6.5). It
/// dereferences to the wire outcome (`tx`, `batch_id`, `assigned`, …).
#[derive(Clone, Debug, PartialEq)]
pub struct MutationOutcome(normadb_protocol::MutationOutcome);

impl std::ops::Deref for MutationOutcome {
    type Target = normadb_protocol::MutationOutcome;

    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl From<normadb_protocol::MutationOutcome> for MutationOutcome {
    fn from(o: normadb_protocol::MutationOutcome) -> Self {
        Self(o)
    }
}

impl MutationOutcome {
    /// The wire outcome.
    #[must_use]
    #[inline]
    pub fn into_inner(self) -> normadb_protocol::MutationOutcome {
        self.0
    }

    /// The ID and state hash of the version added under `r`.
    ///
    /// # Errors
    ///
    /// `invalid_request` when this commit assigned no ID or state hash to
    /// `r` (a ref of another change set).
    pub fn version(&self, r: &VersionRef) -> Result<VersionHandle> {
        let id = self
            .0
            .assigned
            .versions
            .get(r.as_str())
            .copied()
            .ok_or_else(|| unassigned("version", r.as_str()))?;
        Ok(VersionHandle {
            id,
            state_hash: self.version_state_hash(id)?,
        })
    }

    /// The ID and state hash of the edge added under `r`.
    ///
    /// # Errors
    ///
    /// As [`version`](Self::version).
    pub fn edge(&self, r: &EdgeRef) -> Result<EdgeHandle> {
        let id = self
            .0
            .assigned
            .edges
            .get(r.as_str())
            .copied()
            .ok_or_else(|| unassigned("edge", r.as_str()))?;
        let state_hash = self
            .0
            .state_hashes
            .edge(id)
            .ok_or_else(|| unassigned("edge", r.as_str()))?
            .to_owned();
        Ok(EdgeHandle { id, state_hash })
    }

    /// The new state hash of version `id`, written by this commit (a state
    /// update or retraction).
    ///
    /// # Errors
    ///
    /// `invalid_request` when this commit wrote no state for `id`.
    pub fn version_state_hash(&self, id: VersionId) -> Result<String> {
        self.0
            .state_hashes
            .version(id)
            .map(str::to_owned)
            .ok_or_else(|| unassigned("version", &id.to_string()))
    }

    /// The ID assigned to the new node `uri`.
    #[must_use]
    pub fn node(&self, uri: &str) -> Option<NodeId> {
        self.0.node(uri)
    }
}

#[cold]
#[inline(never)]
fn unassigned(what: &str, r: &str) -> NormaError {
    NormaError::invalid(format!("this commit wrote no {what} {r}"))
}
