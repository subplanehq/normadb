//! ID reservations and the IDs assigned to a batch (spec 03 §6, §6.1; spec
//! 08 §6.1).
//!
//! The committer hands a builder contiguous half-open ranges of every ID
//! space. The builder assigns IDs from them in the order rows appear in the
//! batch, so the same batch with the same reservation always gets the same
//! IDs.

use std::collections::BTreeMap;

use normadb_store::NextIds;
use normadb_types::{
    AclSetId, EdgeId, ErrorCode, MentionId, NodeId, NormaError, Result, ReviewId, SegmentId,
    VersionId,
};
use serde::{Deserialize, Serialize};

/// A half-open range `[start, end)` of raw IDs.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IdRange {
    /// First ID of the range.
    pub start: u64,
    /// One past the last ID of the range.
    pub end: u64,
}

impl IdRange {
    /// `[start, start + len)`.
    ///
    /// # Errors
    ///
    /// `invalid_request` if the end overflows `u64` or a non-empty range
    /// starts at 0.
    pub fn new(start: u64, len: u64) -> Result<Self> {
        let end = start
            .checked_add(len)
            .ok_or_else(|| NormaError::invalid_request("ID range overflows u64"))?;
        if start == 0 && len > 0 {
            return Err(NormaError::invalid_request("ID ranges start at 1"));
        }
        Ok(Self { start, end })
    }

    /// The number of IDs in the range.
    #[inline]
    #[must_use]
    pub const fn len(&self) -> u64 {
        self.end.saturating_sub(self.start)
    }

    /// Whether the range is empty.
    #[inline]
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Whether `id` is in the range.
    #[inline]
    #[must_use]
    pub const fn contains(&self, id: u64) -> bool {
        self.start <= id && id < self.end
    }
}

/// Contiguous ranges of every ID space reserved for one build.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IdReservation {
    /// `NodeId`s.
    pub node_id: IdRange,
    /// `VersionId`s.
    pub version_id: IdRange,
    /// `EdgeId`s.
    pub edge_id: IdRange,
    /// `MentionId`s.
    pub mention_id: IdRange,
    /// `ReviewId`s.
    pub review_id: IdRange,
    /// `AclSetId`s.
    pub acl_set_id: IdRange,
    /// `SegmentId`s.
    pub segment_id: IdRange,
}

/// How many IDs of each space a batch may need, at most.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReservationRequest {
    /// Nodes.
    pub node_id: u64,
    /// Versions.
    pub version_id: u64,
    /// Edges.
    pub edge_id: u64,
    /// Mentions.
    pub mention_id: u64,
    /// Reviews.
    pub review_id: u64,
    /// ACL sets.
    pub acl_set_id: u64,
    /// Segments.
    pub segment_id: u64,
}

impl IdReservation {
    /// Reserves `request` starting at the high-water marks `next`, and
    /// returns the reservation with the raised marks a committer makes
    /// durable before handing it out (spec 03 §6.1).
    ///
    /// # Errors
    ///
    /// `invalid_request` if a range overflows, or the node or ACL set mark
    /// would exceed `u32`.
    pub fn from_next(next: &NextIds, request: &ReservationRequest) -> Result<(Self, NextIds)> {
        let r = Self {
            node_id: IdRange::new(u64::from(next.node_id), request.node_id)?,
            version_id: IdRange::new(next.version_id, request.version_id)?,
            edge_id: IdRange::new(next.edge_id, request.edge_id)?,
            mention_id: IdRange::new(next.mention_id, request.mention_id)?,
            review_id: IdRange::new(next.review_id, request.review_id)?,
            acl_set_id: IdRange::new(u64::from(next.acl_set_id), request.acl_set_id)?,
            segment_id: IdRange::new(next.segment_id, request.segment_id)?,
        };
        let u32_mark = |r: &IdRange, what: &str| {
            u32::try_from(r.end)
                .map_err(|_| NormaError::invalid_request(format!("{what} reservation exceeds u32")))
        };
        let raised = NextIds {
            node_id: u32_mark(&r.node_id, "node_id")?,
            version_id: r.version_id.end,
            edge_id: r.edge_id.end,
            mention_id: r.mention_id.end,
            review_id: r.review_id.end,
            acl_set_id: u32_mark(&r.acl_set_id, "acl_set_id")?,
            segment_id: r.segment_id.end,
        };
        Ok((r, raised))
    }
}

/// Assigns IDs from a reservation, in call order.
#[derive(Clone, Debug)]
pub struct IdAllocator {
    reservation: IdReservation,
    used: IdReservation,
}

fn exhausted(what: &str) -> NormaError {
    NormaError::new(
        ErrorCode::Conflict,
        format!("the {what} reservation is exhausted; reserve a larger range and rebuild"),
    )
}

fn take(range: &IdRange, used: &mut IdRange, what: &str) -> Result<u64> {
    if used.start == 0 {
        used.start = range.start;
        used.end = range.start;
    }
    if used.end >= range.end {
        return Err(exhausted(what));
    }
    let id = used.end;
    used.end = id.saturating_add(1);
    Ok(id)
}

impl IdAllocator {
    /// An allocator over `reservation`.
    #[must_use]
    pub fn new(reservation: IdReservation) -> Self {
        Self {
            reservation,
            used: IdReservation::default(),
        }
    }

    /// The next node ID.
    ///
    /// # Errors
    ///
    /// `conflict` once the reservation's range is exhausted.
    pub fn node(&mut self) -> Result<NodeId> {
        let id = take(&self.reservation.node_id, &mut self.used.node_id, "node_id")?;
        u32::try_from(id)
            .ok()
            .and_then(NodeId::new)
            .ok_or_else(|| exhausted("node_id"))
    }

    /// The next version ID.
    ///
    /// # Errors
    ///
    /// `conflict` once the reservation's range is exhausted.
    pub fn version(&mut self) -> Result<VersionId> {
        let id = take(
            &self.reservation.version_id,
            &mut self.used.version_id,
            "version_id",
        )?;
        VersionId::new(id).ok_or_else(|| exhausted("version_id"))
    }

    /// The next edge ID.
    ///
    /// # Errors
    ///
    /// `conflict` once the reservation's range is exhausted.
    pub fn edge(&mut self) -> Result<EdgeId> {
        let id = take(&self.reservation.edge_id, &mut self.used.edge_id, "edge_id")?;
        EdgeId::new(id).ok_or_else(|| exhausted("edge_id"))
    }

    /// The next mention ID.
    ///
    /// # Errors
    ///
    /// `conflict` once the reservation's range is exhausted.
    pub fn mention(&mut self) -> Result<MentionId> {
        let id = take(
            &self.reservation.mention_id,
            &mut self.used.mention_id,
            "mention_id",
        )?;
        MentionId::new(id).ok_or_else(|| exhausted("mention_id"))
    }

    /// The next review ID.
    ///
    /// # Errors
    ///
    /// `conflict` once the reservation's range is exhausted.
    pub fn review(&mut self) -> Result<ReviewId> {
        let id = take(
            &self.reservation.review_id,
            &mut self.used.review_id,
            "review_id",
        )?;
        ReviewId::new(id).ok_or_else(|| exhausted("review_id"))
    }

    /// The next ACL set ID.
    ///
    /// # Errors
    ///
    /// `conflict` once the reservation's range is exhausted.
    pub fn acl_set(&mut self) -> Result<AclSetId> {
        let id = take(
            &self.reservation.acl_set_id,
            &mut self.used.acl_set_id,
            "acl_set_id",
        )?;
        u32::try_from(id)
            .ok()
            .and_then(AclSetId::new)
            .ok_or_else(|| exhausted("acl_set_id"))
    }

    /// The next segment ID.
    ///
    /// # Errors
    ///
    /// `conflict` once the reservation's range is exhausted.
    pub fn segment(&mut self) -> Result<SegmentId> {
        let id = take(
            &self.reservation.segment_id,
            &mut self.used.segment_id,
            "segment_id",
        )?;
        SegmentId::new(id).ok_or_else(|| exhausted("segment_id"))
    }

    /// The reservation this allocator draws from.
    #[must_use]
    pub const fn reservation(&self) -> &IdReservation {
        &self.reservation
    }

    /// The ranges actually used so far (empty ranges for unused spaces).
    #[must_use]
    pub const fn used(&self) -> IdReservation {
        self.used
    }
}

/// IDs assigned to the batch-local names of a batch, reported in the batch
/// status (spec 08 §6.1).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AssignedIds {
    /// New node URI → node ID.
    pub nodes: BTreeMap<String, NodeId>,
    /// Version `ref` → version ID.
    pub versions: BTreeMap<String, VersionId>,
    /// Edge `ref` → edge ID.
    pub edges: BTreeMap<String, EdgeId>,
    /// Mention `ref` → mention ID.
    pub mentions: BTreeMap<String, MentionId>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reserve_and_allocate_in_order() {
        let next = NextIds::default();
        let (r, raised) = IdReservation::from_next(
            &next,
            &ReservationRequest {
                node_id: 2,
                version_id: 3,
                segment_id: 1,
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(raised.node_id, 3);
        assert_eq!(raised.version_id, 4);
        assert_eq!(raised.edge_id, 1);
        assert!(raised.regressions(&next).is_empty());
        let mut a = IdAllocator::new(r);
        assert_eq!(a.node().unwrap().get(), 1);
        assert_eq!(a.node().unwrap().get(), 2);
        assert_eq!(a.node().unwrap_err().code(), ErrorCode::Conflict);
        assert_eq!(a.version().unwrap().get(), 1);
        assert!(a.edge().is_err());
        assert_eq!(a.segment().unwrap().get(), 1);
        assert_eq!(a.used().node_id, IdRange { start: 1, end: 3 });
        assert!(a.used().edge_id.is_empty());
    }
}
