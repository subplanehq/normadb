use normadb_pack::GraphPriorityInput;
use normadb_types::{edge_covers, Assertion, Day, EdgeId, EdgeOrd, Lifecycle, MentionId, NodeId};

use crate::le::{rd_i32, rd_u16, rd_u32};

/// Size of a graph entry (spec 04 §6).
pub const ENTRY_LEN: usize = 40;
/// Alias of [`ENTRY_LEN`].
pub const ENTRY_SIZE: usize = ENTRY_LEN;
/// Minimum slice length for a skip table.
pub const SKIP_MIN_ENTRIES: usize = 1024;
/// Maximum number of runs in a skip table.
pub const SKIP_MAX_RUNS: usize = 256;
/// Size of one encoded skip run.
pub(super) const SKIP_RUN_LEN: usize = 12;

/// Which of the two graph files.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub enum GraphDirection {
    /// `graph.out`: edges by source node.
    Out,
    /// `graph.in`: edges by target node.
    In,
}

/// One indexed edge, with the state it is indexed at.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct GraphEdgeInput {
    /// The permanent edge ID.
    pub edge_id: EdgeId,
    /// The source node.
    pub src: NodeId,
    /// The target node; `None` when the target is an unresolved mention.
    pub dst: Option<NodeId>,
    /// The mention, when the target is given as a mention.
    pub mention_id: Option<MentionId>,
    /// Start of validity.
    pub valid_from: Day,
    /// End of validity.
    pub valid_to: Day,
    /// The edge's assertion day ([`Assertion::UNKNOWN`] when unknown).
    pub asserted_at: Assertion,
    /// The assertion day of the edge's end ([`Assertion::UNKNOWN`] when the
    /// end has none).
    pub end_asserted_at: Assertion,
    /// ACL set.
    pub acl_set_id: u32,
    /// Flags.
    pub flags: u32,
    /// Edge kind `id`.
    pub kind: u16,
    /// Severity.
    pub severity: u8,
    /// Lifecycle state.
    pub lifecycle: Lifecycle,
    /// Tier rank (0 if none).
    pub tier_rank: u8,
    /// Authority level of the source node's kind.
    pub src_authority: u16,
    /// Authority level of the target node's kind (ignored when unresolved).
    pub dst_authority: u16,
}

/// A decoded 40-byte graph entry (spec 04 §6):
///
/// ```text
/// 0   4   neighbour        4   4   edge_ord
/// 8   4   valid_from       12  4   valid_to
/// 16  4   asserted_at      20  4   end_asserted_at   (i32::MIN if unknown)
/// 24  4   acl_set_id       28  4   flags
/// 32  2   kind             34  2   authority
/// 36  1   severity         37  1   lifecycle
/// 38  1   tier             39  1   reserved (0)
/// ```
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct GraphEntry {
    /// `NodeId` of the other endpoint, 0 if unresolved.
    pub neighbour: u32,
    /// The edge's `EdgeOrd`.
    pub edge_ord: u32,
    /// Start of validity.
    pub valid_from: Day,
    /// End of validity.
    pub valid_to: Day,
    /// The edge's assertion day.
    pub asserted_at: Assertion,
    /// The assertion day of the edge's end, if any.
    pub end_asserted_at: Assertion,
    /// ACL set.
    pub acl_set_id: u32,
    /// Flags.
    pub flags: u32,
    /// Edge kind `id`.
    pub kind: u16,
    /// Authority level of the neighbour's node kind (0 if unresolved).
    pub authority: u16,
    /// Severity.
    pub severity: u8,
    /// Lifecycle code.
    pub lifecycle: u8,
    /// Tier rank.
    pub tier: u8,
}

impl GraphEntry {
    /// Encodes the entry.
    #[must_use]
    #[inline]
    pub fn encode(&self) -> [u8; ENTRY_LEN] {
        let mut b = [0u8; ENTRY_LEN];
        b[0..4].copy_from_slice(&self.neighbour.to_le_bytes());
        b[4..8].copy_from_slice(&self.edge_ord.to_le_bytes());
        b[8..12].copy_from_slice(&self.valid_from.0.to_le_bytes());
        b[12..16].copy_from_slice(&self.valid_to.0.to_le_bytes());
        b[16..20].copy_from_slice(&self.asserted_at.raw().to_le_bytes());
        b[20..24].copy_from_slice(&self.end_asserted_at.raw().to_le_bytes());
        b[24..28].copy_from_slice(&self.acl_set_id.to_le_bytes());
        b[28..32].copy_from_slice(&self.flags.to_le_bytes());
        b[32..34].copy_from_slice(&self.kind.to_le_bytes());
        b[34..36].copy_from_slice(&self.authority.to_le_bytes());
        b[36] = self.severity;
        b[37] = self.lifecycle;
        b[38] = self.tier;
        b
    }

    /// Decodes the 40 bytes at the start of `b`.
    ///
    /// # Panics
    ///
    /// Panics if `b` is shorter than [`ENTRY_LEN`]; use
    /// [`Self::decode_array`] or [`Self::try_decode`] to avoid the check.
    #[must_use]
    #[inline]
    #[track_caller]
    pub fn decode(b: &[u8]) -> Self {
        match b.first_chunk::<ENTRY_LEN>() {
            Some(a) => Self::decode_array(a),
            None => entry_too_short(b.len()),
        }
    }

    /// Decodes the 40 bytes at the start of `b`, or `None` when `b` is
    /// shorter than [`ENTRY_LEN`].
    #[must_use]
    #[inline]
    pub fn try_decode(b: &[u8]) -> Option<Self> {
        b.first_chunk::<ENTRY_LEN>().map(Self::decode_array)
    }

    /// Decodes one encoded entry. The fixed-size array lets every field
    /// read compile without a bounds check.
    #[must_use]
    #[inline]
    pub fn decode_array(a: &[u8; ENTRY_LEN]) -> Self {
        let b: &[u8] = a;
        Self {
            neighbour: rd_u32(b, 0),
            edge_ord: rd_u32(b, 4),
            valid_from: Day(rd_i32(b, 8)),
            valid_to: Day(rd_i32(b, 12)),
            asserted_at: Assertion::from_raw(rd_i32(b, 16)),
            end_asserted_at: Assertion::from_raw(rd_i32(b, 20)),
            acl_set_id: rd_u32(b, 24),
            flags: rd_u32(b, 28),
            kind: rd_u16(b, 32),
            authority: rd_u16(b, 34),
            severity: a[36],
            lifecycle: a[37],
            tier: a[38],
        }
    }

    /// Whether the edge covers `(day, cutoff)` (spec 01 §5.8):
    /// [`normadb_types::edge_covers`] over the entry's fields.
    #[must_use]
    #[inline]
    pub fn covers(&self, day: Day, cutoff: Option<Day>) -> bool {
        edge_covers(
            self.valid_from,
            self.valid_to,
            self.asserted_at,
            self.end_asserted_at,
            day,
            cutoff,
        )
    }

    /// The neighbour, `None` if unresolved.
    #[must_use]
    #[inline]
    pub fn neighbour_id(&self) -> Option<NodeId> {
        NodeId::new(self.neighbour)
    }

    /// The edge ordinal.
    #[must_use]
    #[inline]
    pub fn edge_ord(&self) -> EdgeOrd {
        EdgeOrd::new(self.edge_ord)
    }

    /// The lifecycle state (validated when the sidecar is opened).
    #[must_use]
    #[inline]
    pub fn lifecycle_state(&self) -> Lifecycle {
        Lifecycle::from_u8(self.lifecycle).unwrap_or(Lifecycle::Proposed)
    }

    /// The fields the priority tuple reads.
    #[must_use]
    #[inline]
    pub fn priority_input(&self) -> GraphPriorityInput {
        GraphPriorityInput {
            kind_id: self.kind,
            lifecycle: self.lifecycle_state(),
            tier_rank: self.tier,
            severity: self.severity,
            authority: self.authority,
            valid_from: self.valid_from,
            asserted_at: self.asserted_at,
        }
    }
}

/// The out-of-bounds arm of [`GraphEntry::decode`]: a caller bug.
#[cold]
#[inline(never)]
#[track_caller]
#[expect(
    clippy::panic,
    reason = "caller bug: the documented `# Panics` arm of `GraphEntry::decode`"
)]
fn entry_too_short(len: usize) -> ! {
    panic!("GraphEntry::decode needs {ENTRY_LEN} bytes, got {len}")
}

/// A `chunks_exact(ENTRY_LEN)` chunk as a fixed-size array.
#[inline]
pub(super) fn entry_array(c: &[u8]) -> &[u8; ENTRY_LEN] {
    c.first_chunk().unwrap_or(&[0; ENTRY_LEN])
}
