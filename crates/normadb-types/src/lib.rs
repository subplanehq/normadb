//! Core NormaDB vocabulary: identifiers, days, spans, lifecycle states and errors.
//!
//! Every other NormaDB crate depends on this one; it depends on no other NormaDB crate.
//! It holds plain data types only, with no I/O.
//!
//! Layering: this crate may depend only on the NormaDB crates listed in its
//! `Cargo.toml`; see `ARCHITECTURE.md` §7 for the repository layout.
//!
//! Modules:
//!
//! * [`id`]: permanent IDs, segment-local ordinals, database, batch and hash IDs
//!   (spec 01 §2);
//! * [`time`]: [`Day`], [`ValidInterval`], [`Assertion`], [`TimestampUs`]
//!   (spec 01 §5);
//! * [`supersession`]: resolution sets, shadow records and effective
//!   intervals (spec 01 §5.6, spec 04 §4.1, spec 09 §3.1);
//! * [`uri`]: URI and scope validation (spec 01 §2.3, §3);
//! * [`span`]: spans and their K4 check (spec 01 §6.1);
//! * [`model`]: lifecycle, flags, ACL sets, settings, identities;
//! * [`error`]: [`NormaError`] and the HTTP error envelope (spec 08 §8);
//! * [`jcs`]: RFC 8785 canonical JSON (spec 09 §2);
//! * [`state_hash`]: optimistic-concurrency state hashes (spec 08 §6).

pub mod error;
pub mod id;
pub mod jcs;
pub mod limits;
pub mod model;
pub mod span;
pub mod state_hash;
pub mod supersession;
pub mod time;
pub mod uri;

pub use error::{ErrorCode, ErrorDetail, ErrorEnvelope, NormaError, Result};
pub use id::{
    AclSetId, BatchId, BlockOrd, DbId, EdgeId, EdgeOrd, LayoutEpoch, MentionId, NodeId, PassageOrd,
    ReviewId, SegmentId, Sha256, Tx, VersionId, VersionOrd,
};
pub use model::{
    erased_node_uri, validate_database_pattern, AclSet, CommitKind, CompactionSettings,
    DatabaseGrant, DbSettings, Flags, HiddenContextMode, Identity, Lifecycle, NodeClass,
    Permission, Source, StateHistoryPolicy, TargetType, Verdict, VersionKey, WalSettings,
    ERASED_URI_PREFIX, FLAG_REVERIFY_NEEDED, PUBLIC_LABEL, RESERVED_MASK,
};
pub use span::{LocalSpan, Span};
pub use state_hash::{edge_state_hash, version_state_hash, StateHashInput};
pub use supersession::{
    brute_force_eligible_winner, brute_force_winner, compute_member_shadows, compute_shadows,
    effective_end_unbounded, effective_interval_around, effective_intervals, is_effective,
    is_superseded, ResolutionMember, ShadowRecord, MAX_RESOLUTION_SET_SIZE,
};
pub use time::{edge_covers, Assertion, Day, TimestampUs, ValidInterval, DAY_MAX, DAY_MIN};
pub use uri::{scope_prefixes, validate_scope, validate_uri, Scope, Uri};

/// The version of this crate, as set in the workspace manifest.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// Compile-time guards (no runtime code).
///
/// * Every public type is `Send + Sync`, so callers can hold them across
///   `.await` points and share them between threads; a field that breaks this
///   fails the build here rather than in a downstream crate.
/// * The hot value types, stored by the million in segments, sidecars and
///   shadow lists, keep their size; growing one must be a deliberate edit.
mod static_checks {
    use std::mem::size_of;

    use crate::{
        AclSet, Assertion, BatchId, DatabaseGrant, Day, DbId, DbSettings, EdgeId, ErrorCode,
        ErrorDetail, ErrorEnvelope, Flags, Identity, Lifecycle, LocalSpan, NodeId, NormaError,
        ResolutionMember, Scope, SegmentId, Sha256, ShadowRecord, Source, Span, StateHashInput,
        TimestampUs, Tx, Uri, ValidInterval, VersionId, VersionKey, VersionOrd, WalSettings,
    };

    const _: () = {
        const fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<NormaError>();
        assert_send_sync::<ErrorCode>();
        assert_send_sync::<ErrorDetail>();
        assert_send_sync::<ErrorEnvelope>();
        assert_send_sync::<NodeId>();
        assert_send_sync::<VersionId>();
        assert_send_sync::<EdgeId>();
        assert_send_sync::<SegmentId>();
        assert_send_sync::<DbId>();
        assert_send_sync::<BatchId>();
        assert_send_sync::<Sha256>();
        assert_send_sync::<Day>();
        assert_send_sync::<Assertion>();
        assert_send_sync::<ValidInterval>();
        assert_send_sync::<TimestampUs>();
        assert_send_sync::<ShadowRecord>();
        assert_send_sync::<ResolutionMember>();
        assert_send_sync::<Span>();
        assert_send_sync::<LocalSpan>();
        assert_send_sync::<Uri>();
        assert_send_sync::<Scope>();
        assert_send_sync::<AclSet>();
        assert_send_sync::<Identity>();
        assert_send_sync::<DbSettings>();
        assert_send_sync::<Source>();
        assert_send_sync::<VersionKey>();
        assert_send_sync::<WalSettings>();
        assert_send_sync::<DatabaseGrant>();
        assert_send_sync::<StateHashInput<'static>>();
    };

    const _: () = assert!(size_of::<Day>() == 4);
    const _: () = assert!(size_of::<Assertion>() == 4);
    const _: () = assert!(size_of::<ValidInterval>() == 8);
    const _: () = assert!(size_of::<ShadowRecord>() == 12);
    const _: () = assert!(size_of::<ResolutionMember>() == 24);
    const _: () = assert!(size_of::<TimestampUs>() == 8);
    const _: () = assert!(size_of::<NodeId>() == 4);
    const _: () = assert!(size_of::<Option<NodeId>>() == 4);
    const _: () = assert!(size_of::<VersionId>() == 8);
    const _: () = assert!(size_of::<Option<VersionId>>() == 8);
    const _: () = assert!(size_of::<Option<EdgeId>>() == 8);
    const _: () = assert!(size_of::<Option<Tx>>() == 8);
    const _: () = assert!(size_of::<Option<SegmentId>>() == 8);
    const _: () = assert!(size_of::<VersionOrd>() == 4);
    const _: () = assert!(size_of::<Sha256>() == 32);
    const _: () = assert!(size_of::<LocalSpan>() == 8);
    const _: () = assert!(size_of::<Span>() == 16);
    const _: () = assert!(size_of::<Flags>() == 4);
    const _: () = assert!(size_of::<Lifecycle>() == 1);
    const _: () = assert!(size_of::<ErrorCode>() == 1);
    #[cfg(target_pointer_width = "64")]
    const _: () = assert!(size_of::<NormaError>() == 56);
}
