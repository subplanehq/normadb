//! Official Rust client for the NormaDB `normad` HTTP API (`/v1`, spec 08).
//!
//! One mental model with the HTTP API and the Python and TypeScript SDKs:
//! a [`NormaClient`] serves [`Database`]s; a database has the core reads
//! and writes and the [`drafts`](Database::drafts) and
//! [`admin`](Database::admin) namespaces; [`at`](ReadView::at) (through `Deref`) and
//! [`Database::snapshot`] make a read-only [`ReadView`]; a [`ChangeSet`]
//! is the one pure write builder, validated locally; an [`EvidencePack`]
//! remembers its request, so [`EvidencePack::audit_record`] takes no
//! argument. 64-bit IDs are native `u64`.
//!
//! ```no_run
//! use normadb_client::{NormaClient, Result};
//!
//! # async fn demo() -> Result<()> {
//! let db = NormaClient::builder("http://127.0.0.1:7700").token("dev-token").build()?.database("ny-law");
//! let snap = db.at().as_of("2024-05-01").assertion_cutoff("2024-05-01");
//! let pack = snap.query("termination without notice").scope("us/ny").top_k(10).send().await?;
//! println!("{}", pack.format_context());
//! assert_eq!(db.replay(&pack.audit_record()).await?.matches, Some(true));
//! # Ok(()) }
//! ```

mod batch;
mod changeset;
mod client;
mod database;
mod error;
mod mode;
mod namespaces;
mod outcome;
mod pack;
mod pager;
mod pin;
mod reads;
mod spans;
mod transport;
mod validate;
mod view;
mod writes;

pub use batch::{BatchOpen, BatchOptions, BatchSession};
pub use changeset::{ChangeSet, EdgeRef, MentionRef, NodeEntry, VersionEntry, VersionRef};
pub use client::{ListDatabasesOptions, NormaClient, NormaClientBuilder, DELETE_DATA_TIMEOUT};
pub use database::Database;
pub use error::{ErrorDetail, ErrorKind, NormaError, Result};
pub use mode::{Plain, Raw, RawResponse, ResponseMode};
pub use namespaces::{Admin, DraftSubmit, Drafts};
pub use normadb_protocol as wire;
pub use normadb_protocol::{
    decode_vector_base64, encode_vector_base64, idempotency_batch_id, sync_batch_id, AssignedIds,
    AttachedExcerpt, AttachedItem, AttrSelection, AuditRecord, BatchState, BatchStatus,
    BudgetConfig, BudgetReport, ChangeRow, ChannelScore, CheckResult, ClosureEntry, ClosureRef,
    CommitOutcome, CommitResult, CompactReport, CompactRequest, CreateDatabaseRequest,
    DatabaseCreated, DatabaseDeleted, DatabaseEntry, DatabaseInfo, DatabaseMounted,
    DatabaseUnmounted, Day, Direction, Draft, DraftCreated, DraftDeleted, DraftPreview,
    DraftSummary, EdgeDetails, EdgeId, EdgeProjection, EdgeStateOut, EffectiveInterval,
    ErasureTarget, ErasureTargetType, EvidenceItem, ExcerptOut, ExplainReport, HeadResponse,
    HealthStatus, InlinePassage, InputAcl, InputEdge, InputEdgeState, InputErasure, InputMention,
    InputMentionResolution, InputNode, InputPassage, InputRedirect, InputResolution, InputReview,
    InputSpan, InputState, InputStateChange, InputTable, InputVector, InputVersion, ItemRef,
    Lifecycle, LocalSpan, LookupCurrentVersion, LookupHistoryVersion, LookupResponse, LookupResult,
    LookupVersion, MatchBy, MentionId, MentionStateOut, MissingPolicy, MountDatabaseRequest,
    MutateRequest, MutateStateChange, MutateVersion, NodeAttrsMismatch, NodeId, NodeOut, Omitted,
    OmittedClosure, OmittedItem, PackEcho, PackInfo, PassageOut, PatchField, Pin, QueryFilter,
    QueryRequest, ReadParams, ReplayInfo, ReplayResponse, ResponseContext, RetrievalConfig,
    ReviewItem, ReviewTargetOutcome, ReviewsOutcome, RollbackRequest, ScanBudget, ScanEdgeOut,
    ScanEdgeRow, ScanMentionOut, ScanMentionRow, ScanMode, ScanOrder, ScanPage, ScanRequest,
    ScanRow, ScanTarget, ScanText, ScanTextMaxBytes, ScanTextOptions, ScanVersionOut, ScanWindow,
    ScoresOut, SettingsInfo, Source, Span, StateHashEntry, StateHashes, StatePatchSet, SyncCounts,
    SyncEdge, SyncItem, SyncMode, SyncOutcome, SyncPassage, SyncRequest, SyncScopeFilter, TargetId,
    TargetRef, TargetType, TextResponse, TextSpanOut, TimestampUs, TraverseEntry, TraverseResponse,
    Treatment, TreatmentFrom, Tx, UpdateStrategy, ValidFromRange, VariantOut, Verdict, VerifyCheck,
    VerifyIssue, VerifyReport, VersionDetails, VersionId, VersionOut, VersionProjection,
    VersionReviewOut, DEFAULT_SCAN_TEXT_BYTES, MAX_SCAN_TEXT_BYTES,
};
pub use outcome::{EdgeHandle, MutationOutcome, VersionHandle};
pub use pack::EvidencePack;
pub use pager::Pager;
pub use pin::{CanonicalView, PinOpen, PinnedSnapshot, ViewFile};
pub use reads::{BoxFuture, Get, Lookup, Query, Traverse};
pub use spans::{
    byte_len, char_span, chunk_paragraphs, chunk_paragraphs_with, chunk_text, find_span,
    is_char_boundary, validate_span, validate_span_bytes,
};
pub use transport::{
    DEFAULT_MAX_RETRIES, DEFAULT_TIMEOUT, IDEMPOTENCY_HEADER, MAX_IDEMPOTENCY_KEY,
    REQUEST_ID_HEADER, TX_HEADER,
};
pub use view::ReadView;
pub use writes::{Erase, Mutate, Retract, Review, StateUpdate, SyncCall};

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<NormaClient>();
    assert_send_sync::<NormaClientBuilder>();
    assert_send_sync::<Database>();
    assert_send_sync::<Database<Raw>>();
    assert_send_sync::<ReadView>();
    assert_send_sync::<ReadView<Raw>>();
    assert_send_sync::<Query<'static, Plain>>();
    assert_send_sync::<Get<'static, Plain>>();
    assert_send_sync::<Lookup<'static, Raw>>();
    assert_send_sync::<Traverse<'static, Plain>>();
    assert_send_sync::<Mutate<'static, Plain>>();
    assert_send_sync::<SyncCall<'static, Plain>>();
    assert_send_sync::<StateUpdate<'static, Plain>>();
    assert_send_sync::<Retract<'static, Plain>>();
    assert_send_sync::<Review<'static, Plain>>();
    assert_send_sync::<Erase<'static, Plain>>();
    assert_send_sync::<Drafts<'static, Plain>>();
    assert_send_sync::<DraftSubmit<'static, Plain>>();
    assert_send_sync::<Admin<'static, Plain>>();
    assert_send_sync::<BatchOpen<'static>>();
    assert_send_sync::<BatchSession>();
    assert_send_sync::<BatchOptions>();
    assert_send_sync::<PinOpen<'static>>();
    assert_send_sync::<PinnedSnapshot>();
    assert_send_sync::<Pager<ScanRow>>();
    assert_send_sync::<Pager<ChangeRow>>();
    assert_send_sync::<ChangeSet>();
    assert_send_sync::<VersionRef>();
    assert_send_sync::<VersionHandle>();
    assert_send_sync::<NormaError>();
    assert_send_sync::<EvidencePack>();
    assert_send_sync::<MutationOutcome>();
    assert_send_sync::<RawResponse<EvidencePack>>();
    assert_send_sync::<AuditRecord>();
    assert_send_sync::<LookupResponse>();
    assert_send_sync::<TextResponse>();
    assert_send_sync::<TraverseResponse>();
    assert_send_sync::<ReplayResponse>();
    assert_send_sync::<BatchStatus>();
    assert_send_sync::<CommitOutcome>();
    assert_send_sync::<HealthStatus>();
    assert_send_sync::<SyncOutcome>();
};

#[cfg(target_pointer_width = "64")]
const _: () = {
    assert!(std::mem::size_of::<NormaError>() == std::mem::size_of::<usize>());
};

#[cfg(test)]
mod tests;

/// Compiles the README's examples as doctests.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
pub struct ReadmeDoctests;
