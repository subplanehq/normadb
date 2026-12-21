//! HTTP `/v1` wire request and response DTOs of NormaDB (spec 08).
//!
//! Shared by the Rust SDK (`normadb-client`) and the server (`normad`).
//! Field names are the exact wire names. 64-bit IDs are `u64` and parsed
//! losslessly. Days are ISO `YYYY-MM-DD` strings; `None` on a response day
//! means `null` (`DAY_MIN` / `DAY_MAX` / unknown, as documented per field).
//! Response types ignore unknown fields (spec 08 §11).

#[macro_use]
mod common;

mod admin;
mod batch;
mod batch_ids;
mod drafts;
mod error;
mod input;
mod lookup;
mod mutate;
mod pack;
mod projection;
mod query;
mod reads;
mod reviews;
mod rows;
mod scan;
mod sync;
mod vector;

pub use admin::{
    CheckResult, CompactReport, CompactRequest, CreateDatabaseRequest, CreatePinRequest,
    DatabaseCreated, DatabaseDeleted, DatabaseEntry, DatabaseInfo, DatabaseList, DatabaseMounted,
    DatabaseUnmounted, HealthStatus, MountDatabaseRequest, PackInfo, Pin, SettingsInfo,
    VerifyIssue, VerifyReport,
};
pub use batch::{AssignedIds, BatchState, BatchStatus, CommitOutcome, OpenBatchRequest};
pub use batch_ids::{idempotency_batch_id, sync_batch_id};
pub use common::{
    redact_url, Day, Direction, EdgeId, ErasureTargetType, Lifecycle, LocalSpan, MentionId, NodeId,
    PackEcho, PatchField, ReadParams, Source, Span, TargetType, TimestampUs, Tx, Verdict,
    VerifyCheck, VersionId,
};
pub use drafts::{
    CreateDraftRequest, Draft, DraftCreated, DraftDeleted, DraftPreview, DraftSummary,
    SaveDraftRequest,
};
pub use error::{ErrorBody, ErrorDetail};
pub use input::{
    ErasureTarget, InputAcl, InputEdgeState, InputSpan, InputState, InputTable, ItemRef,
    StatePatchSet, TargetId, TargetRef,
};
pub use lookup::{
    EdgeStateOut, EffectiveInterval, LookupCurrentVersion, LookupHistoryVersion, LookupRequest,
    LookupResponse, LookupResult, LookupVersion, TextRequest, TextResponse, TextSpanOut,
    TraverseEntry, TraverseRequest, TraverseResponse,
};
pub use mutate::{
    CommitResult, CreateVersionRequest, EraseRequest, InlinePassage, MutateRequest,
    MutateStateChange, MutateVersion, RetractRequest, RollbackRequest, StatePatchRequest,
};
pub use pack::{
    AttachedExcerpt, AttachedItem, BudgetReport, ChannelScore, ClosureEntry, EvidenceItem,
    EvidencePack, ExcerptOut, ExplainReport, NodeOut, Omitted, OmittedClosure, OmittedItem,
    PassageOut, ReplayInfo, ResponseContext, ScoresOut, Treatment, TreatmentFrom, VariantOut,
    VersionOut,
};
pub use projection::{
    AttrSelection, EdgeDetails, EdgeProjection, VersionDetails, VersionProjection,
    VersionReviewOut, MAX_INCLUDE_ATTR_KEYS,
};
pub use query::{
    AuditRecord, BudgetConfig, ClosureRef, QueryFilter, QueryInput, QueryRequest, QueryResult,
    ReplayRequest, ReplayResponse, RetrievalConfig,
};
pub use reads::{ChangeRow, ChangesResponse, HeadResponse};
pub use reviews::{
    InteractiveReviewsRequest, MutationOutcome, ReviewItem, ReviewTargetOutcome, ReviewsOutcome,
    ReviewsRequest, StateHashes,
};
pub use rows::{
    InputEdge, InputErasure, InputMention, InputMentionResolution, InputNode, InputPassage,
    InputRedirect, InputResolution, InputReview, InputStateChange, InputVector, InputVersion,
};
pub use scan::{
    MentionStateOut, ScanBudget, ScanEdgeOut, ScanEdgeRow, ScanMentionOut, ScanMentionRow,
    ScanMode, ScanOrder, ScanPage, ScanRequest, ScanResponse, ScanRow, ScanTarget, ScanText,
    ScanTextMaxBytes, ScanTextOptions, ScanVersionOut, ScanWindow, ValidFromRange,
    DEFAULT_SCAN_TEXT_BYTES, MAX_SCAN_TEXT_BYTES,
};
pub use sync::{
    MatchBy, MissingPolicy, NodeAttrsMismatch, StateHashEntry, SyncCounts, SyncEdge, SyncItem,
    SyncMode, SyncOutcome, SyncPassage, SyncRequest, SyncScopeFilter, UpdateStrategy,
};
pub use vector::{decode_vector_base64, encode_vector_base64};
