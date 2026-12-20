//! Official Rust client for the NormaDB `normad` HTTP API (spec 08).
//!
//! A typed, tritemporal client with full parity with the Python and
//! TypeScript SDKs: query, lookup (current and history), text, traverse,
//! scan, replay, batches with local validation (UTF-8 spans, K13/K14/K15), reviews
//! and administration, plus the System-of-Record APIs: interactive
//! mutations, WIP drafts, declarative sync and database lifecycle. 64-bit IDs
//! are native `u64`.
//!
//! ```no_run
//! use normadb_client::*;
//!
//! # async fn demo() -> Result<()> {
//! let client = NormaClient::builder("http://127.0.0.1:7700").token("dev-token").build()?;
//! let db = client.database("ny-law");
//! let pack = db
//!     .query(&QueryRequest::text("termination without notice")
//!         .as_of("2024-05-01")
//!         .assertion_cutoff(Some("2024-05-01")))
//!     .await?;
//! for item in &pack.items {
//!     println!("{} {:?}", item.node.uri, item.version.effective_to);
//! }
//! # Ok(()) }
//! ```

mod batch;
mod client;
mod error;
mod spans;
mod system_of_record;

pub use batch::{BatchClient, BatchOptions};
pub use client::{
    DatabaseClient, NormaClient, NormaClientBuilder, DEFAULT_TIMEOUT, IDEMPOTENCY_HEADER,
    MAX_IDEMPOTENCY_KEY, REQUEST_ID_HEADER, TX_HEADER,
};
pub use error::{ErrorBody, ErrorDetail, NormaClientError, Result};
pub use normadb_protocol::{
    decode_vector_base64, encode_vector_base64, AssignedIds, AttachedExcerpt, AttachedItem,
    AuditRecord, BatchState, BatchStatus, BudgetConfig, BudgetReport, ChangeRow, ChangesResponse,
    ChannelScore, CheckResult, ClosureEntry, ClosureRef, CommitOutcome, CommitResult,
    CompactReport, CompactRequest, CreateDatabaseRequest, CreateDraftRequest, CreatePinRequest,
    CreateVersionRequest, DatabaseCreated, DatabaseDeleted, DatabaseEntry, DatabaseInfo,
    DatabaseList, DatabaseMounted, DatabaseUnmounted, Day, Direction, Draft, DraftCreated,
    DraftDeleted, DraftPreview, DraftSummary, EdgeId, EdgeStateOut, EffectiveInterval,
    EraseRequest, EvidenceItem, EvidencePack, ExcerptOut, ExplainReport, HeadResponse,
    HealthStatus, InlinePassage, InputAcl, InputEdge, InputErasure, InputMention,
    InputMentionResolution, InputNode, InputPassage, InputRedirect, InputResolution, InputReview,
    InputSpan, InputState, InputStateChange, InputTable, InputVector, InputVersion,
    InteractiveReviewsRequest, ItemRef, Lifecycle, LocalSpan, LookupCurrentVersion,
    LookupHistoryVersion, LookupRequest, LookupResponse, LookupResult, LookupVersion, MatchBy,
    MentionId, MentionStateOut, MissingPolicy, MountDatabaseRequest, MutateRequest,
    MutateStateChange, MutateVersion, MutationOutcome, NodeAttrsMismatch, NodeId, NodeOut, Omitted,
    OmittedClosure, OmittedItem, OpenBatchRequest, PackEcho, PackInfo, PassageOut, PatchField, Pin,
    QueryFilter, QueryInput, QueryRequest, QueryResult, ReadParams, ReplayInfo, ReplayRequest,
    ReplayResponse, ResponseContext, RetractRequest, RetrievalConfig, ReviewItem,
    ReviewTargetOutcome, ReviewsOutcome, ReviewsRequest, RollbackRequest, SaveDraftRequest,
    ScanBudget, ScanEdgeOut, ScanEdgeRow, ScanMentionOut, ScanMentionRow, ScanMode, ScanOrder,
    ScanPage, ScanRequest, ScanResponse, ScanRow, ScanTarget, ScanText, ScanTextMaxBytes,
    ScanTextOptions, ScanVersionOut, ScanWindow, ScoresOut, SettingsInfo, Source, Span,
    StateHashEntry, StateHashes, StatePatchRequest, StatePatchSet, SyncCounts, SyncEdge, SyncItem,
    SyncMode, SyncOutcome, SyncPassage, SyncRequest, SyncScopeFilter, TargetId, TargetRef,
    TargetType, TextRequest, TextResponse, TextSpanOut, TimestampUs, TraverseEntry,
    TraverseRequest, TraverseResponse, Treatment, TreatmentFrom, Tx, UpdateStrategy,
    ValidFromRange, VariantOut, Verdict, VerifyCheck, VerifyIssue, VerifyReport, VersionDetails,
    VersionId, VersionOut, VersionProjection, VersionReviewOut, DEFAULT_SCAN_TEXT_BYTES,
    MAX_SCAN_TEXT_BYTES,
};
pub use spans::{
    byte_len, char_span, find_span, is_char_boundary, validate_span, validate_span_bytes,
};
pub use system_of_record::{ListDatabasesOptions, DELETE_DATA_TIMEOUT};

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<NormaClient>();
    assert_send_sync::<NormaClientBuilder>();
    assert_send_sync::<DatabaseClient>();
    assert_send_sync::<BatchClient>();
    assert_send_sync::<BatchOptions>();
    assert_send_sync::<NormaClientError>();
    assert_send_sync::<ErrorBody>();
    assert_send_sync::<QueryRequest>();
    assert_send_sync::<EvidencePack>();
    assert_send_sync::<QueryResult>();
    assert_send_sync::<AuditRecord>();
    assert_send_sync::<LookupRequest>();
    assert_send_sync::<LookupResponse>();
    assert_send_sync::<TextRequest>();
    assert_send_sync::<TextResponse>();
    assert_send_sync::<TraverseRequest>();
    assert_send_sync::<TraverseResponse>();
    assert_send_sync::<ScanRequest>();
    assert_send_sync::<ScanResponse>();
    assert_send_sync::<ReplayRequest>();
    assert_send_sync::<ReplayResponse>();
    assert_send_sync::<OpenBatchRequest>();
    assert_send_sync::<BatchStatus>();
    assert_send_sync::<CommitOutcome>();
    assert_send_sync::<HealthStatus>();
    assert_send_sync::<CreateDatabaseRequest>();
    assert_send_sync::<DatabaseList>();
    assert_send_sync::<DatabaseInfo>();
    assert_send_sync::<MountDatabaseRequest>();
    assert_send_sync::<MutateRequest>();
    assert_send_sync::<CreateVersionRequest>();
    assert_send_sync::<StatePatchRequest>();
    assert_send_sync::<RetractRequest>();
    assert_send_sync::<InteractiveReviewsRequest>();
    assert_send_sync::<MutationOutcome>();
    assert_send_sync::<CreateDraftRequest>();
    assert_send_sync::<SaveDraftRequest>();
    assert_send_sync::<Draft>();
    assert_send_sync::<DraftPreview>();
    assert_send_sync::<SyncRequest>();
    assert_send_sync::<SyncOutcome>();
};

#[cfg(test)]
mod tests {
    use super::*;

    fn assert_send<T: Send>(_: &T) {}

    /// The futures of the async API are `Send` (api-types-send). They are
    /// built and dropped without being polled, so nothing is sent.
    #[test]
    fn futures_are_send() -> Result<()> {
        let client = NormaClient::builder("http://127.0.0.1:9").build()?;
        assert_send(&client.healthz());
        assert_send(&client.metrics());
        assert_send(&client.create_database("db", "pack", None));
        let db = client.database("db");
        let q = QueryRequest::text("x");
        assert_send(&db.query(&q));
        assert_send(&db.query_with_explain(&q));
        let l = LookupRequest::uris(["/a"]);
        assert_send(&db.lookup(&l));
        assert_send(&db.lookup_current(&l));
        assert_send(&db.lookup_history(&l));
        let t = TraverseRequest::new("/a", Direction::default());
        assert_send(&db.traverse_all(&t));
        let s = ScanRequest::timeline(Some("2020-01-01"), None).count(true);
        assert_send(&db.scan(&s));
        assert_send(&db.scan_all(&s));
        assert_send(&db.scan_all_edges(&s));
        assert_send(&db.scan_all_mentions(&s));
        assert_send(&db.changes_all(None));
        assert_send(&db.head());
        assert_send(&db.verify(None));
        let open = OpenBatchRequest::new("p");
        assert_send(&db.open_batch(&open));
        let mut batch = db.attach_batch("b1");
        assert_send(&batch.flush());
        assert_send(&batch.commit());
        assert_send(&batch.build());
        assert_send(&batch.discard());
        let create = CreateDatabaseRequest::new("db", "pack").start_committer(false);
        assert_send(&client.create_database_with(&create));
        let list = ListDatabasesOptions::default();
        assert_send(&client.list_databases(&list));
        assert_send(&client.list_all_databases(&list));
        assert_send(&client.get_database("db"));
        assert_send(&client.delete_database("db", false));
        let mount = MountDatabaseRequest::new("memory:///db");
        assert_send(&client.mount_database("db", &mount));
        assert_send(&client.unmount_database("db"));
        let mutation = MutateRequest::new().idempotency_key("k");
        assert_send(&db.mutate(&mutation));
        let version = CreateVersionRequest::for_node_uri(
            "/a",
            "t",
            Source::new("u", "p"),
            InputState::tier("machine"),
        );
        assert_send(&db.create_version(&version));
        let patch = StatePatchRequest::new(StatePatchSet::default());
        assert_send(&db.update_version_state(1, &patch));
        assert_send(&db.update_edge_state(1, &patch));
        let retract = RetractRequest::default();
        assert_send(&db.retract_version(1, &retract));
        assert_send(&db.retract_edge(1, &retract));
        let reviews =
            InteractiveReviewsRequest::new(vec![ReviewItem::approve(TargetId::version(1))]);
        assert_send(&db.reviews(&reviews));
        let erase = EraseRequest {
            targets: vec![TargetId::node(1)],
            reason: "r".into(),
            immediate: false,
        };
        assert_send(&db.erase_with_key(&erase, Some("k")));
        let draft = CreateDraftRequest::new(MutateRequest::new());
        assert_send(&db.create_draft(&draft));
        assert_send(&db.list_drafts());
        assert_send(&db.get_draft("d"));
        let save = SaveDraftRequest::new(1, MutateRequest::new());
        assert_send(&db.save_draft("d", &save));
        assert_send(&db.delete_draft("d"));
        assert_send(&db.preview_draft("d"));
        assert_send(&db.preview_draft_query("d", &q));
        assert_send(&db.submit_draft("d", None));
        let sync = SyncRequest::upsert(Vec::new());
        assert_send(&db.sync(&sync));
        assert_send(&db.sync_bulk(&sync));
        Ok(())
    }

    /// `Debug` never prints the bearer token, header values or a URL
    /// password (obs-no-sensitive-data).
    #[test]
    fn debug_redacts_secrets() -> Result<()> {
        let builder = NormaClient::builder("http://user:hunter2@127.0.0.1:9")
            .token("s3cr3t-token")
            .header("x-api-key", "k3y-value");
        let shown = format!("{builder:?}");
        for secret in ["s3cr3t-token", "k3y-value", "hunter2"] {
            assert!(!shown.contains(secret), "{shown}");
        }
        assert!(shown.contains("x-api-key"), "{shown}");
        let client = builder.build()?;
        let shown = format!("{client:?} {:?}", client.database("db"));
        for secret in ["s3cr3t-token", "k3y-value", "hunter2"] {
            assert!(!shown.contains(secret), "{shown}");
        }
        Ok(())
    }

    #[test]
    fn invalid_token_is_rejected_without_echo() {
        let err = NormaClient::new("http://127.0.0.1:9", "bad\ntoken").err();
        let msg = err.map(|e| e.to_string()).unwrap_or_default();
        assert!(msg.starts_with("invalid url: token"), "{msg}");
        assert!(!msg.contains("bad"), "{msg}");
    }

    #[test]
    fn storage_urls_are_redacted_in_debug() {
        let create = CreateDatabaseRequest::new("db", "pack")
            .storage_url("http://user:hunter2@127.0.0.1:9/bucket");
        let mount = MountDatabaseRequest::new("http://user:hunter2@127.0.0.1:9/bucket");
        let shown = format!("{create:?} {mount:?}");
        assert!(!shown.contains("hunter2"), "{shown}");
    }
}

/// Compiles the README's examples as doctests.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
pub struct ReadmeDoctests;
