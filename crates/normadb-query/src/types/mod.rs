//! Request and response types of the read API (spec 06 §2, §8, §10;
//! spec 08 §5, §7).
//!
//! Request structs reject unknown fields (`invalid_request`). Response
//! structs serialize to the exact member names of the specification; the
//! `EvidencePack` is hashed as RFC 8785 canonical JSON. Segment ordinals
//! never appear in any type of this module.

mod lookup;
mod pack;
mod projection;
mod query;
mod scan;
mod traverse;

#[cfg(test)]
mod tests;

pub use lookup::{
    EffectiveInterval, LookupCurrentVersion, LookupHistoryVersion, LookupRequest, LookupResponse,
    LookupResult, LookupVersion, TextRequest, TextResponse, TextSpanOut,
};
pub use pack::{
    day_or_null, AttachedExcerpt, AttachedItem, BudgetReport, ChannelScore, ClosureOut,
    EvidenceItem, EvidencePack, ExcerptOut, ExplainReport, NodeOut, OmittedClosure, OmittedInfo,
    OmittedItem, PackEcho, PassageOut, QueryResponse, ReplayInfo, ReplayLevel, ReplayRequest,
    ReplayResponse, ReplayToken, ResponseContext, ScoresOut, TreatmentFrom, TreatmentOut,
    VariantOut, VersionOut,
};
pub use projection::{
    AttrSelection, EdgeDetails, VersionDetails, VersionProjection, VersionReviewOut,
    MAX_INCLUDE_ATTR_KEYS,
};
pub use query::{
    BudgetConfig, ClosureRef, QueryFilter, QueryInput, QueryRequest, ReadParams, RetrievalConfig,
    VectorMode, DEFAULT_BYTES_PER_TOKEN_MILLI, DEFAULT_MAX_BYTES,
};
pub use scan::{
    MentionStateOut, ScanBudget, ScanEdgeOut, ScanEdgeRow, ScanMentionOut, ScanMentionRow,
    ScanMode, ScanOrder, ScanPage, ScanRequest, ScanResponse, ScanRow, ScanTarget, ScanText,
    ScanTextMaxBytes, ScanTextOptions, ScanVersionOut, ScanWindow, ValidFromRange,
    DEFAULT_SCAN_MAX_BYTES, DEFAULT_SCAN_PAGE, DEFAULT_SCAN_TEXT_BYTES, MAX_SCAN_ENDPOINT_URIS,
    MAX_SCAN_PAGE, MAX_SCAN_TEXT_BYTES,
};
pub use traverse::{
    EdgeStateOut, TraverseEntry, TraverseRequest, TraverseResponse, DEFAULT_TRAVERSE_PAGE,
    MAX_TRAVERSE_PAGE,
};
