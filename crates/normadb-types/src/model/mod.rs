//! Domain model enums and structs (spec 01, spec 03 §8, spec 07 §1, spec 08 §3).

mod acl;
mod identity;
mod lifecycle;
mod provenance;
mod settings;

#[cfg(test)]
mod tests;

pub use acl::{
    check_label_count, validate_label, AclSet, MAX_ACL_LABELS, MAX_LABEL_BYTES, PUBLIC_LABEL,
};
pub use identity::{
    validate_database_name, validate_database_pattern, DatabaseGrant, Identity, Permission,
    ANY_DATABASE, MAX_DATABASE_NAME_BYTES,
};
pub use lifecycle::{
    erased_node_uri, Flags, Lifecycle, NodeClass, TargetType, Verdict, ERASED_URI_PREFIX,
    FIRST_PACK_FLAG_BIT, FLAG_REVERIFY_NEEDED, LAST_PACK_FLAG_BIT, PACK_FLAGS_MASK, RESERVED_MASK,
};
pub use provenance::{CommitKind, Source, VersionKey};
pub use settings::{
    CompactionSettings, DbSettings, HiddenContextMode, StateHistoryPolicy, WalSettings,
    DEFAULT_DRAFT_TTL_SECS, MAX_WAL_GROUP_COALESCE_MS, MIN_WAL_FLUSH_AGE_SECS,
};
