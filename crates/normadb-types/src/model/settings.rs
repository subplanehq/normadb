use std::fmt;

use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::error::{NormaError, Result};

/// How permission-hidden context is reported (spec 06 §6.3).
#[derive(
    Copy, Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum HiddenContextMode {
    /// Hidden context is omitted without a trace.
    #[default]
    Silent,
    /// Hidden context is flagged.
    Flag,
}

/// How long superseded state rows are kept: `"forever"` or a number of
/// seconds (spec 07 §1).
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum StateHistoryPolicy {
    /// Keep every state row.
    #[default]
    Forever,
    /// Keep superseded rows for this many seconds.
    Seconds(u64),
}

impl Serialize for StateHistoryPolicy {
    fn serialize<S: Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        match self {
            Self::Forever => s.serialize_str("forever"),
            Self::Seconds(n) => s.serialize_u64(*n),
        }
    }
}

impl<'de> Deserialize<'de> for StateHistoryPolicy {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        struct V;
        impl serde::de::Visitor<'_> for V {
            type Value = StateHistoryPolicy;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("\"forever\" or a non-negative integer number of seconds")
            }

            fn visit_str<E: serde::de::Error>(
                self,
                v: &str,
            ) -> std::result::Result<Self::Value, E> {
                if v == "forever" {
                    Ok(StateHistoryPolicy::Forever)
                } else {
                    Err(E::invalid_value(serde::de::Unexpected::Str(v), &self))
                }
            }

            fn visit_u64<E: serde::de::Error>(self, v: u64) -> std::result::Result<Self::Value, E> {
                Ok(StateHistoryPolicy::Seconds(v))
            }

            fn visit_i64<E: serde::de::Error>(self, v: i64) -> std::result::Result<Self::Value, E> {
                u64::try_from(v)
                    .map(StateHistoryPolicy::Seconds)
                    .map_err(|_| E::invalid_value(serde::de::Unexpected::Signed(v), &self))
            }
        }
        d.deserialize_any(V)
    }
}

/// Compaction settings (spec 07 §1).
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(default)]
pub struct CompactionSettings {
    /// Segments of one level merged at a time.
    pub fanout: u32,
    /// Target upper size of a segment, in passages.
    pub max_segment_passages: u64,
    /// Patch-override share, in thousandths, that triggers a rewrite.
    pub max_patch_ratio_milli: u32,
}

impl Default for CompactionSettings {
    fn default() -> Self {
        Self {
            fanout: 8,
            max_segment_passages: 33_554_432,
            max_patch_ratio_milli: 100,
        }
    }
}

/// The smallest accepted [`WalSettings::flush_max_age_secs`].
pub const MIN_WAL_FLUSH_AGE_SECS: u64 = 1;
/// The largest accepted [`WalSettings::group_coalesce_ms`].
pub const MAX_WAL_GROUP_COALESCE_MS: u32 = 1_000;

/// Write-ahead log flush and back-pressure thresholds (system-of-record v2,
/// spec 07 §1). Missing fields take their defaults; unknown fields are
/// rejected.
///
/// A background flush materializes WAL entries into segments once any
/// `flush_max_*` threshold is reached; commits are refused with back-pressure
/// once any `hard_max_*` threshold is reached.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct WalSettings {
    /// Unflushed WAL entries that trigger a flush.
    pub flush_max_entries: u32,
    /// Unflushed WAL bytes that trigger a flush.
    pub flush_max_bytes: u64,
    /// Unflushed passages that trigger a flush.
    pub flush_max_passages: u32,
    /// Age of the oldest unflushed entry, in seconds, that triggers a flush.
    pub flush_max_age_secs: u64,
    /// Unflushed WAL entries at which commits are refused.
    pub hard_max_entries: u32,
    /// Unflushed WAL bytes at which commits are refused.
    pub hard_max_bytes: u64,
    /// How long the group-commit leader waits for followers, in milliseconds.
    pub group_coalesce_ms: u32,
}

impl Default for WalSettings {
    fn default() -> Self {
        Self {
            flush_max_entries: 32,
            flush_max_bytes: 16 * 1024 * 1024,
            flush_max_passages: 32_768,
            flush_max_age_secs: 30,
            hard_max_entries: 64,
            hard_max_bytes: 64 * 1024 * 1024,
            group_coalesce_ms: 0,
        }
    }
}

impl WalSettings {
    /// True when every field has its default value.
    #[must_use]
    pub fn is_default(&self) -> bool {
        *self == Self::default()
    }

    /// Checks the thresholds: every `flush_max_*` is positive, each
    /// `hard_max_*` is at least its `flush_max_*`, and `group_coalesce_ms` is
    /// at most [`MAX_WAL_GROUP_COALESCE_MS`].
    ///
    /// # Errors
    ///
    /// `invalid_request` naming the first threshold that breaks a rule.
    pub fn validate(&self) -> Result<()> {
        if self.flush_max_entries == 0 {
            return Err(bad_wal_setting("flush_max_entries must be positive"));
        }
        if self.flush_max_bytes == 0 {
            return Err(bad_wal_setting("flush_max_bytes must be positive"));
        }
        if self.flush_max_passages == 0 {
            return Err(bad_wal_setting("flush_max_passages must be positive"));
        }
        if self.flush_max_age_secs < MIN_WAL_FLUSH_AGE_SECS {
            return Err(bad_wal_setting("flush_max_age_secs must be positive"));
        }
        if self.hard_max_entries < self.flush_max_entries {
            return Err(bad_wal_setting(
                "hard_max_entries must be at least flush_max_entries",
            ));
        }
        if self.hard_max_bytes < self.flush_max_bytes {
            return Err(bad_wal_setting(
                "hard_max_bytes must be at least flush_max_bytes",
            ));
        }
        if self.group_coalesce_ms > MAX_WAL_GROUP_COALESCE_MS {
            return Err(bad_wal_setting(
                "group_coalesce_ms exceeds MAX_WAL_GROUP_COALESCE_MS",
            ));
        }
        Ok(())
    }
}

#[cold]
#[inline(never)]
fn bad_wal_setting(msg: &str) -> NormaError {
    NormaError::invalid_request(format!("wal settings: {msg}"))
}

/// The default [`DbSettings::draft_ttl_secs`]: 30 days.
pub const DEFAULT_DRAFT_TTL_SECS: u64 = 2_592_000;

fn is_default_draft_ttl(v: &u64) -> bool {
    *v == DEFAULT_DRAFT_TTL_SECS
}

fn is_true(v: &bool) -> bool {
    *v
}

/// Database settings (spec 07 §1). Missing fields take their defaults.
///
/// The system-of-record fields (`wal`, `draft_ttl_secs`, `changelog_uris`)
/// are omitted from the serialized form while they hold their defaults, so
/// settings that do not use them serialize exactly as before.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(default)]
pub struct DbSettings {
    /// How long every commit stays exactly replayable without a pin.
    pub retention_secs: u64,
    /// How long an unreferenced file is kept before deletion.
    pub grace_secs: u64,
    /// How long superseded state rows are kept.
    pub state_history: StateHistoryPolicy,
    /// How permission-hidden context is reported.
    pub hidden_context: HiddenContextMode,
    /// Maximum time from an erase commit to physical removal.
    pub erase_deadline_secs: u64,
    /// Compaction policy.
    pub compaction: CompactionSettings,
    /// Write-ahead log thresholds.
    #[serde(skip_serializing_if = "WalSettings::is_default")]
    pub wal: WalSettings,
    /// How long an untouched draft is kept, in seconds.
    #[serde(skip_serializing_if = "is_default_draft_ttl")]
    pub draft_ttl_secs: u64,
    /// Whether change-log rows carry node URIs.
    #[serde(skip_serializing_if = "is_true")]
    pub changelog_uris: bool,
}

impl Default for DbSettings {
    fn default() -> Self {
        Self {
            retention_secs: 2_592_000,
            grace_secs: 259_200,
            state_history: StateHistoryPolicy::Forever,
            hidden_context: HiddenContextMode::Silent,
            erase_deadline_secs: 604_800,
            compaction: CompactionSettings::default(),
            wal: WalSettings::default(),
            draft_ttl_secs: DEFAULT_DRAFT_TTL_SECS,
            changelog_uris: true,
        }
    }
}
