//! `normad verify` (spec 07 §7).
//!
//! | Check | Meaning |
//! |---|---|
//! | `chain` | Every manifest `1..=head` exists, links to its predecessor's hash, and `committed_at`, `writer.epoch`, `layout_epoch` and the ID marks never decrease |
//! | `files` | Every file the head names exists with the recorded size and SHA-256; warns when the store keeps object versions, which keeps erased content readable |
//! | `rebuild` | Every sidecar and every live state patch rebuilt from canonical data, and every block digests sidecar rebuilt from the files it covers, has the recorded hash; no segment lacks a patch it needs or holds a stale one, and no sidecar is at a known older kind version (`stale`, needs rebuild) (G-REBUILD) |
//! | `invariants` | Kernel invariants K1, K2, K4, K5, K8–K12, K14, K15 and every pack invariant hold over the whole current state |
//! | `oracle` | Sampled read contexts `(D, A)` return the same eligible sets through `lookup`, and the same `omitted.undated_versions`, as a direct evaluation over the canonical tables (G-TIME, G-ACL) |
//!
//! A warning reports a store setting that weakens a guarantee without any
//! stored object being wrong, such as bucket versioning against physical
//! erasure. Warnings never fail a check.
//!
//! Every check reads objects straight from the store, bypassing the cache,
//! so tampering is seen even by a long-running process. A check that cannot
//! run (for example an unreadable head) fails with an issue instead of
//! aborting the others.
//!
//! The `invariants` check evaluates the current state as a whole, which is
//! also what `normad check` reports after activating a stricter pack (spec
//! 05 §6: activation does not revalidate existing data). K3, K6 and K7 are
//! properties of commits rather than of a state and are enforced by the
//! committer.

use std::sync::Arc;

use normadb_store::{DatabaseStore, Manifest, SegmentListRef};
use normadb_types::{ErrorCode, NormaError, Result, Tx};
use serde::{Deserialize, Serialize};

mod chain;
mod files;
mod invariants;
mod oracle;
mod rebuild;

pub use invariants::check_invariants;

/// One check of `normad verify`.
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VerifyCheck {
    /// The manifest hash chain.
    Chain,
    /// Every live file's size and hash.
    Files,
    /// G-REBUILD.
    Rebuild,
    /// Kernel and pack invariants.
    Invariants,
    /// Indexed reads against a canonical oracle.
    Oracle,
}

impl VerifyCheck {
    /// Every check, in the order `normad verify` runs them.
    pub const ALL: [Self; 5] = [
        Self::Chain,
        Self::Files,
        Self::Rebuild,
        Self::Invariants,
        Self::Oracle,
    ];

    /// The check's name.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Chain => "chain",
            Self::Files => "files",
            Self::Rebuild => "rebuild",
            Self::Invariants => "invariants",
            Self::Oracle => "oracle",
        }
    }
}

/// One finding.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct VerifyIssue {
    /// The rule that failed (`prev_sha256`, `sha256`, `K9`, `cardinality`…).
    pub rule: String,
    /// What it is about (`manifest 12`, `segments/…/rows.nrmx`,
    /// `version 42`…).
    pub target: Option<String>,
    /// What is wrong.
    pub message: String,
}

/// The result of one check.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckResult {
    /// The check.
    pub check: VerifyCheck,
    /// Whether it found nothing.
    pub passed: bool,
    /// How many objects or contexts it examined.
    pub checked: u64,
    /// Everything it found.
    pub issues: Vec<VerifyIssue>,
    /// Findings that do not fail the check.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<VerifyIssue>,
}

/// The result of `normad verify`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct VerifyReport {
    /// Whether every check passed.
    pub passed: bool,
    /// The head that was verified.
    pub tx: Tx,
    /// One result per requested check.
    pub checks: Vec<CheckResult>,
}

impl VerifyReport {
    /// The result of `check`, if it ran.
    #[must_use]
    pub fn check(&self, check: VerifyCheck) -> Option<&CheckResult> {
        self.checks.iter().find(|c| c.check == check)
    }
}

#[derive(Debug, Default)]
struct Issues {
    list: Vec<VerifyIssue>,
    warnings: Vec<VerifyIssue>,
    checked: u64,
}

impl Issues {
    fn add(&mut self, rule: &str, target: impl Into<Option<String>>, message: impl Into<String>) {
        self.list.push(VerifyIssue {
            rule: rule.to_owned(),
            target: target.into(),
            message: message.into(),
        });
    }

    fn warn(&mut self, rule: &str, target: impl Into<Option<String>>, message: impl Into<String>) {
        self.warnings.push(VerifyIssue {
            rule: rule.to_owned(),
            target: target.into(),
            message: message.into(),
        });
    }

    fn finish(self, check: VerifyCheck) -> CheckResult {
        CheckResult {
            check,
            passed: self.list.is_empty(),
            checked: self.checked,
            issues: self.list,
            warnings: self.warnings,
        }
    }
}

/// Reads manifest `tx` whole straight from the store, with the segment
/// lists its root names.
async fn read_raw_manifest(
    store: &DatabaseStore,
    tx: Tx,
) -> Result<(Manifest, Arc<[SegmentListRef]>)> {
    let (header, _, manifest) = store.read_manifest_uncached(tx).await?;
    Ok((manifest?, header.segment_lists))
}

/// Runs the requested checks against the current head.
///
/// Checks run one after another in [`VerifyCheck::ALL`] order (each one
/// fans its own reads out); duplicates in `checks` run once.
///
/// # Errors
///
/// `not_found` when the manifest log is empty, or a store error while
/// locating the head. Failures of individual checks are reported as issues,
/// never as errors.
pub async fn verify(store: &Arc<DatabaseStore>, checks: &[VerifyCheck]) -> Result<VerifyReport> {
    let head_tx = store
        .find_head_tx(None)
        .await?
        .ok_or_else(|| NormaError::new(ErrorCode::NotFound, "empty log"))?;
    let head = read_raw_manifest(store, head_tx).await;
    let mut wanted: Vec<VerifyCheck> = checks.to_vec();
    wanted.sort_unstable();
    wanted.dedup();
    let mut results = Vec::with_capacity(wanted.len());
    for check in wanted {
        let r = match (check, &head) {
            (VerifyCheck::Chain, _) => chain::check_chain(store, head_tx).await,
            (_, Err(e)) => {
                let mut i = Issues::default();
                i.add(
                    "head",
                    format!("manifest {head_tx}"),
                    format!("cannot read the head manifest: {}", e.message()),
                );
                i.finish(check)
            }
            (VerifyCheck::Files, Ok((m, lists))) => {
                Box::pin(files::check_files(store, m, lists)).await
            }
            (VerifyCheck::Rebuild, Ok((m, _))) => Box::pin(rebuild::check_rebuild(store, m)).await,
            (VerifyCheck::Invariants, Ok((m, _))) => {
                Box::pin(invariants::check_invariants(store, m)).await
            }
            (VerifyCheck::Oracle, Ok((m, _))) => Box::pin(oracle::check_oracle(store, m)).await,
        };
        results.push(r);
    }
    Ok(VerifyReport {
        passed: results.iter().all(|r| r.passed),
        tx: head_tx,
        checks: results,
    })
}
