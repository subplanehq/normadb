//! Commit metadata of read rows, for the opt-in `committed_at` and
//! `batch_id` projections: the time of a commit and the batch that created
//! an item, resolved with one manifest read per distinct commit (served by
//! the store's shared manifest cache when it holds it) and one change-log
//! read per commit that committed more than one batch.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use futures::{StreamExt, TryStreamExt};
use normadb_canonical::ChangeRow;
use normadb_store::Manifest;
use normadb_types::{BatchId, NormaError, Result, TargetType, TimestampUs, Tx};
use normadb_write::build::DatabaseSnapshot;
use normadb_write::commit::read_change_rows;

use super::LoadedCommit;

const COMMIT_READ_CONCURRENCY: usize = 16;

/// An item, created in commit `tx`, whose creating batch a read returns.
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Created {
    pub target: TargetType,
    pub id: u64,
    pub tx: Tx,
}

/// The commit times and creating batches one response needs.
#[derive(Debug, Default)]
pub(crate) struct CommitStamps {
    times: BTreeMap<Tx, TimestampUs>,
    batches: BTreeMap<(TargetType, u64), BatchId>,
}

impl CommitStamps {
    /// The commit time of `tx`; `None` for the pending commit of an overlay.
    #[inline]
    pub(crate) fn committed_at(&self, tx: Tx) -> Option<TimestampUs> {
        self.times.get(&tx).copied()
    }

    /// The batch that created an item.
    #[inline]
    pub(crate) fn batch_id(&self, target: TargetType, id: u64) -> Option<BatchId> {
        self.batches.get(&(target, id)).cloned()
    }
}

fn change_target(entity: &str) -> Option<TargetType> {
    match entity {
        "version" => Some(TargetType::Version),
        "edge" => Some(TargetType::Edge),
        _ => None,
    }
}

impl LoadedCommit {
    /// The commit time of every commit in `times` and the creating batch of
    /// every item in `created`. A commit later than this one is the pending
    /// commit of the overlay batch: it has no time, and its items were
    /// created by the overlay batch.
    pub(crate) async fn commit_stamps(
        &self,
        times: &BTreeSet<Tx>,
        created: &[Created],
    ) -> Result<CommitStamps> {
        let committed = |tx: Tx| tx <= self.manifest.tx;
        let txs: BTreeSet<Tx> = times
            .iter()
            .copied()
            .chain(created.iter().map(|c| c.tx))
            .filter(|&tx| committed(tx))
            .collect();
        let store = &self.store;
        let reads: Vec<_> = txs
            .into_iter()
            .map(|tx| async move {
                let (m, _) = store.read_manifest_arc(tx).await?;
                Ok::<_, NormaError>((tx, m))
            })
            .collect();
        let manifests: BTreeMap<Tx, Arc<Manifest>> = futures::stream::iter(reads)
            .buffered(COMMIT_READ_CONCURRENCY)
            .try_collect()
            .await?;
        let mut stamps = CommitStamps::default();
        for &tx in times {
            if let Some(m) = manifests.get(&tx) {
                stamps.times.insert(tx, m.committed_at);
            }
        }
        let mut logged: BTreeMap<Tx, BTreeSet<(TargetType, u64)>> = BTreeMap::new();
        for c in created {
            let only = match manifests.get(&c.tx) {
                Some(m) => match m.batches.as_slice() {
                    [only] => Some(only.clone()),
                    _ => None,
                },
                None => self.overlay.clone(),
            };
            match only {
                Some(b) => {
                    stamps.batches.insert((c.target, c.id), b);
                }
                None if committed(c.tx) => {
                    logged.entry(c.tx).or_default().insert((c.target, c.id));
                }
                None => {}
            }
        }
        if logged.is_empty() {
            return Ok(stamps);
        }
        let empty = DatabaseSnapshot::empty(None);
        let empty = &empty;
        let reads: Vec<_> = logged
            .keys()
            .map(|&tx| async move {
                Ok::<_, NormaError>((tx, read_change_rows(store, tx, empty).await?))
            })
            .collect();
        let logs: Vec<(Tx, Option<Vec<ChangeRow>>)> = futures::stream::iter(reads)
            .buffered(COMMIT_READ_CONCURRENCY)
            .try_collect()
            .await?;
        for (tx, rows) in logs {
            let Some(wanted) = logged.get(&tx) else {
                continue;
            };
            for r in rows.iter().flatten().filter(|r| r.op == "add") {
                let Some(target) = change_target(&r.entity) else {
                    continue;
                };
                if wanted.contains(&(target, r.id)) {
                    stamps
                        .batches
                        .insert((target, r.id), BatchId::parse(&r.batch_id)?);
                }
            }
        }
        Ok(stamps)
    }
}
