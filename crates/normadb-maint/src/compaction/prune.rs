use std::collections::{BTreeMap, BTreeSet};

use normadb_store::{DatabaseStore, Manifest};
use normadb_types::{StateHistoryPolicy, TimestampUs, Tx};
use normadb_write::build::segment::SegmentData;
use normadb_write::build::SnapshotView;

use crate::fanout::{join_ordered, IO_CONCURRENCY};

use super::fold::Protected;

/// Resolves and caches the `committed_at` of commits.
#[derive(Debug)]
struct CommitTimes<'a> {
    store: &'a DatabaseStore,
    cache: BTreeMap<Tx, Option<TimestampUs>>,
}

impl CommitTimes<'_> {
    /// Reads the manifests of every uncached commit in `txs` concurrently
    /// (bounded), so [`CommitTimes::get`] then answers from the cache. A
    /// manifest that cannot be read caches `None`, as `get` does.
    async fn prefetch(&mut self, txs: impl IntoIterator<Item = Tx>) {
        let missing: BTreeSet<Tx> = txs
            .into_iter()
            .filter(|t| !self.cache.contains_key(t))
            .collect();
        if missing.is_empty() {
            return;
        }
        let store = self.store;
        let reads: Vec<_> = missing
            .iter()
            .map(|&tx| async move {
                store
                    .read_manifest_arc(tx)
                    .await
                    .ok()
                    .map(|(m, _)| m.committed_at)
            })
            .collect();
        let times = join_ordered(reads, IO_CONCURRENCY).await;
        self.cache.extend(missing.into_iter().zip(times));
    }

    async fn get(&mut self, tx: Tx) -> Option<TimestampUs> {
        if let Some(t) = self.cache.get(&tx) {
            return *t;
        }
        let t = self
            .store
            .read_manifest_arc(tx)
            .await
            .ok()
            .map(|(m, _)| m.committed_at);
        self.cache.insert(tx, t);
        t
    }
}

/// Prunes superseded state rows of one table in place; returns how many.
///
/// `key` gives the item, `tx` the row's commit; `created` gives the item's
/// creation commit (whose row is kept); `keep_item` is true for protected
/// items.
#[expect(
    clippy::too_many_arguments,
    reason = "one accessor per column keeps the four call sites declarative"
)]
async fn prune_table<R, K: Ord + Copy>(
    rows: &mut Vec<R>,
    key: impl Fn(&R) -> K,
    tx: impl Fn(&R) -> Tx,
    latest: impl Fn(K) -> Option<Tx>,
    created: impl Fn(K) -> Option<Tx>,
    keep_item: impl Fn(K) -> bool,
    cutoff: TimestampUs,
    times: &mut CommitTimes<'_>,
) -> u64 {
    let candidates: Vec<(usize, Tx)> = rows
        .iter()
        .enumerate()
        .filter_map(|(i, r)| {
            let (k, t) = (key(r), tx(r));
            let keep = keep_item(k) || latest(k).is_none_or(|l| t >= l) || created(k) == Some(t);
            (!keep).then_some((i, t))
        })
        .collect();
    if candidates.is_empty() {
        return 0;
    }
    times.prefetch(candidates.iter().map(|&(_, t)| t)).await;
    let mut drop = vec![false; rows.len()];
    for (i, t) in candidates {
        if times.get(t).await.is_some_and(|at| at < cutoff) {
            if let Some(d) = drop.get_mut(i) {
                *d = true;
            }
        }
    }
    let n = drop.iter().filter(|d| **d).count();
    let mut it = drop.into_iter();
    rows.retain(|_| !it.next().unwrap_or(false));
    u64::try_from(n).unwrap_or(u64::MAX)
}

/// Applies `state_history` to the merged input rows.
pub(super) async fn prune_state_history(
    store: &DatabaseStore,
    base: &Manifest,
    snap: &dyn SnapshotView,
    protected: &Protected,
    data: &mut SegmentData,
) -> u64 {
    let StateHistoryPolicy::Seconds(n) = base.settings.state_history else {
        return 0;
    };
    let micros = i64::try_from(n)
        .unwrap_or(i64::MAX)
        .saturating_mul(1_000_000);
    let cutoff = TimestampUs(base.committed_at.0.saturating_sub(micros));
    let mut times = CommitTimes {
        store,
        cache: BTreeMap::new(),
    };
    let mut pruned = 0;
    pruned += prune_table(
        &mut data.version_state,
        |r| r.version_id,
        |r| r.tx,
        |k| {
            snap.version(k)
                .and_then(|e| e.states.last().map(|s| s.row.tx))
        },
        |k| snap.version_content(k).map(|c| c.created_tx),
        |k| protected.version(snap, k),
        cutoff,
        &mut times,
    )
    .await;
    pruned += prune_table(
        &mut data.edge_state,
        |r| r.edge_id,
        |r| r.tx,
        |k| snap.edge(k).and_then(|e| e.states.last().map(|s| s.row.tx)),
        |k| snap.edge_content(k).map(|c| c.created_tx),
        |k| protected.edges.contains(&k),
        cutoff,
        &mut times,
    )
    .await;
    pruned += prune_table(
        &mut data.mention_state,
        |r| r.mention_id,
        |r| r.tx,
        |k| {
            snap.mention(k)
                .and_then(|e| e.states.last().map(|s| s.row.tx))
        },
        |k| snap.mention_content(k).map(|c| c.created_tx),
        |k| protected.mentions.contains(&k),
        cutoff,
        &mut times,
    )
    .await;
    pruned += prune_table(
        &mut data.node_state,
        |r| r.node_id,
        |r| r.tx,
        |k| snap.node(k).and_then(|e| e.states.last().map(|s| s.row.tx)),
        |_| None,
        |k| protected.nodes.contains(&k),
        cutoff,
        &mut times,
    )
    .await;
    pruned
}
