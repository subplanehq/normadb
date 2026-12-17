use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use super::handle::DbHandle;
use super::registry::Registry;
use super::{mono_ms, AppState, OVERLAY_BASE_IDLE, REAPER_MAX_INTERVAL};

/// What one pass of [`AppState::reap_idle`] did.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct ReapReport {
    /// Idle committers stopped (their handles stay open).
    pub committers_evicted: usize,
    /// Idle handles evicted.
    pub handles_evicted: usize,
    /// Idle query-engine overlay bases dropped.
    pub overlay_bases_dropped: usize,
}

impl AppState {
    /// Removes the least recently used idle handles until at most
    /// `max_open_databases` stay open (fewer evictions when too few are
    /// idle). The databases stay known. Returns the evicted handles.
    pub(super) fn evict_idle(&self, registry: &mut Registry) -> Vec<Arc<DbHandle>> {
        let mut evicted = Vec::new();
        if let Some(max) = self.config.max_open_databases {
            let max = max.max(1);
            while registry.open.len() > max {
                let victim = registry
                    .open
                    .iter()
                    .filter(|(_, entry)| entry.is_idle())
                    .min_by_key(|(_, entry)| entry.last_used.load(Ordering::Relaxed))
                    .map(|(name, _)| name.clone());
                let Some(entry) = victim.and_then(|name| registry.open.remove(&name)) else {
                    break;
                };
                evicted.push(entry.handle);
            }
        }
        self.metrics.set_databases_open(registry.open.len());
        evicted
    }

    /// Counts the evictions and releases, in the background, the reader
    /// leases the evicted handles published, unless a database was opened
    /// again meanwhile (the new handle then owns the lease).
    pub(super) fn after_eviction(&self, evicted: Vec<Arc<DbHandle>>) {
        if evicted.is_empty() {
            return;
        }
        self.metrics.record_evictions(evicted.len());
        for handle in &evicted {
            tracing::info!(db = %handle.name, "evicted an idle database handle");
        }
        let leased: Vec<_> = evicted
            .into_iter()
            .filter_map(|handle| {
                handle
                    .published_lease()
                    .map(|lease| (handle.name.clone(), lease.clone()))
            })
            .collect();
        if leased.is_empty() {
            return;
        }
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => {
                let registry = Arc::clone(&self.registry);
                drop(runtime.spawn(async move {
                    for (name, lease) in leased {
                        let reopened = registry.read().open.contains_key(&name);
                        if reopened {
                            continue;
                        }
                        if let Err(e) = lease.release().await {
                            tracing::warn!(db = %name, reader = %lease.reader_id(),
                                error = %e, "cannot release the lease of an evicted database");
                        }
                    }
                }));
            }
            Err(_) => tracing::warn!(
                evicted = leased.len(),
                "no runtime to release the leases of evicted databases; they expire instead"
            ),
        }
    }

    /// Before `handle` starts a committer, stops the least recently written
    /// idle committers of other databases so at most
    /// `max_active_committers` run.
    pub fn make_room_for_committer(&self, handle: &DbHandle) {
        let Some(max) = self.config.max_active_committers else {
            return;
        };
        if handle.committer_started() {
            return;
        }
        let evicted = self.enforce_committer_cap(max.max(1), Some(handle.name.as_str()));
        if evicted > 0 {
            tracing::debug!(db = %handle.name, evicted, "stopped idle committers to make room");
        }
    }

    /// Stops the least recently written idle committers until at most
    /// `max` run (counting `keep`'s, which is never stopped, as one).
    /// Returns how many were stopped.
    pub fn enforce_committer_cap(&self, max: usize, keep: Option<&str>) -> usize {
        let mut active: Vec<(u64, String)> = self
            .open_database_names()
            .into_iter()
            .filter_map(|name| {
                if keep == Some(name.as_str()) {
                    return None;
                }
                let handle = self.peek_database(&name)?;
                handle
                    .committer_started()
                    .then(|| (handle.last_write_at(), name))
            })
            .collect();
        let limit = if keep.is_some() {
            max.saturating_sub(1)
        } else {
            max
        };
        if active.len() <= limit {
            return 0;
        }
        active.sort_by_key(|(at, _)| *at);
        let mut excess = active.len().saturating_sub(limit);
        let mut evicted = 0usize;
        for (_, name) in &active {
            if excess == 0 {
                break;
            }
            let Some(handle) = self.peek_database(name) else {
                continue;
            };
            if handle.evict_committer() {
                excess -= 1;
                evicted += 1;
            }
        }
        evicted
    }

    /// One pass of the idle reaper: stops committers idle for
    /// `committer_idle_secs` and those beyond `max_active_committers`
    /// (keeping their handles open), drops overlay bases unused for
    /// [`OVERLAY_BASE_IDLE`], and evicts handles idle for
    /// `handle_idle_secs` (their published leases are deleted in the
    /// background).
    pub fn reap_idle(&self) -> ReapReport {
        let now = mono_ms();
        let mut report = ReapReport::default();
        let committer_ttl = self
            .config
            .committer_idle_secs
            .map(|secs| secs.saturating_mul(1000));
        for name in self.open_database_names() {
            let Some(handle) = self.peek_database(&name) else {
                continue;
            };
            if let Some(ttl) = committer_ttl {
                if handle.committer_started()
                    && now.saturating_sub(handle.last_write_at()) >= ttl
                    && handle.evict_committer()
                {
                    report.committers_evicted += 1;
                }
            }
            if handle.engine.evict_idle_overlay_base(OVERLAY_BASE_IDLE) {
                report.overlay_bases_dropped += 1;
            }
        }
        if let Some(max) = self.config.max_active_committers {
            report.committers_evicted += self.enforce_committer_cap(max.max(1), None);
        }
        if let Some(secs) = self.config.handle_idle_secs {
            report.handles_evicted = self.evict_idle_handles(secs.saturating_mul(1000), now);
        }
        report
    }

    /// Evicts every idle handle untouched for `ttl_ms`.
    fn evict_idle_handles(&self, ttl_ms: u64, now: u64) -> usize {
        let mut registry = self.registry.write();
        let victims: Vec<String> = registry
            .open
            .iter()
            .filter(|(_, e)| {
                e.is_idle() && now.saturating_sub(e.touched_ms.load(Ordering::Relaxed)) >= ttl_ms
            })
            .map(|(n, _)| n.clone())
            .collect();
        let evicted: Vec<Arc<DbHandle>> = victims
            .iter()
            .filter_map(|n| registry.open.remove(n))
            .map(|e| e.handle)
            .collect();
        self.metrics.set_databases_open(registry.open.len());
        drop(registry);
        let n = evicted.len();
        self.after_eviction(evicted);
        n
    }

    /// How often the idle reaper runs: every [`REAPER_MAX_INTERVAL`], or
    /// half the shortest configured idle timeout (at least 1 s).
    #[must_use]
    pub fn idle_reaper_interval(&self) -> Duration {
        let mut secs = REAPER_MAX_INTERVAL.as_secs();
        for s in [
            self.config.committer_idle_secs,
            self.config.handle_idle_secs,
        ]
        .into_iter()
        .flatten()
        {
            secs = secs.min((s / 2).max(1));
        }
        Duration::from_secs(secs)
    }
}
