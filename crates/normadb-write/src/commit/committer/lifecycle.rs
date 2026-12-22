use std::future::Future;
use std::sync::atomic::{AtomicU32, AtomicU8, Ordering};
use std::sync::Arc;

use crate::build::{IdRange, IdReservation};
use normadb_store::{CommitSummary, DatabaseStore, Head, Manifest, WriterInfo};
use normadb_types::{BatchId, CommitKind, ErrorCode, NormaError, Result, Sha256, TimestampUs, Tx};

use crate::commit::changelog::{encode_change_log, put_change_log, write_view, ChangeLog};
use crate::commit::group::WalFlushHook;

use super::planning::{
    arr, check_pinned_head, from_arr, not_committer, req_arr, roll_snapshot, IdCountRequest, Pool,
    RESERVE_BLOCK,
};
use super::{take_spill_fault, BatchHistory, CommitOutcome, Committer, Fence, OutcomeCache, State};

/// The `prev_drop_tx` of `m` (spec 03 §2): the last commit before it that
/// dropped a file its predecessor named, and the `prev_drop_tx` its own
/// successor will carry. `known` is the committer's record of its last
/// commit (`tx` and the `prev_drop_tx` of its successor); without a match,
/// the two manifests below `m` are read (usually from the manifest cache).
async fn drop_history(
    store: &DatabaseStore,
    known: Option<(Tx, Option<Tx>)>,
    m: &Manifest,
) -> Result<(Option<Tx>, Option<Tx>)> {
    let Some(prev_tx) = m.tx.get().checked_sub(1).and_then(Tx::new) else {
        return Ok((None, None));
    };
    let (prev, _) = store.read_manifest_arc(prev_tx).await?;
    let mine = match known {
        Some((t, d)) if t == prev_tx => d,
        _ => {
            let dropped = match prev_tx.get().checked_sub(1).and_then(Tx::new) {
                None => false,
                Some(pp) => {
                    let (before, _) = store.read_manifest_arc(pp).await?;
                    prev.drops_files_from(&before)
                }
            };
            Manifest::successor_prev_drop_tx(&prev, dropped)
        }
    };
    let next = if m.format == normadb_store::MANIFEST_FORMAT_V1 || m.drops_files_from(&prev) {
        Some(m.tx)
    } else {
        mine
    };
    Ok((mine, next))
}

impl Committer {
    /// Takes over the committer role (spec 03 §12): commits an `epoch`
    /// manifest with the head's epoch plus one, retrying if another writer
    /// commits first.
    ///
    /// # Errors
    ///
    /// Store errors reading the head or committing the manifest, `conflict`
    /// when the log keeps moving for 16 attempts, and `invalid_request` on
    /// `tx` overflow.
    pub async fn start(store: Arc<DatabaseStore>, writer_id: impl Into<String>) -> Result<Self> {
        let writer_id = writer_id.into();
        for _ in 0..16 {
            let (head, sha) = store.read_head(None).await?;
            let epoch = head.writer.epoch + 1;
            let mut m = (*head).clone();
            m.tx = head
                .tx
                .checked_next()
                .ok_or_else(|| NormaError::invalid_request("tx overflow"))?;
            m.prev_sha256 = Some(sha);
            m.committed_at = TimestampUs(TimestampUs::now().0.max(head.committed_at.0));
            m.writer = WriterInfo {
                epoch,
                id: writer_id.clone(),
            };
            m.kind = CommitKind::Epoch;
            m.batches = Vec::new();
            m.summary = CommitSummary::default();
            m.format = normadb_store::MANIFEST_FORMAT;
            let (prev_drop_tx, next_drop_tx) = drop_history(&store, None, &m).await?;
            m.prev_drop_tx = prev_drop_tx;
            match store.commit_manifest(&m).await {
                Ok(Some(new_sha)) => {
                    if let Err(e) = write_view(&store, &m, new_sha).await {
                        tracing::warn!(tx = %m.tx, error = %e, "view write failed (commit is durable)");
                    }
                    tracing::info!(epoch, tx = %m.tx, writer = %writer_id, "committer started");
                    return Ok(Self {
                        store,
                        writer_id,
                        epoch,
                        fence: AtomicU8::new(Fence::Open as u8),
                        alive: tokio::sync::watch::Sender::new(()),
                        coalesce_ms: AtomicU32::new(m.settings.wal.group_coalesce_ms),
                        state: tokio::sync::Mutex::new(State {
                            last_head: Some((m.tx, new_sha)),
                            pool: None,
                            outcomes: OutcomeCache::default(),
                            wal_outcomes: OutcomeCache::default(),
                            history: BatchHistory::default(),
                            cached_snapshot: None,
                            spill: None,
                            drop_chain: Some((m.tx, next_drop_tx)),
                            wal_floor: 0,
                            analyzers: None,
                        }),
                        flush: tokio::sync::Mutex::new(()),
                        compaction: tokio::sync::Mutex::new(()),
                        flush_hook: parking_lot::RwLock::new(None),
                    });
                }
                Ok(None) => continue,
                Err(e) if e.code() == ErrorCode::NotCommitter => continue,
                Err(e) => return Err(e),
            }
        }
        Err(NormaError::new(
            ErrorCode::Conflict,
            "could not commit an epoch manifest: the log keeps moving",
        ))
    }

    /// The store.
    #[must_use]
    pub fn store(&self) -> &Arc<DatabaseStore> {
        &self.store
    }

    /// Installs the hook called after a commit adds a write-ahead log entry
    /// (see [`WalFlushHook::wal_committed`]).
    pub fn install_flush_hook(&self, hook: Arc<dyn WalFlushHook>) {
        *self.flush_hook.write() = Some(hook);
    }

    pub(crate) fn notify_wal_committed(&self, head: &Manifest) {
        let hook = self.flush_hook.read().clone();
        if let Some(hook) = hook {
            hook.wal_committed(head);
        }
    }

    /// Serialises flushes of this database: a flush holds the guard from
    /// plan verification through its build and commit.
    pub async fn lock_flush(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.flush.lock().await
    }

    /// Serialises compactions of this database: a compaction holds the
    /// guard from reading its base through its commit, or until the files
    /// of a refused output are deleted. Whoever holds it knows that no
    /// other build still writes content read before.
    pub async fn lock_compaction(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.compaction.lock().await
    }

    /// The newest commit at or below `head` that is not data-neutral
    /// ([`CommitKind::is_data_neutral`]): an `expected_head_tx` pin on any
    /// commit from it up to `head` still holds. Walks down from `head`
    /// through the data-neutral commits on top of it, which are few and
    /// whose manifests the store caches.
    ///
    /// # Errors
    ///
    /// Store errors reading a manifest below `head`.
    pub async fn pin_floor(&self, head: &Manifest) -> Result<Tx> {
        let (mut tx, mut kind) = (head.tx, head.kind);
        while kind.is_data_neutral() {
            let Some(prev) = Tx::new(tx.get() - 1) else {
                break;
            };
            let (m, _) = self.store.read_manifest_arc(prev).await?;
            (tx, kind) = (m.tx, m.kind);
        }
        Ok(tx)
    }

    /// Checks an `expected_head_tx` pin against `head` (see
    /// [`check_pinned_head`]).
    ///
    /// # Errors
    ///
    /// `conflict` with rule `expected_head_tx` when a commit after the pin
    /// changed data; store errors.
    pub(crate) async fn check_pin(&self, head: &Manifest, pin: Option<Tx>) -> Result<()> {
        match pin {
            Some(_) => check_pinned_head(head.tx, pin, self.pin_floor(head).await?),
            None => Ok(()),
        }
    }

    /// This committer's epoch.
    #[must_use]
    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    /// This committer's writer ID.
    #[must_use]
    pub fn writer_id(&self) -> &str {
        &self.writer_id
    }

    /// Whether a newer epoch has fenced this committer out, or it was
    /// retired.
    #[must_use]
    pub fn is_fenced(&self) -> bool {
        self.fence_level() != Fence::Open
    }

    /// Retires this committer for the deletion of its database: every
    /// later call fails with `not_found` before it writes anything, and a
    /// newer epoch never fences it back to a restartable state.
    pub fn retire(&self) {
        self.raise_fence(Fence::Retired);
    }

    /// Resolves once the committer is dropped, so no operation that held
    /// it still runs. The future holds no reference to the committer.
    pub fn released(&self) -> impl Future<Output = ()> + Send + 'static {
        let mut alive = self.alive.subscribe();
        async move { while alive.changed().await.is_ok() {} }
    }

    fn fence_level(&self) -> Fence {
        Fence::of(self.fence.load(Ordering::SeqCst))
    }

    fn raise_fence(&self, to: Fence) {
        self.fence.fetch_max(to as u8, Ordering::SeqCst);
    }

    /// The error of a call on a fenced or retired committer.
    #[cold]
    #[inline(never)]
    pub(crate) fn fenced_out(&self) -> NormaError {
        match self.fence_level() {
            Fence::Retired => NormaError::new(
                ErrorCode::NotFound,
                "the database of this committer was deleted",
            ),
            Fence::Open | Fence::Fenced => not_committer(self.epoch),
        }
    }

    /// The outcome of a batch this committer committed, if any. Batches
    /// committed before this committer started are answered by
    /// [`commit_request`](Self::commit_request) and
    /// [`stage_build_and_commit`](Self::stage_build_and_commit).
    pub async fn outcome(&self, batch_id: &BatchId) -> Option<CommitOutcome> {
        self.state
            .lock()
            .await
            .outcomes
            .get(batch_id.as_str())
            .map(|(o, _)| o)
    }

    pub(crate) async fn lock(&self) -> tokio::sync::MutexGuard<'_, State> {
        self.state.lock().await
    }

    pub(crate) fn fence(&self) {
        self.raise_fence(Fence::Fenced);
    }

    pub(crate) async fn drop_history_of(
        &self,
        st: &State,
        m: &Manifest,
    ) -> Result<(Option<Tx>, Option<Tx>)> {
        self.drop_history(st, m).await
    }

    /// Reloads the head and enforces fencing (spec 03 §7 step 1, §12).
    pub(crate) async fn load_head(&self, st: &mut State) -> Result<Head> {
        if self.is_fenced() {
            return Err(self.fenced_out());
        }
        let (m, sha) = self.store.read_head(st.last_head).await?;
        if m.writer.epoch > self.epoch {
            self.fence();
            tracing::warn!(
                ours = self.epoch,
                theirs = m.writer.epoch,
                "fenced out by a newer committer"
            );
            return Err(self.fenced_out());
        }
        st.last_head = Some((m.tx, sha));
        Ok((m, sha))
    }

    /// A successor of `head` with this committer's identity.
    pub(crate) fn successor(
        &self,
        head: &Manifest,
        head_sha: Sha256,
        kind: CommitKind,
    ) -> Result<Manifest> {
        let mut m = head.clone();
        m.tx = head
            .tx
            .checked_next()
            .ok_or_else(|| NormaError::invalid_request("tx overflow"))?;
        m.prev_sha256 = Some(head_sha);
        m.committed_at = TimestampUs(TimestampUs::now().0.max(head.committed_at.0));
        m.writer = WriterInfo {
            epoch: self.epoch,
            id: self.writer_id.clone(),
        };
        m.kind = kind;
        m.batches = Vec::new();
        m.summary = CommitSummary::default();
        m.format = normadb_store::MANIFEST_FORMAT;
        Ok(m)
    }

    /// Writes the change log (if any), creates the manifest and writes the
    /// view (spec 03 §7 steps 6–8).
    pub(crate) async fn finish_commit(
        &self,
        st: &mut State,
        m: &mut Manifest,
        log: Option<&ChangeLog>,
    ) -> Result<Sha256> {
        if let Some(fault) = take_spill_fault(st) {
            st.cached_snapshot = None;
            return Err(fault);
        }
        let (prev_drop_tx, next_drop_tx) = self.drop_history(st, m).await?;
        m.prev_drop_tx = prev_drop_tx;
        let m: &Manifest = m;
        let log_bytes = log
            .map(|log| encode_change_log(m.db_id, m.tx, log, m.settings.changelog_uris))
            .transpose()?;
        if let Some(bytes) = &log_bytes {
            put_change_log(&self.store, m.tx, bytes.clone()).await?;
        }
        match self.store.commit_manifest(m).await {
            Ok(Some(sha)) => {
                st.last_head = Some((m.tx, sha));
                st.drop_chain = Some((m.tx, next_drop_tx));
                if let Some(rt) = st.spill.as_mut() {
                    rt.since_watermark = rt.since_watermark.saturating_add(1);
                }
                roll_snapshot(st, m, sha);
                if let Err(e) = write_view(&self.store, m, sha).await {
                    tracing::warn!(tx = %m.tx, error = %e, "view write failed (commit is durable)");
                }
                if let Some(bytes) = log_bytes {
                    put_change_log(&self.store, m.tx, bytes).await?;
                }
                Ok(sha)
            }
            Ok(None) => {
                let (h, _) = self.store.read_head(None).await?;
                if h.writer.epoch > self.epoch {
                    self.fence();
                    return Err(self.fenced_out());
                }
                Err(NormaError::with_details(
                    ErrorCode::Conflict,
                    format!("another writer committed tx {} first", m.tx),
                    vec![normadb_types::ErrorDetail::rule(
                        "stale_base",
                        "the head moved during the commit",
                    )],
                ))
            }
            Err(e) if e.code() == ErrorCode::NotCommitter => {
                self.fence();
                Err(e)
            }
            Err(e) => Err(e),
        }
    }

    async fn drop_history(&self, st: &State, m: &Manifest) -> Result<(Option<Tx>, Option<Tx>)> {
        drop_history(&self.store, st.drop_chain, m).await
    }

    /// Reserves IDs for a build (spec 03 §6.1). When the durable block runs
    /// low in any space, a `reserve` commit raises the marks first.
    ///
    /// # Errors
    ///
    /// `not_committer` when fenced out, `invalid_request` when a mark would
    /// overflow, and the errors of the `reserve` commit.
    pub async fn reserve_ids(&self, request: IdCountRequest) -> Result<IdReservation> {
        self.reserve_ids_pinned(request, None).await
    }

    pub(super) async fn reserve_ids_pinned(
        &self,
        request: IdCountRequest,
        pin: Option<Tx>,
    ) -> Result<IdReservation> {
        let mut st = self.state.lock().await;
        let (head, sha) = self.load_head(&mut st).await?;
        self.check_pin(&head, pin).await?;
        let head_next = arr(&head.next);
        let want = req_arr(&request);
        let block = req_arr(&RESERVE_BLOCK);
        let mut pool = st.pool.unwrap_or(Pool {
            cursor: head_next,
            limit: head_next,
        });
        for (k, &h) in head_next.iter().enumerate() {
            if pool.limit[k] > h || pool.cursor[k] > pool.limit[k] {
                pool.cursor[k] = h;
                pool.limit[k] = h;
            }
        }
        let short: Vec<usize> = (0..7)
            .filter(|&k| pool.cursor[k].saturating_add(want[k]) > pool.limit[k])
            .collect();
        if !short.is_empty() {
            let mut raised = head_next;
            for &k in &short {
                pool.cursor[k] = head_next[k];
                raised[k] = head_next[k]
                    .checked_add(want[k].max(block[k]))
                    .ok_or_else(|| NormaError::invalid_request("ID mark overflow"))?;
                pool.limit[k] = raised[k];
            }
            let mut m = self.successor(&head, sha, CommitKind::Reserve)?;
            m.next = from_arr(raised)?;
            self.finish_commit(&mut st, &mut m, None).await?;
            tracing::debug!(tx = %m.tx, "reserved a new ID block");
        }
        let range = |k: usize| IdRange {
            start: pool.cursor[k],
            end: pool.cursor[k] + want[k],
        };
        let r = IdReservation {
            node_id: range(0),
            version_id: range(1),
            edge_id: range(2),
            mention_id: range(3),
            review_id: range(4),
            acl_set_id: range(5),
            segment_id: range(6),
        };
        for (c, w) in pool.cursor.iter_mut().zip(want) {
            *c += w;
        }
        st.pool = Some(pool);
        drop(st);
        Ok(r)
    }
}
