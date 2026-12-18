# TLA+ models of reclamation and the database lifecycle

Two TLC-checked models derived from the Rust code at `90aa0b7`:

- `NormadLifecycle.tla`: `normad` database handles, committers and their
  retirement, idle eviction, the `DELETE /v1/databases/{db}` protocol with
  `delete_data`, `create_lock`, request timeouts, and one or two `normad`
  nodes sharing one store prefix.
- `GcLiveness.tla`: two-phase GC (plan, then sweep with a fresh liveness
  check and a last-modified grace check), the retention floor, reader leases
  with expiry, commit pins, and writers whose uploads are in flight.

Physical erasure is not modelled. See [What is not verified](#what-is-not-verified)
for what reading the code found about it.

The `.tla` and `.cfg` files carry no comments, following the repository
rule. All explanation is in this file.

## Running

```sh
J=~/.local/opt/jdk21/bin/java
T=~/.local/opt/tla/tla2tools.jar
systemd-run --user --scope -p MemoryMax=2500M -- \
  $J -Xmx1800m -cp $T tlc2.TLC -workers 2 -noGenerateSpecTE -config LifecycleSingle.cfg NormadLifecycle.tla
```

Use the same command with any `.cfg` below, passing `GcLiveness.tla` for
the `Gc*.cfg` files. Every configuration sets `CHECK_DEADLOCK FALSE`
because both models end in states where nothing more happens (deleted
database, clock at its bound).

## Results

TLC 2026.12.16, 2 workers, `-Xmx1800m`. "Expected" means what the
configuration is meant to show.

| Config | Model | Expected | Result | Distinct states | Wall |
|---|---|---|---|---|---|
| `LifecycleSingle` | lifecycle, 1 node, no eviction, no hang | holds | all invariants and both liveness properties hold | 124 (full) | 1 s |
| `LifecyclePlanted` | `LifecycleSingle` + planted bug: DELETE skips the wait | violation | `DeleteLeavesNothing` violated, depth 8 | 83 | 1 s |
| `LifecycleGap1` | 2 nodes | gap 1 | `NoCommitAfterDelete` violated, depth 12 | 1,528 | 1 s |
| `LifecycleGap1Ghost` | 2 nodes | gap 1 (new commit into an empty prefix) | `NoCommitIntoEmptyPrefix` violated, depth 11 | 1,007 | 1 s |
| `LifecycleGap2` | 1 node, eviction on | gap 2 | `NoCommitAfterDelete` violated, depth 15 | 3,034 | 1 s |
| `LifecycleGap3Hang` | 1 node, a holder can hang, no timeout | gap 3 | `DeleteCompletes` violated (lasso); `CreateNotStarved` fails on the same lasso | 156 (full) | 1 s |
| `LifecycleGap3Timeout` | 1 node, request timeout, 1 client retry | gap 3, variant | `NoWriteAfterDelete` violated, depth 14 | 304 | 2 s |
| `GcBaseline` | GC, compressed time scale | holds | all invariants hold | 2,170,917 (full) | 17 s |
| `GcScaledBaseline` | GC, realistic time ordering | holds | all invariants hold | 5,675,303 (full) | 43 s |
| `GcPlantedIgnoreLeases` | `GcBaseline` + planted bug: liveness ignores leases | violation | `ProtectedReadsSafe` violated, depth 12 | 67,185 | 2 s |
| `GcPinRace` | pins as coded (check, then create) | pin race | `PinnedIntact` violated, depth 11 | 64,864 | 1 s |
| `GcPinRaceAtomic` / `GcScaledPinRace` | pins created in one atomic step | still racy? | `PinnedIntact` still violated, depth 10 / 13 | 21,298 / 489,526 | 2 s / 4 s |
| `GcSlowWriter` | upload-to-commit delay ≥ `grace` | timing assumption | `HeadIntact` violated, depth 8 | 3,646 | 1 s |
| `GcLeaseSkew` / `GcScaledLeaseSkew` | GC clock ahead of the store | doc mismatch | `ProtectedReadsSafe` violated, depth 12 / 15 | 127,338 / 1,200,027 | 2 s / 8 s |
| `GcLongRead` / `GcScaledLongRead` | read longer than the lease TTL, no renewal | timing assumption | `ProtectedReadsSafe` violated, depth 15 / 16 | 736,253 / 2,495,025 | 5 s / 16 s |
| `GcLeaseWriteFails` / `GcScaledLeaseWriteFails` | lease write fails, read goes on | timing assumption | `ProtectedReadsSafe` violated, depth 12 / 16 | 84,016 / 2,516,147 | 2 s / 18 s |

"(full)" means TLC explored the whole state space. For a violation, the
count is what TLC had explored when it stopped at the shortest
counterexample (breadth-first search).

### Bounds

- Lifecycle: `MaxHandles = 3`, `MaxCommitters = 3` (the writer epoch is
  bounded by the same number), one request slot per node, one DELETE with
  at most `MaxRetries` client retries, one pending create/mount request
  competing for `create_lock`.
- GC, compressed scale: `MaxTx = 3`, `Files = {1, 2, 3}`, `MaxTime = 5`,
  `Retention = 1`, `Grace = 1`, `Ttl = 2`, `MaxRead = 2`,
  `MaxWriterDelay = 0`.
- GC, scaled (`GcScaled*`): `MaxTime = 6`, `Retention = 3 > Grace = 2 >
  Ttl = 1 = MaxRead`, `MaxWriterDelay = 1 < Grace`. This keeps the order of
  the defaults: `retention_secs` 30 d > `grace_secs` 3 d
  (`crates/normadb-types/src/model/settings.rs:240`) > lease TTL 300 s
  (`crates/normadb-store/src/records.rs:170`) > request timeout 60 s
  (`crates/normad/src/config/server.rs:30`).

### Fairness

Only the liveness properties of the lifecycle model (`DeleteCompletes`,
`CreateNotStarved`) use fairness. `Spec` has weak fairness on:

- the steps of DELETE;
- a request ending normally, failing on a retired handle, or failing on a
  missing head;
- a committer's fence check and its write;
- a background flush task's check and its write;
- `ReqTimeout` (a hung request is cut off when the server has a request
  timeout);
- the create/mount request taking `create_lock`.

There is no fairness on starting requests, eviction, or `ReqHang`. A hung
holder therefore stays hung unless `RequestTimeout` holds. The GC model is
checked for safety only.

## The lifecycle model (`NormadLifecycle.tla`)

### State and code map

| Model element | Code |
|---|---|
| `reg[n]`, `cur[n]` (registry: open / evicted / unknown) | `Registry` `crates/normad/src/state/registry.rs`, `AppState::unmount` `crates/normad/src/state/mod.rs` |
| `hSlot[h]` Stopped / Running / Retired, `hStarted[h]` | `CommitterSlot`, `DbHandle::started` `crates/normad/src/state/committer.rs:17`, `crates/normad/src/state/handle.rs` |
| `ReqCommitterStart`: epoch commit, `headEpoch + 1`, pushed to `started` | `DbHandle::committer` `crates/normad/src/state/committer.rs:226`, `started.push` `:244`, `Committer::start` `crates/normadb-write/src/commit/committer/lifecycle.rs:63` |
| `ReqCommitterRetired` | `CommitterSlot::Retired => return Err(self.deleted())` `crates/normad/src/state/committer.rs:230` |
| `ReqCheck` (fence and epoch check), then `ReqLand` (manifest write) as two steps | `Committer::load_head` `crates/normadb-write/src/commit/committer/lifecycle.rs:234`, then many awaits, then `commit_manifest` `crates/normadb-store/src/log/commits.rs:34` (epoch re-checked against the predecessor, `put_if_absent` `:97`) |
| `HeadVisible(h) == data \/ hGhost[h]` | `find_head_tx` falls back to the store's in-memory `published_head` `crates/normadb-store/src/log/head.rs:25`, and `read_manifest_arc` is served from the process-wide manifest cache `crates/normadb-store/src/log.rs:246` |
| `ReqUnfencedWrite` (a write that checks no fence) | lease renewal in `DbHandle::read_lease` `crates/normad/src/state/committer.rs:168`, GC plan writes in `gc_once` `crates/normad/src/maintenance.rs:397` |
| `task[c]` (a background flush holding its own `Arc<Committer>`) | `WalFlusher::wal_committed` `crates/normad/src/maintenance.rs:301`, `stop_committer` `crates/normad/src/state/committer.rs:122` |
| `EvictCommitter` | `DbHandle::evict_committer` `crates/normad/src/state/committer.rs:77` |
| `EvictHandle` | `OpenDatabase::is_idle` `crates/normad/src/state/registry.rs:38`, `evict_idle_handles` `crates/normad/src/state/maintenance.rs:188` |
| `ReqStartReopen` | `AppState::reopen` `crates/normad/src/state/mount.rs:99`; under `db_root` the `_deleting.json` probe `crates/normad/src/state/mount.rs:69` |
| `DelStart` (take `create_lock`, open or reopen the handle, unmount) | `delete_db` `crates/normad/src/routes/admin.rs:304`, `create_lock` `:332`, `unmount_open` `:401` |
| `DelMark` | `write_deleting_marker` `crates/normad/src/routes/admin.rs:358` |
| `DelRetire`, `DelWaitOver` | `DbHandle::retire` `crates/normad/src/state/committer.rs:51`, the wait `:67`, `Committer::retire` `crates/normadb-write/src/commit/committer/lifecycle.rs:172` |
| `DelObjects`, `DelMarkers` | `delete_database_objects` `crates/normad/src/state/store.rs:81` (everything, then `_normadb.json`, then `_deleting.json`) |
| `DelAbort` (request timeout aborts DELETE) | `run_guarded` `crates/normad/src/middleware.rs:38`, default 60 s |
| retry after an abort: no handle, store from `db_root`, no wait | `(None, true) => Some(root_store(..))` `crates/normad/src/routes/admin.rs:342` |
| `cr`, `CreateGetsLock` | `create_db`/`mount_db`/`unmount_db` take the same `create_lock` (`crates/normad/src/routes/admin.rs:89`, `:469`, `:522`) |

What is abstracted away: object contents, transaction numbers, batches (a
running batch makes unmount return `409 Busy`, which changes nothing), the
group committer (folded into its committer), the order in which objects are
deleted (one atomic `DelObjects` step), lease release on unmount, and the
manifest cache size (once a node has committed, its cached head stays
visible to it, `hGhost`). `delete_data = false` is a plain unmount and is
not modelled.

### Properties

- `NoWriteAfterDelete`: no write (commit, lease or GC plan) lands in the
  prefix after DELETE returned.
- `NoCommitAfterDelete`: no committer manifest write lands after DELETE
  returned.
- `NoCommitIntoEmptyPrefix`: no committer passes its head check after
  DELETE returned and the objects are gone.
- `DeleteLeavesNothing`: when DELETE has returned, no object, marker or
  tombstone is left.
- `DeleteCompletes` (`<>delDone`) and `CreateNotStarved`
  (`cr = "pending" ~> cr = "done"`).

### Single node: f803d71 holds

`LifecycleSingle` (one node, no idle eviction, no hang) satisfies every
property above. That is the scope f803d71 fixed: DELETE retires the slot
and every committer in the handle's `started` list, then waits until the
handle and those committers are dropped, before deleting.

### Planted bug: DELETE does not wait

`PlantNoWait` makes `DelRetire` go straight to deletion. TLC finds:

```text
1 Init               reg[a]=open, data, marker
2 ReqStartOpen(a)    a request holds handle 1
3 DelStart           create_lock taken, handle 1 unmounted
4 DelMark            _deleting.json written
5 DelRetire          slot Retired, no wait
6 DelObjects         objects deleted
7 ReqUnfencedWrite   the request renews its lease: an object reappears
8 DelMarkers         DELETE returns 200 with an object left in the prefix
```

The fix is reverted (`PlantNoWait = FALSE` everywhere else).

### Backlog gap 1: another node's committer: REAL

`LifecycleGap1Ghost` trace (node `b` shares the store and has the database
open):

```text
2  ReqStartOpen(b)      b serves a write
3  ReqCommitterStart(b) b's committer commits its epoch manifest; b's store
                        publishes that tx and caches the manifest
4  DelStart (on a) .. 9 DelMarkers: DELETE returns; prefix empty
10 ReqCheck(b)          b's committer passes load_head on the empty prefix
```

`LifecycleGap1` then shows the manifest write itself landing (step 11,
`ReqLand(b)`, `lateWrites = {"commit"}`). The shortest
`NoWriteAfterDelete` trace is even simpler: node `b` serves a read after
DELETE, and `read_lease` rewrites `leases/<reader>.json`.

Code path: nothing on node `b` reads `_deleting.json` once a handle is
open. The marker is checked only when a handle is opened from `db_root`
(`crates/normad/src/state/mount.rs:69`). `commit_manifest` never checks it
(`crates/normadb-store/src/log/commits.rs:34`). DELETE also deletes the
marker last (`crates/normad/src/state/store.rs:81`), so once DELETE has
returned there is nothing left for `b` to find.

The backlog says the other node is "only stopped by `_deleting.json`". The
code is weaker than that: the other node is not stopped at all.
`find_head_tx` returns the store's `published_head` when the listing is
empty (`crates/normadb-store/src/log/head.rs:25`), and `read_manifest_arc`
serves that manifest and its predecessor from the shared manifest cache
(`crates/normadb-store/src/log.rs:246`). So `load_head` and the
predecessor check in `commit_manifest` both pass, and `put_if_absent`
creates `manifests/<tx+1>.json` in the deleted prefix. The segment, WAL
and change-log objects written before the manifest, and `_head.json` after
it, land there too. Unfenced writes need not
even that: lease renewals from reads, and `gc_once` (plan objects and
deletes) on `b`.

Consequence: objects reappear after a successful DELETE. A later
`create_database` at that location is refused, because it "refuses a
location that already holds a manifest log" (f803d71).

### Backlog gap 2: a committer of an evicted handle: REAL

`LifecycleGap2` trace (one node):

```text
2-4  ReqStartOpen, ReqCommitterStart, ReqCheck   handle 1 starts committer 1
5    ReqLand            a WAL commit; WalFlusher::wal_committed spawns a
                        background flush that holds Arc<Committer 1>
6    EvictHandle(a)     handle 1 is idle (strong_count == 1, no batch) and
                        evicted; committer 1 survives in the task
7    TaskCheck(1)       the flush passes load_head
8    DelStart           DELETE reopens the database: new handle 2, whose
                        started list is empty
9-11 DelMark, DelRetire, DelWaitOver
                        retires handle 2 and waits only for handle 2
12   DelObjects
13   DelMarkers         DELETE returns
14   TaskLand(1)        committer 1 (never retired, fence Open) commits its
                        flush into the deleted prefix
```

Code path: `OpenDatabase::is_idle` counts only references to the handle
(`crates/normad/src/state/registry.rs:38`). The background flush holds the
committer, not the handle (`crates/normad/src/maintenance.rs:301`, also
`stop_committer` `crates/normad/src/state/committer.rs:122`). The evicted
handle's `started` list is dropped along with that handle. The reopened
handle starts with an empty list (`crates/normad/src/state/committer.rs:244`),
so `retire` neither fences committer 1 nor waits for it.

### Backlog gap 3: an unbounded wait: REAL, two forms

1. `LifecycleGap3Hang` (`request_timeout_secs = 0`, or any background
   holder, which no request timeout bounds): a request holding the handle
   hangs before DELETE retires it. `DelWaitOver` is never enabled, so
   DELETE stutters forever in `wait` while holding `create_lock`. TLC
   reports the lasso for `DeleteCompletes`. `CreateNotStarved` fails on
   the same behaviour: every `create`, `mount`, `unmount` and `DELETE` on
   that node, for every database, blocks behind the one `create_lock`
   (`crates/normad/src/routes/admin.rs:89`, `:332`, `:469`, `:522`).

   Holders with no timeout include the periodic maintenance loops and
   dirty-pass runs (`crates/normad/src/maintenance.rs`: `peek_database`,
   then `run_task`). They hold the handle across object-store calls.

2. `LifecycleGap3Timeout` (the default 60 s request timeout): the timeout
   aborts DELETE inside the wait (`crates/normad/src/middleware.rs:38`) and
   frees `create_lock`. The handle is already unmounted and Retired. The
   client retries. The database is no longer known, so the retry takes the
   `(None, true)` branch (`crates/normad/src/routes/admin.rs:342`): there is
   no handle to retire and nothing to wait for, so it deletes at once. The
   original slow holder still holds the retired handle and can still write
   without a fence check:

   ```text
   2  ReqStartOpen(a)        a slow request holds handle 1
   3-5 DelStart, DelMark, DelRetire   DELETE waits
   6  DelAbort               request timeout; create_lock released
   7-11 DelStart .. DelMarkers        the retry deletes without waiting
   12 ReqUnfencedWrite(a)    the slow request's write lands afterwards
   ```

   The bounded wait therefore costs the guarantee: after a timed-out first
   attempt, a successful retry no longer means that nothing in this
   process can still write.

## The GC model (`GcLiveness.tla`)

### State and code map

| Model element | Code |
|---|---|
| `FloorAt(clock) = min(retention floor, unexpired lease tx_min, head)` | `compute_liveness` `crates/normadb-maint/src/gc.rs:526`, lease floor `:537`, `find_floor` `:545` |
| `LiveAt`: files of commits in `[floor, head]` and of pinned commits | `liveness_commits`, `read_pinned`, `pinned.insert` `crates/normadb-maint/src/gc.rs:555` |
| `GcPlan`: `exists \ LiveAt(GcNow)`, one outstanding plan | `gc_plan` `crates/normadb-maint/src/gc.rs:678`, `write_gc_plan` `:723` |
| `GcSweepStart`: plan due after `Grace`, fresh liveness snapshot, `settledBy = GcNow - Grace` | `sweep` `crates/normadb-maint/src/gc.rs:826`, `settled_by` `:836`, `due` `:848`, `is_live` `:905` |
| `GcDelete`: one file per step, kept while `mtime > settledBy` | `delete_existing` `crates/normadb-maint/src/gc_delete.rs:68` |
| `GcNow == now + GcSkew` | every caller passes the GC node's local `TimestampUs::now()`: `gc_once` `crates/normad/src/maintenance.rs:397`, the CLI, the erasure pipeline |
| lease expiry `clock > lm + Ttl` | `lease_expired` `crates/normadb-store/src/records.rs:213` |
| `ReaderChoose`, `ReaderLease`, `ReaderRead` | `DbHandle::read_lease` `crates/normad/src/state/committer.rs:168`: the lease is written when never written, due, or not covering `tx`; a failed write is logged and the read goes on (`:189`) |
| `PinCheck`, then `PinPut` | `create_pin`: `fully_retained` `crates/normadb-maint/src/pins.rs:55`, then `store.create_pin` `:73` |
| `Upload`, then `Commit` (may drop any subset of the head's files) | segment upload followed by `commit_manifest`, e.g. `execute_wal_flush` and the batch path |

What is abstracted away: tx numbers beyond 3, multipart uploads, drafts,
staging, change logs, views, erasure-forced files, plan immutability per
head (the model keeps at most one outstanding plan), the stop-serving rule
after 240 s (reads are bounded by `MaxRead` instead), and renewals, which
are off (`AllowRenew = FALSE`): `normad` renews only when a read arrives,
and `LeaseManager::spawn_renewal` (`crates/normadb-maint/src/leases.rs:295`)
has no caller in `normad`.

### Properties

- `HeadIntact`: every file the head names exists.
- `RetainedIntact`: every file named by a commit in `[retention floor,
  head]` exists (floor by the GC's clock).
- `PinnedIntact`: every file of every pinned commit exists.
- `ProtectedReadsSafe`: a read never finds a file missing when the commit
  it reads was inside retention (by store time) when its lease was
  written.

### What holds

`GcBaseline` and `GcScaledBaseline` explore the full state space and hold:
GC never deletes a file named by the head or by a retained commit, and a
read protected by a lease is safe. Both results rest on these assumptions:

- (a) the GC clock equals the store clock;
- (b) a writer commits within `grace` of uploading;
- (c) a read lasts at most the lease TTL;
- (d) the lease write succeeds;
- (e) no pins.

Each assumption is load-bearing: dropping any one of them gives a
counterexample below.

### Planted bug: liveness ignores leases

With `PlantIgnoreLeases`, `GcPlantedIgnoreLeases` fails `ProtectedReadsSafe`
in 12 steps:

```text
ReaderChoose tx 1 -> ReaderLease (tx_min 1) -> Commit tx 2 drops file 1
-> GcPlan {1} -> Tick -> GcSweepStart -> GcDelete 1 -> ReaderRead misses file 1
```

`PlantIgnoreLeases = FALSE` in every other configuration.

### Pin creation races the sweep: REAL (narrow window)

`GcPinRace`:

```text
Commit tx 2 drops file 1 -> PinCheck(1): file 1 exists -> GcPlan {1}
-> Tick -> GcSweepStart (liveness read: no pin yet) -> PinPut(1)
-> GcDelete 1: pinned commit 1 has lost its file
```

`create_pin` checks `fully_retained` and then creates the pin
(`crates/normadb-maint/src/pins.rs:55`, `:73`). `sweep` computes liveness
once, at its start, and then deletes sequentially. A pin created after that
point is not seen. `GcPinRaceAtomic` shows that making creation atomic does
not help: the window is between the sweep's liveness read and its deletes.
The client receives `201` for a pin whose commit then fails with
`replay_unavailable`, which breaks the G-REPLAY promise for pinned
commits. The window needs the commit to be already unretained, planned at
least `grace_secs` earlier, and the pin to land during a sweep. A fix needs
a pin that becomes effective only after every sweep that began before it
has finished (for example, re-check `fully_retained` after one sweep
interval), or a sweep that re-reads pins before each delete together with
a pin re-check after creation.

### Writer upload-to-commit delay vs `grace_secs`: TIMING ASSUMPTION

`GcSlowWriter` (delay 1 = `Grace`):

```text
Upload 2 -> GcPlan {2} (unreferenced) -> Tick -> GcSweepStart
-> Commit tx 2 names file 2 -> GcDelete 2: the head names a deleted file
```

The only guard is the last-modified check (`gc_delete.rs:68`). Committed
data is lost if a writer commits more than `grace_secs` after uploading,
or if a sweep runs with `force_grace_override` (`normad gc sweep --force`)
while any writer is active. With the 3-day default this is far-fetched. It
is reachable for databases configured with a small `grace_secs` (the test
suites use `grace_secs: 0`).

### GC uses the local clock where the code says store time: DOC MISMATCH, real under skew

`compute_liveness` documents `now_us` as "the store's notion of now", and
lease expiry is defined in store time (`records.rs:213`). All callers pass
the GC node's `TimestampUs::now()`. With the GC clock ahead,
`GcScaledLeaseSkew` loses a protected read. The sweep's liveness puts the
commit outside retention while the store's clock still has it inside;
then the reader's lease is written right after the sweep's liveness read.
With the real constants, the margin is about 300 s (TTL) minus the read
length minus the time since the last renewal (renewal comes due every
60 s). Skew of a few minutes between the GC node and the store breaks
lease protection. A smaller skew still shortens retention by the size of
the skew. `settled_by` has the same issue against store last-modified
times.

### Reads that outlive the lease, and failed lease writes: TIMING ASSUMPTIONS

`GcScaledLongRead`: a read lasting longer than the TTL loses its files once
the lease expires, because nothing renews the lease during a long read on
an otherwise idle node. This is bounded in practice by
`request_timeout_secs` (60 s) < TTL (300 s). It is real when the timeout is
0 or above about 240 s.

`GcScaledLeaseWriteFails`: `read_lease` ignores a failed renewal
(`committer.rs:189`) and serves the commit anyway. Both traces also use a
stale plan: a plan written while a file was an in-flight upload is swept
after that file's commit has been superseded. Such a file gets no grace
period after it becomes unreferenced. With real constants this needs a plan
left unswept for longer than `retention_secs` (for example, maintenance
disabled for weeks, then a manual `normad gc sweep`). In every case the
reader fails loudly (`unavailable`, `missing_object`) and never returns
wrong data.

## What is not verified

- Physical erasure and resurrection were not model-checked. Code reading
  found the following; it is not a model result:
  - `execute_wal_flush` computes the removal set from the head when the
    build starts (`crates/normadb-maint/src/wal_flush.rs:328`), and
    `commit_wal_flush` (`crates/normadb-write/src/commit/wal_commit/attempt.rs:465`)
    re-checks only that the flushed entries are still the oldest. An
    erasure committed during the build is therefore written into a new
    live segment. The content stays logically hidden.
  - The next compaction pass removes it, because erasure compliance is the
    first compaction rule (`crates/normadb-maint/src/compaction/plan.rs:186`),
    so physical removal is eventual, given background compaction runs.
  - In this race the immediate pipeline (`crates/normad/src/routes/reviews.rs:629`)
    fails loudly with `erasure_gc_error` instead of reporting success.
- Liveness of GC itself: that erasure-forced files are eventually deleted,
  and that plans are eventually swept.
- More than one reader, pin expiry, and leases with `tx_min` below the
  commit read.
- DELETE without `delete_data`, DELETE racing `create_database` or `mount`
  on another node, and the lease release on unmount.
- The model's two-step check-then-write for committers is coarser than the
  code, which has more awaits between `load_head` and `put_if_absent`.
  Finer interleavings only add behaviours, so they cannot remove a
  counterexample found here.
