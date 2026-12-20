# TLA+ models of reclamation and the database lifecycle

Two TLC-checked models derived from the Rust code at `90aa0b7`:

- `NormadLifecycle.tla`: `normad` database handles, committers and their
  retirement, idle eviction, the `DELETE /v1/databases/{db}` protocol with
  `delete_data`, `create_lock`, request timeouts, and one or two `normad`
  nodes sharing one store prefix.
- `NormadDeleteFenced.tla`: the fix for the three DELETE gaps (a
  time-bounded write permit and a fixed DELETE wait), now implemented. See
  [The fix](#the-fix-a-fenced-delete-normaddeletefencedtla).
- `GcLiveness.tla`: two-phase GC (plan, then sweep with a fresh liveness
  check and a last-modified grace check), the retention floor, reader leases
  with expiry, commit pins, and writers whose uploads are in flight.
- `GcFixed.tla`: `GcLiveness.tla` with the two GC fixes now in the code
  (GC on store time, pins confirmed after they are written). See
  [GC fixes](#gc-fixes-gcfixedtla).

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
the `Gc*.cfg` files, `GcFixed.tla` for the `FixedGc*.cfg` files,
`MCNormadDeleteFenced.tla` for `FixedTwoNodesView.cfg` and the
`ViewPlant*.cfg` files, and `NormadDeleteFenced.tla` for the other
`Fixed*.cfg` files (add `-lncheck final` for the `FixedLive*.cfg` files: liveness is
then checked once, at the end, which is much faster). Every configuration sets `CHECK_DEADLOCK FALSE`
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

## The fix: a fenced DELETE (`NormadDeleteFenced.tla`)

This design is implemented; see [Where it is implemented](#where-it-is-implemented).
The model is `NormadLifecycle.tla` with the design applied. The
`Lifecycle*.cfg` configurations check the code as it was before the fix.

### Why the simpler candidates fall short

The store offers create-if-absent and conditional PUT on a single key,
and nothing else: no locks and no condition across keys. A write by node
`b` to a new key (a lease, a GC plan, a segment, `manifests/<tx+1>.json`)
therefore cannot be made conditional on `_deleting.json`. Each candidate
was weighed against that.

- **A terminal "deleted" manifest at `tx+1`, with a new epoch.** This
  fences only manifest writes, not leases, GC plans or uploads. It holds
  only while the manifest exists. Once DELETE removes it, the prefix is
  empty again, and `b`'s `put_if_absent` of `manifests/<tx+1>.json`
  succeeds, its predecessor being served from the manifest cache. This is
  the ABA case that `FixedPlantNoMarkerCheck` shows for `_deleting.json`.
  Keeping the manifest forever burns the location and leaves an object
  behind. It is also a new manifest kind, so it needs a format version
  bump and a golden re-bless. Rejected.
- **Reading `_deleting.json` inside `commit_manifest`/`write_manifest`.**
  A check followed by a PUT: `b` checks before the tombstone, and its PUT
  lands after the deletion. It has the same ABA problem once DELETE
  removes `_deleting.json`. It costs one GET per commit and does not cover
  leases or GC. Kept, but in a safe form: the permit below.
- **Never falling back to `published_head` on an empty listing.** This
  closes the `NoCommitIntoEmptyPrefix` symptom (gap 1, ghost), not the
  race. Kept as defence in depth (F3).
- **Idle eviction that waits for the flush, or retires the committer.**
  This fixes gap 2 on the local node only. It is not needed once every
  write is fenced (F1). `FixedTwoNodes` keeps today's `is_idle`, with the
  orphaned flush, and holds. Optional, for failing sooner.
- **A bounded DELETE wait that fails and keeps the tombstone.** Needed
  (F2), but bounded by time, not by holders dropping their references:
  nothing about a holder (another node, a hung task) can bound the wait.

With these primitives, cross-node "nothing is written after DELETE
returns" needs a time bound. The design states that bound explicitly, in
the style of the lease TTL and `grace_secs`.

### The design

- **F1: a write permit per node and database location.** Every mutating
  store call (`put_if_absent*`, `put_overwrite*`, `delete`, multipart
  part/complete, the local-fs rename or link) needs a valid permit. The
  permit is held in-process, shared by every handle, store, committer and
  background task of that location on the node. It is keyed by storage
  URL, not by handle, so an evicted handle's orphaned committer shares it.
  - Renewal is two GETs, in this order:
    1. `_deleting.json` must be absent;
    2. `_normadb.json` must be present and carry the `db_id` the node
       opened.
  - The permit is valid for `P` from the monotonic instant taken *before*
    the first GET.
  - A write may be issued only while the permit is valid. It runs under
    `timeout(W)` from issue. On the local-fs backend, the deadline is
    re-checked right before the rename or link.
  - Renewal costs at most two GETs per `P` per location, and only while
    the node writes to that location.
- **F2: DELETE waits a fixed horizon `H = P + W + δ`, not for holders.**
  1. After `_deleting.json` is written, or found already present, DELETE
     takes its monotonic instant `t_m`.
  2. It revokes this process's permit for the location (local writes
     fail at once) and retires the handle's slot and started committers,
     as now, but does not wait for them to be dropped.
  3. It sleeps until `t_m + H`.
  4. It deletes the objects, then `_normadb.json`, then `_deleting.json`,
     in that order.

  The retry path (no handle, `(None, true)`) waits the same `H`.
- **F3: `find_head_tx` checks `published_head` instead of trusting it.**
  When the listing is empty and `published_head = p`, it sends one `HEAD
  manifests/<p>.json`. A miss means the log is gone, and the error says
  the database was deleted.

Why F1 and F2 are enough:

1. A renewal that found `_deleting.json` absent either read before the
   tombstone was written, or after DELETE removed it.
2. In the first case, the renewal started before `t_m`. So every write
   under that permit is issued before `t_m + P` and lands before
   `t_m + P + W`. DELETE waits until after that.
3. In the second case, `_normadb.json` was already gone, because DELETE
   removes it first, so the renewal fails.
4. A re-created database at the same location has a new `db_id`, so an
   old node's renewal fails there too. Each opened store binds its client
   to the `db_id` of the first manifest it reads (or, failing that, to the
   permit's first proof), and refuses to write under a permit proven for
   another database, so a store opened before a re-creation never writes
   into the new one.

TLC checks this argument, including the read order and the delete order.

#### DELETE, step by step

1. Authorise, validate, take `create_lock` and the `db_root` gate, as
   now.
2. Unmount the open handle, or reopen it, or, on a retry, open the root
   store, as now.
3. Write `_deleting.json` (`fresh = false` when it already exists). Take
   `t_m`.
4. Revoke the local permit. Retire the slot and the started committers
   without waiting.
5. Sleep until `t_m + H`.
6. Delete every object, and abort in-progress multipart uploads under the
   prefix. Then delete `_normadb.json`, then `_deleting.json`.
7. Return `200`.

If the request timeout fires at any step, the future is dropped and
`create_lock` is released. A tombstone already written stays, so the
database fails closed on every node until a retry finishes.

#### A committer on another node (gap 1)

- Node `b` renews its permit at most `P` after its last renewal. Once the
  tombstone has landed, renewal fails.
- `b`'s last permit expires before `t_m + P`. Its writes issued under
  that permit finish or are abandoned by `t_m + P + W`.
- After that, `b`'s commits, lease renewals and GC plan writes fail with
  a "database deleted" error. `b` then drops the handle, so its later
  requests answer like an unknown database; that step is not modelled.
- F3 makes `b`'s `load_head` on the empty prefix fail as well, instead of
  reusing the cached head.

#### An evicted handle (gap 2)

The orphaned flush task's committer writes through the node's location
permit, which is not tied to the evicted handle. Same argument: its write
lands before `t_m + H` or is refused. `is_idle` is unchanged.

#### A client retry (gap 3)

- **After a `504` mid-wait:** the retry sees no handle and
  `_deleting.json` present. It runs steps 3 to 7, including the full wait
  `H`, and returns `200` with `resumed: true`. `FixedPlantNoRetryWait`
  shows the retry's own wait is needed.
- **After a `200`:** a further retry gets `404 unknown database`, as
  today.
- **Hung holder, no request timeout:** DELETE no longer waits for the
  holder, so it returns after `H` plus the deletion time. The hung holder
  fails when it resumes and tries to write.

#### Readers

- **On the DELETE node:** `404` from step 2.
- **On other nodes, during the window:** a read that needs a lease write
  fails within `P` of the tombstone, because the lease write needs the
  permit. It then fails with `not_found` (rule `write_permit`) instead of
  being served with the failure ignored, as it was before the fix. Reads
  served purely from cache may still succeed until the node drops the
  handle.
- **On other nodes, after the objects are deleted:** uncached reads fail
  with `missing_object`.

### Where it is implemented

| Change | Where |
|---|---|
| Write permit per node and storage URL: two-GET renewal, monotonic validity, background renewal, revoke | `WritePermit` and the `WritePermits` registry in `crates/normadb-store/src/backend/permit.rs`; one registry per `AppState` (`crates/normad/src/state/mod.rs`), attached in `open_store` and `fenced_store` |
| Every mutating call needs the permit and runs under `timeout(W)` | `ObjectStoreClient` puts, `delete`, `make_durable`, `remove_empty_dirs` (`crates/normadb-store/src/backend/client.rs`); each multipart step (`crates/normadb-store/src/backend/uploads.rs`); the local-fs deadline is checked again before the link or rename (`crates/normadb-store/src/local.rs`) |
| DELETE's own deletions bypass the permit; multipart uploads aborted after the wait | `erase_database` and `delete_database_objects` in `crates/normad/src/state/store.rs` (an unfenced client) |
| Fixed wait `H` instead of waiting for drops, on both paths | `delete_db` in `crates/normad/src/routes/delete.rs` calls `erase_database`; `DbHandle::retire` in `crates/normad/src/state/committer.rs` no longer waits |
| A revoked permit makes the node drop its handle | `AppState::database` and `peek_database` (`unless_fenced_out`) in `crates/normad/src/state/mod.rs` |
| `published_head` verified by `HEAD` | `DatabaseStore::find_head_tx` in `crates/normadb-store/src/log/head.rs` |
| Lease write refused by the permit fails the read | `DbHandle::read_lease` / `renew_lease` in `crates/normad/src/state/committer.rs` |
| `P`, `W` and `δ` are protocol constants (`FenceTiming::protocol`), not settings, so no node can follow a longer permit than a `DELETE` waits out; the DELETE route's request timeout is extended by `H` | `crates/normadb-store/src/backend/permit.rs`, `crates/normad/src/config/server.rs`, `crates/normad/src/middleware.rs` |
| Writers outside the server | the `normad` maintenance commands fence with the protocol timing (`crates/normad/src/cli.rs`); `init` creates unfenced, as the marker does not exist yet |
| SDK timeouts long enough for `H` | `delete_database` with `delete_data` waits at least 300 s in the Rust, Python and TypeScript SDKs |

Every writer goes through the database's `ObjectStoreClient`, so the
audit of crates that write through `.client()` needed no change in them.
None of `P`, `W` and `δ` is configurable. `W` is the object-store
client's retry window (30 s) plus one request timeout (30 s), now set
explicitly on the S3 and HTTP clients. `P` was once a server setting,
which made the fence depend on every node having the same value (a
`DELETE` waits out only its own `P`); it is now the protocol constant
`FENCE_PERMIT`, so that misconfiguration cannot be expressed. Only tests
inject shorter timings, through the library.

Tests: `crates/normadb-store/tests/fence.rs` (a second node, a re-created
database, shared revocation, background renewal, a local write past its
bound, the head check, a store opened before a re-creation) and `crates/normad/tests/delete_fence.rs` (another
node, an evicted handle's committer, a hung holder, a resumed deletion
waiting again, a re-created database).

Nothing changes in `is_idle`, the epoch rule, `commit_manifest`, or the
manifest format.

### Costs and format impact

- **On-disk format: none.** `_deleting.json` and `_normadb.json` are used
  as they are. There is no new manifest kind or field, no format version
  bump and no golden re-bless. No server configuration is added either:
  the fence timing is fixed by the protocol.
- **Per commit:** no extra round trip while the permit is valid, since
  the check is local. One renewal (two sequential GETs) per `P` per
  location while the node writes. It can run in the background before
  expiry, to keep it off the commit path.
- **Per idle database:** nothing; there is no renewal without writes.
- **Per DELETE:** `H` of extra latency, even on a single node, because
  DELETE cannot know that no other node exists. In exchange, the unbounded
  wait is gone.
  - Implemented values: `P = 10 s` (`FENCE_PERMIT`), `W = 60 s` (the
    object-store `retry_timeout` of 30 s plus one 30 s request timeout),
    `δ = 5 s`, so `H = 75 s`. That exceeds the default 60 s request
    timeout, so the DELETE route's timeout is extended by `H`.
  - A large database can still exceed the timeout during deletion. The
    retry resumes it and waits `H` again.
- **F3:** one `HEAD`, only when the listing is empty and the store has
  published a head.

### Assumptions the fix rests on

All of these are of the same kind as the lease TTL and `grace_secs`.

- **(F-a) Bounded write latency.** A write issued under a valid permit
  either lands within `W` of issue or never lands.
  - On S3, a dropped request that has fully sent its body may still be
    applied shortly after; `δ` covers that.
  - Single PUTs are capped by the multipart threshold (64 MiB). Parts are
    not visible objects, and the completion call is fenced.
  - A process paused between its deadline check and the send (SIGSTOP, VM
    suspend) breaks the bound, as it breaks leases.
- **(F-b) Measured time.** Only durations on monotonic clocks are used,
  never a wall-clock comparison across nodes. Rate drift is inside `δ`.
- **(F-c) Read-after-write and read-after-delete consistency for GET and
  HEAD of a single key.** S3 and `file://` provide it. Listing lag does
  not matter, because no fence decision lists.
- **(F-d) Every writer goes through a fenced client.** This includes
  CLI tools (`normad gc sweep`, erasure) that open a store directly.

### Model

| Model element | Design element |
|---|---|
| `nPermit[n]`, `nPend[n]` (relative counters) | the node's permit for the location; a renewal in progress, counted from its first GET |
| `RenewStart(n)` (requires `~deleting`), `RenewEnd(n)` (requires `marker`) | the two GETs, in order |
| `ReqIssue`, `ReqUnfencedIssue`, `TaskIssue` (require `nPermit > 0`) followed by `*Land` | the permit check at issue, then the store write |
| `req[n].d`, `td[c]`; `Tick` is disabled while a write is due (`WriteDue`) | `timeout(W)`: a write lands within `WriteBound` ticks of issue |
| `dTimer = Horizon` at `DelMark`; `DelWaitOver` needs `dTimer = 0` | DELETE's sleep until `t_m + H` (`δ` is zero in the model) |
| `DelMarker1` (`_normadb.json`), then `DelMarker2` (`_deleting.json`) | the delete order |
| `DelAbort` at any step | the request timeout; the tombstone stays |
| `HeadVisible(h) == data \/ (hGhost[h] /\ ~FixHead)` | F3 on or off |

How the model departs from `NormadLifecycle`:

- Committer starts and manifest writes still use the epoch rule.
- `DelRetire` retires without waiting.
- A request can stall anywhere before it issues a write, but in-flight
  writes are bounded.
- The model has no local permit revocation, so node `a`'s own holders are
  treated like a remote node. This is the harder case.
- `EvictHandle` keeps one spare handle per evicted node, so that a reopen
  is always possible. That guard only removes runs that hit the model's
  handle bound; it is not a property of the design.

`Plant` selects a weakening:

- `shortWait`: `H = P + W - 1`.
- `noMarkerCheck`: renewal reads only `_deleting.json`.
- `markerOrder`: DELETE removes `_deleting.json` before `_normadb.json`.
- `noRetryWait`: the `(None, true)` retry skips the wait.

Properties are those of `NormadLifecycle`, plus:

- `DeleteResolves`: DELETE eventually succeeds, or the client's last
  retry ends in an error;
- `LockReleased`: `createLock = "del" ~> createLock = "free"`.

Fairness is as in `NormadLifecycle`, plus weak fairness on `Tick`, on
each issue step, on `ReqUnfencedLand`, on `RenewEnd` and on both marker
steps. There is no fairness on `RenewStart`, `DelAbort`, `ReqHang`,
eviction or new requests.

### Results

Common bounds: `MaxHandles = 3`, `WriteBound = 1`, so `Horizon = Permit +
1`, and `MaxRetries = 1` where request timeouts are on. TLC 2026.12.16, 2
workers, `-Xmx1800m`; the `FixedLive*` runs use `-lncheck final`.

| Config | Setup | Expected | Result | Distinct states | Wall |
|---|---|---|---|---|---|
| `FixedTwoNodesNoTimeout` | 2 nodes, eviction, `Permit = 1`, `MaxCommitters = 2` | holds | the five safety invariants hold | 3,964,140 (full), depth 39 | 2 min 8 s |
| `FixedTwoNodesNoHeadProbe` | as above, F3 off | holds | `NoWriteAfterDelete`, `NoCommitAfterDelete`, `DeleteLeavesNothing` hold: F1 and F2 alone close gap 1 | 4,012,740 (full), depth 42 | 1 min 50 s |
| `FixedTwoNodes` | 2 nodes, eviction, request timeout, 1 retry, `Permit = 2`, `MaxCommitters = 2` | holds (bounded) | no violation of the five safety invariants; stopped at the 40 min cap, so not exhaustive | 69,446,957 explored, depth 33, 3,421,329 still queued | 40 min |
| `FixedTwoNodesView` | `FixedTwoNodes` with `VIEW SafetyView` | holds | the five safety invariants hold | 30,677,512 view states (full), 249,602,168 generated, depth 47 | 26 min 24 s |
| `FixedLiveHang` | 1 node, eviction, hangs, no request timeout, `Permit = 2`, `MaxCommitters = 2` | holds | safety, `DeleteCompletes`, `LockReleased`, `CreateNotStarved` hold (gap 3, hang form, closed) | 299,248 (full), depth 38 | 2 min 45 s |
| `FixedLiveTimeout` | as above, request timeout, 1 retry | holds | safety, `DeleteResolves`, `LockReleased`, `CreateNotStarved` hold (gap 3, timeout form, closed) | 1,567,888 (full), depth 46 | 15 min 38 s |
| `FixedLiveTwoNodes` | 2 nodes, hangs, no eviction, no request timeout, `Permit = 1`, `MaxCommitters = 2` | holds | safety, `DeleteCompletes`, `LockReleased`, `CreateNotStarved` hold | 455,948 (full), depth 38 | 5 min 18 s |
| `FixedPlantShortWait` | 2 nodes, eviction, `Permit = 2`, `MaxCommitters = 3`, plant `shortWait` | violation | `DeleteLeavesNothing` violated, depth 15 | 92,099 | 3 s |
| `FixedPlantNoMarkerCheck` | 2 nodes, `MaxCommitters = 3`, plant `noMarkerCheck` | violation | `NoWriteAfterDelete` violated, depth 15 | 24,911 | 1 s |
| `FixedPlantMarkerOrder` | 2 nodes, `MaxCommitters = 3`, plant `markerOrder` | violation | `DeleteLeavesNothing` violated, depth 16 | 43,733 | 2 s |
| `FixedPlantNoRetryWait` | 1 node, hangs, request timeout, 1 retry, plant `noRetryWait` | violation | `DeleteLeavesNothing` violated, depth 14 | 5,448 | 1 s |
| `ViewPlantShortWait` | `FixedPlantShortWait` with `VIEW SafetyView` | violation | `DeleteLeavesNothing` violated, depth 15 | 55,002 | 5 s |
| `ViewPlantNoMarkerCheck` | `FixedPlantNoMarkerCheck` with `VIEW SafetyView` | violation | `NoWriteAfterDelete` violated, depth 16 | 15,166 | 2 s |
| `ViewPlantMarkerOrder` | `FixedPlantMarkerOrder` with `VIEW SafetyView` | violation | `DeleteLeavesNothing` violated, depth 16 | 26,522 | 3 s |
| `ViewPlantNoRetryWait` | `FixedPlantNoRetryWait` with `VIEW SafetyView` | violation | `DeleteLeavesNothing` violated, depth 14 | 3,386 | 2 s |

`FixedTwoNodes` without a view does not finish in the time budget.
`FixedTwoNodesView` checks the same model with the same constants and the
same invariants, and is exhaustive, so the two-node request-timeout and
retry case is now covered in full. Its `VIEW SafetyView`
(`MCNormadDeleteFenced.tla`) makes TLC store one fingerprint per view value
instead of one per state. It merges states that differ only in values
that no later action guard, update or safety invariant reads. Merged
states have the same successors up to the same merging, and the same
invariant values, so the merge cannot hide a violation. The view drops or
normalizes:

- `cr`. Only `CreateGetsLock` reads it, and that step changes nothing
  but `cr`, so in the view it is a self-loop. The only property that reads
  `cr` is the liveness property `CreateNotStarved`, which this
  configuration does not check.
- For a committer that is no longer live (no task, no handle whose `hCom`
  names it, no request whose `c` names it): its `cHandle`, its `cFence`,
  and its membership in `hStarted`. Committer numbers are never reused
  (`nextC` only grows). Every action reaches a committer's fields through
  `task`, `hCom` or `req[n].c`, and none of them can name a committer that
  is not live again. `DelRetire` reads `hStarted` only to set `cFence`,
  which is already normalized for dead committers.
- `dH` outside `has` and `marked`. Only `EvictHandle` (under `DelHolds`)
  and `DelRetire` (in `marked`) read it, and `DelStart` sets it again
  before DELETE re-enters `has`.
- `retries` once `dpc = "done"`. Only `DelStart` reads it, and DELETE never
  leaves `done`.

`TypeOK` holds for the dropped values by construction, because every
assignment to them writes a value of the declared type. As a check that the
view does not mask violations, each planted weakening still fails under it
(the `ViewPlant*` rows), at about the same depth.

`FixedTwoNodes` does not turn hangs on. For safety a hang adds no
behaviour, because a hung request takes no step, and plain interleaving
already covers a request that takes no step. Hangs are on in the liveness
configurations.

### Planted weakenings

`FixedPlantShortWait` (DELETE waits `P + W - 1`):

```text
2  ReqStartOpen(a)       a request holds handle 1
3-4 RenewStart/End(a)    permit valid for 2 ticks (read before the tombstone)
5  DelStart              create_lock, handle 1 unmounted
6  DelMark               _deleting.json; DELETE's timer = 2
7  Tick                  permit 1 left, timer 1
8  ReqUnfencedIssue(a)   a lease write issued on the last valid tick
9  Tick                  permit expired, timer 0, write due
10-12 DelRetire, DelWaitOver, DelObjects   wait over, objects deleted
13 ReqUnfencedLand(a)    the write lands in the emptied prefix
14-15 DelMarker1/2       DELETE returns 200 with an object left behind
```

`FixedPlantNoMarkerCheck` (renewal reads only `_deleting.json`): DELETE
finishes, and the prefix is empty. Then `RenewStart(a)` finds no
tombstone and grants a permit. A lease write lands after DELETE returned
(`NoWriteAfterDelete`, depth 15).

`FixedPlantMarkerOrder` (`_deleting.json` deleted first): between the two
marker deletes, a renewal reads no tombstone and still finds
`_normadb.json`. It gets a permit, and its write lands as DELETE returns
(depth 16).

`FixedPlantNoRetryWait`: a lease write is issued under a valid permit,
then DELETE starts and times out. The retry deletes at once, and the
write lands after the objects are gone (depth 14). This is
`LifecycleGap3Timeout` reproduced against the design.

### Open questions for the owner

1. Is a timing assumption (F-a, F-b) acceptable for cross-node DELETE
   safety? Without one, the only safe design leaves a permanent tombstone:
   the location can never be reused, and late objects must be swept up
   later.
2. What values for `P`, `W` and `δ`? Every DELETE pays `H`, also on a
   single node. Should DELETE become asynchronous (`202` and a job) for
   large databases instead of relying on client retries?
3. On other nodes, during the window: should reads served from cache be
   refused as soon as a renewal sees the tombstone (drop the handle), or
   only once a lease write is needed?
4. Should a retry after a successful DELETE answer `200` instead of `404`?
   That would require remembering the deletion, that is, a permanent
   tombstone.
5. Should S3-compatible stores without strong per-key read-after-write
   consistency be declared unsupported (F-c)?
6. Multipart uploads in progress under the prefix are not deleted today.
   Should DELETE abort them after the wait?
7. The epoch-tie fix on `main` is independent of this design. Nothing
   here relies on epochs being unique.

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

### Pin creation races the sweep: REAL (narrow window), FIXED

Fixed in the code: see [GC fixes](#gc-fixes-gcfixedtla). The analysis
below is of the code before the fix.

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

### GC uses the local clock where the code says store time: DOC MISMATCH, real under skew, FIXED

Fixed in the code: see [GC fixes](#gc-fixes-gcfixedtla). The analysis
below is of the code before the fix.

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

## GC fixes (`GcFixed.tla`)

This section covers fixes for two of the GC findings above: the pin race
and the GC clock. Both are implemented in Rust (`normadb-maint`). The
model is `GcLiveness.tla` with both fixes applied, each behind a switch.
`GcLiveness.tla` and its `Gc*.cfg` configurations are unchanged and still
model the code before the fixes.

### Fix 2: GC judges time by the store's clock

The design:

- **One clock: the store's.** `store_now` (`crates/normadb-maint/src/leases.rs`)
  writes `leases/_clock.json` (reader ID `_clock`, `tx_min` set to the
  head) and returns the store's last-modified time of that write.
  - This is the existing lease mechanism: `LeaseManager::store_now`
    already documents a lease write as the way to read store time.
  - The store stamped the write, and the write has completed, so the time
    is never ahead of the store's clock at any later moment, whatever the
    caller's own clock says.
- **Every GC caller uses it.** `gc_run(store)`
  (`crates/normadb-maint/src/gc/sweep.rs`) takes one `store_now` and then
  runs `gc_plan` and the sweep with it. `normad`'s background `gc_once`
  calls `gc_run`. The CLI (`normad gc --plan/--sweep`) calls `store_now`.
  `run_erasure_pipeline` no longer takes a time and reads `store_now`
  itself.
- **What it covers.** Lease expiry, the retention cutoff, plan age
  (`due`), `settled_by` for uploads in flight, staging and draft ages, and
  multipart record ages are all compared in store time. No node clock is
  used.

Why a lower bound is enough: every comparison GC makes is safe when "now"
is earlier than it really is.

- Leases look younger.
- The retention floor is lower.
- Plans come due later.
- `settled_by` is earlier, so fewer files count as settled.

An old `store_now` only delays collection. A time ahead of the store is
what breaks safety.

No format change: `_clock` is an ordinary lease record. It protects only
the head, which is live anyway. A reader ID beginning with `_` is already
valid (`layout::is_valid_name`). The lease expires and is collected like
any other, and each GC pass rewrites it.

### Fix 1: a pin is confirmed after it is written

`create_pin` (`crates/normadb-maint/src/pins.rs`) works in five steps:

1. It checks `fully_retained`, as before. This is the fast failure.
2. It writes the pin (`put_if_absent`, as before).
3. It reads `store_now`, after the pin write has completed.
4. It lists the GC plans. If a plan that names a file of the commit is
   due at that time, it deletes the pin and returns `replay_unavailable`.
5. It re-checks `fully_retained`. If a file is gone, it deletes the pin
   and returns `replay_unavailable`.

The sweep's due rule changes in one way. A plan is due once the
`grace_secs` of the plan's own head (`gc/<tx>.json` names that head) have
passed since `planned_at`. Before, the sweep used the current head's
setting. `plan_due` (`crates/normadb-maint/src/gc/sweep.rs`) implements
the rule, and the sweep and `create_pin` both call it.

Why this is enough. Take a sweep S that deletes a file f of the pinned
commit after `create_pin` returned `201`. There are two cases.

1. **S computed liveness after the pin was visible.** Then S saw the pin,
   and f was live. A contradiction.
2. **S computed liveness before the pin was visible.**
   1. S judged the plan P naming f to be due at S's `store_now` `s`. So
      `planned_at + grace(P.tx) <= s`.
   2. S took `s` before its liveness read. That read ran before the pin
      write completed. `create_pin` took its time `c` after that write
      completed. Store timestamps are monotonic, and truncating them to
      seconds keeps their order, so `s <= c`.
   3. So P was due at `c` as well. P still existed when `create_pin`
      listed plans, because a sweep deletes its plan only after its last
      delete. So `create_pin` refused the pin. A contradiction.

   If S finished, and deleted P, before the listing, then f was already
   gone at the step 5 re-check, and the pin was refused that way.

Why the due rule had to change. Under the old rule, a sweep could judge P
due under a low `grace_secs`. An operator could then raise `grace_secs`,
and the pin's check would see the higher value and judge P not yet due.
The plan's head never changes, so both sides now judge P alike.

Costs:

- `create_pin` pays one lease write and one `HEAD`, one `LIST gc/`, a
  `GET` of each plan, and a second `fully_retained`.
- A sweep pays one manifest read per plan, cached.
- On-disk format: none. No golden re-bless.

Behaviour changes for users:

- A pin can still save a commit that has left retention while its plan
  is pending, that is, during `grace_secs` after planning. Once that plan
  is due, the pin is refused, whether or not a sweep is running.
- A pin created while a forced sweep (`force_grace_override`, `normad gc
  sweep --force`) runs is not protected from that sweep.
- Erasure still overrides pins (D28).

### Model

| Model element | Code |
|---|---|
| `StoreClock`: `gt` set by `GcProbe` (`gt' = now`), used by `GcPlan` and `GcSweepStart`; otherwise `now + GcSkew` | `store_now` before `gc_plan` and the sweep in `gc_run` |
| `GcProbe` may run long before the plan or sweep that uses `gt` | a stale lower bound: covers the delay between `store_now` and the reads |
| `PinCheck`, `PinPut`, `PinProbe` (`pt' = now`), `PinVerify` | `fully_retained`, `store.create_pin`, `store_now`, then the plan check and the re-check |
| `PinVerify` removes the pin from `pins` on refusal | `store.delete_pin` |
| `Acked` (pins whose creation returned, derived) | the pins `create_pin` answered `201` for |
| `AllowReads`, `MaxPinTries` | bounds: the reader on or off, and pin attempts |

The invariants are those of `GcLiveness`, with two changes:

- `RetainedIntact` takes the retention floor at store time `now`, not at
  the GC's clock. This is the real guarantee, and it is stronger.
- `PinnedIntact` is checked for acknowledged pins (`Acked`).
- `ClockNeverAhead` (`gt <= now`) is added.

`Plant` selects a weakening:

- `noPlanCheck`: the pin is confirmed by the re-check alone.
- `noRecheck`: the plan check alone.
- `pinTimeFirst`: the pin's time is read at `PinCheck`, before the write.
- `leaseNode`: lease expiry is judged by the node's clock.
- `settleNode`: `settled_by` is taken from the node's clock.

### Results

TLC 2026.12.16, 2 workers, `-Xmx1800m`, `-XX:+UseParallelGC`.
Compressed scale: `MaxTime = 5`, `Retention = 1`, `Grace = 1`, `Ttl = 2`,
`MaxRead = 2`, `MaxWriterDelay = 0`. Scaled: `MaxTime = 6`, `Retention =
3`, `Grace = 2`, `Ttl = 1 = MaxRead`, `MaxWriterDelay = 1`. Every
configuration has `MaxTx = 3`, `Files = {1, 2, 3}`, `AllowRenew = FALSE`
and `LeaseCanFail = FALSE`.

| Config | Setup | Expected | Result | Distinct states | Depth | Wall |
|---|---|---|---|---|---|---|
| `GcPinRace` (rerun) | the code before fix 1 | violation | `PinnedIntact` violated | 71,721 | 11 | 4 s |
| `GcScaledLeaseSkew` (rerun) | the code before fix 2 | violation | `ProtectedReadsSafe` violated | 1,226,404 | 15 | 9 s |
| `FixedGcPins` | compressed, 1 pin attempt, no reader, skew 0 | holds | all invariants hold | 1,312,349 (full) | 26 | 22 s |
| `FixedGcScaledPins` | scaled, 1 pin attempt, no reader, skew 1 | holds | all invariants hold | 5,556,376 (full) | 24 | 1 min 54 s |
| `FixedGcSkew` | compressed, reader, skew 1, no pins | holds | all invariants hold | 7,221,667 (full) | 29 | 1 min 40 s |
| `FixedGcScaledSkew` | scaled, reader, skew 1, no pins | holds | all invariants hold | 24,737,351 (full) | 27 | 4 min 41 s |
| `FixedGcCombined` | compressed, reader, skew 1, 1 pin attempt | holds | no violation; stopped at the 30 min cap, so not exhaustive | 100,707,553 explored, 22,378,649 still queued | 21 (reached) | 30 min |
| `FixedGcPlantNoPlanCheck` | as `FixedGcPins`, plant `noPlanCheck` | violation | `PinnedIntact` violated | 319,213 | 15 | 3 s |
| `FixedGcPlantNoRecheck` | as `FixedGcPins`, plant `noRecheck` | violation | `PinnedIntact` violated | 503,740 | 16 | 5 s |
| `FixedGcPlantPinTimeFirst` | as `FixedGcPins`, plant `pinTimeFirst` | violation | `PinnedIntact` violated | 707,140 | 15 | 6 s |
| `FixedGcPinNodeClock` | fix 1 with the node clock for GC (`StoreClock = FALSE`, skew 1), `PinnedIntact` only | violation | `PinnedIntact` violated: fix 1 needs fix 2 | 36,863 | 12 | 2 s |
| `FixedGcPlantLeaseNode` | as `FixedGcScaledSkew`, plant `leaseNode` | violation | `ProtectedReadsSafe` violated | 6,800,003 | 17 | 1 min 31 s |
| `FixedGcPlantSettleNode` | as `FixedGcScaledSkew`, plant `settleNode` | violation | `HeadIntact` violated | 9,538 | 9 | 2 s |

Run them with `GcFixed.tla`:

```sh
systemd-run --user --scope -p MemoryMax=2500M -- \
  $J -Xmx1800m -XX:+UseParallelGC -cp $T tlc2.TLC -workers 2 -noGenerateSpecTE -config FixedGcPins.cfg GcFixed.tla
```

The reader is off in the pin configurations. It plays no part in the pin
race, and with it on, the compressed pin space grows past 100 million
states. `FixedGcCombined` turns both on and is the only configuration not
explored in full. Every exhaustive configuration has either pins or the
reader, not both.

### Traces

`FixedGcPlantNoPlanCheck`: an in-flight sweep beats a re-check-only
confirmation.

```text
Commit tx 2 drops file 1 -> PinCheck(1) -> GcProbe -> Tick -> GcPlan {1}
-> GcProbe -> GcSweepStart (no pin yet) -> PinPut -> PinProbe
-> PinVerify (file 1 exists: acknowledged) -> GcDelete 1
```

`FixedGcPlantNoRecheck`: the sweep finishes and deletes its plan before
the confirmation. With no plan left, only the re-check could see the
loss.

```text
... GcSweepStart -> PinPut -> PinProbe -> GcDelete 1 -> GcSweepEnd
-> PinVerify (no plan: acknowledged) with file 1 gone
```

`FixedGcPlantPinTimeFirst`: the pin's time is taken at the check (time 2).
The plan (planned at 2, due at 3) is judged not due, although the sweep
started at 3.

```text
PinCheck(1) at 2 -> GcProbe 2 -> Tick -> GcPlan {1} (planned at 2) -> GcProbe 3
-> GcSweepStart -> PinPut -> PinProbe -> PinVerify (2 < 2 + 1: acknowledged)
-> GcDelete 1
```

`FixedGcPinNodeClock`: GC uses its node clock (one tick ahead), so the
sweep starts one tick before the store says the plan is due. The pin's
store-time check judges the plan not due and acknowledges the pin.

```text
Upload -> Commit drops file 1 -> PinCheck(1) -> GcPlan {1} -> Tick
-> GcSweepStart (due by node clock) -> PinPut -> PinProbe -> PinVerify
-> GcDelete 1
```

`FixedGcPlantSettleNode`: an upload is planned under a stale store time,
then swept with `settled_by` from the node clock. The file is deleted
just as its commit lands.

```text
Tick -> Upload 2 at 1 -> Tick -> GcPlan {2} (gt = 0) -> GcProbe 2
-> GcSweepStart (settled_by = 2 + 1 - 2 = 1 by the node clock; 0 by store time)
-> Commit names file 2 -> GcDelete 2: the head names a deleted file
```

`FixedGcPlantLeaseNode` is `GcScaledLeaseSkew` again, with everything but
lease expiry on store time: a read protected by a fresh lease loses its
file (depth 17).

### Rust tests

`crates/normadb-maint/tests/gc_races.rs` runs on an in-memory store
wrapper. The wrapper's clock can lag the processes' clocks, and it can
hold the first segment delete at a gate.

- `a_pin_created_while_a_sweep_deletes_its_files_is_refused`:
  1. `gc_run` stops at its first delete.
  2. `create_pin` runs on the commit being collected. It must fail with
     `replay_unavailable` and leave no pin.
  3. The sweep then deletes the files.

  Without the confirmation step, `create_pin` returns the pin and the
  files are deleted.
- `a_pin_created_before_a_sweep_starts_keeps_its_files`: the positive
  case.
- `gc_on_a_node_ahead_of_the_store_keeps_leases_and_leased_files`: the
  store's clock lags the node's by twice the lease TTL, and a lease holds
  the old commit. `gc_run` must keep the lease and the commit's files.
  With the node's clock (`TimestampUs::now()`, as before) it deletes
  them.
- `a_plan_is_due_by_the_grace_of_its_own_head`: lowering `grace_secs`
  after a plan was made does not make that plan due early. Under the old
  rule it did.

Each test was checked to fail with its fix reverted.

### What the fixes still assume

- Read-after-write and list-after-write consistency for single keys
  (F-c above).
- Store last-modified times that do not go backwards.
- `committed_at` is stamped by the committer's clock, and retention
  compares it with store time. A committer clock *behind* the store
  shortens retention by the skew. Leases and pins do not depend on it.
- Unchanged from before: writers commit within `grace_secs` of
  uploading, reads last at most the lease TTL, and lease writes succeed.
  These are the `GcSlowWriter`, `GcLongRead` and `GcLeaseWriteFails`
  findings.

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
