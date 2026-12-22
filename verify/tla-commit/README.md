# TLA+ model of commit, fencing and WAL flush

`CommitWal.tla` models how NormaDB advances its manifest log. It covers the
committer, the conditional writes it relies on, the group WAL commit, and the
WAL flush that runs alongside interactive commits. Each process can crash and
restart at any step. TLC checks the model. Every action is taken from the
Rust code at `main` 90aa0b7, and the code locations are listed below.
Where the docs describe something different from the code, the model follows
the code and the difference is listed under [Doc mismatches](#doc-mismatches).

Run a configuration with `./run.sh <file>.cfg`. The script runs TLC with 2
workers and `-Xmx1800m` inside a `systemd-run --user --scope -p
MemoryMax=2500M` scope.

## Findings

| # | Finding | Classification |
|---|---|---|
| F1 | Two processes configured with the same `writer_id` can both win the same epoch when their clocks are behind the head's `committed_at`. The single-committer assumption then breaks, and one batch can be committed twice. TLC finds it, and a Rust test reproduces it (183 to 199 of 200 runs). | **Real bug**, fixed: an epoch manifest now counts only for the start that created it |
| F2 | The "maintainer" in the docs is not a separate fenced role. WAL flush and compaction commit through the process's own `Committer` with its epoch. A maintenance pass in a process that has no committer starts one, which fences the active committer in another process. | Doc mismatch (liveness only, not safety) |
| F3 | Fencing compares a manifest only with its immediate predecessor and allows an **equal** epoch (`<`, not `<=`). So "one committer per epoch" holds only if each epoch manifest has exactly one winner, and F1 breaks that. | Doc mismatch / root cause of F1; holds again once F1 is fixed |

Apart from F1, no counterexample was found to any property within the bounds
below. With the F1 fix, the default model (`Mutation = "none"`) finds none
either, also with a shared `writer_id`.

### F1: identical epoch manifests let two committers share an epoch

Code path:

1. `Committer::start` builds the epoch manifest from `head.clone()` alone.
   It sets `epoch = head.writer.epoch + 1`, `committed_at = max(now,
   head.committed_at)`, the configured `writer_id`, an empty summary and a
   deterministic `prev_drop_tx` (`crates/normadb-write/src/commit/committer/lifecycle.rs:63-85`).
   Nothing in it is unique to the process.
2. `DatabaseStore::write_manifest` treats a failed create-if-absent whose
   stored bytes equal its own as **this writer's commit**
   (`crates/normadb-store/src/log/commits.rs:97-101`, added by 9fe5422 for
   lost responses).
3. Two processes with the same `writer_id` whose clocks are both behind the
   head's `committed_at` therefore build byte-identical epoch manifests. Both
   are told they committed, and both run as committers with the same epoch.
   `load_head` fences only on `epoch > ours`
   (`lifecycle.rs:239`), and the store refuses only `epoch < predecessor`
   (`commits.rs:73`, `manifest.rs:648`), so neither process ever fences the
   other.
4. Consequence checked by TLC and in Rust: a batch is committed twice. Group
   commit runs the idempotency lookup once, against the committer's cached
   `last_head` (`wal_commit/commit.rs:62`, `committer/replay.rs:29-36`).
   It then re-plans on the newer head after a lost create without looking
   again (`wal_commit/attempt.rs:303-307`). A batch that the twin committer
   landed above `last_head` is therefore not found and gets committed again.
   Reserve commits are deterministic in the same way (`lifecycle.rs:385-387`),
   so the twins can also be handed the same ID block. This was not run in
   Rust.

When it happens: `writer_id` defaults to `normad-<ULID>` per process start
(`crates/normad/src/config/server.rs:164-166`), so the default config is
safe. It is reachable when operators set one `writer_id` for every replica
in a shared config file, and the head was written by a node whose clock is
ahead. The restarts then race (`normad` starts a committer on the first
write or maintenance pass, `crates/normad/src/state/committer.rs:226-241`).
With distinct writer IDs or a current clock, TLC finds no such state, and
the Rust controls give 0/200.

TLC trace before the fix (`SharedWriterIdConsequence.cfg` then; now
`Mutation_epochbytecmpConsequence.cfg`, 13 states):

```text
1  Init            log = <<create(e1)>>
2  StartRead(p2)   p2 reads head tx 1
3  StartRead(p1)   p1 reads head tx 1
4  StartPut(p1)    tx 2 = epoch(e2, writer "w")              p1 running e2
5  Submit(e,p1)    client sends erase batch E to p1
6  WBegin(p1)      replay lookup misses; plan on tx 2
7  WUpload(p1)     wal/1 written
8  WPut(p1)        tx 3 = wal [1], batches {E}; the response errors after the write
9  StartPut(p2)    create tx 2 fails, stored bytes == p2's bytes
                   -> p2 "won" too: p2 running e2, last_head = 2
10 Submit(e,p2)    client retries E on p2
11 WBegin(p2)      lookup scans only up to last_head = 2 -> miss; load_head -> tx 3 (same epoch, not fenced)
12 WUpload(p2)     wal/2 written
13 WPut(p2)        tx 4 = wal [1,2], batches {E}         E is committed at tx 3 and tx 4
```

The client in this trace sees an error and then a success, so no ack is
lost. The batch lands twice. The same happens without step 8's error when
the client retries after a timeout.

```

Rust reproduction (throwaway test, not committed; drop it into
`crates/normadb-write/tests/` to run it). It future-dates the head by one
hour, races two `Committer::start(_, "normad")` calls on two
`DatabaseStore`s over one in-memory client, then sends one `GroupOp` to each:

```rust
let ta = tokio::spawn(Committer::start(a.clone(), "normad"));
let tb = tokio::spawn(Committer::start(b.clone(), "normad"));
let (ca, cb) = (ta.await??, tb.await??);
assert_eq!(ca.epoch(), cb.epoch());
let o1 = ca.commit_wal_batch(op.clone()).await?;
let o2 = cb.commit_wal_batch(op).await?;
```

Output: `same-epoch starts: 183/200; first duplicate check: Some((2, Tx(4),
Tx(5), false, [4, 5]))`. Both are on epoch 2, the batch is committed at tx 4
and tx 5, and the second is not an idempotent replay. Controls: distinct IDs
with a future head gave 0/200, and a shared ID with a current head gave
0/200.

Fix: `write_manifest` no longer accepts the identical-bytes shortcut for
`CommitKind::Epoch` (`crates/normadb-store/src/log/commits.rs`). Exactly one
create-if-absent of an epoch manifest succeeds, so exactly one start wins the
epoch. The other start reloads the head and commits the next epoch, which
fences the winner. A start whose own create response was lost does the same,
so a lost response costs one extra epoch. Every other manifest kind keeps
the shortcut: once epochs are unique per start, two processes cannot build
identical bytes for those kinds. Regression tests:
`starts_sharing_a_writer_id_get_distinct_epochs`
(`crates/normadb-write/tests/restart.rs`, fails without the fix) and the
epoch case in `commit_requires_a_valid_predecessor`
(`crates/normadb-store/tests/log.rs`). In the model, `StartPut` wins only on
a fresh create and has a lost-response branch that appends the manifest and
retries. The mutation `epochbytecmp` restores the old rule.

## What is modelled

| Model element | Code |
|---|---|
| Manifest log `log`: create-if-absent of `manifests/<tx>.json`. Writes are refused if they are not the next tx. The predecessor is checked for existence and epoch. Equal bytes count as success, except for epoch manifests. | `normadb-store/src/log/commits.rs:34-108`, `backend/client.rs:362-419` |
| Hash chain: `prev` = fingerprint of the predecessor | `manifest.rs:622-693` (`validate_successor`) |
| Head = greatest tx (listing) | `normadb-store/src/log/head.rs:20-58`, `log.rs:316-354` |
| WAL files `walf` and segment files `segf`: create-if-absent, idempotent for equal bytes, conflict otherwise | `log.rs:521-532` (`put_immutable`), `log.rs:1033-1040` (`put_wal_file`) |
| `StartRead`/`StartPut`: epoch manifest with `head.epoch + 1`; only a fresh create wins; retry on a lost create or a lost response | `committer/lifecycle.rs:63-123` |
| Fence check on every head load (`FencedByHead`) | `lifecycle.rs:234-250` |
| Store-side fence (`StoreFences`) | `commits.rs:62-87` |
| `finish_commit` lost create: re-read the head, fence if it has a newer epoch, else conflict (`FLost`) | `lifecycle.rs:279-335` |
| `WBegin`: idempotency lookup up to `last_head`, then the fast path (cached `last_head`) or `load_head` | `wal_commit/commit.rs:47-148`, `committer/replay.rs:24-55` |
| `WUpload`: `wal_id = max(head.next.segment_id, wal_floor)`; a key conflict raises the floor and reloads | `wal_commit/attempt.rs:76`, `:252-281` |
| `WPut`: commit, then ack, `last_head` and floor. A lost create raises the floor and calls `load_head` (fence), then re-plans with no new lookup. A response lost after the write but answered by the byte compare counts as success. An error after the write is reported to the client with `last_head = None`. | `attempt.rs:301-317`, `:336-389` |
| `FPlan`: plan a prefix of the head's WAL without the lock | `normadb-maint/src/wal_flush.rs:139-220`, `normad/src/maintenance.rs:214-237` |
| `FReserve`/`FReservePut`: reserve commit for the output segment ID (block size 1) | `wal_flush.rs:325-331`, `lifecycle.rs:352-410` |
| `FSnap`: `head_and_snapshot` under the lock; prefix re-check; read entries; strip items erased in that snapshot; keep erasure records | `wal_flush.rs:332-360`, `committer/snapshot.rs:124-130`, `normadb-maint/src/content.rs:1-28` |
| `FWrite`: write the output segment | `wal_flush.rs:411-424` |
| `FCommit`/`FCommitPut`: `commit_wal_flush` under the lock; reload the head; re-check prefix and output ID; new WAL = tail of the **reloaded** head | `wal_commit/attempt.rs:474-593` |
| Removal re-check in `FCommit` (not modelled here; see [`verify/tla-flush-removal`](../tla-flush-removal/README.md)): refuse with `flush_removal` when the reloaded head makes more of the output removable than the `FSnap` snapshot did; the flush then deletes its output and goes back to `FReserve` | `attempt.rs:520-529`, `wal_flush.rs:306-321`, `:427-439` |
| Per-process state lock (`lock`): WAL group, reserve, snapshot and flush commit are mutually exclusive; flush build is not | `committer/mod.rs:311-322`, `lifecycle.rs:144-148` |
| `Crash(p)`: drops every local variable of `p` at any step; queued client ops fail | laws.md law 8 |
| `Submit`: a client may resend an unacked batch to any running process at any time (timeouts) | `group.rs:286`, `wal_commit/commit.rs:162-228` |

Content is abstract. A write batch `<<"w", b>>` writes item `b`, and an
erase batch `<<"e", b>>` writes an erasure record for `b`. A WAL file holds
`[items, ers, tx]` and a segment holds `[items, ers]`.
`Visible(m) = Items(m) \ Ers(m)` over the files that manifest `m` names.

## Abstractions and omissions

- Hashes are fingerprints of the predecessor's fields, and `committed_at` is
  not modelled. `SharedWriterId = TRUE` therefore stands for "same
  `writer_id` and tied `committed_at`" (both clocks behind the head). With
  `FALSE`, bytes always differ between processes, which is what distinct
  writer IDs give.
- Sidecars, state patches, delta-patch materialization, lexical stats,
  triggers, validation, the change log, views and the head hint are left
  out. Group commit admits every queued op (no per-op validation failures),
  and back-pressure is left out.
- ID reservation uses a block of size 1, so every flush commits a `reserve`.
  Pool reuse across flushes is not explored.
- A fenced committer is replaced only after its in-flight threads finish.
  The real `normad` may hold the old `Arc` while starting the new one, but
  the old committer can no longer land a manifest (its epoch is below the
  head's), so this hides no landing.
- Response loss is modelled for the WAL `put` and the epoch commit. A lost
  response on reserve and flush commits counts as a plain lost race.
- Compaction is not modelled. `commit_compaction` (`commit/ops.rs`) commits
  beside WAL entries and leaves the log as the reloaded head has it. It uses
  the same "inputs still live" swap as the flush check, on segments only, so
  it races with WAL commits and flushes for the next tx but never removes
  their entries. What is specific to it (state patches that cover the log's
  changes, and an erasure that commits during a build) is tested in
  `normadb-maint/tests/compaction.rs`, not model-checked.
- GC, leases, pins and physical deletion are out of scope (another agent
  covers them). Files are never deleted, so `NoDanglingRefs` checks only
  that every file is written before any manifest names it.
- Physical scrub of erased content belongs to the erasure pipeline
  (`normadb-maint/src/gc.rs:1007-1060`) and is not checked. The model shows
  that a flush whose snapshot predates an erasure leaves that content
  physically in the segment while it stays logically hidden. The code now
  closes that gap with the removal re-check above, so erased content never
  enters a committed segment. The model does not include the re-check yet:
  `FCommit` still commits the stale output, which `FlushPreservesContent`
  allows because the content stays logically hidden.

## Properties

| Invariant | Meaning | Promise |
|---|---|---|
| `LinearHistory` | tx `t` sits at key `t`, and `prev` names manifest `t-1` | G-LINEAR |
| `Immutable` (action property) | a manifest never changes once it is written | G-IMMUTABLE / law 2 |
| `EpochMonotone`, `StaleEpochNeverLands` | no manifest lands with an epoch below an earlier epoch manifest | spec 03 §12 fencing |
| `UniqueEpochOwner` | two running committers never share an epoch | "one active committer" (ARCHITECTURE.md §5) |
| `AtMostOneCommitPerBatch` | a batch id is listed by at most one manifest | spec 08 §6.1 idempotency |
| `AckedDurable` | an acked write stays in every later manifest (as content or erased), and an acked erase stays erased | law 8 |
| `NoResurrection` | the erasure set never shrinks along the log | §3 erasure |
| `NoFactLost` | a fact visible at `t-1` is visible or erased at `t` | G-IMMUTABLE |
| `FlushPreservesContent` | a flush commit keeps both `Visible` and `Ers` unchanged | `normadb-maint` boundary rule |
| `NoDanglingRefs` | every WAL entry and segment a manifest names exists | G-DRIFT |
| `IdsDisjoint` | WAL and segment IDs are distinct and below `next` | ID reservation |

The task's "fencing" property is checked as two parts: `EpochMonotone` and
`StaleEpochNeverLands`. The code promises `>=` along the chain, not
uniqueness. `UniqueEpochOwner` is added because idempotency and ID
reservation depend on it.

## Results

All runs: `Procs = {p1, p2}`, 2 workers, `MemoryMax=2500M`. Symmetry is
sound here for two reasons. The spec treats both processes and both write
batches the same way, and the only temporal property (`Immutable`) is a
safety property.

| Config | Constants | Result | Distinct states | Depth | Time |
|---|---|---|---|---|---|
| `MC.cfg` | `Writes = {b1}`, `ErasedItems = {b1}`, `MaxTx = 5` | no violation | 1,606,514 | 37 | 3m17s |
| `MCDeep.cfg` | as `MC.cfg`, `MaxTx = 6`, `SYMMETRY Symm` (processes) | no violation | 11,051,400 | 48 | 25m8s |
| `MCTwoWrites.cfg` | `Writes = {b1, b2}`, `ErasedItems = {}`, `MaxTx = 5`, `SYMMETRY SymmWrites` | no violation | 411,483 | 37 | 59s |
| `SharedWriterId.cfg` | as `MC.cfg`, `SharedWriterId = TRUE` | no violation with the F1 fix (before: `UniqueEpochOwner` violated, 6 states) | 989,988 | 37 | 2m6s |
| `SharedWriterIdConsequence.cfg` | as above, without `UniqueEpochOwner` | no violation with the F1 fix (before: `AtMostOneCommitPerBatch` violated, 13 states) | 989,988 | 37 | 2m14s |
| `SharedWriterIdDurability.cfg` | as above, without both, `MaxTx = 4`, `SYMMETRY Symm` | no violation before the fix: twin committers still lost no acked commit (not re-run) | 1,005,297 | 57 | 1m49s |

`MC.cfg`, `MCDeep.cfg`, `MCTwoWrites.cfg`, both `SharedWriterId` configs
and `Mutation_noloadfence.cfg` were re-run after the F1 fix, and each run
was exhaustive. A first `MCDeep.cfg` re-run on a heavily loaded machine
hit the 30-minute cap at 8,591,555 distinct states with 499,406 queued;
the table shows the second, complete run. Two writes plus an erase at `MaxTx = 5` grew past 4.2M distinct
states with a still-growing queue and was stopped, so that combination is
not covered. `SharedWriterIdDurability` at `MaxTx = 5` was also stopped,
at 5.2M states.

## Planted bugs (mutation checks)

`Mutation` switches one code path to a wrong variant. Each run below uses
`MC.cfg` with only `Mutation` changed (`Mutation_<name>.cfg`). The default
`"none"` is the code as it is, so leaving the switch in the spec is the same
as reverting each planted bug. All mutations, `noloadfence` included, were
re-run after the F1 fix.

| Mutation | Code changed | Expected | TLC |
|---|---|---|---|
| `nofence` | drop both fence checks (`lifecycle.rs:239`, `commits.rs:73`) | stale epoch lands | `EpochMonotone` violated, 9 states |
| `noloadfence` | drop only the `load_head` check | the store check still fences | no violation, exhaustive: 9,653,328 distinct states, depth 50, 24m9s |
| `staleflush` | `commit_wal_flush` keeps the WAL tail of the snapshot head instead of the reloaded head (`attempt.rs:577`) | acked commit lost | `AckedDurable` violated, 18 states |
| `nobytecmp` | revert 9fe5422: a create that finds its own bytes is a lost race | duplicate batch | `AtMostOneCommitPerBatch` violated, 9 states |
| `epochbytecmp` | revert the F1 fix: an epoch create that finds its own bytes wins (`SharedWriterId = TRUE`) | shared epoch, duplicate batch | `UniqueEpochOwner` violated, 6 states; `AtMostOneCommitPerBatch` violated, 13 states (`Mutation_epochbytecmpConsequence.cfg`) |

`nofence` trace (9 states): p2 commits epoch 2 at tx 2, then p1 commits
epoch 3 at tx 3. p2, now stale but not fenced, plans on head tx 3 and
lands a WAL commit at tx 4 with epoch 2.

`staleflush` trace (18 states): p2 commits write `b1` (tx 3, `wal/1`).
The flush plans `[1]`, reserves segment 2 (tx 4) and snapshots at tx 4. The
client's erase of `b1` commits at tx 5 (`wal/3`, acked). The flush writes
segment 2 `{b1}` and commits tx 6 with WAL = tail of the tx-4 head = `<<>>`.
So `wal/3`, the acked erasure, drops out of the log, and `b1` becomes
visible again.

`nobytecmp` trace: p1 commits erase batch E at tx 3, but the response is
lost and the internal retry answers "exists". Without the byte compare, p1
reloads the head, which is its own epoch and so does not fence it, re-plans
and commits E again at tx 4. This is the bug 9fe5422 fixed.

## Doc mismatches

- ARCHITECTURE.md §5 lists the **Maintainer** as its own fenced role. In the
  code, `execute_wal_flush` and compaction commit through the process's
  `Committer` and carry its epoch (`normadb-maint/src/wal_flush.rs:306-459`,
  `normad/src/maintenance.rs:369-380`). The flush lock `lock_flush`
  serialises flushes within one process only. A process that runs
  maintenance without a committer starts one through `DbHandle::committer`
  (`normad/src/state/committer.rs:226-241`), which bumps the epoch and
  fences the interactive committer of another process. Safety is unaffected
  (TLC). Two processes that both run maintenance and writes keep taking the
  committer from each other.
- The spec/doc fencing rule reads as "one active committer per epoch". The
  code enforces only `epoch >= predecessor`, so the rule holds only while
  each epoch manifest has one winner. The F1 fix guarantees that.

## What remains unverified

- Bounds: two processes; either one write and its erasure (up to 6
  manifests) or two writes with no erasure (up to 5 manifests). Two writes
  plus an erasure, longer histories, three processes, and several takeovers
  during one flush were not covered.
- Delta-patch and state-patch materialization in `commit_wal_flush`
  (`attempt.rs:530-574`), sidecar rebuild equality (G-REBUILD), the
  erasure pipeline's physical scrub, and the flush's removal re-check and
  rebuild (covered by the test
  `an_erasure_committed_while_a_flush_builds_never_reaches_its_segment` in
  `normadb-maint/tests/wal_flush.rs`).
- Compaction beside WAL commits and flushes (see
  [Abstractions and omissions](#abstractions-and-omissions)).
- The bulk segment-path commit (`stage_build_and_commit`) and its
  `wal_flush_required` interaction, rollback, settings and pack commits.
- Object-store semantics beyond create-if-absent: listing consistency, and
  multipart `put_immutable_large` with its delayed completion.
- The reserve-commit ID collision under F1 was reasoned from the code but
  not run.
