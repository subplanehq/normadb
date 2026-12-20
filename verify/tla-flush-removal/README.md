# TLA+ model of the WAL-flush removal check

`FlushRemoval.tla` models one WAL flush racing erasures. The flush builds
its output segment from a snapshot of the head, so an erasure that commits
during the build is not stripped from the output. The fix (5e1d5eb) re-checks
removal at the head the flush commits on. When an erasure landed during the
build, the commit refuses with retryable `conflict` (rule `flush_removal`),
the flush deletes its orphaned output and builds again from a fresh
reservation, at most 4 builds in all. TLC checks that erased content never
reaches a committed segment and that an output the flush refused is never
referenced.

The model is deliberately small. Manifest chaining, fencing, WAL group
commit and the flush's interaction with interactive commits are covered by
[`verify/tla-commit`](../tla-commit/README.md), which leaves this check out.

Run a configuration with `./run.sh <file>.cfg`. The script runs TLC with 2
workers and `-Xmx1800m` inside a `systemd-run --user --scope -p
MemoryMax=2500M` scope, with its metadata directory under
`$HOME/.cache/normadb-tmp/tla-flush-removal` rather than `/tmp`.

## What is modelled

| Model element | Code |
|---|---|
| `erased`, `segs`, `next`, `pending`: the committed head's erasures, its live segments, its next segment ID, and whether the flushed WAL prefix is still in its log | `Manifest` (`crates/normadb-store/src/manifest.rs`) |
| `obj`, `content`: output objects in the store and the content each holds | the segment files written by `write_segment_to_store_streamed` |
| `Erase(i)`: an erasure commits, atomically with respect to every other commit | WAL group commit under the committer's state lock (`crates/normadb-write/src/commit/committer/commit_api.rs`) |
| `FReserve`: reserve one fresh segment ID for the output | `reserve_ids` (`crates/normadb-maint/src/wal_flush.rs:325`) |
| `FSnap`: read the head and its snapshot, and strip content that snapshot makes removable | `head_and_snapshot`, `strip_removed_content`, `stripped` (`wal_flush.rs:332`, `:359-360`) |
| `FWrite`: write the stripped output to the store | `write_segment_to_store_streamed` (`wal_flush.rs:411`) |
| `FCommit`: under the state lock, reload the head, run the reservation checks, then `removal_holds` with the reloaded head's snapshot; land the flush or refuse with `flush_removal` | `commit_wal_flush` (`crates/normadb-write/src/commit/wal_commit/attempt.rs:474`, lock `:483`, reservation check `:513`, removal check `:520`, commit `:588`); the closure `Removal::for_rows(&data, now) == stripped` (`wal_flush.rs:429-430`) |
| `RemovalHolds(rows, now)`: the content of `rows` removable at `now` is the content removable at the build snapshot | the same closure; `Removal` in `crates/normadb-maint/src/content.rs` |
| `FLanded` with `fpc' = "failed"`: the manifest landed but the response was lost, so the flush sees an error other than `flush_removal` | `finish_commit` errors after the write (as in `tla-commit`) |
| `FCommitFails`: the commit fails before landing (a store error, or another committer took the tx); the output stays for GC | any `commit_wal_flush` error other than `flush_removal` (`wal_flush.rs:434-438`) |
| `FDiscard`: delete the refused output, best effort (a failed delete leaves it for GC), then build again from `FReserve` while `builds < MaxBuilds`, else give up | `discard_output` (`wal_flush.rs:275-281`), the retry loop (`wal_flush.rs:306-321`), `MAX_FLUSH_BUILDS = 4` (`:285`) |
| `Crash`: the flusher dies at any step after its reservation; a written, uncommitted output stays for GC | process crash (laws.md law 8) |
| `NextRound`: a later maintenance round flushes the same prefix again | the maintenance loop (`crates/normad/src/maintenance.rs`) |

Ghost variables: `segErased[s]` is `erased` at the commit that made `s`
live, `discarded` holds every output the flush refused, `abandoned` every
output deliberately left for GC, and `gaveUp` records the end of the retry
budget.

## Abstractions and omissions

- Content is a set of opaque items, all in the flushed WAL prefix. Erasure
  and purge are the same here: both make an item removable. Erasure records
  kept in the output, `lexical_stats` and sidecars are not modelled.
- One flusher. `lock_flush` serialises flushes within a process, and a
  second process can only commit after fencing this one, which
  `tla-commit` covers. With one flusher the prefix check at `FSnap` always
  passes and is kept only as the `pending` guard.
- `FCommit` is one atomic step. The real commit holds the state lock, so
  no local erasure interleaves, and an erasure by another committer takes
  the next tx, so the flush's create-if-absent fails (`FCommitFails`). The
  `unlockedcheck` mutation shows what splitting the step costs.
- Content already in committed segments when an erasure commits is out of
  scope: rewriting it is the job of erasure compaction. The property is
  about what a flush *introduces*.
- GC of abandoned outputs is not modelled: they stay in `obj`.

## Properties

| Invariant | Meaning |
|---|---|
| `NoErasedInCommittedSegment` | no committed flush output holds an item erased at or before the commit that made it live |
| `RefusedOutputNeverReferenced` | an output the flush refused (and tried to delete) is never a live segment |
| `ReferencedOutputStored` | every live segment's object is still in the store: the flush never deletes an output a manifest references |
| `NoSilentOrphan` | whenever the flusher is between builds or finished, every unreferenced output in the store is one deliberately left for GC (a crash, a failed delete, a commit error) |
| `AtMostOneFlushCommitted` | the prefix is flushed at most once |
| `TypeOK` | types |

`NoRefusal` and `NoGiveUp` are witnesses, not properties: their configs
must be violated, which shows the refusal path and the end of the retry
budget are reachable in the fixed model.

## Results

TLC 2026.12.16, 2 workers, `-Xmx1800m`, `MemoryMax=2500M`.

| Config | Constants | Expected | Result | Distinct states | Depth | Time |
|---|---|---|---|---|---|---|
| `MC.cfg` | `Items = {a, b, c}`, `MaxId = 6`, `MaxBuilds = 4`, `MaxCrashes = 1` | pass | no violation | 289,901 | 34 | 2 s |
| `MCGiveUp.cfg` | as `MC.cfg`, `MaxBuilds = 2` | pass | no violation | 293,477 | 35 | 2 s |
| `MCDeep.cfg` | `Items = {a, b, c, d}`, `MaxId = 8`, `MaxBuilds = 4`, `MaxCrashes = 2` (four refusals exhaust the real budget) | pass | no violation | 49,148,911 | 46 | 6 min 24 s |
| `Witness_refusal.cfg` | `Items = {a, b}`, `MaxId = 4`, no crash | `NoRefusal` violated | violated, 7 states | — | — | < 1 s |
| `Witness_giveup.cfg` | `Items = {a, b, c}`, `MaxBuilds = 2`, no crash | `NoGiveUp` violated | violated, 13 states | — | — | < 1 s |

## Planted bugs (mutation checks)

`Mutation` switches one code path to a wrong variant. Each
`Mutation_<name>.cfg` uses `Items = {a, b}`, `MaxId = 4`, `MaxBuilds = 4`,
`MaxCrashes = 1` and every invariant of `MC.cfg`. Each must be violated;
the default `Mutation = "none"` is the fix.

| Mutation | Code changed | Expected | TLC |
|---|---|---|---|
| `nocheck` | `commit_wal_flush` drops the `removal_holds` call (the code before 5e1d5eb) | erased item committed | `NoErasedInCommittedSegment` violated, 7 states |
| `checkatwrite` | the removal check runs right after the build, against the head of that moment, and the commit trusts it | erasure between build and commit lands | `NoErasedInCommittedSegment` violated, 7 states |
| `unlockedcheck` | the check reads the head in one step and the commit lands on whatever head is current later (check outside the commit's lock) | erasure between check and commit lands | `NoErasedInCommittedSegment` violated, 8 states |
| `nodiscard` | a refused flush retries without deleting its output | orphan left behind silently | `NoSilentOrphan` violated, 8 states |
| `discardanyerror` | the output is deleted on every commit error, not only `flush_removal` | a lost response after the manifest landed deletes a live segment | `ReferencedOutputStored` violated, 6 states |

`checkatwrite` trace (7 states): `Erase(a)`; the flush reserves segment 1
and snapshots `erased = {a}`; it writes segment 1 holding `{b}` and the
check at that moment passes; `Erase(b)` commits; `FCommit` lands segment 1
with `b` erased.

`discardanyerror` trace (6 states): `Erase(b)`; the flush reserves, snaps
and writes segment 1 holding `{a}`; `FCommit` lands it but the response is
lost; the flush deletes segment 1, which the head references.

Traces can differ between runs with 2 workers; the state counts above are
from one run each.

## What remains unverified

- The Rust closure computes `Removal::for_rows` over rows, permanent IDs
  and purge batches. The model reduces that to set intersection, so a bug
  in `Removal` itself (an item the snapshot does not report as removable)
  is outside the model. `an_erasure_committed_while_a_flush_builds_never_reaches_its_segment`
  in `crates/normadb-maint/tests/wal_flush.rs` covers the real code path.
- GC sweeping abandoned outputs, and its grace period against an output
  written just before a crash, are covered by `verify/tla-lifecycle`, not
  here.
