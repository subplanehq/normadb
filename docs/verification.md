# What is proved, tested and passed

This table says only what was run. A row changes when a run is recorded here with its command, and never because code was written. The rules are in [section 16 of the architecture](architecture.md#16-invariants), and the gates in [section 15](architecture.md#gates).

> **Status (2026-12-23):** the checks exist and catch planted bugs. **They haven't run against the engine yet**, because its parts are still landing. No gate has passed.

## How to read it

| Word | Means |
|---|---|
| **Proved** | Holds for every input, shown by a proof. **Nothing here is proved.** Blood checks `requires` and `ensures` while running, and doesn't prove them |
| **Every state** | Every state of a small model was visited. It says something about the design within those bounds, and nothing about the engine's code |
| **Random** | Random histories or inputs found no violation. Rare bugs can be missed |
| **Checker ready** | The check exists in `engine/verify`, passes on a sound history and catches a planted bug. It hasn't seen the engine |
| **Engine** | The check ran against the engine's own code. The run is listed below |

## Invariants

| # | Invariant, in short | Design | Engine |
|---|---|---|---|
| 1 | Only conditional root writes, and a replaced writer never commits | Every state (S7, S8) | Checker ready |
| 2 | A confirmed `durable` write stays | Every state (S7, S8) | Checker ready |
| 3 | A request is applied at most once | Every state (S7, S8) | Checker ready |
| 4 | New references only to own uploads or to what was reachable | Every state (S8) | Checker ready |
| 5 | Everything reachable exists, matches its checksum and isn't condemned | Every state (S4, S8), random (S7) | Checker ready |
| 6 | Nothing is deleted during a lease from before its condemnation | Every state (S8) | Checker ready: compares the wait with the lease |
| 7 | Inputs and outputs of a running job are never condemned | Every state (S4, S8) | No checker yet |
| 8 | Once faults stop, garbage goes and purges finish | Random (S7, S8) | Checker ready for garbage |
| 9 | A snapshot shows each record once, in the right version | Every state (S4, S8) | Checker ready |
| 10 | Branches and snapshots never refer to inline batches | Every state (S8) | By construction: a stored branch row has no field for one |
| 11 | A record number never means two records | Every state (S4, S8) | Checker ready |
| 12 | A cluster number never means two centres | Every state (S4) | Checker ready |
| 13 | Every live vector is found exactly once | Every state (S4, S8) | No checker yet |
| 14 | Reorganising one branch changes nothing on another | Every state (S4) | Checker ready |
| 15 | A merged graph obeys every ontology rule | Every state (S4) | Checker ready for missing ends of relations |
| 16 | A merge applies every one-sided change and reports every conflict | Every state (S4) | Checker ready |
| 17 | Checking only the changes equals checking everything | Every state (S4) | Random, for the rule check alone: `engine/ontology` compares it with a separate check of the whole graph. Merges don't have a checker yet |
| 18 | A merge needs both approved versions | Not tested | No checker yet |
| 19 | Expansion doesn't depend on the number of shards | Random (S4) | No checker yet |
| 20 | No root shows a purged record | Every state (S4, S8) | Checker ready |
| 21 | After a complete purge, nothing holds the record | Every state (S4, S8) | No checker yet |
| 22 | A confirmed `fast` write never vanishes silently | Every state (S7, S8) | No checker yet |
| 23 | A replaced writer stops confirming `fast` writes within *L* | Random (S7) | No checker yet |
| 24 | The root never exceeds its cap | One test at the limits (S8) | Checker ready |
| 25 | One snapshot per answer, within its lease | Not tested | No checker yet |
| 26 | Hidden records change nothing in an answer | Random (S5) | No checker yet |
| 27 | An old snapshot shows no more than today's permissions allow | Random (S5), old rule for deleted records | **Engine** for the permission code, random and all short histories. Not on whole answers |
| 28 | All shards use one snapshot and one ACL table | Not tested | The leak test catches a shard with an older table. Nothing over the network yet |

## Gates

| Gate | Verdict | What was run |
|---|---|---|
| A. Vectors | Not run | |
| B. Text and sparse | **Not passed yet.** Within 5 ms p99 at 1M passages on four cores. At 3M, 4.7 to 6.4 ms. Sparse and MaxSim quality not run | [Results](../bench/text/RESULTS.md) on Wikipedia passages and Natural Questions, one query at a time |
| C. Real storage | Not run | |
| D. Blood, 8 hours | Not run. Planned before the release | |
| E. Folding | Not run | |
| F. Ontology | **Not passed.** The Python reference missed all three marks. The graph gained 4.8 points of Recall@5 on 600 human multi-hop questions (needed: 5). Relation types added 0.3 to 0.7, within noise. Single-hop is too uncertain | [Results](../bench/gate-f/RESULTS.md) on HotpotQA and MuSiQue. Not run through the engine |
| G. New rules | **Not finished.** No leak found in the permission rules of section 10. Whole answers, and the rules of sections 7, 8 and 19, are still to come | The leak test below |

## The checks

All of them are in [`engine/verify`](../engine/verify). Run them with `tools/check.sh engine/verify`.

- **Reference model** (`meaning.blood`): what the API promises, without how the engine does it. It shares no code with the engine.
- **Possible states** (`worlds.blood`): a request without an answer may or may not have been applied, now or later. The checker follows every state that is still possible, and an answer that fits none of them is a violation.
- **Workload** (`drive.blood`): random writes, branches, merges, snapshots, purges and retries, all from one seed, against any layer of the `Db` effect.
- **Bucket watch** (`watch.blood`): checks each root, upload and delete from stored bytes.

| Check | Sound history | Planted bugs caught |
|---|---|---|
| Workload against the reference model with a bad network | 60 seeds of 250 steps, 0 violations | 15 of 15 |
| Bucket watch on a hand-made history | 7 roots and 1 delete, 0 violations | 14 of 14 |

### The leak test of the permission rules

It lives in [`engine/permissions`](../engine/permissions), and runs histories through the engine's own root edits, folds, part merges, permission service and scope, on two shards. After each history it compares what each caller sees, on every branch and retained snapshot, with a plain reference model (`plain_tests.blood`). Search, counts and `explain` are not part of it.

| Check | Sound engine | Planted bugs caught |
|---|---|---|
| Random histories (`leak_tests.blood`) | 480 of 60 commits, 0 leaks. Run once by hand on 2026-12-23. `tools/check.sh` runs one of 24 commits | 19 of 19 |
| Every history of one record (`short_tests.blood`) | All 204,360 different ones of 7 steps, 0 leaks. Run once by hand on 2026-12-24. `tools/check.sh` runs those of up to 5 steps | 4 of 4 |
