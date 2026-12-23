# Blood 0.0.19 findings from spike 4

No compiler crash, and no wrong answer noticed. We didn't hit the four compiler bugs in [spike 2's findings](../02-blood-server/BLOOD-FINDINGS.md): cold builds gave the same results, and a search of our code found none of the other three patterns in a form that changes a result. `verify` explored 13.2 million states in 37 to 81 seconds on this shared machine.

| # | Finding | Workaround |
|---|---|---|
| 1 | `verify`'s symmetry folding gives up above 32,768 concrete states, so it can't shrink a large model. It returns `Unknown`, never a false pass | Put states in a fixed form inside `Model.step`, as `tidy` does in `blood/store.blood` |
| 2 | With several initial states, a counterexample from `try_explore` doesn't say which one it started from. `Witness.Trace` has a `root` field, but `space.blood` never fills it | Search the initial states again for one that fails, as `rules` does in `blood/main.blood` |
| 3 | `explore` keeps every transition in memory, even when only the verdict is needed. The 13.2 million state run was given a 9 GB limit | Split a model by feature and run the parts separately |
| 4 | Passing a text field of a borrowed tuple into an `Option` is refused with an internal message: "BIR ownership rule BorrowedWrite". In the larger package `blood check` passed and only `blood test` refused it. Repro: `repro/tuple-field-option` | Write `.clone()` |
| 5 | `blood test` runs unoptimized code with a 30 second limit per test, which is too slow for models with over a million states | `blood test --release` |
