# kani-temporal

Kani bounded proofs that the tritemporal supersession and visibility
functions of `normadb-types` (`supersession.rs`, `time.rs`) match their
reference definitions for every input within the stated bounds (G-TIME).

This crate is standalone like `fuzz/`: it has its own `[workspace]` table, a
path dependency on `crates/normadb-types`, and is not a member of the root
workspace, so workspace lints, `Cargo.lock` and `deny.toml` are untouched.
All harnesses live behind `cfg(kani)`; the reference specifications in
`src/spec.rs` are ordinary Rust and are also exercised by `cargo test`.

## Running

```sh
export PATH="$HOME/.cargo/bin:$PATH"
cd verify/kani-temporal
cargo kani --harness visibility::pointwise_matches_brute_force_4 --exact
cargo test
```

Kani 0.68 (CBMC 6.11). `Cargo.toml` enables Kani's `stubbing` feature for
the `ValidInterval` harnesses (see below). On a shared machine run one
harness at a time under a memory cap, e.g.
`systemd-run --user --scope -p MemoryMax=3G -- cargo kani --harness NAME --exact`.

## Method

Every property compares the implementation with an independent
specification written pointwise over days, never with a copy of the
implementation:

* `spec::pointwise_shadow(target, set, day)`: the least assertion day among
  members covering `day` asserted strictly after `target` (both known). The
  shadow records of `target` must carry exactly this value on every day.
* `spec::effective_spec`: covers the day, the assertion passes the cutoff,
  and no active record contains the day (linear scan).
* `spec::pointwise_effective`: `effective_spec` with the pointwise shadow
  substituted for the records.
* `spec::canonical`: the canonical form of spec 09 §3.1.
* `spec::end_unbounded_spec`: the doc comment of `effective_end_unbounded`,
  using the fact that the first gap of a finite union of half-open intervals
  starting at `s` is the end of one of them.
* `brute_force_winner` / `brute_force_eligible_winner`: the reference
  functions already in `supersession.rs`.
* K9 preconditions: `spec::k9_as_random_set` copies exactly what the
  randomized test `random_sets_agree_with_brute_force` generates (non-empty
  intervals, pairwise distinct known assertion days, undated members
  overlapping nothing); `spec::k9_overlapping_distinct` is the weaker K9 of
  the module documentation (only overlapping members need distinct known
  days).

Visibility is proved compositionally, because reading back any `Vec` that
the code under test grows is expensive for CBMC (see "Limits"):

1. `shadows::member_shadows_canonical_pointwise_*`: `compute_member_shadows`
   is canonical and equals `pointwise_shadow` on every day.
2. `shadows::compute_shadows_equals_per_member_*`: `compute_shadows` equals
   `compute_member_shadows` for every member.
3. `visibility::is_superseded_matches_linear_scan`,
   `visibility::is_effective_pointwise`: on sorted disjoint records,
   `is_effective` equals `effective_spec`; on canonical records (at most one
   record contains a day) that is `pointwise_effective`.
4. `visibility::pointwise_matches_brute_force_*`: on K9-valid sets, the
   member that is `pointwise_effective` is exactly the brute-force winner
   (at most one, eligible winner included). No `Vec` is involved, so this
   runs at larger member counts.

`visibility::effective_matches_brute_force_*` states the end-to-end property
directly (`compute_shadows` then `is_effective`).

## Inputs and bounds

* Member endpoints: `DAY_MIN`, `DAY_MAX`, or a day in `0..=7`; empty and
  inverted intervals are allowed except where K9 excludes them.
* Assertions: unknown, a day in `0..=7`, and for the shadow harnesses also
  the invalid raw `i32::MAX`.
* The queried day, the cutoff (`None` or any `i32`), shadow record endpoints
  and `a`, and all `time.rs` inputs range over the whole `i32` domain,
  sentinels included.
* Member and record counts are symbolic up to the bound in the harness name.

## Results

Kani 0.68, CBMC 6.11 (CaDiCaL), one harness at a time under a 3 GB cap.
"Solver" is Kani's reported verification time. The two `compute_shadows`
rows that ran out of memory were not re-run, because the 3 GB cap is fixed
for this machine and they cannot finish under it.
`pointwise_matches_brute_force_k9_doc_4` runs out of memory although the
`k9_as_random_set` version proves in 121 s. The documented K9 admits more
member sets, so the formula is larger.

| Harness | Property | Bounds | Unwind | Result | Solver |
| --- | --- | --- | --- | --- | --- |
| `time::passes_cutoff_spec` | `passes_cutoff` equals "unbounded, or known and `≤ c`"; monotone in the cutoff; unknown never passes a bounded cutoff | all `i32` | none | proved | 0.2 s |
| `time::cmp_nulls_last_spec` | both orders equal the key `(unknown, ±day)`; antisymmetric; `Equal` iff equal | all `i32` | none | proved | 0.6 s |
| `time::valid_interval_new_spec` | `ValidInterval::new` succeeds iff `from < to` | all `i32` | none | proved | 0.7 s |
| `time::valid_interval_spec` | `contains`, `overlaps` (symmetric, witnessed), `intersection` against set semantics | all `i32` | none | proved | 2.0 s |
| `time::edge_covers_spec` | `edge_covers` against its doc comment; plain interval test when unbounded | all `i32` | none | proved | 0.4 s |
| `visibility::is_superseded_matches_linear_scan` | binary search equals linear scan on sorted disjoint records | ≤ 4 records, all `i32` | 5 | proved | 4.1 s |
| `visibility::is_effective_pointwise` | `is_effective` equals `effective_spec` | ≤ 3 records, all `i32` | 4 | proved | 5.9 s |
| `visibility::effective_intervals_pointwise_1` | the union of `effective_intervals` is exactly the effective days | ≤ 1 record, all `i32` | 3 | proved | 18.9 s |
| `visibility::effective_intervals_shape_1` | intervals non-empty, inside `[vf, vt)`, sorted and non-adjacent | ≤ 1 record, all `i32` | 3 | proved | 17.9 s |
| `visibility::effective_interval_around_is_maximal_1` | `None` iff not effective; otherwise contains the day, effective throughout, and maximal at both ends | ≤ 1 record, all `i32` | 3 | proved | 28.8 s |
| `visibility::effective_end_unbounded_matches_doc` | doc-comment definition; when not fragmented, effective at unbounded cutoff exactly on `[vf, eto)` | ≤ 4 canonical-shaped records inside `[vf, vt)`, all `i32` | 6 | proved | 14.0 s |
| `visibility::pointwise_matches_brute_force_4` | under `k9_as_random_set`, at most one member is `pointwise_effective` and it is the brute-force (eligible) winner | 1–4 members, endpoints `{MIN, 0..=7, MAX}`, assertions unknown or `0..=7`, any day and cutoff | 6 | proved | 120.9 s |
| `visibility::pointwise_matches_brute_force_k9_doc_4` | same, under the weaker documented K9 | as above | 6 | out of memory at 3 GB (29 s, while building the formula) | n/a |
| `shadows::member_shadows_canonical_pointwise_2` | `compute_member_shadows` is canonical and equals `pointwise_shadow` | 1–2 members, endpoints `{MIN, 0..=7, MAX}`, assertions unknown, `0..=7` or raw `i32::MAX` | 6 | out of memory at 3 GB (283 s; earlier timeout at 240 s) | n/a |
| `shadows::compute_shadows_equals_per_member_2` | `compute_shadows` equals `compute_member_shadows` per member | 0–2 members, as above | 8 | out of memory at 3 GB (160 s) | n/a |
| `visibility::effective_matches_brute_force_2` | end-to-end: `compute_shadows` then `is_effective` picks the brute-force winner | 1–2 members, K9 as the random test | 8 | out of memory at 3 GB (181 s) | n/a |

`cargo test` (`tests/spec_agrees.rs`) cross-checks the specifications
against the implementation exhaustively over every set of 1–3 members with
endpoints in `{DAY_MIN, 0, 1, 2, DAY_MAX}` and assertions in
`{unknown, 0, 1, 2}` (512,000 sets of three, empty and inverted intervals
included), on days `{DAY_MIN, -1..=3, i32::MAX - 1}` and every cutoff in that
range plus `DAY_MAX` and unbounded: shadows equal the per-member sweep, are
canonical and equal `pointwise_shadow`; `is_effective` equals
`pointwise_effective`, picks at most one member and agrees with the
brute-force (eligible) winner under the documented K9. All pass (23 s).

## Planted bugs

`is_superseded` finds the candidate record with
`partition_point(|r| r.to <= day)`. Planting `r.to < day` (one character)
makes `visibility::is_superseded_matches_linear_scan` fail in 2.0 s:

```text
Failed Checks: assertion failed: is_superseded(records, day, cutoff) ==
spec::superseded_linear(records, day, cutoff)
VERIFICATION:- FAILED
```

Kani's concrete playback values were not collected (Kani lock contention). The minimal input is one record `[0, 5)` with `a = 0`, day 5, unbounded cutoff: the planted search picks that record, so day 5 is wrongly reported superseded.

The line was reverted afterwards and the harness passes again (4.1 s).

## Limits

* `compute_shadows` and `compute_member_shadows` are **not proved by Kani**.
  Even at two members, sorting the event `Vec` and maintaining the
  `BTreeMap` exceed 3 GB in CBMC. Their correctness (equality of the two
  sweeps, canonical form, pointwise minimum) rests on the exhaustive
  `cargo test` above (≤ 3 members, small day range) and the existing
  randomized tests in `supersession.rs`. The end-to-end harness
  `effective_matches_brute_force_2` fails for the same reason.
* Visibility is therefore proved compositionally (see "Method"). The chain
  holds at Kani bounds only where each link was proved: `is_effective` for
  ≤ 3 records (a member of a 3-member set has ≤ 3 shadow records), the
  brute-force link for ≤ 4 members, and the shadow link only by `cargo test`.
* `effective_intervals` and `effective_interval_around` are proved for at
  most one record. Reading back a `Vec` the code under test grows is the
  bottleneck: whether the buffer is reallocated depends on a symbolic length.
  Two records ran out of memory both with merged symbolic execution and with
  `--paths lifo` (> 300 s).
* Member endpoints and assertions are bounded to `{DAY_MIN, 0..=7, DAY_MAX}`
  and `{unknown, 0..=7}`. The supersession code only compares days, never
  does arithmetic on them, and never compares an endpoint with an assertion
  (endpoints meet endpoints and the queried day; assertions meet assertions
  and the cutoff). Eight ordinary values realise every relative order of the
  ≤ 8 endpoints and ≤ 4 assertions of four members, with or without
  sentinels, so the bounded results extend to arbitrary days by that
  order-invariance argument. The argument is by inspection, not proved.
* The `ValidInterval` harnesses stub `std::fmt::format` (reached only by
  the error path of `ValidInterval::new`, whose message is not checked) and
  `mem::forget` the `Result` so the `NormaError` drop glue, which reaches a
  `serde_json::Value` map, is not modelled.
* `Assertion::from_raw(i32::MAX)` (the invalid raw value) is included in the
  shadow harnesses and the `time` harnesses; the K9 harnesses exclude it, as
  the randomized test does.
