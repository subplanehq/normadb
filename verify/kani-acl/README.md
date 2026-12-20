# ACL label checks: Kani proofs and bounded exhaustive checks

A standalone crate (its own `[workspace]`, like [`fuzz/`](../../fuzz/README.md))
that checks NormaDB's ACL label checks against an independent specification
of the rule in spec 01 §8.1 (see G-ACL in
[docs/semantics.md](../../docs/semantics.md)):

> A row whose ACL set is `(allow, deny)` is visible to a caller holding labels
> `C ∪ {public}` exactly when some allowed label is held and no denied label
> is held. Labels are `public` or `namespace:value` (both parts non-empty), at
> most 256 bytes; an ACL set's lists are sorted, deduplicated and `allow` is
> non-empty.

The specification lives in [`src/spec.rs`](src/spec.rs). It works on raw,
unsorted, possibly duplicated label lists and never calls the code under
test.

## Running

```sh
export PATH="$HOME/.cargo/bin:$PATH"
cargo kani -Z stubbing --harness validate_label_public_exactly
cargo test
```

`cargo test` builds `normadb-query` and `normad` (debug). Kani compiles only
`normadb-types`.

## What is checked

| Check | Kind | Target | Bounds |
|---|---|---|---|
| `validate_label_matches_spec_short` | Kani, **not finished** (out of memory at 3 GB, 132 s) | `validate_label` | every string of 0–5 chars over `p u : é c` (é is 2 bytes) |
| `validate_label_public_exactly` | Kani, verified (39.5 s) | `validate_label` | `public` and its one-edit neighbours |
| `validate_label_length_bound` | Kani, **not finished** (out of memory at 3 GB, 105 s) | `validate_label` | `n:vvv…` of 255–258 bytes |
| `satisfies_matches_spec` | exhaustive test | `AclSet::satisfies` | every allow (31 non-empty) × deny (32) subset of `public team:a team:ab team:b wall:x`, × every caller subset (256) of those plus `other:z Public team:` |
| `new_is_canonical_and_validates` | exhaustive test | `AclSet::new` | every allow sequence ≤ 3 × deny sequence ≤ 2 (order and repeats included) over 10 candidates, 4 of them invalid |
| `validate_label_matches_spec` | exhaustive test | `validate_label` | every concatenation of ≤ 4 pieces from `a : public b`, and `n:vvv…` of 250–260 bytes |
| `acl_index_matches_spec_for_every_set_family_size` | exhaustive test | `AclIndex::satisfied` | the 992-set family, each single set, 12 909 pairs, the empty family, × 256 callers; both the lookup and merge-join paths of `holders` |
| `restrict_to_acl_and_acl_of_match_spec_small_segments` | exhaustive test | `StateBitmaps::restrict_to_acl`, `acl_of` (scan) | 0–3 ACL bitmaps, ids 1–3 (repeats allowed), vords `0 1 70000`, all satisfied sets ⊆ 1–4, all candidate sets; both `by_complement` branches |
| `acl_of_matches_spec_with_the_per_version_table` | exhaustive test | `StateBitmaps::acl_of` (table) | 16 and 17 bitmaps, 7⁴ placements of vords 0–3 including overlaps, plus a too-sparse table that falls back to the scan |
| `verified_identity_never_holds_a_label_beyond_its_ceiling` | exhaustive test | `OidcVerifier::verify`, `Identity::labels_for` | two ceilings, 32 flat label sets × 8 flat database sets × 421 grant lists, HS256-signed; for each accepted token and each of 6 databases it may use, every label it holds there is admitted by a ceiling entry covering that database |

## Why most targets are tests, not Kani proofs

Kani 0.68 (CBMC 6.11) could not finish any harness that builds a
`BTreeSet<String>` with symbolic contents within 3 GB:

- A two-element `BTreeSet<String>` and one `contains` call hit the
  3-minute CBMC timeout.
- `AclSet::new` with one symbolic label also hit the 3-minute timeout.
- `satisfies` with a symbolic caller mask over 5 labels and a concrete set
  was still in symbolic execution after 10 minutes at 2.9 GB.
- `str::from_utf8` over 7 symbolic bytes reached the 3 GB cap.

`AclSet`, `AclIndex` (`BTreeMap<String, RoaringBitmap>`) and every caller
label set are built from `BTreeSet`/`BTreeMap`, so their checks run as
bounded exhaustive tests over the same small universes a Kani harness would
use.

The three `validate_label` harnesses in [`src/types.rs`](src/types.rs)
first all timed out after 5 minutes or hit the 3 GB cap, including
`validate_label_public_exactly`, whose inputs are concrete. The cost was in
the rejection path. Each harness dropped the `NormaError` it got back, and
that error's drop glue reaches `serde_json::Value` maps whose `BTreeMap`
traversal CBMC cannot bound (the same cause as in `kani-codecs`). The
harnesses now read the result through `accepts`, which forgets the result
instead of dropping it, and all three stub `std::fmt::format`.

- `validate_label_public_exactly` then verifies in 39.5 s.
- `validate_label_matches_spec_short` still runs out of memory (132 s),
  in `memchr` and `memcmp` loops over the symbolic label, which come from
  the `contains` and `matches` calls of the spec and the `cover!` checks.
- `validate_label_length_bound` still runs out of memory (105 s) on the
  255–258 byte symbolic-length slice.

For those two, `validate_label` is covered by the exhaustive test.

The `normad` ceiling helpers (`admits_label`, `admits`, `ceiling_excess`)
and the route helpers (`acl_ok`, `version_visible`, `change_visible`) are
private. Kani cannot reach them without `#[cfg(kani)]` code in the crate, so
the ceiling is checked end to end through the public `OidcVerifier`.
