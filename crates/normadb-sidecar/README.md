# normadb-sidecar

The `.nrmx` sidecar container and every sidecar reader and writer. Sidecars
are derived, rebuildable index files next to canonical segments; each is a
pure function of its segment's logical rows, the pack and the layout epoch.

## Entry points

- `container`: `NrmxWriter`, `StreamingNrmxWriter`, `NrmxReader`,
  `SidecarKind`, the section layout and `KindVersion` classification (a
  known older kind version is stale and reported as `unavailable`, never
  `corrupt`).
- One builder and reader per kind: rows, temporal (with shadow records),
  bitmaps, graph, hints, vector, lexical, URI, state patch and delta patch
  (`build_bitmaps`, `build_graph_direction`, `build_hints`, `build_patch`,
  `build_delta_patch`, …).
- `lazy`, `paged`: ranged, paged and searched reads of remote sidecars.
  Opening reads no byte of a paged section; a read by key (`Search`)
  binary searches it in place, asking for granule-aligned ranges.

## Lexical kind versions

Kind version 2 has the sections `meta`, `dlen`, `tidx`, `tdir` and `post`.
Kind version 3 is written only for fields whose pack sets
`positions = true`; it is version 2 byte for byte followed by two sections:

- `pidx`: one little-endian `u64` per term in dictionary order, the start
  offset of that term's positions in `pos`; strictly ascending from 0 and
  below the length of `pos` (empty when there are no terms). Resident.
- `pos`: for each term in dictionary order and each of its postings in
  passage order, the posting's `tf` positions as minimal unsigned LEB128
  varints: the first is absolute, each next one is the gap to the previous
  position minus 1. A position is the token's index among the passage's
  kept tokens. Range-read like `post`.

Readers accept both versions; phrase matching on a version-2 sidecar is
`corrupt`.

## Tests

`tests/segment.rs` and `tests/adversarial.rs` (malformed containers), plus
golden sidecar hashes in `conformance/vectors/golden_hashes.json`.

## Gates

`just check` and `just g3`: sidecar bytes must be identical on every CPU
target. Use ordered collections wherever order reaches the output.

Overview: [ARCHITECTURE.md](../../ARCHITECTURE.md#4-module-map--dependency-boundaries),
[docs/semantics.md](../../docs/semantics.md#4-system-guarantees).
