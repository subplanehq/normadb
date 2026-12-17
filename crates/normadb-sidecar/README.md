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
  (`build_bitmaps`, `build_graph`, `build_hints`, `build_patch`,
  `build_delta_patch`, …).
- `lazy`, `paged`: ranged and paged reads of remote sidecars.

## Tests

`tests/segment.rs` and `tests/adversarial.rs` (malformed containers), plus
golden sidecar hashes in `conformance/vectors/golden_hashes.json`.

## Gates

`just check` and `just g3`: sidecar bytes must be identical on every CPU
target. Use ordered collections wherever order reaches the output.

Overview: [ARCHITECTURE.md](../../ARCHITECTURE.md#4-module-map--dependency-boundaries),
[docs/semantics.md](../../docs/semantics.md#4-system-guarantees).
