# normadb-pack

Domain Pack parser, validator and canonical hash. A pack is the TOML
document that gives a database its domain rules.

## Entry points

- `DomainPack::parse(toml)`: parse and validate into a compiled pack;
  `DomainPack::hash()` is the canonical hash that pins a database to a pack.
- `DomainPack::field_analyzer(field, variant_or_lang)`: the compiled analyzer
  of a lexical field. `parse` compiles every analyzer once and the pack carries
  them, so share a pack (`Arc`) instead of parsing or cloning it again.
- `DomainPack::review_rules_for(entity, kind, variant, tier)`: the review
  rules governing a subject. A rule with `variants` matches only those
  variants and overrides unscoped rules for the same subject; an unscoped
  rule matches every variant and all matching unscoped rules apply. Pack
  validation rejects overlapping variant-scoped rules at the same
  specificity.
- `PackDefinition`: the serde model.
- `pack_hash`: SHA-256 over the canonical JSON of the document.
- `classify_pack_change`: online, layout or forbidden pack changes. A change
  is layout only when it alters sidecar content, so a `boost` or `[bm25]`
  change is online.
- `DomainPack::compare_graph_priority`: the pack's graph priority order.
- `analyzers` (`pub mod analyzers`): the frozen built-in analyzer registry:
  tokenizers, filters and atomic patterns used to build lexical indexes and to
  analyze query text.
  - `AnalyzerConfig`, compiled into a `CompiledAnalyzer`: a tokenizer, then
    filters, with atomic matches emitted as a compound token plus filtered
    component tokens.
  - `TOKENIZERS`, `FILTERS`: the registry (`unicode_v1`, `whitespace_v1`,
    `cjk_bigram_v1`, `lowercase_v1`, `nfkc_v1`, `strip_marks_v1`,
    `ascii_fold_v1`, `ar_normalize_v1`, `ar_light10_v1` and Snowball
    stemmers).
  - `AtomicPatternSpec`: atomic patterns from the pack.

Registry entries are frozen. A behaviour change ships under a new name; never
change what an existing name produces. `tools/gen_tables.py` regenerates the
Unicode 16.0 tables in `src/analyzers/tables.rs`.

## Tests

`tests/packs.rs` (the reference packs in `packs/`), `tests/validation.rs`,
`tests/adversarial.rs`, `tests/evolution.rs`, `tests/hash.rs`,
`tests/priority.rs`, `tests/analyzers_golden.rs` and
`tests/analyzers_properties.rs`, plus `conformance/vectors/analyzers.json`
checked by `conformance/tests/analyzers.rs`.

## Gates

`just check` and `just g3`: the pack hash is pinned in manifests and golden
vectors, and analyzer output feeds lexical sidecars and query hashes. A change
to hashing, canonical JSON, or a frozen analyzer entry needs `just g3` and a
format decision.

Overview: [ARCHITECTURE.md](../../ARCHITECTURE.md#4-module-map--dependency-boundaries),
[docs/semantics.md](../../docs/semantics.md#3-authority-lifecycle-permissions--closure).
