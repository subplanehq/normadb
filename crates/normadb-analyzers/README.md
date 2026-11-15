# normadb-analyzers

The frozen built-in analyzer registry: tokenizers, filters and atomic
patterns used to build lexical indexes and to analyze query text.

## Entry points

- `AnalyzerConfig`, compiled into a `CompiledAnalyzer`: a tokenizer, then
  filters, with atomic patterns kept whole.
- `TOKENIZERS`, `FILTERS`, `is_known_tokenizer`, `is_known_filter`: the
  registry (`unicode_v1`, `whitespace_v1`, `cjk_bigram_v1`, `lowercase_v1`,
  `nfkc_v1`, `strip_marks_v1`, `ascii_fold_v1`, `ar_normalize_v1`,
  `ar_light10_v1` and Snowball stemmers).
- `compile_pattern`, `AtomicPatternSpec`: atomic patterns from the pack.

Registry entries are frozen. A behaviour change ships under a new name;
never change what an existing name produces.

## Tests

`tests/golden.rs` and `tests/properties.rs`, plus
`conformance/vectors/analyzers.json` checked by
`conformance/tests/analyzers.rs`. `tools/gen_tables.py` regenerates the
Unicode tables in `src/tables.rs`.

## Gates

`just check` and `just g3`: analyzer output feeds lexical sidecars and
query hashes.

Spec: [05 §10.2 Analyzers](../../spec/05-domain-packs.md#102-analyzers).
