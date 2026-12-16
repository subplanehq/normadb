//! Conformance suite entry point.
//!
//! `cargo test -p normadb-conformance` runs every check. Each crate's vectors
//! will get their own module here as they are written.

#[test]
fn every_layer_links_at_the_same_version() {
    let versions = [
        normadb_types::VERSION,
        normadb_arith::VERSION,
        normadb_pack::VERSION,
        normadb_pack::analyzers::VERSION,
        normadb_canonical::VERSION,
        normadb_sidecar::VERSION,
        normadb_store::VERSION,
        normadb_write::build::VERSION,
        normadb_write::commit::VERSION,
        normadb_query::VERSION,
        normadb_maint::VERSION,
        normadb_conformance::VERSION,
    ];
    assert!(versions.iter().all(|v| *v == normadb_types::VERSION));
}
