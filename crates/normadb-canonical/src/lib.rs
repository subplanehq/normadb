//! Canonical Arrow schemas, the table-format interface and the Parquet backend.
//!
//! Defines the canonical tables, their Arrow schemas and the Parquet profile
//! of spec 02 §8 (format 2.6+, data page V2, Zstandard level 3, page indexes,
//! embedded `ARROW:schema`, `normadb.*` key-value metadata, no bloom filters).
//!
//! Modules:
//!
//! * [`table`]: [`TableKind`], the canonical tables and their names;
//! * [`rows`]: one logical row type per table (spec 02 §5, spec 03 §9);
//! * [`schema`]: the normative Arrow schemas;
//! * [`convert`]: rows ⇄ Arrow record batches;
//! * [`text_blocks`]: splitting text into 64 KiB blocks and span extraction;
//! * [`format`](mod@format): the format-neutral interface of spec 02 §7
//!   ([`CanonicalFormat`], [`ByteRangeReader`], [`ScanPredicate`]);
//! * [`parquet_backend`]: the Parquet reference backend ([`ParquetFormat`]);
//! * [`wal`]: write-ahead log entries `wal/<wal_id>.parquet` (schema version 2).
//!
//! Layering: this crate may depend only on the NormaDB crates listed in its
//! `Cargo.toml`; see `ARCHITECTURE.md` for the repository layout.

mod columns;
pub mod convert;
pub mod error;
pub mod format;
pub mod parquet_backend;
pub mod rows;
pub mod schema;
pub mod table;
pub mod text_blocks;
pub mod wal;

pub use convert::{
    batch_to_rows, batch_to_vector_rows, batches_to_rows, rows_to_batch, vector_rows_to_batch,
    CanonicalRow,
};
pub use error::{CanonicalError, Result};
pub use format::{
    ByteRangeReader, CanonicalFormat, ColumnRange, CountingReader, FileWriteMeta, FormatRegistry,
    ScanPredicate, TableWriter, WrittenFile, FORMAT_PARQUET, STATS_COLUMNS,
};
pub use parquet_backend::{ParquetFileMetadata, ParquetFormat};
pub use rows::{
    AclSetRow, Attrs, ChangeRow, EdgeRow, EdgeStateRow, ErasureRow, MentionRow, MentionStateRow,
    NodeRow, NodeStateRow, PassageRow, ReviewRow, TextBlockRow, UriAliasRow, VectorRow, VersionRow,
    VersionStateRow, WithdrawalRow, EMPTY_TEXT_SHA256,
};
pub use table::TableKind;
pub use text_blocks::{
    blocks_for_span, chunk_text, extract_span_from_blocks, reassemble_text, try_chunk_text,
    MAX_TEXT_BLOCK_BYTES,
};
pub use wal::{
    decode_wal_parquet, decode_wal_parquet_with_tx, encode_wal_parquet, WalRecordType, WalTables,
    MAX_WAL_VECTOR_SPACES,
};

/// The version of this crate, as set in the workspace manifest.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<CanonicalError>();
    assert_send_sync::<TableKind>();
    assert_send_sync::<ParquetFormat>();
    assert_send_sync::<ParquetFileMetadata>();
    assert_send_sync::<FormatRegistry>();
    assert_send_sync::<ScanPredicate>();
    assert_send_sync::<ColumnRange>();
    assert_send_sync::<FileWriteMeta>();
    assert_send_sync::<WrittenFile>();
    assert_send_sync::<CountingReader<bytes::Bytes>>();
    assert_send_sync::<std::sync::Arc<dyn CanonicalFormat>>();
    assert_send_sync::<NodeRow>();
    assert_send_sync::<UriAliasRow>();
    assert_send_sync::<NodeStateRow>();
    assert_send_sync::<VersionRow>();
    assert_send_sync::<TextBlockRow>();
    assert_send_sync::<VersionStateRow>();
    assert_send_sync::<PassageRow>();
    assert_send_sync::<VectorRow>();
    assert_send_sync::<EdgeRow>();
    assert_send_sync::<EdgeStateRow>();
    assert_send_sync::<MentionRow>();
    assert_send_sync::<MentionStateRow>();
    assert_send_sync::<ReviewRow>();
    assert_send_sync::<AclSetRow>();
    assert_send_sync::<ErasureRow>();
    assert_send_sync::<WithdrawalRow>();
    assert_send_sync::<ChangeRow>();
    assert_send_sync::<WalTables>();
    assert_send_sync::<WalRecordType>();
};
