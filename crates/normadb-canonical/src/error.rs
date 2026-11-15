//! Errors raised by the canonical layer.

use arrow::error::ArrowError;
use normadb_types::{ErrorCode, NormaError};
use parquet::errors::ParquetError;

/// The result type of this crate.
pub type Result<T> = std::result::Result<T, CanonicalError>;

/// An error from writing, reading or converting canonical files.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum CanonicalError {
    /// An Arrow kernel or array constructor failed.
    #[error("arrow: {0}")]
    Arrow(#[from] ArrowError),
    /// The Parquet encoder or decoder failed.
    #[error("parquet: {0}")]
    Parquet(#[from] ParquetError),
    /// Reading or writing bytes failed.
    #[error("i/o: {0}")]
    Io(#[from] std::io::Error),
    /// A schema does not match the canonical schema of its table.
    #[error("schema mismatch: {0}")]
    Schema(String),
    /// The caller passed rows, batches or arguments that violate the spec.
    #[error("invalid input: {0}")]
    InvalidInput(String),
    /// Data read from a canonical file violates the spec.
    #[error("corrupt canonical data: {0}")]
    Corrupt(String),
    /// No backend is registered under this format name.
    #[error("unknown canonical format {0:?}")]
    UnknownFormat(String),
    /// An error from the shared NormaDB vocabulary.
    #[error(transparent)]
    Norma(#[from] NormaError),
}

impl CanonicalError {
    #[cold]
    #[inline(never)]
    pub(crate) fn corrupt(msg: impl Into<String>) -> Self {
        Self::Corrupt(msg.into())
    }

    #[cold]
    #[inline(never)]
    pub(crate) fn invalid(msg: impl Into<String>) -> Self {
        Self::InvalidInput(msg.into())
    }

    #[cold]
    #[inline(never)]
    pub(crate) fn schema(msg: impl Into<String>) -> Self {
        Self::Schema(msg.into())
    }
}

impl From<CanonicalError> for NormaError {
    fn from(e: CanonicalError) -> Self {
        match e {
            CanonicalError::Norma(e) => e,
            CanonicalError::InvalidInput(_)
            | CanonicalError::Schema(_)
            | CanonicalError::UnknownFormat(_) => Self::invalid_request(e.to_string()),
            CanonicalError::Io(_) => Self::new(ErrorCode::Unavailable, e.to_string()),
            CanonicalError::Arrow(_) | CanonicalError::Parquet(_) | CanonicalError::Corrupt(_) => {
                Self::corrupt(e.to_string())
            }
        }
    }
}
