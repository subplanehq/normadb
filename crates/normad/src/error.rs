//! HTTP error responses: the exact envelope and status of spec 08 §8.

use axum::http::{HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use normadb_types::{ErrorCode, NormaError};

use crate::middleware::TX_HEADER;

/// A response extension naming the error envelope code of an error
/// response (read by the metrics middleware).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct ErrorCodeExt(pub ErrorCode);

/// An error returned by a handler: a [`NormaError`] plus the commit the
/// request was served against, when one is known.
#[derive(Clone, Debug)]
pub struct ApiError {
    /// The error.
    pub error: NormaError,
    /// The commit served (`x-normadb-tx`), when known.
    pub tx: Option<u64>,
}

impl ApiError {
    /// An error with a code and message.
    #[must_use]
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        NormaError::new(code, message).into()
    }

    /// An `invalid_request` error.
    #[must_use]
    pub fn invalid(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::InvalidRequest, message)
    }

    /// A `not_found` error.
    #[must_use]
    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::NotFound, message)
    }

    /// A `forbidden` error.
    #[must_use]
    pub fn forbidden(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Forbidden, message)
    }

    /// Records the commit served.
    #[must_use]
    pub fn with_tx(mut self, tx: u64) -> Self {
        if self.tx.is_none() && tx > 0 {
            self.tx = Some(tx);
        }
        self
    }
}

impl From<NormaError> for ApiError {
    fn from(error: NormaError) -> Self {
        Self { error, tx: None }
    }
}

impl From<normadb_canonical::CanonicalError> for ApiError {
    fn from(e: normadb_canonical::CanonicalError) -> Self {
        NormaError::from(e).into()
    }
}

impl From<anyhow::Error> for ApiError {
    fn from(e: anyhow::Error) -> Self {
        match e.downcast::<NormaError>() {
            Ok(n) => n.into(),
            Err(e) => Self::new(ErrorCode::Unavailable, e.to_string()),
        }
    }
}

impl std::fmt::Display for ApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.error.fmt(f)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let Self { error, tx } = self;
        let code = error.code();
        let status =
            StatusCode::from_u16(error.http_status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        if status.is_server_error() {
            tracing::warn!(%code, message = error.message(), "request failed");
        } else {
            tracing::debug!(%code, message = error.message(), "request rejected");
        }
        let body = serde_json::to_vec(&error.into_envelope()).unwrap_or_else(|_| {
            br#"{"error":{"code":"corrupt","message":"cannot encode error","details":[]}}"#.to_vec()
        });
        let mut resp = (
            status,
            [(axum::http::header::CONTENT_TYPE, "application/json")],
            body,
        )
            .into_response();
        if let Some(tx) = tx {
            resp.headers_mut().insert(TX_HEADER, HeaderValue::from(tx));
        }
        resp.extensions_mut().insert(ErrorCodeExt(code));
        resp
    }
}

/// The result type of handlers.
pub type ApiResult<T> = Result<T, ApiError>;
