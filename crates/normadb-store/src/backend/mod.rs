//! The object-store client (spec 02 §2).
//!
//! [`ObjectStoreClient`] wraps any `object_store` backend under one database
//! root prefix and offers exactly the four guarantees NormaDB needs:
//! read-after-write consistency, byte-range reads, **create-if-absent** and
//! listing by prefix. All keys passed in are relative to the root
//! (see [`crate::layout`]).
//!
//! Create-if-absent is `PutMode::Create`:
//!
//! * in memory, a check-and-insert under the store's lock;
//! * on a local directory, a full write to a temporary file, `fsync`, then
//!   `link()`, which fails if the target exists, and an `fsync` of the
//!   parent directory (spec 02 §2);
//! * on S3 and compatible stores, a conditional `PUT` with `If-None-Match: *`.
//!
//! A backend that cannot do it (plain HTTP, S3 with conditional put
//! disabled) fails with `unavailable`; it never falls back to an unconditional
//! write.
//!
//! # S3 configuration
//!
//! Every S3 client built here ([`ObjectStoreClient::from_url`],
//! [`ObjectStoreClient::s3`], [`ObjectStoreClient::s3_compatible`]) has
//! conditional put pinned to [`S3ConditionalPut::ETagMatch`] unless the
//! operator explicitly sets `AWS_CONDITIONAL_PUT` (manifest fencing depends
//! on it), and a bounded retry policy ([`default_retry_config`]): transient
//! `5xx`, `429` and `408` responses and connection failures are retried with
//! exponential backoff before an error surfaces as `unavailable`.
//! [`ObjectStoreClient::s3`] takes an explicit [`S3Config`] and never reads
//! the process environment unless asked to, so parallel tests need no
//! `std::env::set_var`.
//!
//! # Multipart upload of segment files
//!
//! [`ObjectStoreClient::put_immutable_large`] uploads one large segment file
//! in parts (spec 02 §2.1): a `HEAD` first, then an unconditional multipart
//! upload whose admission is checked against the expected size and SHA-256.
//! On S3 and in memory every upload is journaled under `multipart/` so that
//! garbage collection can abort uploads orphaned by a crash
//! ([`ObjectStoreClient::list_multipart_uploads`],
//! [`ObjectStoreClient::abort_multipart_upload`]).

mod client;
mod config;
mod retry;
mod uploads;
mod verify;

#[cfg(test)]
mod tests;

pub use client::{ObjectMeta, ObjectStoreClient};
pub use config::S3Config;
pub use object_store::aws::S3ConditionalPut;
pub use object_store::{BackoffConfig, RetryConfig};
pub(crate) use retry::map_err;
pub use retry::{default_retry_config, is_missing_object, MISSING_OBJECT_RULE};
pub(crate) use verify::read_local_file;
pub use verify::verify_bytes;
