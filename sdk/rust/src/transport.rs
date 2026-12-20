//! HTTP transport: one request description, sent with the retry contract.

use std::time::Duration;

use reqwest::header::{HeaderMap, HeaderValue, ACCEPT, AUTHORIZATION, CONTENT_TYPE, RETRY_AFTER};
use reqwest::{Method, StatusCode};
use serde::de::DeserializeOwned;
use serde::Serialize;
use url::Url;

use crate::error::{NormaError, ResponseMeta, Result};
use crate::mode::RawResponse;
use normadb_protocol::redact_url;

/// `x-normadb-tx`: the commit served.
pub const TX_HEADER: &str = "x-normadb-tx";
/// `x-normadb-request-id`.
pub const REQUEST_ID_HEADER: &str = "x-normadb-request-id";
/// `Idempotency-Key`: makes a write idempotent (spec 08 §6.5).
pub const IDEMPOTENCY_HEADER: &str = "idempotency-key";
/// The longest idempotency key, in bytes.
pub const MAX_IDEMPOTENCY_KEY: usize = 128;
/// The default per-request timeout.
pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(60);
/// The default number of retries after the first attempt.
pub const DEFAULT_MAX_RETRIES: u32 = 2;

const BACKOFF_BASE: Duration = Duration::from_millis(500);
const BACKOFF_CAP: Duration = Duration::from_secs(8);
const RETRY_AFTER_CAP: Duration = Duration::from_secs(30);

/// Shown in place of secrets (bearer tokens, header values) by `Debug`.
pub(crate) const REDACTED: &str = "[redacted]";

/// A request body.
#[derive(Clone)]
pub(crate) enum Body {
    None,
    Bytes {
        bytes: Vec<u8>,
        content_type: &'static str,
    },
}

impl Body {
    pub(crate) fn json<T: Serialize + ?Sized>(v: &T) -> Result<Self> {
        Ok(Self::Bytes {
            bytes: serde_json::to_vec(v)?,
            content_type: "application/json",
        })
    }

    pub(crate) fn empty_object() -> Self {
        Self::Bytes {
            bytes: b"{}".to_vec(),
            content_type: "application/json",
        }
    }
}

/// Whether a request is safe to repeat on every retryable outcome.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(crate) enum Safety {
    /// A read (GET and the read POSTs).
    Read,
    /// A write: repeated on every retryable outcome only with an
    /// idempotency key, otherwise only when the server refused it before
    /// doing any work.
    Write,
    /// A health probe: its status is the answer, so it is never repeated.
    Probe,
}

/// One request.
pub(crate) struct Call {
    method: Method,
    path: String,
    query: Vec<(&'static str, String)>,
    body: Body,
    key: Option<HeaderValue>,
    safety: Safety,
    timeout: Option<Duration>,
}

impl Call {
    pub(crate) fn new(method: Method, path: String, safety: Safety) -> Self {
        Self {
            method,
            path,
            query: Vec::new(),
            body: Body::None,
            key: None,
            safety,
            timeout: None,
        }
    }

    pub(crate) fn get(path: String) -> Self {
        Self::new(Method::GET, path, Safety::Read)
    }

    pub(crate) fn read(path: String, body: Body) -> Self {
        Self::new(Method::POST, path, Safety::Read).body(body)
    }

    pub(crate) fn write(method: Method, path: String, body: Body) -> Self {
        Self::new(method, path, Safety::Write).body(body)
    }

    pub(crate) fn body(mut self, body: Body) -> Self {
        self.body = body;
        self
    }

    pub(crate) fn query(mut self, query: Vec<(&'static str, String)>) -> Self {
        self.query = query;
        self
    }

    pub(crate) fn timeout(mut self, timeout: Option<Duration>) -> Self {
        self.timeout = timeout;
        self
    }

    /// Sends `key` as the `Idempotency-Key` header.
    ///
    /// # Errors
    ///
    /// `invalid_request` unless the key is 1 to 128 printable ASCII
    /// characters.
    pub(crate) fn idempotency_key(mut self, key: Option<&str>) -> Result<Self> {
        self.key = key.map(idempotency_value).transpose()?;
        Ok(self)
    }

    /// Whether `err` warrants another attempt of this call.
    fn retries_on(&self, err: &NormaError) -> bool {
        match self.safety {
            Safety::Probe => false,
            Safety::Read => err.is_retryable(),
            Safety::Write if self.key.is_some() => err.is_retryable(),
            Safety::Write => err.is_refused_before_work(),
        }
    }
}

/// A new random (UUID v4) idempotency key.
#[must_use]
pub(crate) fn new_idempotency_key() -> String {
    uuid::Uuid::new_v4().to_string()
}

/// Checks an idempotency key locally (1 to 128 printable ASCII characters
/// that do not start or end with a space, spec 08 §6.5) and makes it a
/// header value.
fn idempotency_value(key: &str) -> Result<HeaderValue> {
    let ok = !key.is_empty()
        && key.len() <= MAX_IDEMPOTENCY_KEY
        && !key.starts_with(' ')
        && !key.ends_with(' ')
        && key.bytes().all(|b| b == b' ' || b.is_ascii_graphic());
    if !ok {
        return Err(invalid_key());
    }
    HeaderValue::from_str(key).map_err(|_| invalid_key())
}

#[cold]
#[inline(never)]
fn invalid_key() -> NormaError {
    NormaError::invalid(format!(
        "an idempotency key is 1 to {MAX_IDEMPOTENCY_KEY} printable ASCII characters \
         that do not start or end with a space"
    ))
}

/// A successful response, undecoded.
pub(crate) struct Reply {
    pub(crate) status: StatusCode,
    pub(crate) response: RawResponse<String>,
}

pub(crate) struct Transport {
    pub(crate) http: reqwest::Client,
    /// The base URL without its trailing `/`.
    pub(crate) base: String,
    /// `Authorization: Bearer …`, marked sensitive.
    pub(crate) auth: Option<HeaderValue>,
    pub(crate) headers: HeaderMap,
    /// The configured per-request timeout; `None` for a custom HTTP client.
    pub(crate) timeout: Option<Duration>,
    pub(crate) max_retries: u32,
}

impl std::fmt::Debug for Transport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Transport")
            .field("base", &redact_url(&self.base))
            .field("auth", &self.auth.as_ref().map(|_| REDACTED))
            .field("headers", &self.headers.keys().collect::<Vec<_>>())
            .field("timeout", &self.timeout)
            .field("max_retries", &self.max_retries)
            .finish_non_exhaustive()
    }
}

impl Transport {
    /// The configured timeout raised to at least `least`; `None` for a
    /// custom HTTP client.
    pub(crate) fn at_least(&self, least: Duration) -> Option<Duration> {
        self.timeout.map(|t| t.max(least))
    }

    fn url(&self, path: &str, query: &[(&str, String)]) -> Result<Url> {
        let mut joined = String::with_capacity(self.base.len() + path.len());
        joined.push_str(&self.base);
        joined.push_str(path);
        let mut u = Url::parse(&joined)
            .map_err(|e| NormaError::config(format!("{}: {e}", redact_url(&joined))))?;
        if !query.is_empty() {
            let mut q = u.query_pairs_mut();
            for (k, v) in query {
                q.append_pair(k, v);
            }
        }
        Ok(u)
    }

    /// Sends `call`, retrying per the retry contract: a 503 only when it
    /// carries `Retry-After`; a read or a keyed write on transport errors,
    /// timeouts, 429, 502, such a 503 and 504; any other write only on 429
    /// and on such a 503 `wal_backpressure`; a health probe never.
    pub(crate) async fn send(&self, call: &Call) -> Result<Reply> {
        let mut attempt = 0u32;
        loop {
            let err = match self.attempt(call).await {
                Ok(reply) => return Ok(reply),
                Err(e) => e,
            };
            if !call.retries_on(&err) || attempt >= self.max_retries {
                return Err(err);
            }
            tokio::time::sleep(retry_delay(err.retry_after(), attempt, jitter_seed())).await;
            attempt = attempt.saturating_add(1);
        }
    }

    async fn attempt(&self, call: &Call) -> Result<Reply> {
        let url = self.url(&call.path, &call.query)?;
        let what = || format!("{} {}", call.method, call.path);
        let mut rb = self
            .http
            .request(call.method.clone(), url)
            .headers(self.headers.clone())
            .header(ACCEPT, "application/json");
        if let Some(auth) = &self.auth {
            rb = rb.header(AUTHORIZATION, auth.clone());
        }
        if let Some(key) = &call.key {
            rb = rb.header(IDEMPOTENCY_HEADER, key.clone());
        }
        if let Some(t) = call.timeout {
            rb = rb.timeout(t);
        }
        if let Body::Bytes {
            bytes,
            content_type,
        } = &call.body
        {
            rb = rb.header(CONTENT_TYPE, *content_type).body(bytes.clone());
        }
        let res = rb
            .send()
            .await
            .map_err(|e| NormaError::transport(e, &what()))?;
        let status = res.status();
        let headers = res.headers().clone();
        let meta = ResponseMeta {
            request_id: header_str(&headers, REQUEST_ID_HEADER).map(str::to_owned),
            tx: header_str(&headers, TX_HEADER).and_then(|s| s.trim().parse().ok()),
            retry_after: header_str(&headers, RETRY_AFTER.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()))
                .and_then(|s| s.parse::<u64>().ok())
                .map(Duration::from_secs),
        };
        let text = res
            .text()
            .await
            .map_err(|e| NormaError::transport(e, &what()))?;
        if !status.is_success() {
            return Err(NormaError::api(status.as_u16(), &text, meta));
        }
        Ok(Reply {
            status,
            response: RawResponse {
                tx: meta.tx,
                request_id: meta.request_id,
                headers,
                data: text,
            },
        })
    }

    /// Sends `call` and decodes its JSON body (an empty body is `null`).
    pub(crate) async fn json<T: DeserializeOwned>(&self, call: &Call) -> Result<RawResponse<T>> {
        let reply = self.send(call).await?;
        reply.response.try_map(|text| {
            let text = if text.trim().is_empty() {
                "null"
            } else {
                text.as_str()
            };
            serde_json::from_str(text).map_err(NormaError::from)
        })
    }
}

fn header_str<'h>(headers: &'h HeaderMap, name: &str) -> Option<&'h str> {
    headers.get(name).and_then(|v| v.to_str().ok())
}

/// A random 64-bit number for the backoff jitter.
fn jitter_seed() -> u64 {
    let b = uuid::Uuid::new_v4().into_bytes();
    u64::from_le_bytes([b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]])
}

/// The wait before retry `attempt` (0 for the first retry): the server's
/// `Retry-After`, capped at 30 s, or else full jitter over an exponential
/// backoff from 0.5 s, doubling, capped at 8 s.
#[must_use]
pub(crate) fn retry_delay(retry_after: Option<Duration>, attempt: u32, seed: u64) -> Duration {
    if let Some(ra) = retry_after {
        return ra.min(RETRY_AFTER_CAP);
    }
    let factor = 1u32.checked_shl(attempt.min(16)).unwrap_or(u32::MAX);
    let ceiling = BACKOFF_BASE.saturating_mul(factor).min(BACKOFF_CAP);
    let ceiling_ms = u64::try_from(ceiling.as_millis()).unwrap_or(u64::MAX);
    Duration::from_millis(seed % ceiling_ms.saturating_add(1))
}

/// Percent-encodes a path segment (RFC 3986 unreserved characters pass).
pub(crate) fn enc(seg: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(seg.len());
    for b in seg.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(char::from(b));
            }
            _ => {
                out.push('%');
                out.push(char::from(HEX[usize::from(b >> 4)]));
                out.push(char::from(HEX[usize::from(b & 0x0f)]));
            }
        }
    }
    out
}

/// `prefix` followed by every part.
pub(crate) fn join(prefix: &str, parts: &[&str]) -> String {
    let len = parts.iter().map(|p| p.len()).sum::<usize>();
    let mut out = String::with_capacity(prefix.len() + len);
    out.push_str(prefix);
    for part in parts {
        out.push_str(part);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retry_after_wins_and_is_capped() {
        let d = retry_delay(Some(Duration::from_secs(3)), 5, 12345);
        assert_eq!(d, Duration::from_secs(3));
        let d = retry_delay(Some(Duration::from_secs(120)), 0, 0);
        assert_eq!(d, RETRY_AFTER_CAP);
    }

    #[test]
    fn backoff_doubles_with_full_jitter_and_caps() {
        for (attempt, ceiling_ms) in [
            (0, 500),
            (1, 1000),
            (2, 2000),
            (3, 4000),
            (4, 8000),
            (9, 8000),
        ] {
            assert_eq!(
                retry_delay(None, attempt, u64::MAX),
                Duration::from_millis(u64::MAX % (ceiling_ms + 1)),
            );
            for seed in [0, 1, 7, 999_999] {
                let d = retry_delay(None, attempt, seed);
                assert!(
                    d <= Duration::from_millis(ceiling_ms),
                    "{attempt} {seed} {d:?}"
                );
            }
        }
        assert_eq!(retry_delay(None, 0, 0), Duration::ZERO);
        assert_eq!(retry_delay(None, 0, 500), Duration::from_millis(500));
    }

    #[test]
    fn generated_keys_are_valid_and_distinct() {
        let a = new_idempotency_key();
        let b = new_idempotency_key();
        assert_ne!(a, b);
        assert!(idempotency_value(&a).is_ok());
        assert_eq!(a.len(), 36);
    }

    #[test]
    fn keys_are_checked_locally() {
        assert!(idempotency_value("").is_err());
        assert!(idempotency_value(&"k".repeat(129)).is_err());
        assert!(idempotency_value("bad\nkey").is_err());
        assert!(idempotency_value(" k1").is_err());
        assert!(idempotency_value("k1 ").is_err());
        assert!(idempotency_value("order 42").is_ok());
        assert!(idempotency_value("ok key-1").is_ok());
    }
}
