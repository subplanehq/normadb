//! Response modes: the plain value, or the value with its HTTP metadata.

use reqwest::header::HeaderMap;

use normadb_protocol::Tx;

mod sealed {
    pub trait Sealed {}
}

/// How a call returns its result: [`Plain`] returns the value,
/// [`Raw`] wraps it in a [`RawResponse`] with the response's metadata.
///
/// Get a raw view with `with_raw_response()` on a database or a read view.
pub trait ResponseMode:
    sealed::Sealed + Copy + Clone + std::fmt::Debug + Default + Send + Sync + 'static
{
    /// What a call that answers `T` returns.
    type Output<T>;

    /// Turns a response into this mode's output.
    #[doc(hidden)]
    fn wrap<T>(response: RawResponse<T>) -> Self::Output<T>;
}

/// Calls return the value alone.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct Plain;

/// Calls return a [`RawResponse`].
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct Raw;

impl sealed::Sealed for Plain {}
impl sealed::Sealed for Raw {}

impl ResponseMode for Plain {
    type Output<T> = T;

    #[inline]
    fn wrap<T>(response: RawResponse<T>) -> T {
        response.data
    }
}

impl ResponseMode for Raw {
    type Output<T> = RawResponse<T>;

    #[inline]
    fn wrap<T>(response: RawResponse<T>) -> RawResponse<T> {
        response
    }
}

/// A decoded response with its HTTP metadata.
#[derive(Clone, Debug)]
pub struct RawResponse<T> {
    /// `x-normadb-tx`: the commit served or written.
    pub tx: Option<Tx>,
    /// `x-normadb-request-id`.
    pub request_id: Option<String>,
    /// Every response header.
    pub headers: HeaderMap,
    /// The decoded body.
    pub data: T,
}

impl<T> RawResponse<T> {
    /// The same response with `f` applied to its data.
    #[inline]
    pub fn map<U>(self, f: impl FnOnce(T) -> U) -> RawResponse<U> {
        RawResponse {
            tx: self.tx,
            request_id: self.request_id,
            headers: self.headers,
            data: f(self.data),
        }
    }

    /// As [`map`](Self::map), with a fallible `f`.
    ///
    /// # Errors
    ///
    /// `f`'s error.
    #[inline]
    pub fn try_map<U, E>(self, f: impl FnOnce(T) -> Result<U, E>) -> Result<RawResponse<U>, E> {
        Ok(RawResponse {
            tx: self.tx,
            request_id: self.request_id,
            headers: self.headers,
            data: f(self.data)?,
        })
    }
}
