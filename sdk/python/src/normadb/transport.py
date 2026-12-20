"""Pluggable HTTP transports.

The SDK sends every request through one method that returns status, headers
and body bytes. :class:`UrllibTransport` (the default of
:class:`~normadb.NormaClient`) uses only the standard library;
:class:`HttpxTransport` (the default of :class:`~normadb.AsyncNormaClient`)
needs ``pip install 'normadb[async]'``. Any object with a compatible
``request`` method can be passed as ``transport=`` (a wrapper around another
HTTP library, or an in-memory fake for tests).

A transport returns error statuses (4xx, 5xx) as ordinary responses and
raises only when no response was received:
:class:`~normadb.errors.NormaTimeoutError` for a timeout,
:class:`~normadb.errors.NormaConnectionError` otherwise. Retries and backoff
live in the client, not in the transport.
"""

from __future__ import annotations

import socket
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from typing import IO, TYPE_CHECKING, Any, Mapping, Optional, Protocol, cast, runtime_checkable

from .errors import NormaConnectionError, NormaTimeoutError

if TYPE_CHECKING:
    import ssl
    from http.client import HTTPMessage

__all__ = ["Transport", "AsyncTransport", "TransportResponse", "UrllibTransport", "HttpxTransport"]


@dataclass(frozen=True)
class TransportResponse:
    """A raw HTTP response. Header names are lower-case."""

    status: int
    headers: Mapping[str, str] = field(default_factory=dict)
    body: bytes = b""


@runtime_checkable
class Transport(Protocol):
    """Sends one HTTP request, blocking."""

    def request(
        self,
        method: str,
        url: str,
        *,
        headers: Mapping[str, str],
        body: Optional[bytes],
        timeout: Optional[float],
    ) -> TransportResponse:
        """Sends the request and returns the response, whatever its status."""
        ...


@runtime_checkable
class AsyncTransport(Protocol):
    """Sends one HTTP request, asynchronously."""

    async def request(
        self,
        method: str,
        url: str,
        *,
        headers: Mapping[str, str],
        body: Optional[bytes],
        timeout: Optional[float],
    ) -> TransportResponse:
        """Sends the request and returns the response, whatever its status."""
        ...


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    """Surfaces 3xx to the caller instead of following it: a redirect would
    drop the body of POST/PUT and could leak the bearer token to another host."""

    def redirect_request(
        self,
        req: urllib.request.Request,
        fp: IO[bytes],
        code: int,
        msg: str,
        headers: HTTPMessage,
        newurl: str,
    ) -> Optional[urllib.request.Request]:
        return None


def _lower(headers: Any) -> dict[str, str]:
    return {str(k).lower(): str(v) for k, v in (headers.items() if headers else [])}


class UrllibTransport:
    """The default blocking transport, built on :mod:`urllib.request`.

    Args:
        proxies: Proxy map for :class:`urllib.request.ProxyHandler`; ``None``
            uses the environment (``HTTPS_PROXY``...), ``{}`` disables proxies.
        ssl_context: An :class:`ssl.SSLContext` for HTTPS.
    """

    def __init__(self, *, proxies: Optional[Mapping[str, str]] = None, ssl_context: object = None) -> None:
        handlers: list[urllib.request.BaseHandler] = [_NoRedirect()]
        if proxies is not None:
            handlers.append(urllib.request.ProxyHandler(dict(proxies)))
        if ssl_context is not None:
            handlers.append(urllib.request.HTTPSHandler(context=cast("ssl.SSLContext", ssl_context)))
        self._opener = urllib.request.build_opener(*handlers)

    def request(
        self,
        method: str,
        url: str,
        *,
        headers: Mapping[str, str],
        body: Optional[bytes],
        timeout: Optional[float],
    ) -> TransportResponse:
        req = urllib.request.Request(url, data=body, method=method, headers=dict(headers))
        try:
            with self._opener.open(req, timeout=timeout) as resp:
                return TransportResponse(status=resp.status, headers=_lower(resp.headers), body=resp.read())
        except urllib.error.HTTPError as e:
            try:
                data = e.read()
            finally:
                e.close()
            return TransportResponse(status=e.code, headers=_lower(e.headers), body=data or b"")
        except (socket.timeout, TimeoutError) as e:
            raise NormaTimeoutError(f"{method} {url} timed out after {timeout}s") from e
        except urllib.error.URLError as e:
            if isinstance(e.reason, (socket.timeout, TimeoutError)):
                raise NormaTimeoutError(f"{method} {url} timed out after {timeout}s") from e
            raise NormaConnectionError(f"{method} {url} failed: {e.reason}") from e
        except OSError as e:
            raise NormaConnectionError(f"{method} {url} failed: {e}") from e


class HttpxTransport:
    """The default asynchronous transport, built on ``httpx.AsyncClient``.

    Requires ``pip install 'normadb[async]'``. Redirects are not followed.
    Pass ``client`` to reuse a configured ``httpx.AsyncClient`` (proxies,
    TLS, connection limits); otherwise one is created and closed by
    :meth:`aclose`.
    """

    def __init__(self, client: Any = None) -> None:
        try:
            import httpx
        except ImportError as e:
            raise ImportError("AsyncNormaClient needs httpx: pip install 'normadb[async]'") from e
        self._httpx: Any = httpx
        self._owned = client is None
        self._client: Any = client if client is not None else httpx.AsyncClient(follow_redirects=False)

    async def request(
        self,
        method: str,
        url: str,
        *,
        headers: Mapping[str, str],
        body: Optional[bytes],
        timeout: Optional[float],
    ) -> TransportResponse:
        try:
            resp = await self._client.request(method, url, headers=dict(headers), content=body, timeout=timeout)
        except self._httpx.TimeoutException as e:
            raise NormaTimeoutError(f"{method} {url} timed out after {timeout}s") from e
        except self._httpx.HTTPError as e:
            raise NormaConnectionError(f"{method} {url} failed: {e}") from e
        return TransportResponse(status=int(resp.status_code), headers=_lower(resp.headers), body=bytes(resp.content))

    async def aclose(self) -> None:
        """Closes the ``httpx.AsyncClient`` when this transport created it."""
        if self._owned:
            await self._client.aclose()
