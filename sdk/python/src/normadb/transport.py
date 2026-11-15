"""Pluggable HTTP transport.

The SDK talks to ``normad`` through a :class:`Transport`: one method that
sends a request and returns status, headers and body bytes. The default,
:class:`UrllibTransport`, uses only the standard library, so the SDK has no
mandatory dependency. Any object with a compatible ``request`` method can be
passed as ``Client(..., transport=...)`` (for example a wrapper around
``httpx`` or ``requests``, or an in-memory fake for tests).

A transport returns error statuses (4xx, 5xx) as ordinary responses; it
raises only when no response was received, preferably
:class:`~normadb.errors.NormaConnectionError`.
"""

from __future__ import annotations

import socket
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from typing import IO, TYPE_CHECKING, Mapping, Protocol, cast, runtime_checkable

from .errors import NormaConnectionError, NormaTimeoutError

if TYPE_CHECKING:
    import ssl
    from http.client import HTTPMessage

__all__ = ["Transport", "TransportResponse", "UrllibTransport"]


@dataclass(frozen=True)
class TransportResponse:
    """A raw HTTP response. Header names are lower-case."""

    status: int
    headers: Mapping[str, str] = field(default_factory=dict)
    body: bytes = b""


@runtime_checkable
class Transport(Protocol):
    """Sends one HTTP request."""

    def request(
        self,
        method: str,
        url: str,
        *,
        headers: Mapping[str, str],
        body: bytes | None,
        timeout: float | None,
    ) -> TransportResponse:
        """Sends the request and returns the response, whatever its status."""
        ...


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    """Surfaces 3xx to the caller instead of following it.

    A redirect would drop the body of POST/PUT and could leak the bearer token
    to another host.
    """

    def redirect_request(
        self,
        req: urllib.request.Request,
        fp: IO[bytes],
        code: int,
        msg: str,
        headers: HTTPMessage,
        newurl: str,
    ) -> urllib.request.Request | None:
        return None


class UrllibTransport:
    """The default transport, built on :mod:`urllib.request`.

    Args:
        proxies: Optional proxy map passed to :class:`urllib.request.ProxyHandler`.
            ``None`` uses the environment (``HTTPS_PROXY``...), ``{}`` disables
            proxies.
        ssl_context: Optional :class:`ssl.SSLContext` for HTTPS.
    """

    def __init__(self, *, proxies: Mapping[str, str] | None = None, ssl_context: object = None) -> None:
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
        body: bytes | None,
        timeout: float | None,
    ) -> TransportResponse:
        req = urllib.request.Request(url, data=body, method=method, headers=dict(headers))
        try:
            with self._opener.open(req, timeout=timeout) as resp:
                return TransportResponse(
                    status=resp.status,
                    headers={k.lower(): v for k, v in resp.headers.items()},
                    body=resp.read(),
                )
        except urllib.error.HTTPError as e:
            try:
                data = e.read()
            finally:
                e.close()
            hdrs = {k.lower(): v for k, v in (e.headers.items() if e.headers else [])}
            return TransportResponse(status=e.code, headers=hdrs, body=data or b"")
        except (socket.timeout, TimeoutError) as e:
            raise NormaTimeoutError(f"{method} {url} timed out after {timeout}s") from e
        except urllib.error.URLError as e:
            if isinstance(e.reason, (socket.timeout, TimeoutError)):
                raise NormaTimeoutError(f"{method} {url} timed out after {timeout}s") from e
            raise NormaConnectionError(f"{method} {url} failed: {e.reason}") from e
        except OSError as e:
            raise NormaConnectionError(f"{method} {url} failed: {e}") from e
