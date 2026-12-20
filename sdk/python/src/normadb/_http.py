"""The wire core shared by the blocking and the asynchronous client.

Everything here is pure except the two short send loops at the bottom, which
differ only in ``time.sleep``/``asyncio.sleep`` and a blocking or awaited
transport call: request preparation, response decoding into typed errors,
and the retry decision are the same code for both clients, so they cannot
drift.

Retry contract: ``max_retries`` (default 2) further attempts after the
first, waiting ``Retry-After`` seconds when the response has an integer one
(at most 30 s), else full-jitter exponential backoff from 0.5 s doubling to
at most 8 s. A 503 is retried only when it carries ``Retry-After``, the
server's sign that it clears with time. A read, or a write carrying an
``Idempotency-Key``, is retried on a transport error, a timeout, 429, 502,
such a 503 and 504. Any other write is retried only on 429 and on such a 503
with ``rule = "wal_backpressure"``, which the server refuses before doing
any work. Other 4xx, 500 and health probes are never retried.
"""

from __future__ import annotations

import asyncio
import json
import random
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Generic, Literal, Mapping, Optional, TypeVar, Union
from urllib.parse import quote, urlencode

from ._version import __version__
from .errors import NormaConnectionError, NormaError, error_from_response, invalid
from .transport import AsyncTransport, Transport, TransportResponse

__all__ = ["Config", "Request", "Response", "RawResponse", "Retry", "IDEMPOTENCY_HEADER", "seg", "idempotency_key",
           "keyed", "write"]

T = TypeVar("T")

Retry = Literal["idempotent", "refusals", "never"]
"""When a request is retried: ``idempotent`` (a read or a keyed write) on
every retryable outcome, ``refusals`` (any other write) only when the server
refused it before doing any work, ``never`` (a health probe)."""

IDEMPOTENCY_HEADER = "Idempotency-Key"
BACKOFF_BASE = 0.5
BACKOFF_CAP = 8.0
RETRY_AFTER_CAP = 30.0


MAX_IDEMPOTENCY_KEY = 128


def idempotency_key(key: Optional[str]) -> str:
    """``key`` checked (1..=128 printable ASCII characters that do not start
    or end with a space, since HTTP strips those), or a new UUIDv4."""
    if key is None:
        return str(uuid.uuid4())
    if not isinstance(key, str) or not 1 <= len(key) <= MAX_IDEMPOTENCY_KEY \
            or not all(" " <= c <= "~" for c in key) or key != key.strip(" "):
        raise invalid(f"idempotency_key must be 1..={MAX_IDEMPOTENCY_KEY} printable ASCII characters that do not"
                      f" start or end with a space, got {key!r}", param="idempotency_key")
    return key


def write(method: str, path: str, body: Any, key: Optional[str]) -> Request:
    """A write; with a caller's key it carries ``Idempotency-Key`` and is
    retried like a read."""
    if key is None:
        return Request(method, path, json=body)
    return Request(method, path, json=body, headers={IDEMPOTENCY_HEADER: idempotency_key(key)}, retry="idempotent")


def keyed(path: str, body: Any, key: Optional[str]) -> Request:
    """A ``POST`` that always carries an ``Idempotency-Key`` (a new UUIDv4
    when ``key`` is ``None``), reused by every retry."""
    return Request("POST", path, json=body, headers={IDEMPOTENCY_HEADER: idempotency_key(key)}, retry="idempotent")


def seg(s: Any) -> str:
    """Percent-encodes one path segment."""
    return quote(str(s), safe="")


@dataclass(frozen=True)
class Config:
    """What every request of one client shares."""

    base_url: str
    token: Optional[str]
    timeout: Optional[float]
    max_retries: int
    user_agent: str

    @classmethod
    def build(
        cls,
        base_url: str,
        token: Optional[str],
        timeout: Optional[float],
        max_retries: int,
        user_agent: Optional[str],
    ) -> "Config":
        url = base_url.rstrip("/")
        if not url.endswith("/v1"):
            url += "/v1"
        if isinstance(max_retries, bool) or not isinstance(max_retries, int) or max_retries < 0:
            raise ValueError(f"max_retries must be a non-negative integer, got {max_retries!r}")
        return cls(url, token, timeout, max_retries, user_agent or f"normadb-python/{__version__}")

    def __repr__(self) -> str:
        return f"Config(base_url={self.base_url!r}, token={'<redacted>' if self.token else None})"


@dataclass(frozen=True)
class Request:
    """One HTTP request, before preparation.

    ``retry`` is its :data:`Retry` class.
    """

    method: str
    path: str
    json: Any = None
    body: Optional[bytes] = None
    content_type: Optional[str] = None
    params: Mapping[str, Any] = field(default_factory=dict)
    headers: Mapping[str, str] = field(default_factory=dict)
    timeout: Optional[float] = None
    retry: Retry = "refusals"


@dataclass(frozen=True)
class Response:
    """A decoded 2xx response: the JSON body (``None`` when empty, the text
    when not JSON) and the response headers (lower-case names)."""

    status: int
    data: Any
    headers: Mapping[str, str]

    @property
    def tx(self) -> Optional[int]:
        """The ``x-normadb-tx`` header."""
        return _int_header(self.headers.get("x-normadb-tx"))

    @property
    def request_id(self) -> Optional[str]:
        """The ``x-normadb-request-id`` header."""
        return self.headers.get("x-normadb-request-id")

    def body(self) -> dict[str, Any]:
        """The body as a JSON object (``{}`` for anything else)."""
        return self.data if isinstance(self.data, dict) else {}


@dataclass(frozen=True)
class RawResponse(Generic[T]):
    """What ``x.with_raw_response.<method>(...)`` returns: the parsed ``data``
    plus the commit (``tx``), ``request_id`` and headers of the response it
    came from (the last one, for calls that send several requests)."""

    tx: Optional[int]
    request_id: Optional[str]
    headers: Mapping[str, str]
    data: T


def raw(data: T, resp: Optional[Response]) -> RawResponse[T]:
    if resp is None:
        return RawResponse(None, None, {}, data)
    return RawResponse(resp.tx, resp.request_id, dict(resp.headers), data)


def _int_header(v: Optional[str]) -> Optional[int]:
    if v is None:
        return None
    try:
        return int(v.strip())
    except ValueError:
        return None


@dataclass(frozen=True)
class Prepared:
    method: str
    url: str
    headers: dict[str, str]
    body: Optional[bytes]
    timeout: Optional[float]


def prepare(cfg: Config, req: Request) -> Prepared:
    """The URL, headers and body bytes of ``req``."""
    url = cfg.base_url + req.path
    query = {k: v for k, v in req.params.items() if v is not None}
    if query:
        url += "?" + urlencode(query)
    headers = {"Accept": "application/json", "User-Agent": cfg.user_agent, **req.headers}
    if cfg.token is not None:
        headers["Authorization"] = f"Bearer {cfg.token}"
    body = req.body
    content_type = req.content_type
    if req.json is not None:
        body = json.dumps(req.json, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")
        content_type = "application/json"
    if body is not None:
        headers["Content-Type"] = content_type or "application/octet-stream"
    return Prepared(req.method, url, headers, body, cfg.timeout if req.timeout is None else req.timeout)


def decode(resp: TransportResponse) -> Union[Response, NormaError]:
    """The decoded response, or the typed error it carries."""
    headers = {k.lower(): v for k, v in resp.headers.items()}
    data: Any = None
    if resp.body:
        try:
            data = json.loads(resp.body.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            data = resp.body.decode("utf-8", errors="replace")
    if 200 <= resp.status < 300:
        return Response(resp.status, data, headers)
    return error_from_response(
        resp.status,
        data,
        request_id=headers.get("x-normadb-request-id"),
        tx=_int_header(headers.get("x-normadb-tx")),
        retry_after=_retry_after(headers.get("retry-after")),
    )


def _retry_after(v: Optional[str]) -> Optional[float]:
    s = (v or "").strip()
    return float(min(int(s), RETRY_AFTER_CAP)) if s.isascii() and s.isdigit() else None


def retries(retry: Retry, outcome: NormaError) -> bool:
    """Whether ``outcome`` warrants another attempt of a request of class
    ``retry``."""
    if retry == "never":
        return False
    if outcome.status == 429:
        return True
    if outcome.status == 503 and outcome.retry_after is not None:
        return retry == "idempotent" or outcome.rule == "wal_backpressure"
    transient = isinstance(outcome, NormaConnectionError) or outcome.status in (502, 504)
    return retry == "idempotent" and transient


def retry_delay(req: Request, outcome: NormaError, attempt: int, max_retries: int) -> Optional[float]:
    """Seconds to wait before retrying ``req`` after ``outcome``, or ``None``
    to give up. ``attempt`` counts the retries already made."""
    if attempt >= max_retries or not retries(req.retry, outcome):
        return None
    if outcome.retry_after is not None:
        return outcome.retry_after
    return random.uniform(0.0, min(BACKOFF_CAP, BACKOFF_BASE * 2.0**attempt))


def send(cfg: Config, transport: Transport, req: Request) -> Response:
    """Sends ``req``, retrying as the contract allows."""
    p = prepare(cfg, req)
    attempt = 0
    while True:
        try:
            outcome = decode(transport.request(p.method, p.url, headers=p.headers, body=p.body, timeout=p.timeout))
        except NormaConnectionError as e:
            outcome = e
        if isinstance(outcome, Response):
            return outcome
        delay = retry_delay(req, outcome, attempt, cfg.max_retries)
        if delay is None:
            raise outcome
        time.sleep(delay)
        attempt += 1


async def asend(cfg: Config, transport: AsyncTransport, req: Request) -> Response:
    """The asynchronous :func:`send`."""
    p = prepare(cfg, req)
    attempt = 0
    while True:
        try:
            outcome = decode(await transport.request(p.method, p.url, headers=p.headers, body=p.body, timeout=p.timeout))
        except NormaConnectionError as e:
            outcome = e
        if isinstance(outcome, Response):
            return outcome
        delay = retry_delay(req, outcome, attempt, cfg.max_retries)
        if delay is None:
            raise outcome
        await asyncio.sleep(delay)
        attempt += 1
