"""HTTP transport: one place that decides what is retried."""

from __future__ import annotations

import http.client
import json
import random
import ssl
import threading
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any
from urllib.parse import quote, urlencode, urlsplit

from .errors import RequestFailed, RuleViolation

HEADER_BYTES_FOR_GROUPS = 4096  # the engine allows 8 KiB for all headers


@dataclass(frozen=True)
class RetryPolicy:
    """How long to keep trying. Waits double from ``first_wait`` up to ``max_wait``."""

    attempts: int = 6
    first_wait: float = 0.1
    max_wait: float = 5.0
    total: float = 60.0


@dataclass(frozen=True)
class Caller:
    """The person on whose behalf an application calls.

    ``groups=None`` sends no group list. ``groups=()`` says "in no group".
    """

    user: str | None = None
    groups: tuple[str, ...] | None = None
    rights: tuple[str, ...] | None = None


@dataclass(frozen=True)
class Response:
    status: int
    headers: Mapping[str, str]  # lower-case names
    body: bytes

    def json(self) -> Any:
        try:
            return json.loads(self.body)
        except ValueError as e:
            raise RequestFailed(
                "the answer is not JSON", status=self.status, code="bad_answer",
                trace=self.headers.get("x-norma-trace"),
            ) from e


def encode_json(value: Any) -> bytes:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode()


class Transport:
    """Sends requests over one kept-alive connection per thread."""

    def __init__(
        self,
        url: str,
        *,
        key: str | None,
        timeout: float,
        retry: RetryPolicy,
        ssl_context: ssl.SSLContext | None,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        parts = urlsplit(url)
        if parts.scheme not in ("http", "https") or not parts.hostname:
            raise ValueError(f"not an http(s) address: {url!r}")
        if parts.username or parts.query or parts.fragment:
            raise ValueError("the address must not contain credentials, a query or a fragment")
        self._scheme = parts.scheme
        self._host = parts.hostname
        self._port = parts.port
        self._prefix = parts.path.rstrip("/")
        self._key = key
        self._timeout = timeout
        self._retry = retry
        self._ssl = ssl_context
        self._sleep = sleep
        self._clock = clock
        self._local = threading.local()
        self._callers: dict[Caller, str] = {}

    # -- connection -------------------------------------------------------

    def _connection(self) -> http.client.HTTPConnection:
        conn: http.client.HTTPConnection | None = getattr(self._local, "conn", None)
        if conn is None:
            if self._scheme == "https":
                conn = http.client.HTTPSConnection(
                    self._host, self._port, timeout=self._timeout,
                    context=self._ssl or ssl.create_default_context(),
                )
            else:
                conn = http.client.HTTPConnection(self._host, self._port, timeout=self._timeout)
            self._local.conn = conn
        return conn

    def close(self) -> None:
        """Close this thread's connection."""
        conn = getattr(self._local, "conn", None)
        self._local.conn = None
        if conn is not None:
            conn.close()

    def _send_once(
        self, method: str, target: str, body: bytes | None, headers: dict[str, str]
    ) -> Response:
        conn = self._connection()
        try:
            conn.request(method, target, body=body, headers=headers)
            r = conn.getresponse()
            data = r.read()
        except BaseException:
            self.close()  # a half-used connection must not serve the next request
            raise
        if r.will_close:
            self.close()
        return Response(r.status, {k.lower(): v for k, v in r.getheaders()}, data)

    # -- who is calling ---------------------------------------------------

    def _caller_headers(self, caller: Caller | None) -> dict[str, str]:
        if caller is None:
            return {}
        groups = None
        if caller.groups is not None:
            groups = ",".join(quote(g, safe="") for g in caller.groups)
            if len(groups) > HEADER_BYTES_FOR_GROUPS:
                return {"X-Norma-Caller": self._registered(caller)}
        headers = {}
        if caller.user is not None:
            headers["X-Norma-User"] = quote(caller.user, safe="")
        if groups is not None and caller.groups is not None:
            headers["X-Norma-Groups"] = groups
            headers["X-Norma-Groups-Count"] = str(len(caller.groups))
        if caller.rights is not None:
            headers["X-Norma-Rights"] = ",".join(caller.rights)
        return headers

    def _registered(self, caller: Caller) -> str:
        known = self._callers.get(caller)
        if known is not None:
            return known
        body: dict[str, Any] = {"groups": list(caller.groups or ())}
        if caller.user is not None:
            body["user"] = caller.user
        if caller.rights is not None:
            body["rights"] = list(caller.rights)
        answer = self.request("POST", "/v1/callers", body=encode_json(body)).json()
        self._callers[caller] = answer["caller"]
        return str(answer["caller"])

    # -- requests ---------------------------------------------------------

    def request(
        self,
        method: str,
        path: str,
        *,
        query: Mapping[str, Any] | None = None,
        body: bytes | None = None,
        content_type: str = "application/json",
        caller: Caller | None = None,
        request_id: str | None = None,
    ) -> Response:
        """Send a request, repeating the same bytes while that is safe and useful.

        ``request_id`` is only for error reports here. It is already part of
        ``query`` or ``body``, so each attempt carries the same one.
        """
        target = self._prefix + path
        if query:
            pairs = [(k, _query_value(v)) for k, v in query.items() if v is not None]
            if pairs:
                target += "?" + urlencode(pairs, quote_via=quote)

        started = self._clock()
        unknown = False  # an earlier attempt may have been applied
        attempt = 0
        while True:
            attempt += 1
            retry_after: float | None = None
            headers = {"Accept": "application/json, application/x-ndjson"}
            headers.update(self._caller_headers(caller))
            if self._key:
                headers["Authorization"] = f"Bearer {self._key}"
            if body is not None:
                headers["Content-Type"] = content_type
            try:
                response = self._send_once(method, target, body, headers)
            except ssl.SSLCertVerificationError as e:
                raise RequestFailed(str(e), status=0, code="tls") from e
            except (OSError, http.client.HTTPException) as e:
                unknown = unknown or request_id is not None
                error = RequestFailed(
                    f"no answer from {self._host}: {e or type(e).__name__}",
                    status=0, code="connection", retry="same",
                )
                error.__cause__ = e
            else:
                if response.status < 300:
                    return response
                error = _error_from(response)
                if response.status >= 500 and request_id is not None:
                    unknown = True
                if error.code == "request_expired":
                    unknown = True
                if error.code == "unknown_caller" and caller is not None:
                    self._callers.pop(caller, None)
                    error.retry = "same"
                    retry_after = 0.0 if attempt == 1 else None
                elif "retry-after" in response.headers:
                    retry_after = _seconds(response.headers["retry-after"])

            error.request_id = request_id
            error.outcome_unknown = unknown
            error.attempts = attempt
            if error.retry != "same" or attempt >= self._retry.attempts:
                raise error
            wait = self._backoff(attempt) if retry_after is None else retry_after
            if self._clock() - started + wait > self._retry.total:
                raise error
            if wait > 0:
                self._sleep(wait)

    def _backoff(self, attempt: int) -> float:
        full = min(self._retry.max_wait, self._retry.first_wait * 2.0 ** (attempt - 1))
        return full * random.uniform(0.5, 1.0)


def _query_value(value: Any) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


def _seconds(value: str) -> float | None:
    try:
        seconds = float(value)
    except ValueError:
        return None  # an HTTP date: use our own wait
    return seconds if 0 <= seconds < float("inf") else None


def _error_from(response: Response) -> RequestFailed:
    trace = response.headers.get("x-norma-trace")
    try:
        e = json.loads(response.body)["error"]
        kind = RuleViolation if e["code"] == "rule_violation" else RequestFailed
        return kind(
            str(e.get("message", "")), status=response.status, code=str(e["code"]),
            retry=str(e.get("retry", "no")), field=e.get("field"), details=e.get("details"),
            trace=trace,
        )
    except (ValueError, KeyError, TypeError):
        # Not from the engine, most likely from a proxy in front of it.
        again = response.status in (429, 500, 502, 503, 504)
        return RequestFailed(
            f"HTTP {response.status} without a NormaDB error body",
            status=response.status, code=f"http_{response.status}",
            retry="same" if again else "no", trace=trace,
        )
