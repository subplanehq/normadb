"""The HTTP client (spec 08 §1, §3, §4)."""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Mapping, Optional
from urllib.parse import quote, urlencode

from ._version import __version__
from .errors import NormaApiError, NormaValidationError, error_from_response
from .models import (
    DatabaseDeleted,
    DatabaseEntry,
    DatabaseInfo,
    DatabaseList,
    DatabaseMounted,
    DatabaseUnmounted,
    ResponseMeta,
)
from .transport import Transport, TransportResponse, UrllibTransport

if TYPE_CHECKING:
    from .database import Database

__all__ = [
    "Client",
    "Response",
    "DELETE_DATA_TIMEOUT",
    "IDEMPOTENCY_HEADER",
    "MAX_IDEMPOTENCY_KEY",
    "validate_idempotency_key",
]

IDEMPOTENCY_HEADER = "Idempotency-Key"
MAX_IDEMPOTENCY_KEY = 128

DELETE_DATA_TIMEOUT = 300.0
"""The least timeout, in seconds, of :meth:`Client.delete_database` with
``delete_data``: the server waits out its write fence (75 s by default)
before it deletes anything."""

NDJSON = "application/x-ndjson"
PARQUET = "application/vnd.apache.parquet"
ARROW_STREAM = "application/vnd.apache.arrow.stream"


@dataclass(frozen=True)
class Response:
    """A decoded response: JSON body (``None`` when empty) and metadata."""

    data: Any
    meta: ResponseMeta


def _int_header(v: Optional[str]) -> Optional[int]:
    if v is None:
        return None
    try:
        return int(v.strip())
    except ValueError:
        return None


def validate_idempotency_key(key: str) -> str:
    if not isinstance(key, str) or not 1 <= len(key) <= MAX_IDEMPOTENCY_KEY or not all(" " <= c <= "~" for c in key):
        raise NormaValidationError(
            f"idempotency key must be 1..={MAX_IDEMPOTENCY_KEY} printable ASCII characters, got {key!r}"
        )
    return key


def _data(r: Response) -> dict[str, Any]:
    return r.data if isinstance(r.data, dict) else {}


def _seg(s: str) -> str:
    """Percent-encodes one path segment."""
    return quote(str(s), safe="")


class Client:
    """A client of one ``normad`` deployment.

    Args:
        base_url: The server's base URL, e.g. ``https://normad.example.org``.
            ``/v1`` is appended unless the URL already ends with it.
        token: The bearer token sent as ``Authorization: Bearer <token>``.
        timeout: Per-request timeout in seconds.
        transport: A :class:`~normadb.transport.Transport`; defaults to the
            standard-library :class:`~normadb.transport.UrllibTransport`.
        user_agent: Overrides the ``User-Agent`` header.

    Example::

        db = Client("https://normad.example.org", token=tok).database("ny-law")
    """

    def __init__(
        self,
        base_url: str,
        token: Optional[str] = None,
        *,
        timeout: float = 30.0,
        transport: Optional[Transport] = None,
        user_agent: Optional[str] = None,
    ) -> None:
        url = base_url.rstrip("/")
        if not url.endswith("/v1"):
            url += "/v1"
        self.base_url = url
        self.token = token
        self.timeout = timeout
        self.transport: Transport = transport if transport is not None else UrllibTransport()
        self.user_agent = user_agent or f"normadb-python/{__version__}"
        self.last_meta: Optional[ResponseMeta] = None
        """Metadata of the most recent response received by this client."""

    def __repr__(self) -> str:
        return f"Client({self.base_url!r})"


    def request(
        self,
        method: str,
        path: str,
        *,
        json_body: Any = None,
        body: Optional[bytes] = None,
        content_type: Optional[str] = None,
        params: Optional[Mapping[str, Any]] = None,
        timeout: Optional[float] = None,
        headers: Optional[Mapping[str, str]] = None,
    ) -> Response:
        """Sends a request to ``base_url + path`` and decodes the JSON reply.

        Raises a :class:`~normadb.errors.NormaApiError` subclass for any
        non-2xx status. Most callers use the typed methods instead.
        """
        url = self.base_url + path
        if params:
            q = {k: v for k, v in params.items() if v is not None}
            if q:
                url += "?" + urlencode(q)
        sent = {"Accept": "application/json", "User-Agent": self.user_agent}
        if headers:
            sent.update(headers)
        if self.token is not None:
            sent["Authorization"] = f"Bearer {self.token}"
        if json_body is not None:
            if body is not None:
                raise ValueError("pass json_body or body, not both")
            body = json.dumps(json_body, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")
            content_type = "application/json"
        if body is not None:
            sent["Content-Type"] = content_type or "application/octet-stream"
        resp: TransportResponse = self.transport.request(
            method,
            url,
            headers=sent,
            body=body,
            timeout=self.timeout if timeout is None else timeout,
        )
        hdrs = {k.lower(): v for k, v in resp.headers.items()}
        meta = ResponseMeta(
            status=resp.status,
            tx=_int_header(hdrs.get("x-normadb-tx")),
            request_id=hdrs.get("x-normadb-request-id"),
        )
        self.last_meta = meta
        data: Any = None
        if resp.body:
            try:
                data = json.loads(resp.body.decode("utf-8"))
            except (UnicodeDecodeError, ValueError):
                data = resp.body.decode("utf-8", errors="replace")
        if not 200 <= resp.status < 300:
            raise error_from_response(resp.status, data, request_id=meta.request_id, tx=meta.tx)
        return Response(data=data, meta=meta)


    def healthz(self) -> bool:
        """``GET /v1/healthz``: True when the process is alive."""
        try:
            self.request("GET", "/healthz")
            return True
        except NormaApiError:
            return False

    def readyz(self) -> bool:
        """``GET /v1/readyz``: True when the process is ready to serve."""
        try:
            self.request("GET", "/readyz")
            return True
        except NormaApiError:
            return False

    def create_database(
        self,
        name: str,
        pack_toml: str,
        storage_url: Optional[str] = None,
        settings: Optional[Mapping[str, Any]] = None,
        start_committer: Optional[bool] = None,
    ) -> "Database":
        """``POST /v1/databases``: creates a database with a pack (admin).

        Returns the :class:`~normadb.database.Database` handle; the server's
        reply is available as ``db.created``.
        """
        body: dict[str, Any] = {"name": name, "pack_toml": pack_toml}
        if storage_url is not None:
            body["storage_url"] = storage_url
        if settings is not None:
            body["settings"] = dict(settings)
        if start_committer is not None:
            body["start_committer"] = bool(start_committer)
        resp = self.request("POST", "/databases", json_body=body)
        db = self.database(name)
        db.created = resp.data if isinstance(resp.data, dict) else {}
        return db

    def list_databases(
        self,
        prefix: Optional[str] = None,
        cursor: Optional[str] = None,
        limit: Optional[int] = None,
        scan_root: bool = False,
    ) -> DatabaseList:
        params: dict[str, Any] = {"prefix": prefix, "cursor": cursor, "limit": limit}
        if scan_root:
            params["scan_root"] = "true"
        r = self.request("GET", "/databases", params=params)
        return DatabaseList.from_dict(_data(r), r.meta)

    def list_all_databases(self, prefix: Optional[str] = None, scan_root: bool = False) -> list[DatabaseEntry]:
        out: list[DatabaseEntry] = []
        cursor: Optional[str] = None
        while True:
            page = self.list_databases(prefix=prefix, cursor=cursor, scan_root=scan_root)
            out.extend(page.databases)
            if not page.next_cursor or page.next_cursor == cursor:
                return out
            cursor = page.next_cursor

    def get_database(self, name: str) -> DatabaseInfo:
        r = self.request("GET", "/databases/" + _seg(name))
        return DatabaseInfo.from_dict(_data(r), r.meta)

    def delete_database(
        self,
        name: str,
        delete_data: bool = False,
        *,
        timeout: Optional[float] = None,
    ) -> DatabaseDeleted:
        """``DELETE /v1/databases/{name}``: unmounts the database and, with
        ``delete_data``, deletes its data.

        Deleting data waits out the server's write fence first, so unless
        ``timeout`` is given the call waits at least
        :data:`DELETE_DATA_TIMEOUT`. The call is never retried; sending it
        again after an ambiguous failure resumes the deletion, and a
        ``404`` then means it had already finished.
        """
        body = {"confirm_database": name, "delete_data": bool(delete_data)}
        if timeout is None and delete_data and self.timeout is not None:
            timeout = max(self.timeout, DELETE_DATA_TIMEOUT)
        r = self.request("DELETE", "/databases/" + _seg(name), json_body=body, timeout=timeout)
        return DatabaseDeleted.from_dict(_data(r), r.meta)

    def mount_database(
        self,
        name: str,
        storage: str,
        *,
        cache_ring_blocks: Optional[int] = None,
        cache_small_file_limit: Optional[int] = None,
        ring_dir: Optional[str] = None,
        max_cached_commits: Optional[int] = None,
    ) -> DatabaseMounted:
        if not storage:
            raise NormaValidationError("mount_database: storage must be a non-empty URL")
        body: dict[str, Any] = {"storage": storage}
        for k, v in (
            ("cache_ring_blocks", cache_ring_blocks),
            ("cache_small_file_limit", cache_small_file_limit),
            ("ring_dir", ring_dir),
            ("max_cached_commits", max_cached_commits),
        ):
            if v is not None:
                body[k] = v
        r = self.request("POST", "/databases/" + _seg(name) + "/mount", json_body=body)
        return DatabaseMounted.from_dict(_data(r), r.meta)

    def unmount_database(self, name: str) -> DatabaseUnmounted:
        r = self.request("POST", "/databases/" + _seg(name) + "/unmount", json_body={})
        return DatabaseUnmounted.from_dict(_data(r), r.meta)

    def database(self, name: str) -> "Database":
        """A handle on database ``name``. No request is sent."""
        from .database import Database

        return Database(self, name)

    def _db_path(self, db: str, *parts: Any) -> str:
        return "/db/" + _seg(db) + "".join("/" + _seg(p) for p in parts)
