"""``NormaClient`` (blocking, standard library only) and ``AsyncNormaClient``
(``pip install 'normadb[async]'``): the same calls, one definition."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Generic, Mapping, Optional, TypeVar, overload

from ._http import Config, Request, Response, seg
from ._ops import Async, AsyncRaw, Op, Pages, Runtime, Surface, Sync, SyncRaw, endpoint, fetch, handle, paged
from .database import Database
from .errors import invalid
from .outcomes import DatabaseDeleted, DatabaseEntry, DatabaseList, DatabaseMounted, DatabaseUnmounted
from .transport import AsyncTransport, HttpxTransport, Transport, UrllibTransport

if TYPE_CHECKING:
    from typing_extensions import Self

__all__ = ["NormaClient", "AsyncNormaClient", "ClientCalls", "DELETE_DATA_TIMEOUT"]

M = TypeVar("M")

DELETE_DATA_TIMEOUT = 300.0
"""The least timeout, in seconds, of ``delete_database(delete_data=True)``:
the server waits out its write fence (75 s by default) before deleting."""


class RawClientOf:
    """``client.with_raw_response``: the client calls returning raw responses."""

    @overload
    def __get__(self, obj: None, owner: Any) -> Self: ...
    @overload
    def __get__(self, obj: ClientCalls[Sync], owner: Any) -> ClientCalls[SyncRaw]: ...
    @overload
    def __get__(self, obj: ClientCalls[Async], owner: Any) -> ClientCalls[AsyncRaw]: ...
    def __get__(self, obj: Any, owner: Any = None) -> Any:
        return self if obj is None else obj._raw()


class ClientCalls(Surface[M], Generic[M]):
    """The deployment-level calls shared by both clients."""

    with_raw_response = RawClientOf()

    def __repr__(self) -> str:
        return f"{type(self).__name__}({self._rt.cfg.base_url!r})"

    @property
    def base_url(self) -> str:
        """The API root, ending in ``/v1``."""
        return self._rt.cfg.base_url

    def database(self, name: str) -> Database[M]:
        """Database ``name`` (no request)."""
        if not isinstance(name, str) or not name:
            raise invalid("a database name is a non-empty string", param="name")
        return Database(self._rt, self._mode, name)

    @handle
    def create_database(
        self,
        name: str,
        pack_toml: str,
        *,
        storage_url: Optional[str] = None,
        settings: Optional[Mapping[str, Any]] = None,
        start_committer: Optional[bool] = None,
    ) -> Op[Database[M]]:
        """``POST /databases`` (admin): creates database ``name`` with a pack
        and returns its handle; the server's reply is ``db.created``."""
        body: dict[str, Any] = {"name": name, "pack_toml": pack_toml}
        if storage_url is not None:
            body["storage_url"] = storage_url
        if settings is not None:
            body["settings"] = dict(settings)
        if start_committer is not None:
            body["start_committer"] = bool(start_committer)
        resp = yield from fetch(Request("POST", "/databases", json=body))
        db = self.database(name)
        db.created = resp.body()
        return db

    @paged
    def list_databases(self, *, prefix: Optional[str] = None, limit: Optional[int] = None,
                       scan_root: bool = False) -> Pages[DatabaseList, DatabaseEntry]:
        """``GET /databases`` as a lazy iterator over every page."""
        params: dict[str, Any] = {"prefix": prefix, "limit": limit}
        if scan_root:
            params["scan_root"] = "true"
        return Pages(Request("GET", "/databases", params=params, retry="idempotent"), _db_page, _db_rows, _db_next)

    @endpoint
    def mount_database(
        self,
        name: str,
        storage: str,
        *,
        cache_ring_blocks: Optional[int] = None,
        cache_small_file_limit: Optional[int] = None,
        ring_dir: Optional[str] = None,
        max_cached_commits: Optional[int] = None,
    ) -> Op[DatabaseMounted]:
        """``POST /databases/{name}/mount`` (admin): mounts existing storage."""
        if not storage:
            raise invalid("storage must be a non-empty URL", param="storage")
        body: dict[str, Any] = {"storage": storage}
        for k, v in (("cache_ring_blocks", cache_ring_blocks), ("cache_small_file_limit", cache_small_file_limit),
                     ("ring_dir", ring_dir), ("max_cached_commits", max_cached_commits)):
            if v is not None:
                body[k] = v
        resp = yield from fetch(Request("POST", f"/databases/{seg(name)}/mount", json=body))
        return DatabaseMounted.from_dict(resp.body())

    @endpoint
    def unmount_database(self, name: str) -> Op[DatabaseUnmounted]:
        """``POST /databases/{name}/unmount`` (admin)."""
        resp = yield from fetch(Request("POST", f"/databases/{seg(name)}/unmount", json={}))
        return DatabaseUnmounted.from_dict(resp.body())

    @endpoint
    def delete_database(self, name: str, *, delete_data: bool = False,
                        timeout: Optional[float] = None) -> Op[DatabaseDeleted]:
        """``DELETE /databases/{name}`` (admin): unmounts the database and,
        with ``delete_data``, deletes its data (waiting at least
        :data:`DELETE_DATA_TIMEOUT` unless ``timeout`` is given). Sending it
        again after an ambiguous failure resumes the deletion."""
        cfg_timeout = self._rt.cfg.timeout
        if timeout is None and delete_data and cfg_timeout is not None:
            timeout = max(cfg_timeout, DELETE_DATA_TIMEOUT)
        body = {"confirm_database": name, "delete_data": bool(delete_data)}
        resp = yield from fetch(Request("DELETE", "/databases/" + seg(name), json=body, timeout=timeout))
        return DatabaseDeleted.from_dict(resp.body())

    @endpoint
    def health(self) -> Op[dict[str, Any]]:
        """``GET /readyz``: the readiness report (raises
        :class:`~normadb.UnavailableError` when not ready)."""
        resp = yield from fetch(Request("GET", "/readyz", retry="never"))
        return resp.body()

    @endpoint
    def metrics(self) -> Op[str]:
        """``GET /metrics``: the Prometheus text exposition."""
        resp = yield from fetch(Request("GET", "/metrics", retry="idempotent"))
        return resp.data if isinstance(resp.data, str) else str(resp.data or "")


def _db_page(resp: Response) -> DatabaseList:
    return DatabaseList.from_dict(resp.body())


def _db_rows(pg: DatabaseList) -> list[DatabaseEntry]:
    return pg.databases


def _db_next(req: Request, pg: DatabaseList) -> Optional[Request]:
    if not pg.next_cursor or pg.next_cursor == req.params.get("cursor"):
        return None
    return Request(req.method, req.path, params={**req.params, "cursor": pg.next_cursor}, retry="idempotent")


class NormaClient(ClientCalls[Sync]):
    """The blocking client of one ``normad`` deployment (no dependency).

    Args:
        base_url: The server URL; ``/v1`` is appended unless present.
        token: The bearer token.
        timeout: Per-request timeout in seconds.
        max_retries: Further attempts after a retryable failure (0 disables).
        transport: A :class:`~normadb.Transport` (default
            :class:`~normadb.UrllibTransport`).
        user_agent: Overrides the ``User-Agent`` header.

    Example::

        db = NormaClient("https://normad.example.org", token=tok).database("ny-law")
    """

    def __init__(self, base_url: str, token: Optional[str] = None, *, timeout: Optional[float] = 30.0,
                 max_retries: int = 2, transport: Optional[Transport] = None,
                 user_agent: Optional[str] = None) -> None:
        cfg = Config.build(base_url, token, timeout, max_retries, user_agent)
        super().__init__(Runtime(cfg, transport if transport is not None else UrllibTransport()), Sync)

    def close(self) -> None:
        """Releases the transport's resources, if it has any."""
        close = getattr(self._rt.transport, "close", None)
        if callable(close):
            close()

    def __enter__(self) -> NormaClient:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()


class AsyncNormaClient(ClientCalls[Async]):
    """The asynchronous client: every call returns an awaitable and pagers
    are async iterators. The default transport needs
    ``pip install 'normadb[async]'`` (httpx); pass any
    :class:`~normadb.AsyncTransport` instead. Arguments are those of
    :class:`NormaClient`."""

    def __init__(self, base_url: str, token: Optional[str] = None, *, timeout: Optional[float] = 30.0,
                 max_retries: int = 2, transport: Optional[AsyncTransport] = None,
                 user_agent: Optional[str] = None) -> None:
        cfg = Config.build(base_url, token, timeout, max_retries, user_agent)
        super().__init__(Runtime(cfg, transport if transport is not None else HttpxTransport()), Async)

    async def aclose(self) -> None:
        """Closes the transport (the httpx connection pool)."""
        aclose = getattr(self._rt.transport, "aclose", None)
        if callable(aclose):
            await aclose()

    async def __aenter__(self) -> AsyncNormaClient:
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        await self.aclose()
