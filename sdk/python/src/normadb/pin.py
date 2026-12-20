"""Pinned snapshots: a commit's canonical Parquet files, kept readable by
DuckDB, Polars or any Parquet reader while the pin lives."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Generic, Optional, TypeVar
from urllib.parse import unquote, urlparse

from ._ops import Async, Op, Sync, arun, run
from .errors import NormaError, invalid
from .outcomes import Pin, View

if TYPE_CHECKING:
    from .namespaces import Admin

__all__ = ["PinSession", "PinnedSnapshot"]

M = TypeVar("M")


@dataclass
class PinnedSnapshot:
    """A pinned commit: its :class:`~normadb.Pin`, its :class:`~normadb.View`
    (the canonical files per table) and the storage they live in."""

    pin: Pin
    view: View
    storage: Optional[str] = field(default=None)

    @property
    def tx(self) -> int:
        """The pinned commit."""
        return self.view.tx

    def tables(self) -> list[str]:
        """The canonical tables of the commit."""
        return sorted(self.view.tables)

    def parquet_files(self, table: str) -> list[str]:
        """The Parquet files of ``table`` in segment order: root-relative
        paths, joined onto ``storage`` when it was given (``file://`` URLs
        become local paths)."""
        paths = [f.path for f in self.view.files(table)]
        if self.storage is None:
            return paths
        base = self.storage.rstrip("/")
        url = urlparse(base)
        if url.scheme == "file":
            base = unquote(url.path).rstrip("/")
        return [f"{base}/{p.lstrip('/')}" for p in paths]

    def _files(self, table: str) -> list[str]:
        if self.storage is None:
            raise invalid("opening the files needs db.pin(..., storage=<storage URL or directory>)", param="storage")
        return self.parquet_files(table)

    def to_arrow(self, table: str) -> Any:
        """``table`` as one ``pyarrow.Table`` (``pip install 'normadb[arrow]'``)."""
        try:
            import pyarrow as pa
            import pyarrow.parquet as pq
        except ImportError as e:
            raise ImportError("to_arrow needs pyarrow: pip install 'normadb[arrow]'") from e
        files = self._files(table)
        if not files:
            return pa.table({})
        return pa.concat_tables([pq.read_table(f) for f in files])

    def to_polars(self, table: str) -> Any:
        """``table`` as one ``polars.DataFrame`` (``pip install 'normadb[polars]'``)."""
        try:
            import polars as pl
        except ImportError as e:
            raise ImportError("to_polars needs polars: pip install 'normadb[polars]'") from e
        files = self._files(table)
        return pl.read_parquet(files) if files else pl.DataFrame()


class PinSession(Generic[M]):
    """``with db.pin(...) as pinned`` (or ``async with``): pins a commit on
    entry, yields its :class:`PinnedSnapshot` and deletes the pin on exit."""

    def __init__(self, admin: Admin[M], *, reason: str, tx: Optional[int], pin_id: Optional[str],
                 expires_at: Optional[int], storage: Optional[str]) -> None:
        self._admin = admin
        self._reason = reason
        self._tx = tx
        self._pin_id = pin_id
        self._expires_at = expires_at
        self._storage = storage
        self.snapshot: Optional[PinnedSnapshot] = None
        """The pinned snapshot while the block runs."""

    def __repr__(self) -> str:
        return f"PinSession(pin={self.snapshot.pin.pin_id if self.snapshot else None!r})"

    def _enter(self) -> Op[PinnedSnapshot]:
        from .namespaces import Admin

        pin = yield from Admin.create_pin.op(self._admin, self._reason, tx=self._tx, pin_id=self._pin_id,
                                             expires_at=self._expires_at)
        try:
            view = yield from Admin.view.op(self._admin, pin.tx if pin.tx is not None else 0)
        except BaseException:
            yield from Admin.delete_pin.op(self._admin, pin.pin_id)
            raise
        self.snapshot = PinnedSnapshot(pin, view, self._storage)
        return self.snapshot

    def _exit(self, failing: bool) -> Op[None]:
        from .namespaces import Admin

        snap, self.snapshot = self.snapshot, None
        if snap is None:
            return None
        try:
            yield from Admin.delete_pin.op(self._admin, snap.pin.pin_id)
        except NormaError:
            if not failing:
                raise
        return None

    def __enter__(self: PinSession[Sync]) -> PinnedSnapshot:
        return run(self._admin._rt, self._enter())[0]

    def __exit__(self: PinSession[Sync], exc_type: Any, exc: Any, tb: Any) -> None:
        run(self._admin._rt, self._exit(exc_type is not None))

    async def __aenter__(self: PinSession[Async]) -> PinnedSnapshot:
        return (await arun(self._admin._rt, self._enter()))[0]

    async def __aexit__(self: PinSession[Async], exc_type: Any, exc: Any, tb: Any) -> None:
        await arun(self._admin._rt, self._exit(exc_type is not None))
