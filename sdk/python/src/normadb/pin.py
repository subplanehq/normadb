"""Pinned snapshots for external engines (spec 02 §9, spec 07 §3, spec 08 §9)."""

from __future__ import annotations

import uuid
from typing import TYPE_CHECKING, Any, Optional

from .errors import NormaError
from .models import Pin, View

if TYPE_CHECKING:
    from .database import Database

__all__ = ["PinContext"]


class PinContext:
    """Pins a commit on ``__enter__`` and deletes the pin on ``__exit__``.

    Inside the block, the commit's manifest and canonical files are retained,
    so the paths from :meth:`canonical_files` stay readable by DuckDB,
    Polars or any Parquet reader::

        with db.pin(reason="monthly analytics") as snapshot:
            files = snapshot.canonical_files("versions")
    """

    def __init__(
        self,
        db: "Database",
        *,
        reason: str = "",
        tx: Optional[int] = None,
        pin_id: Optional[str] = None,
        expires_at: Optional[int] = None,
    ) -> None:
        self._db = db
        self.reason = reason
        self.requested_tx = tx
        self.pin_id = pin_id or f"sdk-{uuid.uuid4().hex}"
        self.expires_at = expires_at
        self.pin: Optional[Pin] = None
        self._view: Optional[View] = None

    def __repr__(self) -> str:
        return f"<PinContext pin_id={self.pin_id!r} tx={self.tx!r}>"

    @property
    def tx(self) -> Optional[int]:
        """The pinned commit."""
        return self.pin.tx if self.pin is not None else self.requested_tx

    def __enter__(self) -> "PinContext":
        tx = self.requested_tx
        if tx is None:
            tx = self._db.head().tx
        self.pin = self._db.create_pin(reason=self.reason, tx=tx, pin_id=self.pin_id, expires_at=self.expires_at)
        if self.pin.pin_id:
            self.pin_id = self.pin.pin_id
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        if self.pin is None:
            return
        try:
            self._db.delete_pin(self.pin_id)
        except NormaError:
            if exc_type is None:
                raise
        finally:
            self.pin = None

    def view(self) -> View:
        """The view of the pinned commit (``GET /views/{tx}``), cached."""
        if self._view is None:
            if self.tx is None:
                raise NormaError("the snapshot is not pinned; use it inside a with block")
            self._view = View.from_dict(self._db.view(self.tx))
        return self._view

    def canonical_files(self, table: str, base: Optional[str] = None) -> list[str]:
        """Root-relative paths of ``table``'s canonical files at the pinned
        commit, in segment order. With ``base`` (e.g. the database's storage
        URL ``s3://bucket/prefix``), each path is joined onto it."""
        paths = [f.path for f in self.view().files(table)]
        if base:
            b = base.rstrip("/")
            paths = [f"{b}/{p.lstrip('/')}" for p in paths]
        return paths

    def tables(self) -> list[str]:
        """The canonical tables listed by the view."""
        return sorted(self.view().tables)
