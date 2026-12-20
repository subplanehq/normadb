"""Value normalisers shared by the request builders: the ``UNSET`` sentinel,
ISO days, references and targets. Every function is pure and raises a local
:class:`~normadb.errors.InvalidRequestError` naming the offending member."""

from __future__ import annotations

import datetime
from dataclasses import dataclass
from typing import Any, Mapping, Optional, Sequence, Union

from .errors import invalid

__all__ = ["UNSET", "LocalRef", "DayLike", "day", "day_or_none", "str_list", "uint", "item_ref", "target_id", "target_ref"]

DayLike = Union[str, datetime.date]

TARGET_TYPES = ("version", "edge", "mention")


@dataclass(frozen=True)
class LocalRef:
    """A row added to a ChangeSet or batch, before it has an ID: ``type``
    (``version``, ``edge`` or ``mention``) and its local ``ref``.

    Pass it wherever an item is referenced in the same write (spans, edge
    ends, targets), and to ``outcome.version(ref)`` / ``outcome.edge(ref)``
    afterwards.
    """

    type: str
    ref: str

    def target(self) -> dict[str, Any]:
        """The wire target ``{"type", "ref"}``."""
        return {"type": self.type, "ref": self.ref}

    def __str__(self) -> str:
        return self.ref


class _Unset:
    """The type of :data:`UNSET`."""

    _instance: Optional["_Unset"] = None

    def __new__(cls) -> "_Unset":
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance

    def __repr__(self) -> str:
        return "UNSET"

    def __bool__(self) -> bool:
        return False

    def __reduce__(self) -> str:
        return "UNSET"


UNSET: Any = _Unset()
"""Sentinel for "keep the current value".

``db.at(...)``, per-call read overrides and state updates default their
keywords to ``UNSET``. ``None`` is a value: it widens a read cutoff back to
unbounded (``view.at(assertion_cutoff=None)``), reopens an interval end
(``valid_to=None``) or clears an assertion day to unknown.
"""


def day(v: Any, param: str) -> str:
    """An ISO day ``YYYY-MM-DD``; a ``datetime.date`` is accepted."""
    if isinstance(v, datetime.date):
        v = v.isoformat()[:10]
    if not isinstance(v, str) or len(v) != 10 or v[4] != "-" or v[7] != "-" or not (v[:4] + v[5:7] + v[8:]).isdigit():
        raise invalid(f"{param} must be an ISO date YYYY-MM-DD, got {v!r}", param=param)
    return v


def day_or_none(v: Any, param: str) -> Optional[str]:
    """``None``, or an ISO day as :func:`day`."""
    return None if v is None else day(v, param)


def str_list(v: Union[str, Sequence[str]], param: str) -> list[str]:
    """A list of strings; one string stands for a one-element list."""
    if isinstance(v, str):
        return [v]
    out = list(v)
    if not all(isinstance(x, str) for x in out):
        raise invalid(f"{param} must be a string or a list of strings, got {v!r}", param=param)
    return out


def uint(v: Any, param: str, hi: int = 0xFFFFFFFF) -> int:
    """An integer in ``0..=hi`` (``bool`` refused)."""
    if isinstance(v, bool) or not isinstance(v, int) or not 0 <= v <= hi:
        raise invalid(f"{param} must be an integer in 0..{hi}, got {v!r}", param=param)
    return v


def item_ref(v: Any, param: str) -> dict[str, Any]:
    """A reference to a version or mention: a local ref (``LocalRef`` or ref
    string) as ``{"ref": ...}``, or an existing ID as ``{"id": ...}``."""
    ref = getattr(v, "ref", None)
    if isinstance(ref, str):
        return {"ref": ref}
    if isinstance(v, str) and v:
        return {"ref": v}
    if isinstance(v, int) and not isinstance(v, bool) and v >= 0:
        return {"id": v}
    if isinstance(v, Mapping):
        d = {k: x for k, x in v.items() if x is not None}
        if set(d) in ({"ref"}, {"id"}):
            return d
    raise invalid(f"{param} must be a LocalRef, a ref string or an existing ID, got {v!r}", param=param)


def target_ref(v: Any, param: str, *, allow_ref: bool = True, types: Sequence[str] = TARGET_TYPES) -> dict[str, Any]:
    """A target ``{"type", "id"}`` (or ``{"type", "ref"}`` when ``allow_ref``).

    Accepts a ``(type, id)`` tuple, a mapping, a ``LocalRef`` or an
    ``ItemHandle`` (anything with a ``target()`` method).
    """
    to_target = getattr(v, "target", None)
    if callable(to_target):
        t = dict(to_target())
    elif isinstance(v, tuple) and len(v) == 2:
        key = "ref" if isinstance(v[1], str) else "id"
        t = {"type": v[0], key: v[1]}
    elif isinstance(v, Mapping):
        t = {k: x for k, x in v.items() if x is not None}
    else:
        raise invalid(f"{param} must be a target such as ('version', 1), got {v!r}", param=param)
    keys = set(t) - {"type"}
    tid = t.get("id")
    ok_id = keys == {"id"} and isinstance(tid, int) and not isinstance(tid, bool) and tid >= 0
    ok_ref = keys == {"ref"} and allow_ref and isinstance(t.get("ref"), str) and bool(t.get("ref"))
    if t.get("type") not in types or not (ok_id or ok_ref):
        need = "an existing item by ID" if not allow_ref else "a target"
        raise invalid(f"{param} must name {need} of type {'/'.join(types)}, got {v!r}", param=param)
    return t


def target_id(v: Any, param: str, types: Sequence[str] = TARGET_TYPES) -> dict[str, Any]:
    """A target naming an existing item by ID, ``{"type", "id"}``."""
    return target_ref(v, param, allow_ref=False, types=types)
