"""Batch builder (spec 08 §6, §9).

A :class:`Batch` stages records for the eleven input tables, validates spans
against in-batch text locally, uploads them as NDJSON (or Parquet for
``pyarrow`` tables), then builds or commits the batch and polls for its
outcome::

    with db.batch(producer="statute-extractor", producer_version="3.1") as b:
        b.nodes.add(uri="/us/ny/lab/s201", kind="statute_section", scope="us/ny")
        v = b.versions.add(node="/us/ny/lab/s201", variant="en", text=text,
                           valid_from="2019-01-01", tier="machine",
                           source="https://example.org/gazette")
        b.passages.add(version=v, seq=0, byte_start=0,
                       byte_len=len(text.encode()), vectors={"default": vec})
    print(b.result.tx, b.result.id_of(v))

Leaving the ``with`` block normally commits (unless ``commit_on_exit`` is
false or the batch was already built or committed); leaving it with an
exception discards the batch on the server.
"""

from __future__ import annotations

import json
import math
import time
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Iterable, Mapping, Optional, Sequence, Union, cast

from .client import NDJSON, PARQUET, ARROW_STREAM
from .errors import NormaError, NormaTimeoutError, NormaValidationError, error_from_response
from .models import BatchStatus

if TYPE_CHECKING:
    from .database import Database

__all__ = ["Batch", "LocalRef", "TABLES", "UNSET", "target", "validate_span"]

TABLES: tuple[str, ...] = (
    "nodes",
    "versions",
    "passages",
    "vectors",
    "edges",
    "mentions",
    "state_changes",
    "reviews",
    "resolutions",
    "redirects",
    "erasures",
)
"""The eleven input tables, in staging order (spec 08 §6.2)."""

_TARGET_TYPE = {"versions": "version", "edges": "edge", "mentions": "mention"}
_REF_PREFIX = {"versions": "v", "edges": "e", "mentions": "m"}
_TARGET_TYPES = ("version", "edge", "mention")

_HTTP_STATUS_BY_REJECTED_BATCH_ERROR_CODE = {
    "invalid_request": 400,
    "unauthenticated": 401,
    "forbidden": 403,
    "not_found": 404,
    "conflict": 409,
    "invariant_violation": 422,
    "review_required": 422,
    "pack_change_forbidden": 422,
    "trigger_too_large": 422,
    "replay_unavailable": 410,
    "reconstruction_limit": 422,
    "not_committer": 421,
    "unavailable": 503,
    "corrupt": 500,
}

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
"""Sentinel for "leave this member out of the row".

Keyword arguments whose wire value may legitimately be ``null`` (``valid_from``,
``valid_to``, ``asserted_at``, ``end_asserted_at``) default to ``UNSET``; passing
``None`` sends an explicit ``null`` (an open end, or an unknown assertion day),
which in ``state_changes`` clears the value instead of keeping it.
"""
_UNSET: Any = UNSET


@dataclass(frozen=True)
class LocalRef:
    """A batch-local reference, serialised as ``{"ref": "v1"}``.

    Returned by ``b.versions.add``, ``b.edges.add`` and ``b.mentions.add``
    and accepted wherever a reference or a review target is expected.
    """

    ref: str
    table: str = "versions"

    @property
    def target_type(self) -> str:
        """``version``, ``edge`` or ``mention``."""
        return _TARGET_TYPE.get(self.table, "version")

    def to_json(self) -> dict[str, str]:
        return {"ref": self.ref}

    def target(self) -> dict[str, str]:
        """This item as a review target, ``{"type": ..., "ref": ...}``."""
        return {"type": self.target_type, "ref": self.ref}

    def __str__(self) -> str:
        return self.ref


Reference = Union[LocalRef, int, str, Mapping[str, Any]]


def target(type: str, id: Union[int, str]) -> dict[str, Any]:
    """Builds a target ``{"type": ..., "id": ...}`` (or ``ref`` for a string)."""
    if type not in _TARGET_TYPES:
        raise NormaValidationError(f"target type must be one of {_TARGET_TYPES}, got {type!r}")
    if isinstance(id, bool) or not isinstance(id, (int, str)):
        raise NormaValidationError(f"target id must be an int or a ref string, got {id!r}")
    return {"type": type, "ref": id} if isinstance(id, str) else {"type": type, "id": id}


def _item_ref(v: Reference, what: str) -> dict[str, Any]:
    """Normalises a reference to ``{"ref": ...}`` or ``{"id": ...}``."""
    if isinstance(v, LocalRef):
        return v.to_json()
    if isinstance(v, bool):
        raise NormaValidationError(f"{what}: expected a reference, got {v!r}")
    if isinstance(v, int):
        if v < 0:
            raise NormaValidationError(f"{what}: IDs are non-negative, got {v}")
        return {"id": v}
    if isinstance(v, str):
        return {"ref": v}
    if isinstance(v, Mapping):
        d = {k: x for k, x in v.items() if x is not None}
        if set(d) not in ({"ref"}, {"id"}):
            raise NormaValidationError(f'{what}: a reference needs exactly one of "ref" and "id", got {dict(v)!r}')
        return d
    raise NormaValidationError(f"{what}: expected a LocalRef, an ID, a ref string or a mapping, got {v!r}")


def _target_ref(v: Any, what: str, *, allow_ref: bool = True, default_type: Optional[str] = None) -> dict[str, Any]:
    """Normalises a target to ``{"type", "id"}`` (or ``{"type", "ref"}``)."""
    if isinstance(v, LocalRef):
        if not allow_ref:
            raise NormaValidationError(f"{what}: must name an existing item by ID, not a batch-local ref")
        return v.target()
    if isinstance(v, tuple) and len(v) == 2:
        t = target(v[0], v[1])
    elif isinstance(v, Mapping):
        t = {k: x for k, x in v.items() if x is not None}
        if t.get("type") not in _TARGET_TYPES or len({"id", "ref"} & set(t)) != 1 or len(t) != 2:
            raise NormaValidationError(f'{what}: expected {{"type", "id"}} or {{"type", "ref"}}, got {dict(v)!r}')
    elif isinstance(v, int) and not isinstance(v, bool) and default_type:
        t = {"type": default_type, "id": v}
    else:
        raise NormaValidationError(f"{what}: expected a target such as {{'type': 'version', 'id': 1}}, got {v!r}")
    if "ref" in t and not allow_ref:
        raise NormaValidationError(f"{what}: must name an existing item by ID, not a batch-local ref")
    return t


def _uint(v: Any, what: str) -> int:
    if isinstance(v, bool) or not isinstance(v, int) or v < 0 or v > 0xFFFFFFFF:
        raise NormaValidationError(f"{what} must be an integer in 0..2^32-1, got {v!r}")
    return v


def _is_boundary(data: bytes, pos: int) -> bool:
    return pos == len(data) or (data[pos] & 0xC0) != 0x80


def validate_span(text: Union[str, bytes], byte_start: int, byte_len: int, what: str = "span") -> None:
    """Checks that ``[byte_start, byte_start + byte_len)`` lies within the
    UTF-8 encoding of ``text`` and starts and ends on character boundaries.

    Raises :class:`~normadb.errors.NormaValidationError` otherwise.
    """
    data = text.encode("utf-8") if isinstance(text, str) else text
    _uint(byte_start, f"{what}.byte_start")
    _uint(byte_len, f"{what}.byte_len")
    end = byte_start + byte_len
    if end > len(data):
        raise NormaValidationError(
            f"{what}: bytes {byte_start}..{end} exceed the text's UTF-8 length of {len(data)} bytes"
        )
    if not _is_boundary(data, byte_start):
        raise NormaValidationError(f"{what}: byte_start {byte_start} is inside a UTF-8 character")
    if not _is_boundary(data, end):
        raise NormaValidationError(f"{what}: end {end} (byte_start + byte_len) is inside a UTF-8 character")


def _vectors(v: Optional[Mapping[str, Sequence[float]]], what: str) -> Optional[dict[str, list[float]]]:
    if v is None:
        return None
    if not isinstance(v, Mapping):
        raise NormaValidationError(f"{what}: expected {{space: [numbers]}}, got {type(v).__name__}")
    out: dict[str, list[float]] = {}
    for space, vec in v.items():
        if not isinstance(space, str) or not space:
            raise NormaValidationError(f"{what}: space names are non-empty strings, got {space!r}")
        if hasattr(vec, "tolist"):
            vec = vec.tolist()
        try:
            vals = [float(x) for x in vec]
        except (TypeError, ValueError) as e:
            raise NormaValidationError(f"{what}[{space!r}]: expected a sequence of numbers") from e
        if not all(math.isfinite(x) for x in vals):
            raise NormaValidationError(f"{what}[{space!r}]: values must be finite (no NaN or infinity)")
        out[space] = vals
    return out


def _put(d: dict[str, Any], key: str, value: Any) -> None:
    if value is not None:
        d[key] = value


def _day_or_none(v: Any, what: str) -> Optional[str]:
    """An ISO day ``YYYY-MM-DD`` (``datetime.date`` accepted) or ``None``."""
    if v is None:
        return None
    if hasattr(v, "isoformat") and not isinstance(v, str):
        v = v.isoformat()[:10]
    if not isinstance(v, str) or len(v) != 10 or v[4] != "-" or v[7] != "-" or not (v[:4] + v[5:7] + v[8:]).isdigit():
        raise NormaValidationError(f"{what} must be an ISO date YYYY-MM-DD or None, got {v!r}")
    return v


def _check_edge_end(state: Mapping[str, Any], what: str) -> None:
    """Local K14 check on a new edge's state: ``end_asserted_at`` needs a
    finite ``valid_to`` and is not before a known ``asserted_at``."""
    end = state.get("end_asserted_at")
    if end is None:
        return
    if state.get("valid_to") is None:
        raise NormaValidationError(f"{what}: end_asserted_at needs a finite valid_to (K14)")
    start = state.get("asserted_at")
    if isinstance(start, str) and isinstance(end, str) and end < start:
        raise NormaValidationError(f"{what}: end_asserted_at {end} is before asserted_at {start} (K14)")




class _Table:
    name: str = ""

    def __init__(self, batch: "Batch") -> None:
        self._batch = batch

    def add_row(self, row: Mapping[str, Any]) -> Optional[LocalRef]:
        """Appends one raw row (field names of spec 08 §6.2). Spans that
        reference in-batch versions are still validated."""
        return self._batch._accept(self.name, dict(row))

    def extend(self, rows: Iterable[Mapping[str, Any]]) -> list[Optional[LocalRef]]:
        """Appends raw rows; returns the ref of each row (or ``None``)."""
        return [self.add_row(r) for r in rows]

    def __len__(self) -> int:
        return self._batch._counts[self.name]

    def __repr__(self) -> str:
        return f"<{type(self).__name__} rows={len(self)}>"

    def _source(self, source: Union[str, Mapping[str, Any], None]) -> Optional[dict[str, Any]]:
        if source is None:
            return None
        s: dict[str, Any] = {"uri": source} if isinstance(source, str) else dict(source)
        s.setdefault("producer", self._batch.producer)
        if self._batch.producer_version is not None:
            s.setdefault("producer_version", self._batch.producer_version)
        return s

    @staticmethod
    def _state(
        state: Optional[Mapping[str, Any]],
        valid_from: Any,
        valid_to: Any,
        lifecycle: Optional[str],
        tier: Optional[str],
        flags: Optional[Sequence[str]],
        acl: Optional[Mapping[str, Any]],
        asserted_at: Any = _UNSET,
        end_asserted_at: Any = _UNSET,
    ) -> dict[str, Any]:
        s: dict[str, Any] = dict(state or {})
        if valid_from is not _UNSET:
            s["valid_from"] = valid_from
        if valid_to is not _UNSET:
            s["valid_to"] = valid_to
        if asserted_at is not _UNSET:
            s["asserted_at"] = _day_or_none(asserted_at, "asserted_at")
        if end_asserted_at is not _UNSET:
            s["end_asserted_at"] = _day_or_none(end_asserted_at, "end_asserted_at")
        _put(s, "lifecycle", lifecycle)
        _put(s, "tier", tier)
        if flags is not None:
            s["flags"] = list(flags)
        if acl is not None:
            s["acl"] = dict(acl)
        return s

    def _span(self, span: Any, what: str) -> Optional[dict[str, Any]]:
        if span is None:
            return None
        if not isinstance(span, Mapping) or span.get("version") is None:
            raise NormaValidationError(f"{what}: expected {{version, byte_start, byte_len}}, got {span!r}")
        return {
            "version": _item_ref(span["version"], f"{what}.version"),
            "byte_start": span.get("byte_start"),
            "byte_len": span.get("byte_len"),
        }


class NodesTable(_Table):
    """``nodes``: ``uri``, ``kind``, ``scope``, ``attrs``, ``aliases``."""

    name = "nodes"

    def add(
        self,
        uri: str,
        kind: str,
        scope: str = "",
        *,
        attrs: Optional[Mapping[str, str]] = None,
        aliases: Optional[Sequence[str]] = None,
    ) -> str:
        """Adds a node; returns its URI (nodes are always named by URI)."""
        row: dict[str, Any] = {"uri": uri, "kind": kind, "scope": scope}
        if attrs:
            row["attrs"] = dict(attrs)
        if aliases:
            row["aliases"] = list(aliases)
        self._batch._accept(self.name, row)
        return uri


class VersionsTable(_Table):
    """``versions``. ``valid_from``, ``valid_to``, ``asserted_at``,
    ``lifecycle``, ``tier``, ``flags`` and ``acl`` are folded into ``state``;
    ``void`` is a member of the row."""

    name = "versions"

    def add(
        self,
        node: str,
        text: str = "",
        variant: str = "",
        *,
        ref: Optional[str] = None,
        title: Optional[str] = None,
        attrs: Optional[Mapping[str, str]] = None,
        evidence: Optional[Sequence[Mapping[str, Any]]] = None,
        source: Union[str, Mapping[str, Any], None] = None,
        state: Optional[Mapping[str, Any]] = None,
        valid_from: Optional[str] = _UNSET,
        valid_to: Optional[str] = _UNSET,
        asserted_at: Optional[str] = _UNSET,
        lifecycle: Optional[str] = None,
        tier: Optional[str] = None,
        flags: Optional[Sequence[str]] = None,
        acl: Optional[Mapping[str, Any]] = None,
        void: bool = False,
    ) -> LocalRef:
        """Adds a version and returns its :class:`LocalRef` (``v1``, ``v2``...
        unless ``ref`` is given). ``source`` may be a URI string; the batch's
        producer is filled in.

        ``asserted_at`` is the day the outside authority published the text
        (``None`` or omitted: unknown). ``void=True`` records a repeal,
        annulment or suspension of the version key over the valid interval:
        the text must be empty and the version takes no evidence or passages
        (K15)."""
        if not isinstance(text, str):
            raise NormaValidationError(f"versions.text must be a str, got {type(text).__name__}")
        if not isinstance(void, bool):
            raise NormaValidationError(f"versions.void must be a bool, got {void!r}")
        row: dict[str, Any] = {"ref": ref or self._batch._next_ref(self.name), "node": node, "variant": variant}
        _put(row, "title", title)
        row["text"] = text
        if void:
            row["void"] = True
        if attrs:
            row["attrs"] = dict(attrs)
        if evidence:
            row["evidence"] = [self._span(e, "versions.evidence") for e in evidence]
        _put(row, "source", self._source(source))
        row["state"] = self._state(state, valid_from, valid_to, lifecycle, tier, flags, acl, asserted_at)
        r = self._batch._accept(self.name, row)
        assert r is not None
        return r


class PassagesTable(_Table):
    """``passages``: ``version``, ``seq``, ``byte_start``, ``byte_len``, ``vectors``."""

    name = "passages"

    def add(
        self,
        version: Reference,
        seq: int,
        byte_start: int,
        byte_len: int,
        *,
        vectors: Optional[Mapping[str, Sequence[float]]] = None,
    ) -> None:
        """Adds a passage of an in-batch version; the span is validated
        against the version's text."""
        row: dict[str, Any] = {
            "version": _item_ref(version, "passages.version"),
            "seq": _uint(seq, "passages.seq"),
            "byte_start": byte_start,
            "byte_len": byte_len,
        }
        vec = _vectors(vectors, "passages.vectors")
        if vec:
            row["vectors"] = vec
        self._batch._accept(self.name, row)


class VectorsTable(_Table):
    """``vectors``: a vector for a passage of a version committed earlier, in
    a space where the passage has no vector yet. An existing vector is never
    replaced."""

    name = "vectors"

    def add(self, version: int, seq: int, space: str, vector: Sequence[float]) -> None:
        """Adds a vector for passage ``seq`` of the existing version ``version``."""
        if isinstance(version, bool) or not isinstance(version, int) or version <= 0:
            raise NormaValidationError(f"vectors.version must be a positive version ID, got {version!r}")
        vec = _vectors({space: vector}, "vectors.vector") or {}
        self._batch._accept(
            self.name,
            {"version": version, "seq": _uint(seq, "vectors.seq"), "space": space, "vector": vec[space]},
        )


class EdgesTable(_Table):
    """``edges``. State keywords are folded into ``state`` as for versions,
    plus ``end_asserted_at``."""

    name = "edges"

    def add(
        self,
        kind: str,
        src: str,
        dst: Optional[str] = None,
        *,
        dst_mention: Optional[Reference] = None,
        ref: Optional[str] = None,
        severity: Optional[int] = None,
        evidence: Optional[Mapping[str, Any]] = None,
        target_span: Optional[Mapping[str, Any]] = None,
        attrs: Optional[Mapping[str, str]] = None,
        source: Union[str, Mapping[str, Any], None] = None,
        state: Optional[Mapping[str, Any]] = None,
        valid_from: Optional[str] = _UNSET,
        valid_to: Optional[str] = _UNSET,
        asserted_at: Optional[str] = _UNSET,
        end_asserted_at: Optional[str] = _UNSET,
        lifecycle: Optional[str] = None,
        tier: Optional[str] = None,
        flags: Optional[Sequence[str]] = None,
        acl: Optional[Mapping[str, Any]] = None,
    ) -> LocalRef:
        """Adds an edge to ``dst`` (a URI) or ``dst_mention``; returns its ref.

        ``asserted_at`` is the day the relation was asserted (a pack may
        require it, e.g. on negative edge kinds); ``end_asserted_at`` is the
        day its end became known, for ingesting a historically ended edge in
        one batch (K14: needs a finite ``valid_to`` and is not before
        ``asserted_at``)."""
        if (dst is None) == (dst_mention is None):
            raise NormaValidationError("edges: give exactly one of dst and dst_mention")
        row: dict[str, Any] = {"ref": ref or self._batch._next_ref(self.name), "kind": kind, "src": src}
        _put(row, "dst", dst)
        if dst_mention is not None:
            row["dst_mention"] = _item_ref(dst_mention, "edges.dst_mention")
        if severity is not None:
            if isinstance(severity, bool) or not isinstance(severity, int) or not 0 <= severity <= 255:
                raise NormaValidationError(f"edges.severity must be 0..255, got {severity!r}")
            row["severity"] = severity
        _put(row, "evidence", self._span(evidence, "edges.evidence"))
        _put(row, "target_span", self._span(target_span, "edges.target_span"))
        if attrs:
            row["attrs"] = dict(attrs)
        _put(row, "source", self._source(source))
        row["state"] = self._state(
            state, valid_from, valid_to, lifecycle, tier, flags, acl, asserted_at, end_asserted_at
        )
        _check_edge_end(row["state"], "edges")
        r = self._batch._accept(self.name, row)
        assert r is not None
        return r


class MentionsTable(_Table):
    """``mentions``: a span of a version's text that refers to a node."""

    name = "mentions"

    def add(
        self,
        version: Reference,
        byte_start: int,
        byte_len: int,
        surface: str,
        *,
        ref: Optional[str] = None,
        expected_kind: Optional[str] = None,
        source: Union[str, Mapping[str, Any], None] = None,
        resolution: Optional[Mapping[str, Any]] = None,
    ) -> LocalRef:
        """Adds a mention; the span is validated against in-batch text."""
        row: dict[str, Any] = {
            "ref": ref or self._batch._next_ref(self.name),
            "version": _item_ref(version, "mentions.version"),
            "byte_start": byte_start,
            "byte_len": byte_len,
            "surface": surface,
        }
        _put(row, "expected_kind", expected_kind)
        _put(row, "source", self._source(source))
        if resolution is not None:
            row["resolution"] = dict(resolution)
        r = self._batch._accept(self.name, row)
        assert r is not None
        return r


class StateChangesTable(_Table):
    """``state_changes``: ``target`` (``{type, id}``), ``set``, ``expect_tx``,
    ``correction``."""

    name = "state_changes"

    def add(
        self,
        target: Any,
        set: Optional[Mapping[str, Any]] = None,
        *,
        expect_tx: Optional[int] = None,
        correction: Optional[str] = None,
        valid_from: Optional[str] = _UNSET,
        valid_to: Optional[str] = _UNSET,
        asserted_at: Optional[str] = _UNSET,
        end_asserted_at: Optional[str] = _UNSET,
        lifecycle: Optional[str] = None,
        tier: Optional[str] = None,
        acl: Optional[Mapping[str, Any]] = None,
        flags_set: Optional[Sequence[str]] = None,
        flags_clear: Optional[Sequence[str]] = None,
    ) -> None:
        """Changes the state of an existing version or edge.

        Fields left at :data:`UNSET` keep their value. ``None`` is an explicit
        ``null``: ``valid_from=None``/``valid_to=None`` set the open ends,
        ``asserted_at=None`` clears the assertion day to unknown and
        ``end_asserted_at=None`` (edges only) clears the end's assertion day.

        ``correction`` is a non-empty note stored on the canonical state row.
        K13 requires it to change ``valid_from``, ``valid_to``,
        ``asserted_at`` or ``end_asserted_at`` of an item whose previous
        ``asserted_at`` is known (except closing an open edge once with
        ``valid_to`` and ``end_asserted_at`` together); the change is then
        logged with ``op = correct``."""
        if correction is not None and (not isinstance(correction, str) or not correction):
            raise NormaValidationError(f"state_changes.correction must be a non-empty string, got {correction!r}")
        s: dict[str, Any] = dict(set or {})
        if valid_from is not _UNSET:
            s["valid_from"] = valid_from
        if valid_to is not _UNSET:
            s["valid_to"] = valid_to
        if asserted_at is not _UNSET:
            s["asserted_at"] = _day_or_none(asserted_at, "state_changes.set.asserted_at")
        if end_asserted_at is not _UNSET:
            s["end_asserted_at"] = _day_or_none(end_asserted_at, "state_changes.set.end_asserted_at")
        _put(s, "lifecycle", lifecycle)
        _put(s, "tier", tier)
        if acl is not None:
            s["acl"] = dict(acl)
        if flags_set:
            s["flags_set"] = list(flags_set)
        if flags_clear:
            s["flags_clear"] = list(flags_clear)
        if not s:
            raise NormaValidationError("state_changes: set at least one field")
        row: dict[str, Any] = {"target": _target_ref(target, "state_changes.target", allow_ref=False), "set": s}
        _put(row, "expect_tx", expect_tx)
        _put(row, "correction", correction)
        self._batch._accept(self.name, row)


class ReviewsTable(_Table):
    """``reviews``: ``target`` (``{type, id}`` or ``{type, ref}``), ``verdict``, ``tier``, ``note``."""

    name = "reviews"

    def add(self, target: Any, verdict: str, *, tier: Optional[str] = None, note: Optional[str] = None) -> None:
        """Reviews an item; ``target`` may be a :class:`LocalRef` of this batch."""
        if verdict not in ("approve", "reject"):
            raise NormaValidationError(f"reviews.verdict must be 'approve' or 'reject', got {verdict!r}")
        row: dict[str, Any] = {"target": _target_ref(target, "reviews.target"), "verdict": verdict}
        _put(row, "tier", tier)
        _put(row, "note", note)
        self._batch._accept(self.name, row)


class ResolutionsTable(_Table):
    """``resolutions``: ``mention`` (ID), ``node`` (URI or ``None``), ``confidence``, ``lifecycle``."""

    name = "resolutions"

    def add(
        self,
        mention: int,
        node: Optional[str],
        *,
        confidence: Optional[int] = None,
        lifecycle: Optional[str] = None,
    ) -> None:
        """Resolves an existing mention to ``node`` (``None`` unresolves)."""
        if isinstance(mention, bool) or not isinstance(mention, int):
            raise NormaValidationError(f"resolutions.mention must be a mention ID, got {mention!r}")
        if confidence is not None and (
            isinstance(confidence, bool) or not isinstance(confidence, int) or not 0 <= confidence <= 10_000
        ):
            raise NormaValidationError(f"resolutions.confidence is basis points 0..10000, got {confidence!r}")
        row: dict[str, Any] = {"mention": mention, "node": node}
        _put(row, "confidence", confidence)
        _put(row, "lifecycle", lifecycle)
        self._batch._accept(self.name, row)


class RedirectsTable(_Table):
    """``redirects``: ``node`` (URI), ``to`` (URI or ``None`` to split)."""

    name = "redirects"

    def add(self, node: str, to: Optional[str]) -> None:
        self._batch._accept(self.name, {"node": node, "to": to})


class ErasuresTable(_Table):
    """``erasures``: ``target``, ``reason``, ``immediate``."""

    name = "erasures"

    def add(self, target: Any, reason: str, *, immediate: bool = False) -> None:
        row = {
            "target": _target_ref(target, "erasures.target", allow_ref=False),
            "reason": reason,
            "immediate": bool(immediate),
        }
        self._batch._accept(self.name, row)




class Batch:
    """A batch of records (spec 08 §6). Create it with ``Database.batch``.

    Attributes:
        result: The final :class:`~normadb.models.BatchStatus` once committed
            (``tx`` and ``assigned`` IDs), else ``None``.
        status: The last status received from the server.
        state: Local state: ``new``, ``open``, ``built``, ``committed``,
            ``rejected`` or ``discarded``.
    """

    max_upload_bytes: int = 8 * 1024 * 1024
    """Upper bound on one NDJSON upload request; larger tables are split."""

    def __init__(
        self,
        db: "Database",
        producer: str,
        producer_version: Optional[str] = None,
        note: Optional[str] = None,
        batch_id: Optional[str] = None,
        commit_on_exit: bool = True,
        poll_interval: float = 0.05,
        poll_timeout: float = 60.0,
        import_: bool = False,
    ) -> None:
        if not producer:
            raise NormaValidationError("batch: producer is required")
        self._db = db
        self.producer = producer
        self.producer_version = producer_version
        self.note = note
        self.import_mode = bool(import_)
        self.commit_on_exit = commit_on_exit
        self.poll_interval = poll_interval
        self.poll_timeout = poll_timeout
        self._batch_id = batch_id
        self.state = "open" if batch_id else "new"
        self.result: Optional[BatchStatus] = None
        self.status: Optional[BatchStatus] = None
        self._pending: dict[str, list[dict[str, Any]]] = {t: [] for t in TABLES}
        self._counts: dict[str, int] = {t: 0 for t in TABLES}
        self._refs: dict[str, set[str]] = {t: set() for t in _REF_PREFIX}
        self._seq: dict[str, int] = {t: 0 for t in _REF_PREFIX}
        self._texts: dict[str, bytes] = {}
        self._voids: set[str] = set()

        self.nodes = NodesTable(self)
        self.versions = VersionsTable(self)
        self.passages = PassagesTable(self)
        self.vectors = VectorsTable(self)
        self.edges = EdgesTable(self)
        self.mentions = MentionsTable(self)
        self.state_changes = StateChangesTable(self)
        self.reviews = ReviewsTable(self)
        self.resolutions = ResolutionsTable(self)
        self.redirects = RedirectsTable(self)
        self.erasures = ErasuresTable(self)

    def __repr__(self) -> str:
        return f"<Batch id={self._batch_id!r} state={self.state!r}>"


    @property
    def batch_id(self) -> str:
        """The server-assigned batch ID; opens the batch on first access."""
        return self.open()

    def table(self, name: str) -> _Table:
        """The handle of input table ``name``."""
        if name not in TABLES:
            raise NormaValidationError(f"unknown input table {name!r}; expected one of {TABLES}")
        return cast(_Table, getattr(self, name))

    def open(self) -> str:
        """``POST /batches`` unless already open; returns the batch ID."""
        if self._batch_id is None:
            body: dict[str, Any] = {"producer": self.producer}
            _put(body, "producer_version", self.producer_version)
            _put(body, "note", self.note)
            if self.import_mode:
                body["import"] = True
            resp = self._db._request("POST", "batches", json_body=body)
            bid = resp.data.get("batch_id") if isinstance(resp.data, dict) else None
            if not isinstance(bid, str) or not bid:
                raise NormaError(f"POST /batches returned no batch_id: {resp.data!r}")
            self._batch_id = bid
            self.state = "open"
        return self._batch_id


    def _ensure_mutable(self) -> None:
        if self.state not in ("new", "open"):
            raise NormaError(f"batch {self._batch_id} is {self.state}; no more records can be added")

    def _next_ref(self, table: str) -> str:
        used = self._refs[table]
        while True:
            self._seq[table] += 1
            r = f"{_REF_PREFIX[table]}{self._seq[table]}"
            if r not in used:
                return r

    def _register_ref(self, table: str, ref: Any) -> Optional[LocalRef]:
        if ref is None:
            return None
        if not isinstance(ref, str) or not ref:
            raise NormaValidationError(f"{table}.ref must be a non-empty string, got {ref!r}")
        if ref in self._refs[table]:
            raise NormaValidationError(f"{table}: duplicate ref {ref!r} in this batch")
        return LocalRef(ref, table)

    def _check_span(self, span: Any, what: str) -> None:
        """Validates an input span ``{version, byte_start, byte_len}``."""
        if not isinstance(span, Mapping):
            raise NormaValidationError(f"{what}: expected {{version, byte_start, byte_len}}, got {span!r}")
        self._check_local(span.get("version"), span.get("byte_start"), span.get("byte_len"), what)

    def _check_local(self, version: Any, start: Any, length: Any, what: str) -> None:
        _uint(start, f"{what}.byte_start")
        _uint(length, f"{what}.byte_len")
        ref = version.get("ref") if isinstance(version, Mapping) else None
        if ref is not None and ref in self._texts:
            validate_span(self._texts[ref], start, length, f"{what} of version {ref!r}")

    def _validate(self, table: str, row: dict[str, Any]) -> Optional[LocalRef]:
        """Validates a row and returns the ref it defines, without recording it."""
        if table == "versions":
            local = self._register_ref(table, row.get("ref"))
            text = row.get("text", "")
            if not isinstance(text, str):
                raise NormaValidationError(f"versions.text must be a str, got {type(text).__name__}")
            try:
                text.encode("utf-8")
            except UnicodeEncodeError as e:
                raise NormaValidationError(f"versions.text is not encodable as UTF-8: {e}") from e
            void = row.get("void", False)
            if not isinstance(void, bool):
                raise NormaValidationError(f"versions.void must be a bool, got {void!r}")
            if void and text:
                raise NormaValidationError("versions: a void version has empty text (K15)")
            if void and row.get("evidence"):
                raise NormaValidationError("versions: a void version has no evidence spans (K15)")
            for i, ev in enumerate(row.get("evidence") or []):
                self._check_span(ev, f"versions.evidence[{i}]")
            return local
        if table == "passages":
            v = row.get("version")
            ref = v.get("ref") if isinstance(v, Mapping) else None
            if ref is not None and ref in self._voids:
                raise NormaValidationError(f"passages: version {ref!r} is void and takes no passages (K15)")
            self._check_local(row.get("version"), row.get("byte_start"), row.get("byte_len"), "passages")
            return None
        if table == "mentions":
            local = self._register_ref(table, row.get("ref"))
            self._check_local(row.get("version"), row.get("byte_start"), row.get("byte_len"), "mentions")
            return local
        if table == "edges":
            local = self._register_ref(table, row.get("ref"))
            for key in ("evidence", "target_span"):
                if row.get(key) is not None:
                    self._check_span(row[key], f"edges.{key}")
            return local
        return None

    def _record(self, table: str, row: Mapping[str, Any], local: Optional[LocalRef]) -> None:
        if local is not None:
            self._refs[table].add(local.ref)
            if table == "versions":
                text = row.get("text", "")
                self._texts[local.ref] = text.encode("utf-8") if isinstance(text, str) else b""
                if row.get("void") is True:
                    self._voids.add(local.ref)
        self._counts[table] += 1

    def _accept(self, table: str, row: dict[str, Any]) -> Optional[LocalRef]:
        self._ensure_mutable()
        local = self._validate(table, row)
        self._record(table, row, local)
        self._pending[table].append(row)
        return local

    @property
    def pending_rows(self) -> int:
        """Rows staged locally and not yet uploaded."""
        return sum(len(v) for v in self._pending.values())

    def flush(self) -> None:
        """Uploads every pending row as NDJSON, table by table."""
        if not self.pending_rows:
            return
        self._ensure_mutable()
        self.open()
        for t in TABLES:
            self._flush_table(t)

    def _flush_table(self, table: str) -> None:
        rows = self._pending[table]
        if not rows:
            return
        chunk: list[bytes] = []
        size = 0
        for i, row in enumerate(rows):
            try:
                line = json.dumps(row, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")
            except (TypeError, ValueError) as e:
                raise NormaValidationError(f"{table}[{i}] is not JSON-serialisable: {e}") from e
            if chunk and size + len(line) + 1 > self.max_upload_bytes:
                self._upload(table, b"\n".join(chunk) + b"\n", NDJSON)
                chunk, size = [], 0
            chunk.append(line)
            size += len(line) + 1
        if chunk:
            self._upload(table, b"\n".join(chunk) + b"\n", NDJSON)
        rows.clear()

    def _upload(self, table: str, body: bytes, content_type: str) -> None:
        self._db._request("PUT", "batches", self.open(), "records", table, body=body, content_type=content_type)

    def upload_table(self, table: str, data: Any, *, content_type: Optional[str] = None) -> None:
        """Uploads a whole table in one request.

        ``data`` is a ``pyarrow.Table`` or ``pyarrow.RecordBatch`` (sent as
        Parquet, requires ``pip install 'normadb[arrow]'``), or already
        encoded ``bytes`` with an explicit ``content_type`` (NDJSON, Arrow
        IPC stream or Parquet).

        Rows of a ``versions`` table register their refs and text, and spans
        of ``passages``/``mentions``/``edges``/``versions`` rows are validated
        against in-batch text, exactly as for ``add``.
        """
        if table not in TABLES:
            raise NormaValidationError(f"unknown input table {table!r}; expected one of {TABLES}")
        self._ensure_mutable()
        if isinstance(data, (bytes, bytearray, memoryview)):
            if content_type not in (NDJSON, PARQUET, ARROW_STREAM):
                raise NormaValidationError(
                    f"upload_table: bytes need content_type {NDJSON!r}, {PARQUET!r} or {ARROW_STREAM!r}"
                )
            body = bytes(data)
            ct = content_type
        else:
            try:
                import pyarrow as pa
                import pyarrow.parquet as pq
            except ImportError as e:
                raise ImportError(
                    "Uploading a pyarrow.Table requires pyarrow: pip install 'normadb[arrow]'"
                ) from e
            if isinstance(data, pa.RecordBatch):
                data = pa.Table.from_batches([data])
            if not isinstance(data, pa.Table):
                raise NormaValidationError(
                    f"upload_table expects a pyarrow.Table, a pyarrow.RecordBatch or bytes, got {type(data).__name__}"
                )
            self._validate_arrow(table, data)
            sink = pa.BufferOutputStream()
            pq.write_table(data, sink)
            body = sink.getvalue().to_pybytes()
            ct = PARQUET
        self.open()
        self._flush_table(table)
        self._upload(table, body, ct)

    def _validate_arrow(self, table: str, data: Any) -> None:
        if table not in ("versions", "passages", "mentions", "edges"):
            n = getattr(data, "num_rows", 0)
            self._counts[table] += int(n or 0)
            return
        to_pylist = getattr(data, "to_pylist", None)
        rows: list[dict[str, Any]] = to_pylist() if callable(to_pylist) else []
        saved = ({t: set(r) for t, r in self._refs.items()}, dict(self._texts), dict(self._counts), set(self._voids))
        try:
            for row in rows:
                clean = {k: v for k, v in row.items() if v is not None}
                for key in ("version", "dst_mention"):
                    if isinstance(clean.get(key), Mapping):
                        clean[key] = {k: v for k, v in clean[key].items() if v is not None}
                self._record(table, clean, self._validate(table, clean))
        except BaseException:
            self._refs, self._texts, self._counts, self._voids = saved
            raise

    def _status(self, data: Any, meta: Any = None) -> BatchStatus:
        st = BatchStatus.from_dict(data if isinstance(data, dict) else {}, meta)
        self.status = st
        return st
    def get_status(self) -> BatchStatus:
        """``GET /batches/{id}``."""
        resp = self._db._request("GET", "batches", self.batch_id)
        return self._status(resp.data, resp.meta)
    def _raise_rejected(self, st: BatchStatus) -> None:
        self.state = "rejected"
        err = st.error or {"code": "invariant_violation", "message": f"batch {st.batch_id} was rejected"}
        raw_code = err.get("code")
        code = raw_code if isinstance(raw_code, str) else "invariant_violation"
        raise error_from_response(
            _HTTP_STATUS_BY_REJECTED_BATCH_ERROR_CODE.get(code, 422),
            {"error": err},
            request_id=st.meta.request_id if st.meta else None,
            tx=st.tx,
        )
    def _poll(self, st: BatchStatus, until: tuple[str, ...]) -> BatchStatus:
        deadline = time.monotonic() + self.poll_timeout
        delay = self.poll_interval
        while st.state not in until and st.state != "rejected":
            if time.monotonic() >= deadline:
                raise NormaTimeoutError(
                    f"batch {self._batch_id} still {st.state!r} after {self.poll_timeout}s; "
                    "poll again with get_status() or commit()"
                )
            time.sleep(delay)
            delay = min(delay * 1.5, 1.0)
            st = self.get_status()
        if st.state == "rejected":
            self._raise_rejected(st)
        return st

    def commit(self) -> BatchStatus:
        """Uploads pending rows, commits and waits until the batch is
        ``committed`` (returning :attr:`result`) or ``rejected`` (raising the
        typed :class:`~normadb.errors.NormaApiError` with every violation).

        Committing a committed batch returns its result again.
        """
        if self.state == "committed" and self.result is not None:
            return self.result
        if self.state in ("discarded", "rejected"):
            raise NormaError(f"batch {self._batch_id} is {self.state}")
        if self.state in ("new", "open"):
            self.flush()
        resp = self._db._request("POST", "batches", self.batch_id, "commit")
        st = self._status(resp.data, resp.meta)
        if not st.state:
            st = self.get_status()
        st = self._poll(st, ("committed",))
        self.state = "committed"
        self.result = st
        return st

    def build(self) -> BatchStatus:
        """Uploads pending rows and builds the batch without committing it,
        so queries can name it as ``overlay=b.batch_id`` (spec 08 §7)."""
        if self.state not in ("new", "open", "built"):
            raise NormaError(f"batch {self._batch_id} is {self.state}")
        self.flush()
        resp = self._db._request("POST", "batches", self.batch_id, "build")
        st = self._status(resp.data, resp.meta)
        if st.state in ("queued", "building") or not st.state:
            st = self._poll(st if st.state else self.get_status(), ("open", "built", "committed"))
        elif st.state == "rejected":
            self._raise_rejected(st)
        self.state = "built"
        return st

    def discard(self) -> None:
        """``DELETE /batches/{id}``: discards an uncommitted batch."""
        if self._batch_id is not None and self.state not in ("committed", "discarded"):
            self._db._request("DELETE", "batches", self._batch_id)
        for rows in self._pending.values():
            rows.clear()
        self.state = "discarded"


    def __enter__(self) -> "Batch":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        if exc_type is not None:
            if self.state in ("new", "open", "built"):
                try:
                    self.discard()
                except NormaError:
                    pass
            return None
        if self.commit_on_exit and self.state in ("new", "open"):
            self.commit()
        return None
