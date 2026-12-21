"""The read context and the pure builders of every read request body."""

from __future__ import annotations

import math
from dataclasses import dataclass, replace
from typing import Any, Mapping, Optional, Sequence, Union

from ._values import UNSET, day_or_none, str_list, uint
from .errors import invalid
from .pack import AuditRecord, EvidencePack

__all__ = ["ReadContext", "Lifecycle", "AttrKeys", "query_body", "lookup_body", "text_body", "traverse_body",
           "scan_body", "replay_body"]

Lifecycle = Union[str, Sequence[str]]
AttrKeys = Union[bool, str, Sequence[str]]
"""``include_attrs``: ``True`` for every attribute, ``False`` for none, or
attribute keys (at most 100) for just those."""

_FILTER_KEYS = ("scope", "kinds", "variants", "facets", "nodes", "exclude_flags")
_ENDPOINT_KEYS = ("src_uri", "src_uris", "src_uri_prefix", "dst_uri", "dst_uris", "dst_uri_prefix")
_SCAN_FILTER_KEYS = _FILTER_KEYS + _ENDPOINT_KEYS
MAX_SCAN_ENDPOINT_URIS = 100
MAX_INCLUDE_ATTR_KEYS = 100
_VALID_FROM_KEYS = ("gte", "gt", "lte", "lt")
DEFAULT_SPACE = "default"


@dataclass(frozen=True)
class ReadContext:
    """The read context of a view: ``None`` means the server default (head
    commit, today, unbounded cutoff, the pack's lifecycle and tier)."""

    tx: Optional[int] = None
    as_of: Optional[str] = None
    assertion_cutoff: Optional[str] = None
    lifecycle: Optional[tuple[str, ...]] = None
    min_tier: Optional[str] = None
    labels: Optional[tuple[str, ...]] = None
    overlay: Optional[str] = None

    def merge(
        self,
        *,
        tx: Any = UNSET,
        as_of: Any = UNSET,
        assertion_cutoff: Any = UNSET,
        lifecycle: Any = UNSET,
        min_tier: Any = UNSET,
        labels: Any = UNSET,
        overlay: Any = UNSET,
    ) -> "ReadContext":
        """A copy with every argument other than ``UNSET`` replaced; ``None``
        widens that member back to the server default."""
        ch: dict[str, Any] = {}
        if tx is not UNSET:
            ch["tx"] = None if tx is None else uint(tx, "tx", 2**64 - 1)
        if as_of is not UNSET:
            ch["as_of"] = day_or_none(as_of, "as_of")
        if assertion_cutoff is not UNSET:
            ch["assertion_cutoff"] = day_or_none(assertion_cutoff, "assertion_cutoff")
        if lifecycle is not UNSET:
            ch["lifecycle"] = None if lifecycle is None else tuple(str_list(lifecycle, "lifecycle"))
        if min_tier is not UNSET:
            ch["min_tier"] = min_tier
        if labels is not UNSET:
            ch["labels"] = None if labels is None else tuple(str_list(labels, "labels"))
        if overlay is not UNSET:
            ch["overlay"] = overlay
        return replace(self, **ch) if ch else self

    def body(self) -> dict[str, Any]:
        """The read-context members of a request body."""
        out: dict[str, Any] = {}
        for key in ("tx", "as_of", "assertion_cutoff", "min_tier", "overlay"):
            v = getattr(self, key)
            if v is not None:
                out[key] = v
        for key in ("lifecycle", "labels"):
            v = getattr(self, key)
            if v is not None:
                out[key] = list(v)
        return out


def _projection(body: dict[str, Any], **flags: AttrKeys) -> dict[str, Any]:
    for key, on in flags.items():
        if key == "include_attrs" and not isinstance(on, bool):
            keys = str_list(on, key)
            if len(keys) > MAX_INCLUDE_ATTR_KEYS:
                raise invalid(f"{key} takes at most {MAX_INCLUDE_ATTR_KEYS} keys", param=key)
            body[key] = keys
        elif on:
            body[key] = True
    return body


def _floats(v: Any, param: str) -> list[float]:
    seq = v.tolist() if hasattr(v, "tolist") else v
    try:
        out = [float(x) for x in seq]
    except (TypeError, ValueError) as e:
        raise invalid(f"{param} must be a sequence of numbers", param=param) from e
    if not out or not all(math.isfinite(x) for x in out):
        raise invalid(f"{param} must be non-empty and finite", param=param)
    return out


def _merge(target: dict[str, Any], key: str, value: Any, param: str) -> None:
    if value is None:
        return
    if key in target and target[key] != value:
        raise invalid(f"{param} is given twice with different values", param=param)
    target[key] = value


def _filter(f: Optional[Mapping[str, Any]], keys: Sequence[str], param: str) -> dict[str, Any]:
    if f is None:
        return {}
    unknown = sorted(set(f) - set(keys))
    if unknown:
        raise invalid(f"{param}: unknown members {unknown}; expected {list(keys)}", param=param)
    out: dict[str, Any] = {}
    for k, v in f.items():
        if k == "facets":
            out[k] = {fk: str_list(fv, f"{param}.facets.{fk}") for fk, fv in dict(v).items()}
        elif k in ("src_uri", "dst_uri"):
            out[k] = v
        elif k in ("src_uris", "dst_uris"):
            out[k] = str_list(v, f"{param}.{k}")
            if len(out[k]) > MAX_SCAN_ENDPOINT_URIS:
                raise invalid(f"{param}.{k} takes at most {MAX_SCAN_ENDPOINT_URIS} URIs", param=f"{param}.{k}")
            if k[:-1] in f:
                raise invalid(f"{param}: give {k[:-1]} or {k}, not both", param=f"{param}.{k}")
        elif k in ("src_uri_prefix", "dst_uri_prefix"):
            if not isinstance(v, str) or not v:
                raise invalid(f"{param}.{k} must be a non-empty string", param=f"{param}.{k}")
            end = k[:3]
            if f"{end}_uri" in f or f"{end}_uris" in f:
                raise invalid(f"{param}: give one of {end}_uri, {end}_uris and {k}", param=f"{param}.{k}")
            out[k] = v
        else:
            out[k] = str_list(v, f"{param}.{k}")
    return out


def query_body(
    ctx: ReadContext,
    text: Optional[str],
    *,
    phrase: Optional[str] = None,
    vector: Any = None,
    vectors: Optional[Mapping[str, Any]] = None,
    scope: Optional[Union[str, Sequence[str]]] = None,
    filter: Optional[Mapping[str, Any]] = None,
    top_k: Optional[int] = None,
    max_tokens: Optional[int] = None,
    max_bytes: Optional[int] = None,
    lang: Optional[str] = None,
    retrieval: Optional[Mapping[str, Any]] = None,
    closure: Any = UNSET,
    budget: Optional[Mapping[str, Any]] = None,
    explain: bool = False,
    **projection: AttrKeys,
) -> dict[str, Any]:
    """The ``POST /query`` body. Flat shorthands merge into the nested knobs:
    ``vector`` is space ``default`` of ``vectors``, ``scope`` is
    ``filter.scope``, ``top_k`` is ``retrieval.top_k`` and
    ``max_tokens``/``max_bytes`` are ``budget`` members. ``phrase`` is
    ``query.phrase``, exclusive with ``text``."""
    q: dict[str, Any] = {}
    if text is not None:
        q["text"] = text
    if phrase is not None:
        if text and phrase:
            raise invalid("give text or phrase, not both", param="query.phrase")
        q["phrase"] = phrase
    if lang is not None:
        q["lang"] = lang
    vs = {s: _floats(v, f"vectors[{s!r}]") for s, v in (vectors or {}).items()}
    if vector is not None:
        _merge(vs, DEFAULT_SPACE, _floats(vector, "vector"), "vector")
    if vs:
        q["vectors"] = vs
    if not q.get("text") and not q.get("phrase") and not vs:
        raise invalid("a query needs text, a phrase or a vector", param="query.text")
    body = ctx.body()
    body["query"] = q
    f = _filter(filter, _FILTER_KEYS, "filter")
    if scope is not None:
        _merge(f, "scope", str_list(scope, "scope"), "scope")
    if f:
        body["filter"] = f
    r = dict(retrieval or {})
    if top_k is not None:
        _merge(r, "top_k", uint(top_k, "retrieval.top_k", 100), "top_k")
    if "top_k" in r and not 1 <= uint(r["top_k"], "retrieval.top_k") <= 100:
        raise invalid(f"retrieval.top_k must be 1 to 100, got {r['top_k']!r}", param="retrieval.top_k")
    if r:
        body["retrieval"] = r
    if closure is None:
        body["closure"] = None
    elif isinstance(closure, str):
        body["closure"] = {"profile": closure}
    elif isinstance(closure, Mapping):
        body["closure"] = dict(closure)
    b = dict(budget or {})
    _merge(b, "max_tokens", max_tokens, "max_tokens")
    _merge(b, "max_bytes", max_bytes, "max_bytes")
    if b:
        body["budget"] = b
    if explain:
        body["explain"] = True
    return _projection(body, **projection)


def lookup_body(
    ctx: ReadContext,
    uris: Sequence[str],
    *,
    node_ids: Optional[Sequence[int]] = None,
    variants: Optional[Sequence[str]] = None,
    history: bool = False,
    include_text: bool = False,
    **projection: AttrKeys,
) -> dict[str, Any]:
    """The ``POST /lookup`` body."""
    if isinstance(uris, str):
        raise invalid("lookup takes a list of URIs; use get(uri) for one", param="uris")
    if not uris and not node_ids:
        raise invalid("a lookup needs at least one URI or node ID", param="uris")
    body = ctx.body()
    if uris:
        body["uris"] = list(uris)
    if node_ids:
        body["node_ids"] = [uint(n, "node_ids", 2**64 - 1) for n in node_ids]
    if variants:
        body["variants"] = str_list(variants, "variants")
    body["history"] = bool(history)
    body["include_text"] = bool(include_text)
    return _projection(body, **projection)


SpanArg = Union[tuple[int, int], Mapping[str, int], Sequence[Union[tuple[int, int], Mapping[str, int]]]]


def _local_span(s: Any, param: str) -> tuple[int, int]:
    if isinstance(s, Mapping):
        s = (s.get("byte_start"), s.get("byte_len"))
    if hasattr(s, "byte_start") and hasattr(s, "byte_len"):
        s = (s.byte_start, s.byte_len)
    if not isinstance(s, tuple) or len(s) != 2:
        raise invalid(f"{param} must be (byte_start, byte_len), got {s!r}", param=param)
    return uint(s[0], f"{param}.byte_start"), uint(s[1], f"{param}.byte_len")


def text_body(ctx: ReadContext, version_id: int, span: Any) -> dict[str, Any]:
    """The ``POST /text`` body: one span ``(byte_start, byte_len)`` or a list
    of spans of version ``version_id``."""
    vid = uint(version_id, "version_id", 2**64 - 1)
    many = isinstance(span, list)
    spans = [_local_span(s, f"span[{i}]") for i, s in enumerate(span)] if many else [_local_span(span, "span")]
    body = ctx.body()
    body["spans"] = [{"version_id": vid, "byte_start": s, "byte_len": n} for s, n in spans]
    return body


def traverse_body(
    ctx: ReadContext,
    uri: str,
    *,
    direction: str,
    kinds: Optional[Sequence[str]],
    limit: int,
    cursor: Optional[str],
    include_attrs: AttrKeys,
    include_source: bool = False,
    max_bytes: Optional[int] = None,
    **projection: bool,
) -> dict[str, Any]:
    """The ``POST /traverse`` body; ``kinds`` is wire ``edge_kinds`` and
    ``max_bytes`` is ``budget.max_bytes``."""
    if direction not in ("in", "out"):
        raise invalid(f"direction must be 'in' or 'out', got {direction!r}", param="direction")
    if not 1 <= uint(limit, "limit") <= 1000:
        raise invalid(f"limit must be 1 to 1000, got {limit!r}", param="limit")
    body = ctx.body()
    body.update(node=uri, direction=direction, edge_kinds=str_list(kinds or [], "kinds"), limit=limit)
    if cursor is not None:
        body["cursor"] = cursor
    if max_bytes is not None:
        if uint(max_bytes, "budget.max_bytes") < 1:
            raise invalid("budget.max_bytes must be at least 1", param="budget.max_bytes")
        body["budget"] = {"max_bytes": max_bytes}
    return _projection(body, include_attrs=include_attrs, include_source=include_source, **projection)


def _days(v: Optional[Mapping[str, Any]], keys: Sequence[str], param: str) -> Optional[dict[str, str]]:
    if v is None:
        return None
    unknown = sorted(set(v) - set(keys))
    if unknown:
        raise invalid(f"{param}: unknown members {unknown}", param=param)
    out: dict[str, str] = {}
    for k in keys:
        d = day_or_none(v.get(k), f"{param}.{k}")
        if d is not None:
            out[k] = d
    return out


def scan_body(
    ctx: ReadContext,
    *,
    target: str = "versions",
    mode: str = "in_force",
    window: Optional[Mapping[str, Any]] = None,
    valid_from: Optional[Mapping[str, Any]] = None,
    include_superseded: bool = False,
    order: str = "valid_from_asc",
    filter: Optional[Mapping[str, Any]] = None,
    limit: int = 100,
    cursor: Optional[str] = None,
    count: bool = False,
    text_max_bytes: Optional[int] = None,
    max_bytes: Optional[int] = None,
    **projection: AttrKeys,
) -> dict[str, Any]:
    """The ``POST /scan`` body of the first page. Each end of an edge scan
    filters on one of ``src_uri``/``dst_uri``, a list ``src_uris``/
    ``dst_uris`` of at most 100 URIs, or a URI prefix ``src_uri_prefix``/
    ``dst_uri_prefix``."""
    if target not in ("versions", "edges", "mentions"):
        raise invalid(f"target must be 'versions', 'edges' or 'mentions', got {target!r}", param="target")
    if mode not in ("in_force", "timeline"):
        raise invalid(f"mode must be 'in_force' or 'timeline', got {mode!r}", param="mode")
    if order not in ("valid_from_asc", "valid_from_desc"):
        raise invalid(f"order must be 'valid_from_asc' or 'valid_from_desc', got {order!r}", param="order")
    if mode == "in_force" and (include_superseded or window is not None):
        raise invalid("window and include_superseded need mode 'timeline'", param="mode")
    if target != "versions" and (include_superseded or text_max_bytes is not None or order != "valid_from_asc"
                                 or projection.get("include_facets")):
        raise invalid("include_superseded, text_max_bytes, order and include_facets apply to versions only",
                      param="target")
    if target == "mentions" and (mode != "in_force" or valid_from is not None or any(projection.values())):
        raise invalid("target 'mentions' takes mode 'in_force', no valid_from and no include_*", param="target")
    if not 1 <= uint(limit, "page.limit") <= 1000:
        raise invalid(f"page.limit must be 1 to 1000, got {limit!r}", param="page.limit")
    page: dict[str, Any] = {"limit": limit}
    if cursor is not None:
        page["cursor"] = cursor
    body = ctx.body()
    if target != "versions":
        body["target"] = target
    body.update(mode=mode, order=order, page=page)
    w = _days(window, ("from", "to"), "window")
    if w is not None:
        if "from" in w and "to" in w and w["from"] >= w["to"]:
            raise invalid("window.from must be before window.to", param="window")
        body["window"] = w
    vf = _days(valid_from, _VALID_FROM_KEYS, "valid_from")
    if vf is not None:
        if ("gte" in vf and "gt" in vf) or ("lte" in vf and "lt" in vf):
            raise invalid("valid_from takes one lower and one upper bound", param="valid_from")
        body["valid_from"] = vf
    if include_superseded:
        body["include_superseded"] = True
    f = _filter(filter, _SCAN_FILTER_KEYS, "filter")
    if target != "edges" and (set(_ENDPOINT_KEYS) & set(f)):
        raise invalid("filter.src_uri(s), filter.dst_uri(s) and their _prefix forms need target 'edges'",
                      param="filter")
    if filter is not None:
        body["filter"] = f
    if count:
        body["count"] = True
    if text_max_bytes is not None:
        if not 1 <= uint(text_max_bytes, "text.max_bytes_per_row") <= 65536:
            raise invalid("text.max_bytes_per_row must be 1 to 65536", param="text.max_bytes_per_row")
        body["text"] = {"max_bytes_per_row": text_max_bytes}
    if max_bytes is not None:
        if uint(max_bytes, "budget.max_bytes") < 1:
            raise invalid("budget.max_bytes must be at least 1", param="budget.max_bytes")
        body["budget"] = {"max_bytes": max_bytes}
    return _projection(body, **projection)


def replay_body(record: Union[AuditRecord, EvidencePack], labels: Optional[Sequence[str]]) -> dict[str, Any]:
    """The ``POST /replay`` body of a stored audit record (or a pack)."""
    if isinstance(record, EvidencePack):
        record = record.audit_record()
    if not isinstance(record, AuditRecord):
        raise invalid("replay takes an AuditRecord (pack.audit_record()) or an EvidencePack", param="record")
    if not record.token:
        raise invalid("the audit record has no replay token", param="token")
    body: dict[str, Any] = {"request": record.request, "token": record.token}
    if labels is not None:
        body["labels"] = str_list(labels, "labels")
    if record.result_sha256:
        body["expect_result_sha256"] = record.result_sha256
    return body
