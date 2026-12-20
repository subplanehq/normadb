"""Read request builders shared by the database client."""

from __future__ import annotations

from typing import Any, Mapping, Optional, Sequence, Union

from .batch import Batch, _day_or_none, _vectors
from .errors import NormaValidationError

Lifecycle = Union[str, Sequence[str]]

_FILTER_KEYS = ("scope", "kinds", "variants", "facets", "nodes", "exclude_flags")
_ENDPOINT_KEYS = ("src_uri", "src_uris", "dst_uri", "dst_uris")
_SCAN_FILTER_KEYS = _FILTER_KEYS + _ENDPOINT_KEYS
MAX_SCAN_ENDPOINT_URIS = 100
_SCAN_MODES = ("in_force", "timeline")
_SCAN_ORDERS = ("valid_from_asc", "valid_from_desc")
_SCAN_TARGETS = ("versions", "edges", "mentions")
_VALID_FROM_KEYS = ("gte", "gt", "lte", "lt")


def _lifecycle(v: Optional[Lifecycle]) -> Optional[list[str]]:
    if v is None:
        return None
    return [v] if isinstance(v, str) else list(v)


def _read_context(
    *,
    tx: Optional[int],
    as_of: Optional[str],
    lifecycle: Optional[Lifecycle],
    min_tier: Optional[str],
    labels: Optional[Sequence[str]],
    overlay: Optional[Union[str, Batch]],
    assertion_cutoff: Optional[str] = None,
) -> dict[str, Any]:
    """The read-context members shared by every read request (spec 06 §1).

    ``assertion_cutoff`` is omitted when ``None`` (unbounded); the server
    treats absent and ``null`` identically, including in ``request_sha256``.
    """
    out: dict[str, Any] = {}
    if tx is not None:
        out["tx"] = tx
    if as_of is not None:
        out["as_of"] = str(as_of)
    cutoff = _day_or_none(assertion_cutoff, "assertion_cutoff")
    if cutoff is not None:
        out["assertion_cutoff"] = cutoff
    lc = _lifecycle(lifecycle)
    if lc is not None:
        out["lifecycle"] = lc
    if min_tier is not None:
        out["min_tier"] = min_tier
    if labels is not None:
        out["labels"] = list(labels)
    if overlay is not None:
        out["overlay"] = overlay.batch_id if isinstance(overlay, Batch) else overlay
    return out


def _put_projection(
    body: dict[str, Any],
    *,
    include_attrs: bool,
    include_facets: bool,
    include_reviews: bool,
    include_created_by: bool,
    include_created_tx: bool,
) -> None:
    if include_attrs:
        body["include_attrs"] = True
    if include_facets:
        body["include_facets"] = True
    if include_reviews:
        body["include_reviews"] = True
    if include_created_by:
        body["include_created_by"] = True
    if include_created_tx:
        body["include_created_tx"] = True


def _bounded_int(name: str, v: Any, lo: int, hi: int) -> int:
    if isinstance(v, bool) or not isinstance(v, int) or not lo <= v <= hi:
        raise NormaValidationError(f"scan: {name} must be {lo}..{hi}, got {v!r}")
    return v


def _scan_request(
    *,
    target: str = "versions",
    mode: str,
    window: Optional[Mapping[str, Optional[str]]],
    valid_from: Optional[Mapping[str, str]],
    include_superseded: bool,
    order: str,
    filter: Optional[Mapping[str, Any]],
    limit: int,
    cursor: Optional[str],
    count: bool,
    text_max_bytes: Optional[int],
    max_bytes: Optional[int],
    include_attrs: bool = False,
    include_facets: bool = False,
    include_reviews: bool = False,
    include_created_by: bool = False,
    include_created_tx: bool = False,
) -> dict[str, Any]:
    if mode not in _SCAN_MODES:
        raise NormaValidationError(f"scan: mode must be 'in_force' or 'timeline', got {mode!r}")
    if order not in _SCAN_ORDERS:
        raise NormaValidationError(f"scan: order must be 'valid_from_asc' or 'valid_from_desc', got {order!r}")
    if mode == "in_force" and (include_superseded or window is not None):
        raise NormaValidationError("scan: window and include_superseded need mode 'timeline'")
    if target not in _SCAN_TARGETS:
        raise NormaValidationError(f"scan: target must be 'versions', 'edges' or 'mentions', got {target!r}")
    if target != "versions":
        if include_superseded or text_max_bytes is not None or order != "valid_from_asc":
            raise NormaValidationError("scan: include_superseded, text and order apply to target 'versions' only")
        if target == "mentions" and (mode != "in_force" or valid_from is not None):
            raise NormaValidationError("scan: target 'mentions' takes mode 'in_force' and no valid_from")
        if include_attrs or include_facets or include_reviews or include_created_by or include_created_tx:
            raise NormaValidationError(
                "scan: include_attrs, include_facets, include_reviews, include_created_by and include_created_tx apply to target 'versions' only"
            )
    page: dict[str, Any] = {"limit": _bounded_int("limit", limit, 1, 1000)}
    if cursor is not None:
        page["cursor"] = cursor
    body: dict[str, Any] = {}
    if target != "versions":
        body["target"] = target
    body.update(mode=mode, order=order, page=page)
    if window is not None:
        unknown = set(window) - {"from", "to"}
        if unknown:
            raise NormaValidationError(f"scan: unknown window members {sorted(unknown)}")
        w: dict[str, str] = {}
        for k in ("from", "to"):
            d = _day_or_none(window.get(k), f"window.{k}")
            if d is not None:
                w[k] = d
        if "from" in w and "to" in w and w["from"] >= w["to"]:
            raise NormaValidationError("scan: window.from must be before window.to")
        body["window"] = w
    if valid_from is not None:
        unknown = set(valid_from) - set(_VALID_FROM_KEYS)
        if unknown:
            raise NormaValidationError(f"scan: unknown valid_from members {sorted(unknown)}")
        if "gte" in valid_from and "gt" in valid_from:
            raise NormaValidationError("scan: valid_from takes gte or gt, not both")
        if "lte" in valid_from and "lt" in valid_from:
            raise NormaValidationError("scan: valid_from takes lte or lt, not both")
        vf: dict[str, str] = {}
        for k in _VALID_FROM_KEYS:
            d = _day_or_none(valid_from.get(k), f"valid_from.{k}")
            if d is not None:
                vf[k] = d
        body["valid_from"] = vf
    if include_superseded:
        body["include_superseded"] = True
    if filter is not None:
        unknown = set(filter) - set(_SCAN_FILTER_KEYS)
        if unknown:
            raise NormaValidationError(f"scan: unknown filter members {sorted(unknown)}")
        if target != "edges" and (set(_ENDPOINT_KEYS) & set(filter)):
            raise NormaValidationError("scan: filter.src_uri(s) and filter.dst_uri(s) require target 'edges'")
        f = dict(filter)
        for end in ("src", "dst"):
            many = f.get(f"{end}_uris")
            if many is None:
                continue
            if f"{end}_uri" in f:
                raise NormaValidationError(f"scan: give filter.{end}_uri or filter.{end}_uris, not both")
            uris = [many] if isinstance(many, str) else list(many)
            if len(uris) > MAX_SCAN_ENDPOINT_URIS:
                raise NormaValidationError(f"scan: filter.{end}_uris takes at most {MAX_SCAN_ENDPOINT_URIS} URIs")
            f[f"{end}_uris"] = uris
        body["filter"] = f
    if count:
        body["count"] = True
    if text_max_bytes is not None:
        body["text"] = {"max_bytes_per_row": _bounded_int("text_max_bytes", text_max_bytes, 1, 65536)}
    if max_bytes is not None:
        body["budget"] = {"max_bytes": _bounded_int("max_bytes", max_bytes, 1, 2**32 - 1)}
    _put_projection(
        body,
        include_attrs=include_attrs,
        include_facets=include_facets,
        include_reviews=include_reviews,
        include_created_by=include_created_by,
        include_created_tx=include_created_tx,
    )
    return body


def build_query_request(
    text: Optional[str] = None,
    vectors: Optional[Mapping[str, Sequence[float]]] = None,
    *,
    lang: Optional[str] = None,
    as_of: Optional[str] = None,
    assertion_cutoff: Optional[str] = None,
    tx: Optional[int] = None,
    lifecycle: Optional[Lifecycle] = None,
    min_tier: Optional[str] = None,
    labels: Optional[Sequence[str]] = None,
    overlay: Optional[Union[str, Batch]] = None,
    filter: Optional[Mapping[str, Any]] = None,
    top_k: int = 10,
    candidates: int = 200,
    vector_mode: str = "auto",
    nprobe: Optional[int] = None,
    passages_per_version: int = 3,
    collapse_variants: bool = True,
    closure: Optional[str] = "default",
    max_bytes: Optional[int] = None,
    max_tokens: Optional[int] = None,
    bytes_per_token_milli: Optional[int] = None,
    explain: bool = False,
    include_attrs: bool = False,
    include_facets: bool = False,
    include_reviews: bool = False,
    include_created_by: bool = False,
    include_created_tx: bool = False,
) -> dict[str, Any]:
    """Builds the JSON body of a query request (spec 06 §2).

    ``closure="default"`` omits the member, so the pack's ``default``
    profile applies if it has one; ``closure=None`` sends ``null`` (no
    closure); any other string names a profile.

    ``assertion_cutoff`` (ISO date) reads only rows asserted on or before
    that day and not superseded on ``as_of`` by a version asserted on or
    before it; ``None`` (the default) is unbounded.
    """
    if text is None and not vectors:
        raise NormaValidationError("query: give text, vectors or both")
    if isinstance(top_k, bool) or not isinstance(top_k, int) or not 1 <= top_k <= 100:
        raise NormaValidationError(f"query: top_k must be 1..100, got {top_k!r}")
    if isinstance(candidates, bool) or not isinstance(candidates, int) or not top_k <= candidates <= 2000:
        raise NormaValidationError(f"query: candidates must be top_k..2000, got {candidates!r}")
    if vector_mode not in ("auto", "exact"):
        raise NormaValidationError(f"query: vector_mode must be 'auto' or 'exact', got {vector_mode!r}")

    req = _read_context(
        tx=tx,
        as_of=as_of,
        lifecycle=lifecycle,
        min_tier=min_tier,
        labels=labels,
        overlay=overlay,
        assertion_cutoff=assertion_cutoff,
    )

    q: dict[str, Any] = {}
    if text is not None:
        q["text"] = text
    if lang is not None:
        q["lang"] = lang
    if vectors:
        q["vectors"] = _vectors(vectors, "query.vectors")
    req["query"] = q

    if filter:
        unknown = set(filter) - set(_FILTER_KEYS)
        if unknown:
            raise NormaValidationError(f"query: unknown filter keys {sorted(unknown)}; expected {_FILTER_KEYS}")
        f: dict[str, Any] = {}
        for k, v in filter.items():
            if k == "facets":
                f[k] = {fk: [fv] if isinstance(fv, str) else list(fv) for fk, fv in dict(v).items()}
            else:
                f[k] = [v] if isinstance(v, str) else list(v)
        req["filter"] = f

    retrieval: dict[str, Any] = {
        "top_k": top_k,
        "candidates": candidates,
        "vector_mode": vector_mode,
        "passages_per_version": passages_per_version,
        "collapse_variants": collapse_variants,
    }
    if nprobe is not None:
        retrieval["nprobe"] = nprobe
    req["retrieval"] = retrieval

    if closure is None:
        req["closure"] = None
    elif closure != "default":
        req["closure"] = {"profile": closure}

    budget: dict[str, Any] = {}
    if max_bytes is not None:
        budget["max_bytes"] = max_bytes
    if max_tokens is not None:
        budget["max_tokens"] = max_tokens
    if bytes_per_token_milli is not None:
        budget["bytes_per_token_milli"] = bytes_per_token_milli
    if budget:
        req["budget"] = budget
    if explain:
        req["explain"] = True
    _put_projection(
        req,
        include_attrs=include_attrs,
        include_facets=include_facets,
        include_reviews=include_reviews,
        include_created_by=include_created_by,
        include_created_tx=include_created_tx,
    )
    return req
