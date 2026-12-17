"""A handle on one database: reads, writes and admin (spec 08 §4–§7)."""

from __future__ import annotations

import uuid
from typing import TYPE_CHECKING, Any, Iterator, Mapping, Optional, Sequence, Union

from .batch import UNSET, Batch, _day_or_none, _target_ref, _vectors
from .client import IDEMPOTENCY_HEADER, validate_idempotency_key
from .errors import NormaValidationError
from .vectors import encode_request_vectors
from .models import (
    AuditRecord,
    ChangesResult,
    CommitResult,
    Draft,
    DraftCreated,
    DraftDeleted,
    DraftPreview,
    DraftSummary,
    EvidencePack,
    MutationOutcome,
    SyncOutcome,
    HeadInfo,
    LookupResult,
    Pin,
    ReplayResult,
    ReviewsOutcome,
    ScanEdgeRow,
    ScanMentionRow,
    ScanResult,
    ScanRow,
    TextResult,
    TraverseResult,
    VerifyReport,
    Span,
)
from .pin import PinContext

if TYPE_CHECKING:
    from .client import Client, Response

__all__ = ["Database", "build_query_request"]

Lifecycle = Union[str, Sequence[str]]

_FILTER_KEYS = ("scope", "kinds", "variants", "facets", "nodes", "exclude_flags")
_SCAN_FILTER_KEYS = _FILTER_KEYS + ("src_uri", "dst_uri")

_ERASE_ONLY_TYPES = ("node", "node_attrs")

_MUTATE_ROWS = (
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

def _erase_target(v: Any, what: str) -> dict[str, Any]:
    t: Optional[dict[str, Any]] = None
    if isinstance(v, tuple) and len(v) == 2 and v[0] in _ERASE_ONLY_TYPES:
        t = {"type": v[0], "id": v[1]}
    elif isinstance(v, Mapping) and v.get("type") in _ERASE_ONLY_TYPES:
        t = {k: x for k, x in v.items() if x is not None}
    if t is None:
        return _target_ref(v, what, allow_ref=False)
    tid = t.get("id")
    if set(t) != {"type", "id"} or isinstance(tid, bool) or not isinstance(tid, int) or tid < 0:
        raise NormaValidationError(f'{what}: expected {{"type": {t.get("type")!r}, "id": <node id>}}, got {v!r}')
    return t

def _key_headers(body: Optional[Mapping[str, Any]], key: Optional[str], what: str) -> Optional[dict[str, str]]:
    in_body = body.get("idempotency_key") if body is not None else None
    if key is not None and in_body is not None and key != in_body:
        raise NormaValidationError(f"{what}: idempotency_key differs from the body's idempotency_key")
    chosen = key if key is not None else in_body
    if chosen is None:
        return None
    return {IDEMPOTENCY_HEADER: validate_idempotency_key(chosen)}

def _compact(d: Mapping[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in d.items() if v is not None}

def _payload(v: Mapping[str, Any], what: str) -> dict[str, Any]:
    if not isinstance(v, Mapping):
        raise NormaValidationError(f"{what}: expected a mapping, got {type(v).__name__}")
    return dict(v)

def _write_payload(v: Mapping[str, Any], what: str) -> dict[str, Any]:
    return encode_request_vectors(_payload(v, what))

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


_SCAN_MODES = ("in_force", "timeline")
_SCAN_ORDERS = ("valid_from_asc", "valid_from_desc")
_SCAN_TARGETS = ("versions", "edges", "mentions")
_VALID_FROM_KEYS = ("gte", "gt", "lte", "lt")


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
        if target != "edges" and ({"src_uri", "dst_uri"} & set(filter)):
            raise NormaValidationError("scan: filter.src_uri and filter.dst_uri require target 'edges'")
        body["filter"] = dict(filter)
    if count:
        body["count"] = True
    if text_max_bytes is not None:
        body["text"] = {"max_bytes_per_row": _bounded_int("text_max_bytes", text_max_bytes, 1, 65536)}
    if max_bytes is not None:
        body["budget"] = {"max_bytes": _bounded_int("max_bytes", max_bytes, 1, 2**32 - 1)}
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
    return req


def _split_pack(data: Any) -> tuple[dict[str, Any], Optional[dict[str, Any]], Optional[bool]]:
    """Accepts a bare EvidencePack or ``{"pack": ..., "explain"|"match": ...}``."""
    if not isinstance(data, dict):
        return {}, None, None
    if "pack" in data and isinstance(data["pack"], dict) and "normadb" not in data:
        ex = data.get("explain")
        m = data.get("match")
        return data["pack"], ex if isinstance(ex, dict) else None, m if isinstance(m, bool) else None
    m = data.get("match")
    return data, None, m if isinstance(m, bool) else None


class Database:
    """A handle on database ``name``; create it with ``Client.database``."""

    def __init__(self, client: "Client", name: str) -> None:
        self.client = client
        self.name = name
        self.created: dict[str, Any] = {}
        """The server's reply when this handle came from ``create_database``."""

    def __repr__(self) -> str:
        return f"Database({self.name!r})"

    def _request(self, method: str, *parts: Any, **kw: Any) -> "Response":
        return self.client.request(method, self.client._db_path(self.name, *parts), **kw)


    def head(self) -> HeadInfo:
        """``GET /head``: the head commit, pack and settings."""
        r = self._request("GET", "head")
        return HeadInfo.from_dict(r.data if isinstance(r.data, dict) else {}, r.meta)

    def query(
        self,
        text: Optional[str] = None,
        vectors: Optional[Mapping[str, Sequence[float]]] = None,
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
    ) -> EvidencePack:
        """``POST /query``: runs a query and returns the EvidencePack.

        The exact request body is kept on the pack, so
        ``pack.audit_record()`` can be stored and replayed later. For a
        replayable request, pin ``tx`` and ``as_of`` explicitly or use the
        values echoed in ``pack.context``. ``assertion_cutoff`` (ISO date,
        default unbounded) is echoed as ``pack.context.assertion_cutoff``;
        undated candidates it excludes are counted in
        ``pack.omitted.undated_versions``.
        """
        req = build_query_request(
            text,
            vectors,
            lang=lang,
            as_of=as_of,
            assertion_cutoff=assertion_cutoff,
            tx=tx,
            lifecycle=lifecycle,
            min_tier=min_tier,
            labels=labels,
            overlay=overlay,
            filter=filter,
            top_k=top_k,
            candidates=candidates,
            vector_mode=vector_mode,
            nprobe=nprobe,
            passages_per_version=passages_per_version,
            collapse_variants=collapse_variants,
            closure=closure,
            max_bytes=max_bytes,
            max_tokens=max_tokens,
            bytes_per_token_milli=bytes_per_token_milli,
            explain=explain,
        )
        return self.query_raw(req)

    def query_raw(self, request: Mapping[str, Any]) -> EvidencePack:
        """``POST /query`` with a request body built by the caller."""
        body = dict(request)
        r = self._request("POST", "query", json_body=body)
        pack, ex, _ = _split_pack(r.data)
        return EvidencePack.from_dict(pack, request=body, explain=ex, meta=r.meta)

    def replay(
        self,
        record_or_request: Union[AuditRecord, EvidencePack, Mapping[str, Any]],
        token: Optional[str] = None,
        labels: Optional[Sequence[str]] = None,
        expect_result_sha256: Optional[str] = None,
        assertion_cutoff: Optional[str] = UNSET,
    ) -> ReplayResult:
        """``POST /replay``: replays a recorded query (spec 06 §9, 08 §5.4).

        Pass an :class:`~normadb.models.AuditRecord` (its token and result
        hash are used, so ``result.match`` tells whether the replay is
        exact), an :class:`~normadb.models.EvidencePack`, or the original
        request with an explicit ``token``.

        The recorded request's ``assertion_cutoff`` is replayed as recorded.
        Passing ``assertion_cutoff`` sets it in the replayed request (``None``
        removes it; the server hashes absent and ``null`` identically). The
        token binds ``request_sha256``, so a cutoff other than the original
        one is refused with ``invalid_request``.
        """
        if isinstance(record_or_request, EvidencePack):
            record_or_request = record_or_request.audit_record()
        if isinstance(record_or_request, AuditRecord):
            request = record_or_request.request
            token = token if token is not None else record_or_request.token
            if expect_result_sha256 is None:
                expect_result_sha256 = record_or_request.result_sha256 or None
        else:
            request = dict(record_or_request)
        if assertion_cutoff is not UNSET:
            request = dict(request)
            cutoff = _day_or_none(assertion_cutoff, "assertion_cutoff")
            if cutoff is None:
                request.pop("assertion_cutoff", None)
            else:
                request["assertion_cutoff"] = cutoff
        if not token:
            raise NormaValidationError("replay: a replay token is required")
        body: dict[str, Any] = {"request": request, "token": token}
        if labels is not None:
            body["labels"] = list(labels)
        if expect_result_sha256 is not None:
            body["expect_result_sha256"] = expect_result_sha256
        r = self._request("POST", "replay", json_body=body)
        pack, ex, match = _split_pack(r.data)
        ep = EvidencePack.from_dict(pack, request=request, explain=ex, meta=r.meta)
        if match is None and expect_result_sha256 is not None and ep.result_sha256:
            match = ep.result_sha256 == expect_result_sha256
        return ReplayResult(pack=ep, match=match, meta=r.meta)

    def lookup(
        self,
        uris: Optional[Sequence[str]] = None,
        node_ids: Optional[Sequence[int]] = None,
        as_of: Optional[str] = None,
        assertion_cutoff: Optional[str] = None,
        tx: Optional[int] = None,
        variants: Optional[Sequence[str]] = None,
        history: bool = False,
        include_text: bool = True,
        lifecycle: Optional[Lifecycle] = None,
        min_tier: Optional[str] = None,
        labels: Optional[Sequence[str]] = None,
        overlay: Optional[Union[str, Batch]] = None,
    ) -> LookupResult:
        """``POST /lookup``: resolves URIs or node IDs as of a date.

        With ``history=False`` each version carries ``asserted_at`` and
        ``effective_from``/``effective_to``. With ``history=True`` every
        visible version asserted at or before ``assertion_cutoff`` is
        returned, void versions included (``void=True``), each with its list
        of ``effective`` intervals; see
        :class:`~normadb.models.LookupVersion`.
        """
        if isinstance(uris, str):
            uris = [uris]
        if not uris and not node_ids:
            raise NormaValidationError("lookup: give uris, node_ids or both")
        body = _read_context(
            tx=tx,
            as_of=as_of,
            lifecycle=lifecycle,
            min_tier=min_tier,
            labels=labels,
            overlay=overlay,
            assertion_cutoff=assertion_cutoff,
        )
        if uris:
            body["uris"] = list(uris)
        if node_ids:
            body["node_ids"] = list(node_ids)
        if variants:
            body["variants"] = list(variants)
        body["history"] = history
        body["include_text"] = include_text
        r = self._request("POST", "lookup", json_body=body)
        return LookupResult.from_dict(r.data if isinstance(r.data, dict) else {}, r.meta)

    def text(
        self,
        spans: Sequence[Union[Span, Mapping[str, Any]]],
        as_of: Optional[str] = None,
        assertion_cutoff: Optional[str] = None,
        tx: Optional[int] = None,
        lifecycle: Optional[Lifecycle] = None,
        min_tier: Optional[str] = None,
        labels: Optional[Sequence[str]] = None,
        overlay: Optional[Union[str, Batch]] = None,
    ) -> TextResult:
        """``POST /text``: fetches exact spans ``{version_id, byte_start, byte_len}``."""
        out = []
        for s in spans:
            d = s.to_dict() if isinstance(s, Span) else dict(s)
            if set(d) != {"version_id", "byte_start", "byte_len"}:
                raise NormaValidationError(f"text: a span is {{version_id, byte_start, byte_len}}, got {d!r}")
            out.append(d)
        body = _read_context(
            tx=tx,
            as_of=as_of,
            lifecycle=lifecycle,
            min_tier=min_tier,
            labels=labels,
            overlay=overlay,
            assertion_cutoff=assertion_cutoff,
        )
        body["spans"] = out
        r = self._request("POST", "text", json_body=body)
        return TextResult.from_dict(r.data if isinstance(r.data, dict) else {}, r.meta)

    def traverse(
        self,
        node: str,
        direction: str,
        edge_kinds: Optional[Sequence[str]] = None,
        as_of: Optional[str] = None,
        assertion_cutoff: Optional[str] = None,
        tx: Optional[int] = None,
        limit: int = 100,
        cursor: Optional[str] = None,
        lifecycle: Optional[Lifecycle] = None,
        min_tier: Optional[str] = None,
        labels: Optional[Sequence[str]] = None,
        overlay: Optional[Union[str, Batch]] = None,
        include_attrs: bool = False,
    ) -> TraverseResult:
        """``POST /traverse``: one hop of adjacency, ``direction`` ``in`` or ``out``; ``include_attrs`` adds edge attrs."""
        if direction not in ("in", "out"):
            raise NormaValidationError(f"traverse: direction must be 'in' or 'out', got {direction!r}")
        if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= 1000:
            raise NormaValidationError(f"traverse: limit must be 1..1000, got {limit!r}")
        body = _read_context(
            tx=tx,
            as_of=as_of,
            lifecycle=lifecycle,
            min_tier=min_tier,
            labels=labels,
            overlay=overlay,
            assertion_cutoff=assertion_cutoff,
        )
        body.update({"node": node, "direction": direction, "edge_kinds": list(edge_kinds or []), "limit": limit, "cursor": cursor})
        if include_attrs:
            body["include_attrs"] = True
        r = self._request("POST", "traverse", json_body=body)
        return TraverseResult.from_dict(r.data if isinstance(r.data, dict) else {}, r.meta)

    def scan(
        self,
        mode: str = "in_force",
        target: str = "versions",
        window: Optional[Mapping[str, Optional[str]]] = None,
        valid_from: Optional[Mapping[str, str]] = None,
        include_superseded: bool = False,
        order: str = "valid_from_asc",
        filter: Optional[Mapping[str, Any]] = None,
        limit: int = 100,
        cursor: Optional[str] = None,
        count: bool = False,
        text_max_bytes: Optional[int] = None,
        max_bytes: Optional[int] = None,
        as_of: Optional[str] = None,
        assertion_cutoff: Optional[str] = None,
        tx: Optional[int] = None,
        lifecycle: Optional[Lifecycle] = None,
        min_tier: Optional[str] = None,
        labels: Optional[Sequence[str]] = None,
        overlay: Optional[Union[str, Batch]] = None,
    ) -> ScanResult:
        """``POST /scan``; ``text_max_bytes`` is 1..=65536 (default 4096, omitted when None); edge scans accept ``src_uri``/``dst_uri``."""
        body = _scan_request(
            target=target,
            mode=mode,
            window=window,
            valid_from=valid_from,
            include_superseded=include_superseded,
            order=order,
            filter=filter,
            limit=limit,
            cursor=cursor,
            count=count,
            text_max_bytes=text_max_bytes,
            max_bytes=max_bytes,
        )
        body.update(
            _read_context(
                tx=tx,
                as_of=as_of,
                lifecycle=lifecycle,
                min_tier=min_tier,
                labels=labels,
                overlay=overlay,
                assertion_cutoff=assertion_cutoff,
            )
        )
        r = self._request("POST", "scan", json_body=body)
        return ScanResult.from_dict(r.data if isinstance(r.data, dict) else {}, r.meta)

    def _scan_pages(self, target: str, kwargs: dict[str, Any]) -> Iterator[ScanResult]:
        if "cursor" in kwargs or "target" in kwargs:
            raise NormaValidationError("scan_all: cursor and target are managed by scan_all")
        cursor: Optional[str] = None
        while True:
            page = self.scan(target=target, cursor=cursor, **kwargs)
            yield page
            if page.next_cursor is None or page.next_cursor == cursor:
                return
            cursor = page.next_cursor

    def scan_all(self, **kwargs: Any) -> list[ScanRow]:
        return [r for page in self._scan_pages("versions", kwargs) for r in page.rows]

    def scan_all_edges(self, **kwargs: Any) -> list[ScanEdgeRow]:
        return [r for page in self._scan_pages("edges", kwargs) for r in page.edges]

    def scan_all_mentions(self, **kwargs: Any) -> list[ScanMentionRow]:
        return [r for page in self._scan_pages("mentions", kwargs) for r in page.mentions]

    def changes(self, from_tx: int = 0, limit: int = 100) -> ChangesResult:
        """``GET /changes``: change-log rows for commits after ``from_tx``."""
        r = self._request("GET", "changes", params={"from_tx": from_tx, "limit": limit})
        data = r.data
        if isinstance(data, list):
            data = {"changes": data}
        return ChangesResult.from_dict(data if isinstance(data, dict) else {}, r.meta)

    def manifest(self, tx: int) -> dict[str, Any]:
        """``GET /manifests/{tx}`` (audit)."""
        r = self._request("GET", "manifests", tx)
        return r.data if isinstance(r.data, dict) else {}

    def view(self, tx: int) -> dict[str, Any]:
        """``GET /views/{tx}`` (audit): the canonical file list for external engines."""
        r = self._request("GET", "views", tx)
        return r.data if isinstance(r.data, dict) else {}


    def batch(
        self,
        producer: str,
        producer_version: Optional[str] = None,
        note: Optional[str] = None,
        batch_id: Optional[str] = None,
        commit_on_exit: bool = True,
        poll_interval: float = 0.05,
        poll_timeout: float = 60.0,
        import_: bool = False,
    ) -> Batch:
        """A new :class:`~normadb.batch.Batch`; use it as a context manager.

        With ``batch_id``, attaches to an existing batch instead of opening
        one (committing is idempotent per batch ID). With ``import_=True``
        the batch opens in import mode (admin permission; K7 allows new
        records to start rejected).
        """
        return Batch(
            self,
            producer,
            producer_version=producer_version,
            note=note,
            batch_id=batch_id,
            commit_on_exit=commit_on_exit,
            poll_interval=poll_interval,
            poll_timeout=poll_timeout,
            import_=import_,
        )

    def reviews(
        self,
        reviews: Sequence[Mapping[str, Any]],
        apply: bool = False,
        *,
        idempotency_key: Optional[str] = None,
        expected_head_tx: Optional[int] = None,
    ) -> ReviewsOutcome:
        """``POST /reviews``: submits reviews; with ``apply`` the committer
        also verifies targets whose review rules are now satisfied."""
        out = []
        for i, rv in enumerate(reviews):
            d = dict(rv)
            d["target"] = _target_ref(d.get("target"), f"reviews[{i}].target", allow_ref=False)
            if d.get("verdict") not in ("approve", "reject"):
                raise NormaValidationError(f"reviews[{i}].verdict must be 'approve' or 'reject'")
            out.append({k: v for k, v in d.items() if v is not None})
        body: dict[str, Any] = {"reviews": out, "apply": apply}
        if expected_head_tx is not None:
            body["expected_head_tx"] = expected_head_tx
        headers = _key_headers(None, idempotency_key, "reviews")
        r = self._request("POST", "reviews", json_body=body, headers=headers)
        return ReviewsOutcome.from_dict(r.data if isinstance(r.data, dict) else {}, r.meta)

    def rollback(self, batch_ids: Union[str, Sequence[str]], purge: bool = False, reason: str = "") -> CommitResult:
        """``POST /rollback`` (admin): withdraws committed batches."""
        ids = [batch_ids] if isinstance(batch_ids, str) else list(batch_ids)
        r = self._request("POST", "rollback", json_body={"batch_ids": ids, "purge": purge, "reason": reason})
        return CommitResult.from_dict(r.data if isinstance(r.data, dict) else {}, r.meta)

    def erase(
        self,
        targets: Sequence[Any],
        reason: str = "",
        immediate: bool = False,
        *,
        idempotency_key: Optional[str] = None,
    ) -> CommitResult:
        """``POST /erase`` (erase): erases items, e.g. ``[("version", 220145)]``."""
        ts = [_erase_target(t, f"erase.targets[{i}]") for i, t in enumerate(targets)]
        headers = _key_headers(None, idempotency_key, "erase")
        body = {"targets": ts, "reason": reason, "immediate": immediate}
        r = self._request("POST", "erase", json_body=body, headers=headers)
        return CommitResult.from_dict(r.data if isinstance(r.data, dict) else {}, r.meta)

    def _write(
        self, method: str, parts: Sequence[Any], body: dict[str, Any], key: Optional[str], what: str
    ) -> MutationOutcome:
        headers = _key_headers(body, key, what)
        r = self._request(method, *parts, json_body=body, headers=headers)
        return MutationOutcome.from_dict(r.data if isinstance(r.data, dict) else {}, r.meta)

    def mutate(self, request: Mapping[str, Any], *, idempotency_key: Optional[str] = None) -> MutationOutcome:
        body = _write_payload(request, "mutate")
        if not any(body.get(k) for k in _MUTATE_ROWS):
            raise NormaValidationError("mutate: the request carries no rows")
        return self._write("POST", ("mutate",), body, idempotency_key, "mutate")

    def create_version(self, request: Mapping[str, Any], *, idempotency_key: Optional[str] = None) -> MutationOutcome:
        body = _write_payload(request, "create_version")
        if (body.get("node") is None) == (body.get("node_uri") is None):
            raise NormaValidationError("create_version: exactly one of 'node' and 'node_uri' is required")
        return self._write("POST", ("versions",), body, idempotency_key, "create_version")

    def _patch_state(
        self,
        table: str,
        item_id: int,
        set: Mapping[str, Any],
        correction: Optional[str],
        state_note: Optional[str],
        expect_tx: Optional[int],
        expect_state_hash: Optional[str],
        expected_head_tx: Optional[int],
        idempotency_key: Optional[str],
    ) -> MutationOutcome:
        body = _compact(
            {
                "set": dict(set),
                "correction": correction,
                "state_note": state_note,
                "expect_tx": expect_tx,
                "expect_state_hash": expect_state_hash,
                "expected_head_tx": expected_head_tx,
            }
        )
        return self._write("PATCH", (table, item_id, "state"), body, idempotency_key, f"{table} state")

    def update_version_state(
        self,
        version_id: int,
        set: Mapping[str, Any],
        *,
        correction: Optional[str] = None,
        state_note: Optional[str] = None,
        expect_tx: Optional[int] = None,
        expect_state_hash: Optional[str] = None,
        expected_head_tx: Optional[int] = None,
        idempotency_key: Optional[str] = None,
    ) -> MutationOutcome:
        return self._patch_state(
            "versions", version_id, set, correction, state_note, expect_tx, expect_state_hash,
            expected_head_tx, idempotency_key,
        )

    def update_edge_state(
        self,
        edge_id: int,
        set: Mapping[str, Any],
        *,
        correction: Optional[str] = None,
        state_note: Optional[str] = None,
        expect_tx: Optional[int] = None,
        expect_state_hash: Optional[str] = None,
        expected_head_tx: Optional[int] = None,
        idempotency_key: Optional[str] = None,
    ) -> MutationOutcome:
        return self._patch_state(
            "edges", edge_id, set, correction, state_note, expect_tx, expect_state_hash,
            expected_head_tx, idempotency_key,
        )

    def _retract(
        self,
        table: str,
        item_id: int,
        note: Optional[str],
        expect_tx: Optional[int],
        expect_state_hash: Optional[str],
        expected_head_tx: Optional[int],
        idempotency_key: Optional[str],
    ) -> MutationOutcome:
        body = _compact(
            {
                "note": note,
                "expect_tx": expect_tx,
                "expect_state_hash": expect_state_hash,
                "expected_head_tx": expected_head_tx,
            }
        )
        return self._write("POST", (table, item_id, "retract"), body, idempotency_key, f"{table} retract")

    def retract_version(
        self,
        version_id: int,
        *,
        note: Optional[str] = None,
        expect_tx: Optional[int] = None,
        expect_state_hash: Optional[str] = None,
        expected_head_tx: Optional[int] = None,
        idempotency_key: Optional[str] = None,
    ) -> MutationOutcome:
        return self._retract(
            "versions", version_id, note, expect_tx, expect_state_hash, expected_head_tx, idempotency_key
        )

    def retract_edge(
        self,
        edge_id: int,
        *,
        note: Optional[str] = None,
        expect_tx: Optional[int] = None,
        expect_state_hash: Optional[str] = None,
        expected_head_tx: Optional[int] = None,
        idempotency_key: Optional[str] = None,
    ) -> MutationOutcome:
        return self._retract("edges", edge_id, note, expect_tx, expect_state_hash, expected_head_tx, idempotency_key)

    def create_draft(
        self,
        payload: Mapping[str, Any],
        *,
        draft_id: Optional[str] = None,
        acl: Optional[Mapping[str, Any]] = None,
    ) -> DraftCreated:
        body = _compact({"draft_id": draft_id, "acl": dict(acl) if acl is not None else None})
        body["payload"] = _write_payload(payload, "create_draft")
        r = self._request("POST", "drafts", json_body=body)
        return DraftCreated.from_dict(r.data if isinstance(r.data, dict) else {})

    def list_drafts(self) -> list[DraftSummary]:
        r = self._request("GET", "drafts")
        data = r.data.get("drafts", []) if isinstance(r.data, dict) else []
        return [DraftSummary.from_dict(d) for d in data if isinstance(d, dict)]

    def get_draft(self, draft_id: str) -> Draft:
        r = self._request("GET", "drafts", draft_id)
        return Draft.from_dict(r.data if isinstance(r.data, dict) else {})

    def save_draft(
        self,
        draft_id: str,
        payload: Mapping[str, Any],
        expect_rev: int,
        *,
        acl: Optional[Mapping[str, Any]] = None,
    ) -> DraftSummary:
        body: dict[str, Any] = {"expect_rev": expect_rev}
        if acl is not None:
            body["acl"] = dict(acl)
        body["payload"] = _write_payload(payload, "save_draft")
        r = self._request("PUT", "drafts", draft_id, json_body=body)
        return DraftSummary.from_dict(r.data if isinstance(r.data, dict) else {})

    def delete_draft(self, draft_id: str) -> DraftDeleted:
        r = self._request("DELETE", "drafts", draft_id)
        return DraftDeleted.from_dict(r.data if isinstance(r.data, dict) else {})

    def preview_draft(self, draft_id: str) -> DraftPreview:
        r = self._request("POST", "drafts", draft_id, "preview", json_body={})
        return DraftPreview.from_dict(r.data if isinstance(r.data, dict) else {}, r.meta)

    def preview_draft_query(self, draft_id: str, query: Mapping[str, Any]) -> EvidencePack:
        q = dict(query)
        r = self._request("POST", "drafts", draft_id, "preview", json_body={"query": q})
        pack, ex, _ = _split_pack(r.data)
        return EvidencePack.from_dict(pack, request=q, explain=ex, meta=r.meta)

    def submit_draft(self, draft_id: str, *, idempotency_key: Optional[str] = None) -> MutationOutcome:
        headers = _key_headers(None, idempotency_key, "submit_draft")
        r = self._request("POST", "drafts", draft_id, "submit", json_body={}, headers=headers)
        return MutationOutcome.from_dict(r.data if isinstance(r.data, dict) else {}, r.meta)

    def _sync(self, parts: Sequence[Any], request: Mapping[str, Any], key: Optional[str]) -> SyncOutcome:
        body = _write_payload(request, "sync")
        headers = _key_headers(body, key, "sync")
        r = self._request("POST", *parts, json_body=body, headers=headers)
        return SyncOutcome.from_dict(r.data if isinstance(r.data, dict) else {}, r.meta)

    def sync(self, request: Mapping[str, Any], *, idempotency_key: Optional[str] = None) -> SyncOutcome:
        return self._sync(("sync",), request, idempotency_key)

    def sync_bulk(self, request: Mapping[str, Any], *, idempotency_key: Optional[str] = None) -> SyncOutcome:
        return self._sync(("sync", "bulk"), request, idempotency_key)


    def create_pin(
        self,
        reason: str = "",
        tx: Optional[int] = None,
        pin_id: Optional[str] = None,
        expires_at: Optional[int] = None,
    ) -> Pin:
        """``POST /pins`` (admin): retains commit ``tx`` (the head when omitted).
        The server requires ``pin_id`` and ``tx``; a random ``sdk-…`` ID is
        generated when ``pin_id`` is omitted and the head is resolved first
        when ``tx`` is omitted.
        """
        if pin_id is None:
            pin_id = f"sdk-{uuid.uuid4().hex}"
        if tx is None:
            tx = self.head().tx
        body: dict[str, Any] = {"pin_id": pin_id, "tx": tx, "reason": reason, "expires_at": expires_at}
        r = self._request("POST", "pins", json_body=body)
        data = r.data if isinstance(r.data, dict) else {}
        pin = Pin.from_dict(data)
        if not pin.pin_id and pin_id is not None:
            pin.pin_id = pin_id
        if pin.tx is None:
            pin.tx = tx if tx is not None else r.meta.tx
        if not pin.reason:
            pin.reason = reason
        return pin
    def list_pins(self) -> list[Pin]:
        """``GET /pins`` (admin)."""
        r = self._request("GET", "pins")
        data = r.data
        if isinstance(data, dict):
            data = data.get("pins", [])
        return [Pin.from_dict(p) for p in (data or []) if isinstance(p, dict)]
    def delete_pin(self, pin_id: str) -> None:
        """``DELETE /pins/{id}`` (admin)."""
        self._request("DELETE", "pins", pin_id)
    def pin(
        self,
        reason: str = "",
        tx: Optional[int] = None,
        pin_id: Optional[str] = None,
        expires_at: Optional[int] = None,
    ) -> PinContext:
        """A context manager that pins a commit on entry and unpins on exit::

            with db.pin(reason="monthly analytics") as snapshot:
                files = snapshot.canonical_files("versions")
        """
        return PinContext(self, reason=reason, tx=tx, pin_id=pin_id, expires_at=expires_at)


    def update_pack(self, pack_toml: str) -> dict[str, Any]:
        """``PUT /pack`` (admin): activates a pack version."""
        r = self._request("PUT", "pack", json_body={"pack_toml": pack_toml})
        return r.data if isinstance(r.data, dict) else {}

    def update_settings(self, settings: Mapping[str, Any]) -> dict[str, Any]:
        """``PATCH /settings`` (admin): changes database settings."""
        r = self._request("PATCH", "settings", json_body=dict(settings))
        return r.data if isinstance(r.data, dict) else {}

    def compact(
        self, all_segments: bool = False, segment_ids: Optional[Sequence[Union[int, str]]] = None
    ) -> dict[str, Any]:
        """``POST /compact`` (admin): requests compaction.

        Sends ``{"all": bool, "segment_ids": [...]}``. Segment IDs travel as
        16 lower-case hex digits; ints are converted.
        """
        body: dict[str, Any] = {"all": all_segments}
        if segment_ids:
            body["segment_ids"] = [f"{s:016x}" if isinstance(s, int) else str(s) for s in segment_ids]
        r = self._request("POST", "compact", json_body=body)
        return r.data if isinstance(r.data, dict) else {}

    def verify(self, checks: Optional[Sequence[str]] = None) -> VerifyReport:
        """``POST /verify`` (admin): runs ``chain``, ``files``, ``rebuild``,
        ``invariants`` and/or ``oracle`` checks (all when omitted)."""
        body: dict[str, Any] = {}
        if checks is not None:
            body["checks"] = list(checks)
        r = self._request("POST", "verify", json_body=body)
        return VerifyReport.from_dict(r.data if isinstance(r.data, dict) else {}, r.meta)

