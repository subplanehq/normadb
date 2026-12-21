"""``ReadView``: the core reads under one read context, and nothing else.

A view is a pure value: ``db.at(...)`` builds one without any request, and a
view exposes no write or administration method, so it is safe by type to
hand to an agent tool. ``Database`` is a view at the server defaults plus
the writes.
"""

from __future__ import annotations

import dataclasses
from typing import TYPE_CHECKING, Any, Optional, Sequence, TypeVar, Union, overload

from ._bodies import AttrKeys, Lifecycle, ReadContext, lookup_body, query_body, replay_body, scan_body, text_body, traverse_body
from ._http import Request, Response, seg
from ._ops import Async, AsyncRaw, Op, Pages, Runtime, Surface, Sync, SyncRaw, endpoint, fetch, paged
from ._values import UNSET, DayLike
from .models import (
    ChangesResult,
    Change,
    LookupItem,
    LookupResult,
    ScanEdgeRow,
    ScanMentionRow,
    ScanResult,
    ScanRow,
    TextResult,
    TraverseResult,
)
from .pack import AuditRecord, EvidencePack, ReplayResult

if TYPE_CHECKING:
    from typing_extensions import Self

    from .database import Database

__all__ = ["ReadView", "ScanItem"]

M = TypeVar("M")
ScanItem = Union[ScanRow, ScanEdgeRow, ScanMentionRow]
"""A scan row: :class:`ScanRow` (versions), :class:`ScanEdgeRow` (edges) or
:class:`ScanMentionRow` (mentions), following ``target``."""


class RawViewOf:
    """``x.with_raw_response``: the same view (or database) whose calls
    return :class:`~normadb.RawResponse` values."""

    @overload
    def __get__(self, obj: None, owner: Any) -> Self: ...
    @overload
    def __get__(self, obj: Database[Sync], owner: Any) -> Database[SyncRaw]: ...
    @overload
    def __get__(self, obj: Database[Async], owner: Any) -> Database[AsyncRaw]: ...
    @overload
    def __get__(self, obj: ReadView[Sync], owner: Any) -> ReadView[SyncRaw]: ...
    @overload
    def __get__(self, obj: ReadView[Async], owner: Any) -> ReadView[AsyncRaw]: ...
    def __get__(self, obj: Any, owner: Any = None) -> Any:
        return self if obj is None else obj._raw()


class ReadView(Surface[M]):
    """The core reads of database ``name`` under a fixed read context."""

    with_raw_response = RawViewOf()

    def __init__(self, rt: Runtime, mode: type[M], name: str, context: ReadContext = ReadContext()) -> None:
        super().__init__(rt, mode)
        self._name = name
        self._ctx = context

    def __repr__(self) -> str:
        members = ", ".join(f"{k}={v!r}" for k, v in dataclasses.asdict(self._ctx).items() if v is not None)
        return f"{type(self).__name__}({self._name!r}{', ' if members else ''}{members})"

    @property
    def name(self) -> str:
        """The database name."""
        return self._name

    @property
    def context(self) -> ReadContext:
        """The read context every read of this view starts from."""
        return self._ctx

    def _path(self, *parts: Any) -> str:
        return "/db/" + seg(self._name) + "".join("/" + seg(p) for p in parts)

    def at(
        self,
        *,
        tx: Optional[int] = UNSET,
        as_of: Optional[DayLike] = UNSET,
        assertion_cutoff: Optional[DayLike] = UNSET,
        min_tier: Optional[str] = UNSET,
        lifecycle: Optional[Lifecycle] = UNSET,
        labels: Optional[Sequence[str]] = UNSET,
    ) -> ReadView[M]:
        """A read-only view with these members replaced (no request).

        Members left out keep this view's value; ``None`` widens one back to
        the server default (``view.at(assertion_cutoff=None)`` is unbounded).
        ``db.at(tx=out.tx)`` reads your own write.
        """
        ctx = self._ctx.merge(tx=tx, as_of=as_of, assertion_cutoff=assertion_cutoff, min_tier=min_tier,
                              lifecycle=lifecycle, labels=labels)
        return ReadView(self._rt, self._mode, self._name, ctx)

    def _read(self, path: str, body: dict[str, Any]) -> Request:
        return Request("POST", self._path(path), json=body, retry="idempotent")

    def _ctx_for(self, tx: Any, as_of: Any, assertion_cutoff: Any, min_tier: Any, lifecycle: Any,
                 labels: Any) -> ReadContext:
        return self._ctx.merge(tx=tx, as_of=as_of, assertion_cutoff=assertion_cutoff, min_tier=min_tier,
                               lifecycle=lifecycle, labels=labels)

    @endpoint
    def query(
        self,
        text: Optional[str] = None,
        *,
        phrase: Optional[str] = None,
        vector: Any = None,
        vectors: Optional[dict[str, Any]] = None,
        scope: Optional[Union[str, Sequence[str]]] = None,
        filter: Optional[dict[str, Any]] = None,
        top_k: Optional[int] = None,
        max_tokens: Optional[int] = None,
        max_bytes: Optional[int] = None,
        lang: Optional[str] = None,
        retrieval: Optional[dict[str, Any]] = None,
        closure: Optional[Union[str, dict[str, Any]]] = UNSET,
        budget: Optional[dict[str, Any]] = None,
        explain: bool = False,
        include_attrs: AttrKeys = False,
        include_facets: bool = False,
        include_reviews: bool = False,
        include_created_by: bool = False,
        include_created_tx: bool = False,
        include_committed_at: bool = False,
        include_batch_id: bool = False,
        tx: Optional[int] = UNSET,
        as_of: Optional[DayLike] = UNSET,
        assertion_cutoff: Optional[DayLike] = UNSET,
        min_tier: Optional[str] = UNSET,
        lifecycle: Optional[Lifecycle] = UNSET,
        labels: Optional[Sequence[str]] = UNSET,
    ) -> Op[EvidencePack]:
        """``POST /query``: the EvidencePack for ``text`` and/or a vector.

        ``phrase`` (instead of ``text``) matches only passages where the
        analysed phrase occurs as consecutive tokens of a lexical field with
        ``positions = true``; a pack without one answers 400 with rule
        ``phrase_positions``.

        ``vector`` is space ``default``; ``scope``, ``top_k``, ``max_tokens``
        and ``max_bytes`` are shorthands of ``filter``, ``retrieval`` and
        ``budget``. ``closure`` names a profile; left out, the pack's
        ``default`` profile applies; ``None`` disables closure. The pack
        keeps the exact request, so ``pack.audit_record()`` needs no
        arguments. ``include_attrs`` takes ``True`` or a list of attribute
        keys; the JCS bytes of returned attrs count toward ``max_bytes``.
        """
        ctx = self._ctx_for(tx, as_of, assertion_cutoff, min_tier, lifecycle, labels)
        body = query_body(ctx, text, phrase=phrase, vector=vector, vectors=vectors, scope=scope, filter=filter,
                          top_k=top_k, max_tokens=max_tokens, max_bytes=max_bytes, lang=lang, retrieval=retrieval,
                          closure=closure, budget=budget, explain=explain, include_attrs=include_attrs,
                          include_facets=include_facets, include_reviews=include_reviews,
                          include_created_by=include_created_by, include_created_tx=include_created_tx,
                          include_committed_at=include_committed_at, include_batch_id=include_batch_id)
        resp = yield from fetch(self._read("query", body))
        return EvidencePack.from_dict(resp.body(), request=body)

    @endpoint
    def get(
        self,
        uri: str,
        *,
        history: bool = False,
        variants: Optional[Sequence[str]] = None,
        include_text: bool = False,
        include_attrs: AttrKeys = False,
        include_facets: bool = False,
        include_reviews: bool = False,
        include_created_by: bool = False,
        include_created_tx: bool = False,
        include_committed_at: bool = False,
        include_batch_id: bool = False,
        tx: Optional[int] = UNSET,
        as_of: Optional[DayLike] = UNSET,
        assertion_cutoff: Optional[DayLike] = UNSET,
        min_tier: Optional[str] = UNSET,
        lifecycle: Optional[Lifecycle] = UNSET,
        labels: Optional[Sequence[str]] = UNSET,
    ) -> Op[Optional[LookupItem]]:
        """Node ``uri`` with its versions, or ``None`` when none is visible."""
        ctx = self._ctx_for(tx, as_of, assertion_cutoff, min_tier, lifecycle, labels)
        body = lookup_body(ctx, [uri], variants=variants, history=history, include_text=include_text,
                           include_attrs=include_attrs, include_facets=include_facets,
                           include_reviews=include_reviews, include_created_by=include_created_by,
                         include_created_tx=include_created_tx, include_committed_at=include_committed_at,
                         include_batch_id=include_batch_id)
        resp = yield from fetch(self._read("lookup", body))
        results = LookupResult.from_dict(resp.body()).results
        return results[0] if results else None

    @endpoint
    def lookup(
        self,
        uris: Sequence[str],
        *,
        node_ids: Optional[Sequence[int]] = None,
        history: bool = False,
        variants: Optional[Sequence[str]] = None,
        include_text: bool = False,
        include_attrs: AttrKeys = False,
        include_facets: bool = False,
        include_reviews: bool = False,
        include_created_by: bool = False,
        include_created_tx: bool = False,
        include_committed_at: bool = False,
        include_batch_id: bool = False,
        tx: Optional[int] = UNSET,
        as_of: Optional[DayLike] = UNSET,
        assertion_cutoff: Optional[DayLike] = UNSET,
        min_tier: Optional[str] = UNSET,
        lifecycle: Optional[Lifecycle] = UNSET,
        labels: Optional[Sequence[str]] = UNSET,
    ) -> Op[LookupResult]:
        """``POST /lookup``: one result per URI then node ID (``None`` when
        nothing is visible). ``history=True`` lists every version asserted by
        the cutoff, void ones included, with their ``effective`` intervals."""
        ctx = self._ctx_for(tx, as_of, assertion_cutoff, min_tier, lifecycle, labels)
        body = lookup_body(ctx, uris, node_ids=node_ids, variants=variants, history=history,
                           include_text=include_text, include_attrs=include_attrs, include_facets=include_facets,
                           include_reviews=include_reviews, include_created_by=include_created_by,
                         include_created_tx=include_created_tx, include_committed_at=include_committed_at,
                         include_batch_id=include_batch_id)
        resp = yield from fetch(self._read("lookup", body))
        return LookupResult.from_dict(resp.body())

    @endpoint
    def text(
        self,
        version_id: int,
        *,
        span: Any,
        tx: Optional[int] = UNSET,
        as_of: Optional[DayLike] = UNSET,
        assertion_cutoff: Optional[DayLike] = UNSET,
        min_tier: Optional[str] = UNSET,
        lifecycle: Optional[Lifecycle] = UNSET,
        labels: Optional[Sequence[str]] = UNSET,
    ) -> Op[TextResult]:
        """``POST /text``: the exact text of ``span``, a ``(byte_start,
        byte_len)`` pair (or a list of them) of version ``version_id``."""
        ctx = self._ctx_for(tx, as_of, assertion_cutoff, min_tier, lifecycle, labels)
        resp = yield from fetch(self._read("text", text_body(ctx, version_id, span)))
        return TextResult.from_dict(resp.body())

    @endpoint
    def traverse(
        self,
        uri: str,
        *,
        direction: str,
        kinds: Optional[Sequence[str]] = None,
        limit: int = 100,
        cursor: Optional[str] = None,
        max_bytes: Optional[int] = None,
        include_attrs: AttrKeys = False,
        include_source: bool = False,
        include_reviews: bool = False,
        include_created_by: bool = False,
        include_committed_at: bool = False,
        include_batch_id: bool = False,
        tx: Optional[int] = UNSET,
        as_of: Optional[DayLike] = UNSET,
        assertion_cutoff: Optional[DayLike] = UNSET,
        min_tier: Optional[str] = UNSET,
        lifecycle: Optional[Lifecycle] = UNSET,
        labels: Optional[Sequence[str]] = UNSET,
    ) -> Op[TraverseResult]:
        """``POST /traverse``: one hop of edges of ``kinds`` (all when
        omitted) ``in`` to or ``out`` of node ``uri``. Every entry carries
        the edge's ``created_tx``; ``include_attrs`` (``True`` or a list of
        keys) and ``include_source`` add its attrs and its source, and
        ``include_reviews``, ``include_created_by``, ``include_committed_at``
        and ``include_batch_id`` its :class:`EdgeDetails` fields. Entries
        count toward ``max_bytes`` (``budget.max_bytes``, default 4 MiB) at
        their canonical JSON length, attrs included, as edge scan rows do; a
        page the budget cuts short carries ``next_cursor``."""
        ctx = self._ctx_for(tx, as_of, assertion_cutoff, min_tier, lifecycle, labels)
        body = traverse_body(ctx, uri, direction=direction, kinds=kinds, limit=limit, cursor=cursor,
                             max_bytes=max_bytes, include_attrs=include_attrs, include_source=include_source,
                             include_reviews=include_reviews, include_created_by=include_created_by,
                             include_committed_at=include_committed_at, include_batch_id=include_batch_id)
        resp = yield from fetch(self._read("traverse", body))
        return TraverseResult.from_dict(resp.body())

    @paged
    def scan(
        self,
        *,
        target: str = "versions",
        mode: str = "in_force",
        window: Optional[dict[str, Any]] = None,
        valid_from: Optional[dict[str, Any]] = None,
        include_superseded: bool = False,
        order: str = "valid_from_asc",
        filter: Optional[dict[str, Any]] = None,
        limit: int = 100,
        cursor: Optional[str] = None,
        count: bool = False,
        text_max_bytes: Optional[int] = None,
        max_bytes: Optional[int] = None,
        include_attrs: AttrKeys = False,
        include_facets: bool = False,
        include_reviews: bool = False,
        include_created_by: bool = False,
        include_created_tx: bool = False,
        include_committed_at: bool = False,
        include_batch_id: bool = False,
        tx: Optional[int] = UNSET,
        as_of: Optional[DayLike] = UNSET,
        assertion_cutoff: Optional[DayLike] = UNSET,
        min_tier: Optional[str] = UNSET,
        lifecycle: Optional[Lifecycle] = UNSET,
        labels: Optional[Sequence[str]] = UNSET,
    ) -> Pages[ScanResult, ScanItem]:
        """``POST /scan`` as a lazy iterator of rows that follows
        ``next_cursor`` (``limit`` rows per request). Rows are
        :class:`ScanRow`, :class:`ScanEdgeRow` or :class:`ScanMentionRow`
        following ``target``. ``with_raw_response.scan`` returns the first
        page."""
        ctx = self._ctx_for(tx, as_of, assertion_cutoff, min_tier, lifecycle, labels)
        body = scan_body(ctx, target=target, mode=mode, window=window, valid_from=valid_from,
                         include_superseded=include_superseded, order=order, filter=filter, limit=limit,
                         cursor=cursor, count=count, text_max_bytes=text_max_bytes, max_bytes=max_bytes,
                         include_attrs=include_attrs, include_facets=include_facets,
                         include_reviews=include_reviews, include_created_by=include_created_by,
                         include_created_tx=include_created_tx, include_committed_at=include_committed_at,
                         include_batch_id=include_batch_id)
        return Pages(self._read("scan", body), _scan_page, _scan_rows, _scan_next)

    @paged
    def changes(
        self,
        *,
        from_tx: int = 0,
        to_tx: Optional[int] = UNSET,
        limit: int = 100,
        include_created_by: bool = False,
    ) -> Pages[ChangesResult, Change]:
        """``GET /changes`` as a lazy iterator of change-log rows of the
        commits after ``from_tx`` up to ``to_tx`` (the view's ``tx``, else
        the head when the iteration starts). ``include_created_by`` adds
        each row's ``created_by``."""
        end = self._ctx.tx if to_tx is UNSET else to_tx
        params: dict[str, Any] = {"from_tx": from_tx, "limit": limit}
        if include_created_by:
            params["include_created_by"] = "true"
        req = Request("GET", self._path("changes"), params=params, retry="idempotent")
        return Pages(req, _changes_page, lambda pg: _changes_rows(pg, end), lambda r, pg: _changes_next(r, pg, end))

    @endpoint
    def replay(self, record: Union[AuditRecord, EvidencePack], *, labels: Optional[Sequence[str]] = None) -> Op[ReplayResult]:
        """``POST /replay``: re-runs a stored :class:`AuditRecord`;
        ``result.match`` tells whether the result is byte-identical."""
        body = replay_body(record, labels)
        resp = yield from fetch(self._read("replay", body))
        data = resp.body()
        match = data.get("match")
        return ReplayResult(EvidencePack.from_dict(data, request=body["request"]),
                            match if isinstance(match, bool) else None)


def _scan_page(resp: Response) -> ScanResult:
    return ScanResult.from_dict(resp.body())


def _scan_rows(pg: ScanResult) -> Sequence[ScanItem]:
    if pg.target == "edges":
        return pg.edges
    if pg.target == "mentions":
        return pg.mentions
    return pg.rows


def _scan_next(req: Request, pg: ScanResult) -> Optional[Request]:
    body = dict(req.json)
    page = dict(body.get("page", {}))
    if not pg.next_cursor or pg.next_cursor == page.get("cursor"):
        return None
    page["cursor"] = pg.next_cursor
    body["page"] = page
    return dataclasses.replace(req, json=body)


def _changes_page(resp: Response) -> ChangesResult:
    return ChangesResult.from_dict(resp.body())


def _changes_rows(pg: ChangesResult, end: Optional[int]) -> list[Change]:
    return [c for c in pg.changes if end is None or c.tx <= end]


def _changes_next(req: Request, pg: ChangesResult, end: Optional[int]) -> Optional[Request]:
    last = min(pg.head_tx, end) if end is not None else pg.head_tx
    if pg.next_from_tx >= last or pg.next_from_tx <= int(req.params["from_tx"]):
        return None
    return dataclasses.replace(req, params={**req.params, "from_tx": pg.next_from_tx})
