"""``Database``: the core reads of :class:`~normadb.ReadView` plus the writes,
the ``drafts`` and ``admin`` namespaces, batches and pins."""

from __future__ import annotations

from typing import Any, Mapping, Optional, Sequence, TypeVar, Union

from ._bodies import Lifecycle, ReadContext
from ._http import Request, keyed, write
from ._ops import Op, Runtime, endpoint, fetch, handle
from ._values import UNSET, DayLike, target_id
from .batch import BatchSession
from .changeset import ChangeSet, check_correction, patch_set
from .errors import invalid
from .models import HeadInfo
from .namespaces import Admin, Drafts
from .outcomes import CommitResult, MutationOutcome, ReviewsOutcome, SyncOutcome
from .pin import PinSession
from .vectors import encode_passage_vectors
from .view import ReadView

__all__ = ["Database"]

M = TypeVar("M")
_ERASE_TYPES = ("version", "edge", "mention", "node", "node_attrs")


def _put(body: dict[str, Any], **members: Any) -> dict[str, Any]:
    body.update({k: v for k, v in members.items() if v is not None})
    return body


class Database(ReadView[M]):
    """Database ``name``: create it with ``client.database(name)``.

    It reads at the server defaults (``db.at(...)`` and ``db.snapshot(...)``
    give read-only views) and writes through ``mutate``, ``sync``,
    ``batch`` and the single-item calls below.
    """

    def __init__(self, rt: Runtime, mode: type[M], name: str) -> None:
        super().__init__(rt, mode, name, ReadContext())
        self.created: dict[str, Any] = {}
        """The server's reply when this handle came from ``create_database``."""

    @property
    def drafts(self) -> Drafts[M]:
        """Drafts: staged writes reviewed before they are submitted."""
        return Drafts(self._rt, self._mode, self._name)

    @property
    def admin(self) -> Admin[M]:
        """Administration: settings, pack, compaction, verification, pins."""
        return Admin(self._rt, self._mode, self._name)

    @handle
    def snapshot(
        self,
        *,
        as_of: Optional[DayLike] = UNSET,
        assertion_cutoff: Optional[DayLike] = UNSET,
        min_tier: Optional[str] = UNSET,
        lifecycle: Optional[Lifecycle] = UNSET,
        labels: Optional[Sequence[str]] = UNSET,
    ) -> Op[ReadView[M]]:
        """A read-only view pinned to the current head (one ``GET /head``),
        so several reads see the same commit."""
        resp = yield from fetch(Request("GET", self._path("head"), retry="idempotent"))
        head = HeadInfo.from_dict(resp.body(), resp.tx)
        return self.at(tx=head.tx, as_of=as_of, assertion_cutoff=assertion_cutoff, min_tier=min_tier,
                       lifecycle=lifecycle, labels=labels)

    def with_overlay(self, batch: Union[str, BatchSession[Any]]) -> ReadView[M]:
        """A read-only view that also sees built batch ``batch`` (no request)."""
        overlay = batch.batch_id if isinstance(batch, BatchSession) else batch
        if not isinstance(overlay, str) or not overlay:
            raise invalid("with_overlay needs a batch ID or a built batch", param="overlay")
        return ReadView(self._rt, self._mode, self._name, self._ctx.merge(overlay=overlay))

    def batch(
        self,
        *,
        producer: str,
        producer_version: Optional[str] = None,
        note: Optional[str] = None,
        import_: bool = False,
        batch_id: Optional[str] = None,
        poll_timeout: float = 60.0,
    ) -> BatchSession[M]:
        """A batch session (no request until it is opened, flushed or
        committed); use it as a context manager. ``batch_id`` attaches to an
        existing batch; ``import_`` opens it in import mode (admin)."""
        return BatchSession(self._rt, self._mode, self._name, producer=producer, producer_version=producer_version,
                            note=note, import_=import_, batch_id=batch_id, poll_timeout=poll_timeout)

    def pin(
        self,
        reason: str = "",
        *,
        tx: Optional[int] = None,
        pin_id: Optional[str] = None,
        expires_at: Optional[int] = None,
        storage: Optional[str] = None,
    ) -> PinSession[M]:
        """A context manager that pins a commit (the head by default) and
        yields its :class:`~normadb.PinnedSnapshot`; the pin is deleted on
        exit. ``storage`` is the database's storage URL or directory, needed
        to open the files."""
        return PinSession(self.admin, reason=reason, tx=tx, pin_id=pin_id, expires_at=expires_at, storage=storage)

    @endpoint
    def mutate(
        self,
        changeset: ChangeSet,
        *,
        idempotency_key: Optional[str] = None,
        expected_head_tx: Optional[int] = None,
    ) -> Op[MutationOutcome]:
        """``POST /mutate``: commits ``changeset`` atomically. An
        ``Idempotency-Key`` is generated when none is given, so a retry
        never commits twice."""
        if not isinstance(changeset, ChangeSet):
            raise invalid("mutate takes a ChangeSet", param="changeset")
        body = _put(changeset.to_mutate(), expected_head_tx=expected_head_tx)
        resp = yield from fetch(keyed(self._path("mutate"), body, idempotency_key))
        return MutationOutcome.from_dict(resp.body())

    def _sync_body(self, items: Sequence[Mapping[str, Any]], members: dict[str, Any]) -> dict[str, Any]:
        if isinstance(items, Mapping) or not all(isinstance(i, Mapping) for i in items):
            raise invalid("sync takes a list of item mappings", param="items")
        rows = []
        for n, item in enumerate(items):
            row = dict(item)
            if "passages" in row:
                row["passages"] = encode_passage_vectors(row["passages"], f"items[{n}].passages")
            rows.append(row)
        scope = members.pop("scope")
        if members.get("dry_run") is False:
            members.pop("dry_run")
        return _put({"items": rows}, scope_filter=dict(scope) if scope is not None else None, **members)

    @endpoint
    def sync(
        self,
        items: Sequence[Mapping[str, Any]],
        *,
        mode: str,
        scope: Optional[Mapping[str, Any]] = None,
        edges: Optional[Sequence[Mapping[str, Any]]] = None,
        dry_run: bool = False,
        match_by: Optional[str] = None,
        update_strategy: Optional[str] = None,
        node_attrs_mismatch: Optional[str] = None,
        missing_policy: Optional[str] = None,
        correction: Optional[str] = None,
        state_note: Optional[str] = None,
        producer: Optional[str] = None,
        producer_version: Optional[str] = None,
        expected_head_tx: Optional[int] = None,
        idempotency_key: Optional[str] = None,
    ) -> Op[SyncOutcome]:
        """``POST /sync``: reconciles ``items`` (nodes with their versions)
        and ``edges`` against the current state. ``mode`` is ``upsert`` or
        ``scoped_reconcile`` (which acts on what ``scope`` selects, wire
        ``scope_filter``). An ``Idempotency-Key`` is generated when none is
        given."""
        check_correction(correction, "correction")
        body = self._sync_body(items, dict(mode=mode, scope=scope, edges=list(edges) if edges else None,
                                           dry_run=dry_run, match_by=match_by, update_strategy=update_strategy,
                                           node_attrs_mismatch=node_attrs_mismatch, missing_policy=missing_policy,
                                           correction=correction, state_note=state_note, producer=producer,
                                           producer_version=producer_version, expected_head_tx=expected_head_tx))
        resp = yield from fetch(keyed(self._path("sync"), body, idempotency_key))
        return SyncOutcome.from_dict(resp.body())

    @endpoint
    def sync_bulk(
        self,
        items: Sequence[Mapping[str, Any]],
        *,
        mode: str,
        scope: Optional[Mapping[str, Any]] = None,
        edges: Optional[Sequence[Mapping[str, Any]]] = None,
        dry_run: bool = False,
        match_by: Optional[str] = None,
        update_strategy: Optional[str] = None,
        node_attrs_mismatch: Optional[str] = None,
        missing_policy: Optional[str] = None,
        correction: Optional[str] = None,
        state_note: Optional[str] = None,
        producer: Optional[str] = None,
        producer_version: Optional[str] = None,
        expected_head_tx: Optional[int] = None,
        idempotency_key: Optional[str] = None,
    ) -> Op[SyncOutcome]:
        """``POST /sync/bulk``: :meth:`sync` for item sets beyond the
        interactive limits, committed through a batch build."""
        check_correction(correction, "correction")
        body = self._sync_body(items, dict(mode=mode, scope=scope, edges=list(edges) if edges else None,
                                           dry_run=dry_run, match_by=match_by, update_strategy=update_strategy,
                                           node_attrs_mismatch=node_attrs_mismatch, missing_policy=missing_policy,
                                           correction=correction, state_note=state_note, producer=producer,
                                           producer_version=producer_version, expected_head_tx=expected_head_tx))
        resp = yield from fetch(keyed(self._path("sync", "bulk"), body, idempotency_key))
        return SyncOutcome.from_dict(resp.body())

    def _patch(self, table: str, item_id: int, set_: dict[str, Any], correction: Optional[str],
               state_note: Optional[str], expect_tx: Optional[int], expect_state_hash: Optional[str],
               expected_head_tx: Optional[int], key: Optional[str]) -> Op[MutationOutcome]:
        check_correction(correction, "correction")
        body = _put({"set": set_}, correction=correction, state_note=state_note, expect_tx=expect_tx,
                    expect_state_hash=expect_state_hash, expected_head_tx=expected_head_tx)
        resp = yield from fetch(write("PATCH", self._path(table, item_id, "state"), body, key))
        return MutationOutcome.from_dict(resp.body())

    @endpoint
    def update_version_state(
        self,
        version_id: int,
        *,
        valid_from: Optional[DayLike] = UNSET,
        valid_to: Optional[DayLike] = UNSET,
        asserted_at: Optional[DayLike] = UNSET,
        lifecycle: Optional[str] = None,
        tier: Optional[str] = None,
        acl: Optional[Mapping[str, Any]] = None,
        flags_set: Optional[Sequence[str]] = None,
        flags_clear: Optional[Sequence[str]] = None,
        correction: Optional[str] = None,
        state_note: Optional[str] = None,
        expect_tx: Optional[int] = None,
        expect_state_hash: Optional[str] = None,
        expected_head_tx: Optional[int] = None,
        idempotency_key: Optional[str] = None,
    ) -> Op[MutationOutcome]:
        """``PATCH /versions/{id}/state``. Members left ``UNSET`` keep their
        value; ``None`` opens an interval end or clears ``asserted_at``.
        Changing the dates of a dated version needs a ``correction`` (K13);
        pass ``expect_state_hash`` to refuse a concurrent change."""
        s = patch_set("set", valid_from=valid_from, valid_to=valid_to, asserted_at=asserted_at, lifecycle=lifecycle,
                      tier=tier, acl=acl, flags_set=flags_set, flags_clear=flags_clear)
        return (yield from self._patch("versions", version_id, s, correction, state_note, expect_tx,
                                       expect_state_hash, expected_head_tx, idempotency_key))

    @endpoint
    def update_edge_state(
        self,
        edge_id: int,
        *,
        valid_from: Optional[DayLike] = UNSET,
        valid_to: Optional[DayLike] = UNSET,
        asserted_at: Optional[DayLike] = UNSET,
        end_asserted_at: Optional[DayLike] = UNSET,
        lifecycle: Optional[str] = None,
        tier: Optional[str] = None,
        acl: Optional[Mapping[str, Any]] = None,
        flags_set: Optional[Sequence[str]] = None,
        flags_clear: Optional[Sequence[str]] = None,
        correction: Optional[str] = None,
        state_note: Optional[str] = None,
        expect_tx: Optional[int] = None,
        expect_state_hash: Optional[str] = None,
        expected_head_tx: Optional[int] = None,
        idempotency_key: Optional[str] = None,
    ) -> Op[MutationOutcome]:
        """``PATCH /edges/{id}/state``, as :meth:`update_version_state` plus
        ``end_asserted_at`` (K14: needs a finite ``valid_to``)."""
        s = patch_set("set", valid_from=valid_from, valid_to=valid_to, asserted_at=asserted_at,
                      end_asserted_at=end_asserted_at, lifecycle=lifecycle, tier=tier, acl=acl, flags_set=flags_set,
                      flags_clear=flags_clear)
        return (yield from self._patch("edges", edge_id, s, correction, state_note, expect_tx, expect_state_hash,
                                       expected_head_tx, idempotency_key))

    def _retract(self, table: str, item_id: int, note: Optional[str], expect_tx: Optional[int],
                 expect_state_hash: Optional[str], expected_head_tx: Optional[int],
                 key: Optional[str]) -> Op[MutationOutcome]:
        body = _put({}, note=note, expect_tx=expect_tx, expect_state_hash=expect_state_hash,
                    expected_head_tx=expected_head_tx)
        resp = yield from fetch(write("POST", self._path(table, item_id, "retract"), body, key))
        return MutationOutcome.from_dict(resp.body())

    @endpoint
    def retract_version(
        self,
        version_id: int,
        *,
        note: Optional[str] = None,
        expect_tx: Optional[int] = None,
        expect_state_hash: Optional[str] = None,
        expected_head_tx: Optional[int] = None,
        idempotency_key: Optional[str] = None,
    ) -> Op[MutationOutcome]:
        """``POST /versions/{id}/retract``: retracts a verified version. A
        ``proposed`` version cannot be retracted; withdraw it with
        :meth:`withdraw_version`. Retracting a version the caller created
        needs only the ``write`` permission and records no review;
        retracting another principal's version needs the ``review``
        permission (else :class:`ForbiddenError` with rule
        ``reject_needs_review``) and records a ``reject`` review."""
        return (yield from self._retract("versions", version_id, note, expect_tx, expect_state_hash,
                                         expected_head_tx, idempotency_key))

    @endpoint
    def retract_edge(
        self,
        edge_id: int,
        *,
        note: Optional[str] = None,
        expect_tx: Optional[int] = None,
        expect_state_hash: Optional[str] = None,
        expected_head_tx: Optional[int] = None,
        idempotency_key: Optional[str] = None,
    ) -> Op[MutationOutcome]:
        """``POST /edges/{id}/retract``: retracts a verified edge, as
        :meth:`retract_version`."""
        return (yield from self._retract("edges", edge_id, note, expect_tx, expect_state_hash, expected_head_tx,
                                         idempotency_key))

    @endpoint
    def withdraw_version(
        self,
        version_id: int,
        *,
        note: Optional[str] = None,
        expect_tx: Optional[int] = None,
        expect_state_hash: Optional[str] = None,
        expected_head_tx: Optional[int] = None,
        idempotency_key: Optional[str] = None,
    ) -> Op[MutationOutcome]:
        """``PATCH /versions/{id}/state`` setting ``lifecycle = rejected``,
        with ``note`` as the ``state_note``: withdraws a ``proposed``
        version the caller created, which needs only the ``write``
        permission and records no review. On a version another principal
        created the same request is a rejection: it needs the ``review``
        permission (else :class:`ForbiddenError` with rule
        ``reject_needs_review``) and records a ``reject`` review."""
        return (yield from self._patch("versions", version_id, {"lifecycle": "rejected"}, None, note, expect_tx,
                                       expect_state_hash, expected_head_tx, idempotency_key))

    @endpoint
    def withdraw_edge(
        self,
        edge_id: int,
        *,
        note: Optional[str] = None,
        expect_tx: Optional[int] = None,
        expect_state_hash: Optional[str] = None,
        expected_head_tx: Optional[int] = None,
        idempotency_key: Optional[str] = None,
    ) -> Op[MutationOutcome]:
        """``PATCH /edges/{id}/state`` setting ``lifecycle = rejected``: as
        :meth:`withdraw_version`, for an edge."""
        return (yield from self._patch("edges", edge_id, {"lifecycle": "rejected"}, None, note, expect_tx,
                                       expect_state_hash, expected_head_tx, idempotency_key))

    @endpoint
    def review(
        self,
        target: Any,
        *,
        verdict: str,
        note: Optional[str] = None,
        tier: Optional[str] = None,
        apply: bool = True,
        expect_tx: Optional[int] = None,
        expect_state_hash: Optional[str] = None,
        expected_head_tx: Optional[int] = None,
        idempotency_key: Optional[str] = None,
    ) -> Op[ReviewsOutcome]:
        """``POST /reviews``: approves or rejects one existing item (an
        :class:`~normadb.ItemHandle` or ``("version", id)``). With ``apply``
        the target is verified as soon as its review rules are satisfied;
        ``expect_state_hash`` refuses the review if the item changed."""
        if verdict not in ("approve", "reject"):
            raise invalid(f"verdict must be 'approve' or 'reject', got {verdict!r}", param="verdict")
        row = _put({"target": target_id(target, "target"), "verdict": verdict}, tier=tier, note=note,
                   expect_tx=expect_tx, expect_state_hash=expect_state_hash)
        body = _put({"reviews": [row], "apply": apply}, expected_head_tx=expected_head_tx)
        resp = yield from fetch(write("POST", self._path("reviews"), body, idempotency_key))
        return ReviewsOutcome.from_dict(resp.body())

    @endpoint
    def resolve_mention(
        self,
        mention_id: int,
        *,
        node_uri: Optional[str],
        confidence: Optional[int] = None,
        lifecycle: Optional[str] = None,
        idempotency_key: Optional[str] = None,
    ) -> Op[MutationOutcome]:
        """Resolves mention ``mention_id`` to ``node_uri`` (``None``
        unresolves it), as a one-row ``mutate`` with an ``Idempotency-Key``
        (generated when none is given)."""
        cs = ChangeSet()
        cs.resolution(mention_id, node=node_uri, confidence=confidence, lifecycle=lifecycle)
        resp = yield from fetch(keyed(self._path("mutate"), cs.to_mutate(), idempotency_key))
        return MutationOutcome.from_dict(resp.body())

    @endpoint
    def redirect_node(
        self,
        from_uri: str,
        *,
        to_uri: Optional[str],
        idempotency_key: Optional[str] = None,
    ) -> Op[MutationOutcome]:
        """Redirects node ``from_uri`` to ``to_uri`` (``None`` splits it
        again), as a one-row ``mutate`` with an ``Idempotency-Key``
        (generated when none is given)."""
        cs = ChangeSet()
        cs.redirect(from_uri, to=to_uri)
        resp = yield from fetch(keyed(self._path("mutate"), cs.to_mutate(), idempotency_key))
        return MutationOutcome.from_dict(resp.body())

    @endpoint
    def erase(
        self,
        target: Any,
        *,
        reason: str,
        immediate: bool = False,
        idempotency_key: Optional[str] = None,
    ) -> Op[CommitResult]:
        """``POST /erase``: erases the content of one item (``version``,
        ``edge``, ``mention``, ``node`` or ``node_attrs``)."""
        if not isinstance(reason, str) or not reason:
            raise invalid("erase needs a reason", param="reason")
        body = {"targets": [target_id(target, "target", _ERASE_TYPES)], "reason": reason, "immediate": immediate}
        resp = yield from fetch(write("POST", self._path("erase"), body, idempotency_key))
        return CommitResult.from_dict(resp.body(), resp.tx)
