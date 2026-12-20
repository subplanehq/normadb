"""The ``db.drafts`` and ``db.admin`` namespaces."""

from __future__ import annotations

import uuid
from typing import Any, Mapping, Optional, Sequence, TypeVar, Union

from ._http import Request, keyed, seg
from ._ops import Op, Runtime, Surface, endpoint, fetch
from ._values import uint
from .changeset import ChangeSet
from .errors import invalid
from .models import HeadInfo
from .outcomes import (
    CommitResult,
    DatabaseInfo,
    Draft,
    DraftCreated,
    DraftDeleted,
    DraftPreview,
    DraftSummary,
    MutationOutcome,
    Pin,
    VerifyReport,
    View,
)

__all__ = ["Drafts", "Admin"]

M = TypeVar("M")


def _payload(changeset: ChangeSet) -> dict[str, Any]:
    if not isinstance(changeset, ChangeSet):
        raise invalid("a draft payload is a ChangeSet", param="changeset")
    return changeset.to_mutate()


def _acl(body: dict[str, Any], acl: Optional[Mapping[str, Any]]) -> dict[str, Any]:
    if acl is not None:
        body["acl"] = dict(acl)
    return body


class _Namespace(Surface[M]):
    def __init__(self, rt: Runtime, mode: type[M], name: str) -> None:
        super().__init__(rt, mode)
        self._name = name

    def __repr__(self) -> str:
        return f"{type(self).__name__}({self._name!r})"

    def _path(self, *parts: Any) -> str:
        return "/db/" + seg(self._name) + "".join("/" + seg(p) for p in parts)


class Drafts(_Namespace[M]):
    """Drafts: a ChangeSet stored on the server, previewed against the head
    and submitted later, possibly by someone else."""

    @endpoint
    def create(self, changeset: ChangeSet, *, acl: Optional[Mapping[str, Any]] = None) -> Op[DraftCreated]:
        """``POST /drafts``: stores ``changeset`` as a new draft."""
        body = _acl({}, acl)
        body["payload"] = _payload(changeset)
        resp = yield from fetch(Request("POST", self._path("drafts"), json=body))
        return DraftCreated.from_dict(resp.body())

    @endpoint
    def list(self) -> Op[list[DraftSummary]]:
        """``GET /drafts``: the drafts the caller may see."""
        resp = yield from fetch(Request("GET", self._path("drafts"), retry="idempotent"))
        rows = resp.body().get("drafts", [])
        return [DraftSummary.from_dict(d) for d in rows if isinstance(d, dict)]

    @endpoint
    def get(self, draft_id: str) -> Op[Draft]:
        """``GET /drafts/{id}``: a draft with its payload."""
        resp = yield from fetch(Request("GET", self._path("drafts", draft_id), retry="idempotent"))
        return Draft.from_dict(resp.body())

    @endpoint
    def update(self, draft_id: str, changeset: ChangeSet, *, expect_rev: int,
               acl: Optional[Mapping[str, Any]] = None) -> Op[DraftSummary]:
        """``PUT /drafts/{id}``: replaces the payload while the draft is at
        revision ``expect_rev``."""
        body = _acl({"expect_rev": uint(expect_rev, "expect_rev", 2**64 - 1)}, acl)
        body["payload"] = _payload(changeset)
        resp = yield from fetch(Request("PUT", self._path("drafts", draft_id), json=body))
        return DraftSummary.from_dict(resp.body())

    @endpoint
    def preview(self, draft_id: str) -> Op[DraftPreview]:
        """``POST /drafts/{id}/preview``: validates the draft against the head
        without committing."""
        resp = yield from fetch(Request("POST", self._path("drafts", draft_id, "preview"), json={}, retry="idempotent"))
        return DraftPreview.from_dict(resp.body())

    @endpoint
    def submit(self, draft_id: str, *, idempotency_key: Optional[str] = None) -> Op[MutationOutcome]:
        """``POST /drafts/{id}/submit``: commits the draft. An
        ``Idempotency-Key`` is generated when none is given."""
        resp = yield from fetch(keyed(self._path("drafts", draft_id, "submit"), {}, idempotency_key))
        return MutationOutcome.from_dict(resp.body())

    @endpoint
    def delete(self, draft_id: str) -> Op[DraftDeleted]:
        """``DELETE /drafts/{id}``."""
        resp = yield from fetch(Request("DELETE", self._path("drafts", draft_id)))
        return DraftDeleted.from_dict(resp.body())


class Admin(_Namespace[M]):
    """Administration calls (``admin`` permission unless noted)."""

    @endpoint
    def info(self) -> Op[DatabaseInfo]:
        """``GET /databases/{name}``: head, mount and committer state."""
        resp = yield from fetch(Request("GET", "/databases/" + seg(self._name), retry="idempotent"))
        return DatabaseInfo.from_dict(resp.body())

    @endpoint
    def head(self) -> Op[HeadInfo]:
        """``GET /head`` (read): the head commit, pack and settings."""
        resp = yield from fetch(Request("GET", self._path("head"), retry="idempotent"))
        return HeadInfo.from_dict(resp.body(), resp.tx)

    @endpoint
    def settings(self) -> Op[dict[str, Any]]:
        """The settings in force (from ``GET /head``)."""
        resp = yield from fetch(Request("GET", self._path("head"), retry="idempotent"))
        return HeadInfo.from_dict(resp.body(), resp.tx).settings

    @endpoint
    def update_settings(self, settings: Mapping[str, Any]) -> Op[dict[str, Any]]:
        """``PATCH /settings``: changes database settings."""
        resp = yield from fetch(Request("PATCH", self._path("settings"), json=dict(settings)))
        return resp.body()

    @endpoint
    def update_pack(self, pack_toml: str) -> Op[dict[str, Any]]:
        """``PUT /pack``: activates a pack version."""
        resp = yield from fetch(Request("PUT", self._path("pack"), json={"pack_toml": pack_toml}))
        return resp.body()

    @endpoint
    def compact(self, *, all: bool = False, segment_ids: Optional[Sequence[Union[int, str]]] = None) -> Op[dict[str, Any]]:
        """``POST /compact``: compacts ``segment_ids`` (16 hex digits; ints
        are converted) or, with ``all``, every segment."""
        body: dict[str, Any] = {"all": all}
        if segment_ids:
            body["segment_ids"] = [f"{s:016x}" if isinstance(s, int) else str(s) for s in segment_ids]
        resp = yield from fetch(Request("POST", self._path("compact"), json=body))
        return resp.body()

    @endpoint
    def verify(self, checks: Optional[Sequence[str]] = None) -> Op[VerifyReport]:
        """``POST /verify``: runs ``chain``, ``files``, ``rebuild``,
        ``invariants`` and/or ``oracle`` (all when omitted)."""
        body: dict[str, Any] = {} if checks is None else {"checks": list(checks)}
        resp = yield from fetch(Request("POST", self._path("verify"), json=body))
        return VerifyReport.from_dict(resp.body())

    @endpoint
    def rollback(self, batch_ids: Union[str, Sequence[str]], *, reason: str = "", purge: bool = False) -> Op[CommitResult]:
        """``POST /rollback``: withdraws committed batches."""
        ids = [batch_ids] if isinstance(batch_ids, str) else list(batch_ids)
        body = {"batch_ids": ids, "purge": purge, "reason": reason}
        resp = yield from fetch(Request("POST", self._path("rollback"), json=body))
        return CommitResult.from_dict(resp.body(), resp.tx)

    @endpoint
    def manifest(self, tx: int) -> Op[dict[str, Any]]:
        """``GET /manifests/{tx}`` (audit)."""
        resp = yield from fetch(Request("GET", self._path("manifests", tx), retry="idempotent"))
        return resp.body()

    @endpoint
    def view(self, tx: int) -> Op[View]:
        """``GET /views/{tx}`` (audit): the canonical files of commit ``tx``."""
        resp = yield from fetch(Request("GET", self._path("views", tx), retry="idempotent"))
        return View.from_dict(resp.body())

    @endpoint
    def create_pin(self, reason: str = "", *, tx: Optional[int] = None, pin_id: Optional[str] = None,
                   expires_at: Optional[int] = None) -> Op[Pin]:
        """``POST /pins``: retains commit ``tx`` (the head when omitted)
        under ``pin_id`` (``sdk-<uuid>`` when omitted)."""
        pid = pin_id or f"sdk-{uuid.uuid4().hex}"
        if tx is None:
            head = yield from fetch(Request("GET", self._path("head"), retry="idempotent"))
            tx = HeadInfo.from_dict(head.body(), head.tx).tx
        body: dict[str, Any] = {"pin_id": pid, "tx": tx, "reason": reason}
        if expires_at is not None:
            body["expires_at"] = expires_at
        resp = yield from fetch(Request("POST", self._path("pins"), json=body))
        pin = Pin.from_dict(resp.body())
        pin.pin_id = pin.pin_id or pid
        pin.tx = tx if pin.tx is None else pin.tx
        pin.reason = pin.reason or reason
        return pin

    @endpoint
    def list_pins(self) -> Op[list[Pin]]:
        """``GET /pins``."""
        resp = yield from fetch(Request("GET", self._path("pins"), retry="idempotent"))
        return [Pin.from_dict(p) for p in resp.body().get("pins", []) if isinstance(p, dict)]

    @endpoint
    def delete_pin(self, pin_id: str) -> Op[None]:
        """``DELETE /pins/{id}``."""
        yield from fetch(Request("DELETE", self._path("pins", pin_id)))
        return None
