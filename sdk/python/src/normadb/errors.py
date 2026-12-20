"""Typed errors of the NormaDB SDK.

Every error the SDK raises is a :class:`NormaError` and carries the same
fields, whether the server answered or the SDK refused the input locally:

* ``status``: the HTTP status, ``None`` when nothing was received (local
  validation, connection failure, timeout).
* ``code``: ``invalid_request``, ``invariant_violation``, ``conflict``...
* ``rule``, ``param``, ``hint``: the failed rule (``K13``), the offending
  request member (``state_changes[0].correction``) and how to fix it, each
  ``None`` when unknown.
* ``message``, ``details`` (every violation found), ``request_id`` and
  ``tx`` (from the response headers), and ``retry_after`` (the integer
  ``Retry-After`` header in seconds, capped at 30, when present).

The subclass is chosen by ``code``, falling back to the HTTP status, so
``except ConflictError`` works for an ``expect_state_hash`` mismatch and
``except InvariantViolationError`` for a local K4/K13/K14/K15 check alike.
"""

from __future__ import annotations

from typing import Any, Mapping, Optional

__all__ = [
    "NormaError",
    "NormaConnectionError",
    "NormaTimeoutError",
    "InvalidRequestError",
    "UnauthenticatedError",
    "ForbiddenError",
    "NotFoundError",
    "ConflictError",
    "InvariantViolationError",
    "ReviewRequiredError",
    "PackChangeForbiddenError",
    "TriggerTooLargeError",
    "ReplayUnavailableError",
    "ReconstructionLimitError",
    "NotCommitterError",
    "UnavailableError",
    "CorruptError",
    "error_from_response",
    "invalid",
    "violation",
]


class NormaError(Exception):
    """Base class of every error raised by the SDK."""

    default_code: str = "unknown"
    """The code this class represents."""

    def __init__(
        self,
        message: str,
        *,
        status: Optional[int] = None,
        code: Optional[str] = None,
        rule: Optional[str] = None,
        param: Optional[str] = None,
        hint: Optional[str] = None,
        details: Optional[list[Any]] = None,
        request_id: Optional[str] = None,
        tx: Optional[int] = None,
        retry_after: Optional[float] = None,
    ) -> None:
        self.status = status
        self.code = code if code is not None else self.default_code
        self.rule = rule
        self.param = param
        self.hint = hint
        self.message = message
        self.details: list[Any] = list(details or [])
        self.request_id = request_id
        self.tx = tx
        self.retry_after = retry_after
        super().__init__(self._render())

    def _render(self) -> str:
        head = " ".join(str(p) for p in (self.status, self.code, self.rule) if p is not None)
        text = f"[{head}] {self.message}"
        if self.param:
            text += f" (param: {self.param})"
        if self.hint:
            text += f" (hint: {self.hint})"
        if self.details:
            shown = "; ".join(_render_detail(d) for d in self.details[:5])
            more = len(self.details) - 5
            text += f" ({shown}{f'; +{more} more' if more > 0 else ''})"
        if self.request_id:
            text += f" [request_id={self.request_id}]"
        return text


def _render_detail(d: Any) -> str:
    if isinstance(d, Mapping):
        rule = d.get("rule")
        msg = d.get("message", "")
        return f"{rule}: {msg}" if rule else str(msg)
    return str(d)


class NormaConnectionError(NormaError):
    """The server could not be reached (DNS, refused or reset connection, TLS)."""

    default_code = "connection_error"


class NormaTimeoutError(NormaConnectionError, TimeoutError):
    """A request, or polling for a batch outcome, timed out."""

    default_code = "timeout"


class InvalidRequestError(NormaError):
    """``invalid_request``: a malformed request, locally or on the server (400)."""

    default_code = "invalid_request"


class UnauthenticatedError(NormaError):
    """``unauthenticated`` (401): missing or invalid token."""

    default_code = "unauthenticated"


class ForbiddenError(NormaError):
    """``forbidden`` (403): permission or database not granted."""

    default_code = "forbidden"


class NotFoundError(NormaError):
    """``not_found`` (404): unknown database, batch, draft or pin."""

    default_code = "not_found"


class ConflictError(NormaError):
    """``conflict`` (409): stale ``expect_state_hash``, ``expect_tx`` or ``expect_rev``."""

    default_code = "conflict"


class InvariantViolationError(NormaError):
    """``invariant_violation``: a kernel or pack invariant failed (422), or a
    local K4/K13/K14/K15 check refused the input before it was sent."""

    default_code = "invariant_violation"


class ReviewRequiredError(NormaError):
    """``review_required`` (422): a lifecycle change lacks approvals."""

    default_code = "review_required"


class PackChangeForbiddenError(NormaError):
    """``pack_change_forbidden`` (422): the pack change is in the forbidden class."""

    default_code = "pack_change_forbidden"


class TriggerTooLargeError(NormaError):
    """``trigger_too_large`` (422): a trigger would exceed ``max_targets``."""

    default_code = "trigger_too_large"


class ReplayUnavailableError(NormaError):
    """``replay_unavailable`` (410): the commit can no longer be replayed."""

    default_code = "replay_unavailable"


class ReconstructionLimitError(NormaError):
    """``reconstruction_limit`` (422): a reconstructed read exceeded its bounds."""

    default_code = "reconstruction_limit"


class NotCommitterError(NormaError):
    """``not_committer`` (421): this process does not hold the committer role."""

    default_code = "not_committer"


class UnavailableError(NormaError):
    """``unavailable`` (503): object store or cache not ready, or WAL backpressure."""

    default_code = "unavailable"


class CorruptError(NormaError):
    """``corrupt`` (500): a file failed verification."""

    default_code = "corrupt"


_BY_CODE: dict[str, type[NormaError]] = {
    cls.default_code: cls
    for cls in (
        InvalidRequestError,
        UnauthenticatedError,
        ForbiddenError,
        NotFoundError,
        ConflictError,
        InvariantViolationError,
        ReviewRequiredError,
        PackChangeForbiddenError,
        TriggerTooLargeError,
        ReplayUnavailableError,
        ReconstructionLimitError,
        NotCommitterError,
        UnavailableError,
        CorruptError,
    )
}

_BY_STATUS: dict[int, type[NormaError]] = {
    400: InvalidRequestError,
    401: UnauthenticatedError,
    403: ForbiddenError,
    404: NotFoundError,
    409: ConflictError,
    410: ReplayUnavailableError,
    421: NotCommitterError,
    503: UnavailableError,
}


def _opt_str(err: Mapping[str, Any], key: str) -> Optional[str]:
    v = err.get(key)
    return v if isinstance(v, str) and v else None


def error_from_response(
    status: int,
    body: Any,
    *,
    request_id: Optional[str] = None,
    tx: Optional[int] = None,
    retry_after: Optional[float] = None,
) -> NormaError:
    """The typed error for an error response.

    ``body`` is the decoded JSON body (``{"error": {...}}``), a bare error
    object (as found in a rejected batch status), or anything else. The
    optional ``rule``, ``param`` and ``hint`` members are read when present.
    """
    err: Mapping[str, Any] = {}
    if isinstance(body, Mapping):
        inner = body.get("error")
        if isinstance(inner, Mapping):
            err = inner
        elif "code" in body:
            err = body
    code = _opt_str(err, "code")
    message = _opt_str(err, "message")
    if message is None:
        message = body[:500] if isinstance(body, str) and body else f"HTTP {status}"
    details = err.get("details")
    cls = _BY_CODE.get(code or "") or _BY_STATUS.get(status) or NormaError
    return cls(
        message,
        status=status,
        code=code,
        rule=_opt_str(err, "rule"),
        param=_opt_str(err, "param"),
        hint=_opt_str(err, "hint"),
        details=details if isinstance(details, list) else None,
        request_id=request_id,
        tx=tx,
        retry_after=retry_after,
    )


def invalid(message: str, *, param: Optional[str] = None, hint: Optional[str] = None) -> InvalidRequestError:
    """A local ``invalid_request`` error (nothing was sent)."""
    return InvalidRequestError(message, param=param, hint=hint)


def violation(rule: str, message: str, *, param: Optional[str] = None, hint: Optional[str] = None) -> InvariantViolationError:
    """A local ``invariant_violation`` error for kernel rule ``rule``."""
    return InvariantViolationError(message, rule=rule, param=param, hint=hint)
