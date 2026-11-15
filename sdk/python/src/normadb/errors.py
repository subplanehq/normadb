"""Typed errors of the NormaDB SDK (spec 08 §8).

Every error the SDK raises derives from :class:`NormaError`:

* :class:`NormaValidationError` — raised locally, before any request is
  sent (for example a span that cuts a UTF-8 character in half).
* :class:`NormaConnectionError` — the server could not be reached.
* :class:`NormaApiError` — the server answered with an error body; the
  subclass is chosen by the error ``code`` (falling back to the HTTP status).
"""

from __future__ import annotations

from typing import Any, Mapping

__all__ = [
    "NormaError",
    "NormaValidationError",
    "NormaConnectionError",
    "NormaTimeoutError",
    "NormaApiError",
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
]


class NormaError(Exception):
    """Base class of every error raised by the SDK."""


class NormaValidationError(NormaError, ValueError):
    """Input rejected locally, before anything was sent to the server."""


class NormaConnectionError(NormaError):
    """The server could not be reached (DNS, refused connection, TLS...)."""


class NormaTimeoutError(NormaConnectionError, TimeoutError):
    """A request, or polling for a batch outcome, timed out."""


class NormaApiError(NormaError):
    """An error returned by ``normad`` (spec 08 §8).

    Attributes:
        status: The HTTP status code.
        code: The error code (``invariant_violation``, ``conflict``...).
        message: The human-readable message.
        details: Every violation found, as returned by the server.
        request_id: The ``x-normadb-request-id`` response header, if any.
        tx: The ``x-normadb-tx`` response header, if any.
        body: The decoded response body, when it was JSON.
    """

    default_code: str | None = None
    """The code this class represents; ``None`` for the generic class."""

    def __init__(
        self,
        message: str,
        *,
        status: int,
        code: str | None = None,
        details: list[Any] | None = None,
        request_id: str | None = None,
        tx: int | None = None,
        body: Any = None,
    ) -> None:
        self.status = status
        self.code = code if code is not None else (self.default_code or "unknown")
        self.message = message
        self.details: list[Any] = list(details or [])
        self.request_id = request_id
        self.tx = tx
        self.body = body
        super().__init__(self._render())

    def _render(self) -> str:
        text = f"[{self.status} {self.code}] {self.message}"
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


class InvalidRequestError(NormaApiError):
    """``invalid_request`` (400): malformed request or unknown fields."""

    default_code = "invalid_request"


class UnauthenticatedError(NormaApiError):
    """``unauthenticated`` (401): missing or invalid token."""

    default_code = "unauthenticated"


class ForbiddenError(NormaApiError):
    """``forbidden`` (403): permission or database not granted."""

    default_code = "forbidden"


class NotFoundError(NormaApiError):
    """``not_found`` (404): unknown database, batch or pin."""

    default_code = "not_found"


class ConflictError(NormaApiError):
    """``conflict`` (409): stale base, ``expect_tx`` mismatch, rollback conflict."""

    default_code = "conflict"


class InvariantViolationError(NormaApiError):
    """``invariant_violation`` (422): a kernel or pack invariant failed."""

    default_code = "invariant_violation"


class ReviewRequiredError(NormaApiError):
    """``review_required`` (422): a lifecycle change lacks approvals."""

    default_code = "review_required"


class PackChangeForbiddenError(NormaApiError):
    """``pack_change_forbidden`` (422): the pack change is in the forbidden class."""

    default_code = "pack_change_forbidden"


class TriggerTooLargeError(NormaApiError):
    """``trigger_too_large`` (422): a trigger would exceed ``max_targets``."""

    default_code = "trigger_too_large"


class ReplayUnavailableError(NormaApiError):
    """``replay_unavailable`` (410): the commit can no longer be replayed."""

    default_code = "replay_unavailable"


class ReconstructionLimitError(NormaApiError):
    """``reconstruction_limit`` (422): a reconstructed read exceeded its bounds."""

    default_code = "reconstruction_limit"


class NotCommitterError(NormaApiError):
    """``not_committer`` (421): this process does not hold the committer role."""

    default_code = "not_committer"


class UnavailableError(NormaApiError):
    """``unavailable`` (503): object store or cache not ready."""

    default_code = "unavailable"


class CorruptError(NormaApiError):
    """``corrupt`` (500): a file failed verification."""

    default_code = "corrupt"


_BY_CODE: dict[str, type[NormaApiError]] = {
    str(cls.default_code): cls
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

_BY_STATUS: dict[int, type[NormaApiError]] = {
    400: InvalidRequestError,
    401: UnauthenticatedError,
    403: ForbiddenError,
    404: NotFoundError,
    409: ConflictError,
    410: ReplayUnavailableError,
    421: NotCommitterError,
    503: UnavailableError,
}


def error_from_response(
    status: int,
    body: Any,
    *,
    request_id: str | None = None,
    tx: int | None = None,
) -> NormaApiError:
    """Builds the typed error for an error response.

    ``body`` is the decoded JSON body (``{"error": {...}}``), a bare error
    object (as found in a rejected batch status), or anything else.
    """
    err: Mapping[str, Any] = {}
    if isinstance(body, Mapping):
        inner = body.get("error")
        if isinstance(inner, Mapping):
            err = inner
        elif "code" in body:
            err = body
    code = err.get("code") if isinstance(err.get("code"), str) else None
    message = err.get("message")
    if not isinstance(message, str) or not message:
        message = f"HTTP {status}" if not isinstance(body, str) or not body else body[:500]
    details = err.get("details")
    cls = _BY_CODE.get(code or "") or _BY_STATUS.get(status) or NormaApiError
    return cls(
        message,
        status=status,
        code=code,
        details=details if isinstance(details, list) else None,
        request_id=request_id,
        tx=tx,
        body=body,
    )
