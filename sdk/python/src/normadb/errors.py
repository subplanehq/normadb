"""Errors raised by the client.

Decide by ``code``, never by the message. ``outcome_unknown`` is the field to
check after a failed write: when it is true, the write may have been applied.
"""

from __future__ import annotations

from typing import Any


class NormaError(Exception):
    """Base class of every error this package raises on purpose."""


class RequestFailed(NormaError):
    """A request failed for good, after any retries.

    ``status`` is 0 and ``code`` is ``"connection"`` if no answer arrived.
    To try a failed write again later, pass the same ``request_id`` and the
    same content. The engine then applies it at most once.
    """

    def __init__(
        self,
        message: str,
        *,
        status: int,
        code: str,
        retry: str = "no",
        field: str | None = None,
        details: Any = None,
        trace: str | None = None,
        request_id: str | None = None,
        outcome_unknown: bool = False,
        attempts: int = 1,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.status = status
        self.code = code
        self.retry = retry
        self.field = field
        self.details = details
        self.trace = trace
        self.request_id = request_id
        self.outcome_unknown = outcome_unknown
        self.attempts = attempts

    def __str__(self) -> str:
        parts = [f"{self.code}: {self.message}"]
        if self.field:
            parts.append(f"field {self.field}")
        if self.request_id:
            parts.append(f"request_id {self.request_id}")
        if self.outcome_unknown:
            parts.append("the write may have been applied")
        if self.trace:
            parts.append(f"trace {self.trace}")
        return " | ".join(parts)


class RuleViolation(RequestFailed):
    """The data breaks the ontology. ``violations`` lists each broken rule."""

    @property
    def violations(self) -> list[dict[str, Any]]:
        return list(self.details or [])


class ImportFailed(NormaError):
    """An import stopped at ``part``. All earlier parts are committed.

    Run the same import again with ``import_id=error.import_id`` and
    ``resume_from=error.part``.
    """

    def __init__(self, import_id: str, part: int, cause: Exception) -> None:
        super().__init__(f"import {import_id} stopped at part {part}: {cause}")
        self.import_id = import_id
        self.part = part
        self.cause = cause


class ConversionError(NormaError):
    """A row of a file can't be turned into a record."""


class ModelError(NormaError):
    """The customer's model failed, or answered with something unusable."""


class ReviewError(NormaError):
    """A review can't go on, because it is incomplete or the data changed."""
