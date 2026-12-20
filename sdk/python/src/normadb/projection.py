"""Opt-in version and edge metadata response models."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping, Optional

__all__ = ["EdgeDetails", "VersionDetails", "VersionReview", "edge_details", "version_details"]


def _d(v: Any) -> Mapping[str, Any]:
    return v if isinstance(v, Mapping) else {}


@dataclass
class VersionReview:
    """One canonical ``reviews`` row of a version or edge. ``committed_at``
    (microseconds since the Unix epoch) is set with ``include_committed_at``."""

    review_id: int = 0
    principal: str = ""
    principal_class: str = ""
    verdict: str = ""
    tier: Optional[str] = None
    note: Optional[str] = None
    tx: int = 0
    committed_at: Optional[int] = None

    @classmethod
    def from_dict(cls, d: Mapping[str, Any]) -> "VersionReview":
        return cls(
            review_id=d.get("review_id", 0),
            principal=d.get("principal", ""),
            principal_class=d.get("principal_class", ""),
            verdict=d.get("verdict", ""),
            tier=d.get("tier"),
            note=d.get("note"),
            tx=d.get("tx", 0),
            committed_at=d.get("committed_at"),
        )


@dataclass
class EdgeDetails:
    """Projected metadata shared by versions and edges; each field is
    ``None`` unless requested. ``committed_at`` is the commit time of
    ``created_tx`` in microseconds since the Unix epoch; ``batch_id`` is the
    batch that created the item (see :func:`idempotency_batch_id`)."""

    created_by: Optional[str] = None
    reviews: Optional[list[VersionReview]] = None
    committed_at: Optional[int] = None
    batch_id: Optional[str] = None


@dataclass
class VersionDetails(EdgeDetails):
    """Projected version metadata; each field is ``None`` unless requested."""

    attrs: Optional[dict[str, str]] = None
    facets: Optional[dict[str, str]] = None
    created_tx: Optional[int] = None


def edge_details(d: Mapping[str, Any]) -> dict[str, Any]:
    reviews = d.get("reviews")
    return {
        "created_by": d.get("created_by"),
        "reviews": [VersionReview.from_dict(_d(r)) for r in reviews] if isinstance(reviews, list) else None,
        "committed_at": d.get("committed_at"),
        "batch_id": d.get("batch_id"),
    }


def version_details(d: Mapping[str, Any]) -> dict[str, Any]:
    attrs = d.get("attrs")
    facets = d.get("facets")
    return {
        "attrs": {str(k): str(v) for k, v in attrs.items()} if isinstance(attrs, Mapping) else None,
        "facets": {str(k): str(v) for k, v in facets.items()} if isinstance(facets, Mapping) else None,
        "created_tx": d.get("created_tx"),
        **edge_details(d),
    }
