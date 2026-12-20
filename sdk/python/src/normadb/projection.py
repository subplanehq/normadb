"""Opt-in version metadata response models."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping, Optional

__all__ = ["VersionDetails", "VersionReview", "version_details"]


def _d(v: Any) -> Mapping[str, Any]:
    return v if isinstance(v, Mapping) else {}


@dataclass
class VersionReview:
    """One canonical ``reviews`` row of a version."""

    review_id: int = 0
    principal: str = ""
    principal_class: str = ""
    verdict: str = ""
    tier: Optional[str] = None
    note: Optional[str] = None
    tx: int = 0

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
        )


@dataclass
class VersionDetails:
    """Projected version metadata; each field is ``None`` unless requested."""

    attrs: Optional[dict[str, str]] = None
    facets: Optional[dict[str, str]] = None
    created_by: Optional[str] = None
    created_tx: Optional[int] = None
    reviews: Optional[list[VersionReview]] = None


def version_details(d: Mapping[str, Any]) -> dict[str, Any]:
    attrs = d.get("attrs")
    facets = d.get("facets")
    reviews = d.get("reviews")
    return {
        "attrs": {str(k): str(v) for k, v in attrs.items()} if isinstance(attrs, Mapping) else None,
        "facets": {str(k): str(v) for k, v in facets.items()} if isinstance(facets, Mapping) else None,
        "created_by": d.get("created_by"),
        "created_tx": d.get("created_tx"),
        "reviews": [VersionReview.from_dict(_d(r)) for r in reviews] if isinstance(reviews, list) else None,
    }
