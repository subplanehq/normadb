"""Tolerant JSON accessors shared by the response models."""

from __future__ import annotations

from typing import Any, Mapping

JsonDict = Mapping[str, Any]


def _d(v: Any) -> JsonDict:
    return v if isinstance(v, Mapping) else {}


def _l(v: Any) -> list[Any]:
    return list(v) if isinstance(v, list) else []


def _opt(cls: Any, v: Any) -> Any:
    return cls.from_dict(v) if isinstance(v, Mapping) else None


def _str_map(v: Any) -> dict[str, str]:
    return {str(k): str(x) for k, x in _d(v).items()}
