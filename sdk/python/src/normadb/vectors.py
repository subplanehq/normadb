"""Compact wire form of passage vectors (spec 08 §6.2).

The write endpoints accept a vector as a JSON array of numbers or as a
base64 string of little-endian ``f32`` values, about half the size. The
server stores both forms identically. ``mutate``, ``create_version``,
``sync``, ``sync_bulk`` and the draft calls send passage vectors in the
base64 form; a vector already given as a string is sent as is.
"""

from __future__ import annotations

import base64
import binascii
import math
import struct
from typing import Any, Mapping, Sequence, Union

from .errors import NormaValidationError

Vector = Union[Sequence[float], str]

_F32 = 4


def encode_vector(vector: Vector, what: str = "vector") -> str:
    """Encodes ``vector`` as standard, padded base64 of little-endian ``f32``.

    Accepts any sequence of numbers (NumPy arrays included); a string is
    taken as already encoded and returned unchanged.
    """
    if isinstance(vector, str):
        return vector
    seq: Any = vector.tolist() if hasattr(vector, "tolist") else vector
    try:
        packed = struct.pack(f"<{len(seq)}f", *seq)
    except OverflowError as e:
        raise NormaValidationError(f"{what}: a value is outside the f32 range") from e
    except (struct.error, TypeError) as e:
        raise NormaValidationError(f"{what}: expected a sequence of numbers") from e
    if not math.isfinite(sum(seq)):
        raise NormaValidationError(f"{what}: values must be finite (no NaN or infinity)")
    return base64.b64encode(packed).decode("ascii")


def decode_vector(encoded: str) -> list[float]:
    """Decodes a base64 vector (padding optional) to its ``f32`` values."""
    padded = encoded + "=" * (-len(encoded) % 4)
    try:
        raw = base64.b64decode(padded, validate=True)
    except (binascii.Error, ValueError) as e:
        raise NormaValidationError(f"vector is not valid base64: {e}") from e
    if len(raw) % _F32:
        raise NormaValidationError(f"base64 vector decodes to {len(raw)} bytes, not a multiple of {_F32}")
    return list(struct.unpack(f"<{len(raw) // _F32}f", raw))


def _passages(rows: Any, what: str) -> Any:
    if not isinstance(rows, list):
        return rows
    out: list[Any] = []
    for i, p in enumerate(rows):
        vectors = p.get("vectors") if isinstance(p, Mapping) else None
        if isinstance(vectors, Mapping):
            p = dict(p)
            p["vectors"] = {
                space: encode_vector(v, f"{what}[{i}].vectors[{space!r}]") for space, v in vectors.items()
            }
        out.append(p)
    return out


def encode_request_vectors(request: Mapping[str, Any]) -> dict[str, Any]:
    """A copy of a mutate, version, sync or draft payload with every passage
    vector, and every ``vectors`` row, in base64; the input is not modified."""
    body = dict(request)
    if "passages" in body:
        body["passages"] = _passages(body["passages"], "passages")
    if isinstance(body.get("vectors"), list):
        body["vectors"] = [
            {**row, "vector": encode_vector(row["vector"], f"vectors[{i}].vector")}
            if isinstance(row, Mapping) and "vector" in row
            else row
            for i, row in enumerate(body["vectors"])
        ]
    for key in ("versions", "items"):
        rows = body.get(key)
        if not isinstance(rows, list):
            continue
        encoded: list[Any] = []
        for i, row in enumerate(rows):
            if isinstance(row, Mapping) and isinstance(row.get("passages"), list):
                row = dict(row)
                row["passages"] = _passages(row["passages"], f"{key}[{i}].passages")
            encoded.append(row)
        body[key] = encoded
    return body
