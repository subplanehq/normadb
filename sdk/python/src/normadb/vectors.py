"""Compact wire form of passage vectors.

The write endpoints accept a vector as a JSON array of numbers or as a
base64 string of little-endian ``f32`` values, about half the size. The
server stores both forms identically. ``ChangeSet`` and ``sync`` send
passage vectors in the base64 form; a vector already given as a string is
sent as is.
"""

from __future__ import annotations

import base64
import binascii
import math
import struct
from typing import Any, Mapping, Sequence, Union

from .errors import invalid

__all__ = ["Vector", "encode_vector", "decode_vector", "encode_passage_vectors"]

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
        raise invalid(f"{what}: a value is outside the f32 range", param=what) from e
    except (struct.error, TypeError) as e:
        raise invalid(f"{what}: expected a sequence of numbers", param=what) from e
    if not math.isfinite(sum(seq)):
        raise invalid(f"{what}: values must be finite (no NaN or infinity)", param=what)
    return base64.b64encode(packed).decode("ascii")


def decode_vector(encoded: str) -> list[float]:
    """Decodes a base64 vector (padding optional) to its ``f32`` values."""
    padded = encoded + "=" * (-len(encoded) % 4)
    try:
        raw = base64.b64decode(padded, validate=True)
    except (binascii.Error, ValueError) as e:
        raise invalid(f"vector is not valid base64: {e}") from e
    if len(raw) % _F32:
        raise invalid(f"base64 vector decodes to {len(raw)} bytes, not a multiple of {_F32}")
    return list(struct.unpack(f"<{len(raw) // _F32}f", raw))


def encode_passage_vectors(rows: Any, what: str) -> Any:
    """A copy of passage rows with every vector in base64."""
    if not isinstance(rows, list):
        return rows
    out: list[Any] = []
    for i, p in enumerate(rows):
        vectors = p.get("vectors") if isinstance(p, Mapping) else None
        if isinstance(vectors, Mapping):
            p = {**p, "vectors": {s: encode_vector(v, f"{what}[{i}].vectors[{s!r}]") for s, v in vectors.items()}}
        out.append(p)
    return out
