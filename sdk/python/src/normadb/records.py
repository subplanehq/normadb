"""Record shapes, public IDs and vector encoding."""

from __future__ import annotations

import base64
import math
import re
import secrets
import struct
import sys
from array import array
from collections.abc import Iterable, Mapping, Sequence
from typing import Any
from urllib.parse import quote

Record = dict[str, Any]
"""A record as JSON. The shapes are in docs/api.md, section 3."""

_TYPE = re.compile(r"[A-Za-z][A-Za-z0-9_]{0,63}\Z")
_CONTROL = re.compile(r"[\x00-\x1f\x7f-\x9f]")


def new_request_id() -> str:
    """A random ID that names one write, however often it is sent."""
    return secrets.token_hex(16)


def record_id(type: str, key: str) -> str:
    """The public ID of an entity or passage."""
    _check_type(type)
    if not 1 <= len(key.encode()) <= 512 or _CONTROL.search(key):
        raise ValueError(f"a key is 1 to 512 bytes without control characters: {key!r}")
    return f"{type}/{key}"


def relation_id(type: str, from_: str, to: str, qualifier: str | None = None) -> str:
    """The public ID of a relation."""
    _check_type(type)
    parts = [from_, to] if qualifier is None else [from_, to, qualifier]
    # quote() leaves "~" alone, but the engine wants it encoded.
    return f"~{type}/" + "/".join(quote(p, safe="").replace("~", "%7E") for p in parts)


def id_of(record: Mapping[str, Any]) -> str | None:
    """The public ID of a record, or None if the engine will generate its key."""
    if record.get("id"):
        return str(record["id"])
    if record.get("kind") == "relation":
        return relation_id(record["type"], record["from"], record["to"], record.get("qualifier"))
    if record.get("key") is not None:
        return record_id(record["type"], record["key"])
    return None


def entity(type: str, key: str | None = None, **fields: Any) -> Record:
    """An entity. ``fields`` are ``properties``, ``aliases``, ``acl``, ``source`` and so on."""
    return _record("entity", type, key=key, **fields)


def passage(type: str, key: str | None = None, *, text: str, **fields: Any) -> Record:
    """A passage of text. ``fields`` are ``document``, ``position``, ``mentions``, ``acl``..."""
    return _record("passage", type, key=key, text=text, **fields)


def relation(
    type: str, from_: str, to: str, qualifier: str | None = None, **fields: Any
) -> Record:
    """A relation between two entity or passage IDs."""
    return _record("relation", type, **{"from": from_}, to=to, qualifier=qualifier, **fields)


def _record(kind: str, type: str, **fields: Any) -> Record:
    _check_type(type)
    return {"kind": kind, "type": type, **{k: v for k, v in fields.items() if v is not None}}


def _check_type(type: str) -> None:
    if not _TYPE.match(type):
        raise ValueError(f"not a type name: {type!r}")


def encode_vector(values: Iterable[float]) -> str:
    """Base64 of little-endian float32, about a third of the size of JSON numbers."""
    try:
        data = array("f", values)
    except OverflowError as e:
        raise ValueError("a vector value doesn't fit in float32") from e
    if not data:
        raise ValueError("a vector must not be empty")
    if not all(map(math.isfinite, data)):
        raise ValueError("a vector must hold finite float32 values")
    if sys.byteorder == "big":
        data.byteswap()
    return base64.b64encode(data.tobytes()).decode("ascii")


def decode_vector(values: str | Sequence[float]) -> list[float]:
    """The opposite of :func:`encode_vector`. Lists pass through."""
    if not isinstance(values, str):
        return [float(v) for v in values]
    raw = base64.b64decode(values, validate=True)
    if len(raw) % 4:
        raise ValueError("not a float32 vector")
    return list(struct.unpack(f"<{len(raw) // 4}f", raw))
