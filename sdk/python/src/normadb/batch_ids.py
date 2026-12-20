"""The batch IDs the server derives from idempotency keys.

The server never stores or returns a key, but the batch a keyed write
commits under is a pure function of the key, so a client that replays
writes with stable keys finds what a key wrote by reading ``batch_id``
(``include_batch_id=True``) or filtering ``changes()`` by it.
"""

from __future__ import annotations

import hashlib

__all__ = ["idempotency_batch_id", "sync_batch_id"]

_CROCKFORD = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"


def _canonical_ulid(key: str) -> bool:
    return len(key) == 26 and key[0] in "01234567" and all(c in _CROCKFORD for c in key)


def _ulid_of(material: bytes) -> str:
    n = int.from_bytes(hashlib.sha256(material).digest()[:16], "big")
    return "".join(_CROCKFORD[(n >> (5 * (25 - i))) & 31] for i in range(26))


def idempotency_batch_id(principal: str, key: str) -> str:
    """The ``batch_id`` of an interactive write (``mutate``, ``reviews``)
    that ``principal`` sends with idempotency key ``key``: the key itself
    when it is a canonical uppercase ULID, else the ULID of the first 16
    bytes of ``SHA-256("normadb:idempotency:v1\\n" + principal + "\\n" + key)``."""
    if _canonical_ulid(key):
        return key
    return _ulid_of(b"normadb:idempotency:v1\n" + principal.encode() + b"\n" + key.encode())


def sync_batch_id(key: str) -> str:
    """The ``batch_id`` of a ``sync`` with ``idempotency_key`` ``key``: the
    key itself when it is a canonical uppercase ULID, else the ULID of the
    first 16 bytes of ``SHA-256("normadb-sync\\0" + key)``. The principal is
    not part of it."""
    if _canonical_ulid(key):
        return key
    return _ulid_of(b"normadb-sync\0" + key.encode())
