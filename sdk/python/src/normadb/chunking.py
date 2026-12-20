"""Client-side chunking helpers that compute exact UTF-8 passage spans."""

from __future__ import annotations

import re
from typing import Callable, Mapping, Optional, Union

from .changeset import PassageSpec
from .errors import invalid
from .vectors import Vector

__all__ = ["Embed", "chunk_paragraphs", "chunk_text"]

Embed = Callable[[str], Union[Vector, Mapping[str, Vector]]]
"""Embeds one passage text: a vector (stored in space ``default``) or a
mapping of space name to vector."""

_BLANK = re.compile(r"\n[^\S\n]*(?:\n[^\S\n]*)*\n")


def _spec(text: str, start: int, end: int, byte_start: int, embed: Optional[Embed]) -> PassageSpec:
    piece = text[start:end]
    vectors: Optional[Mapping[str, Vector]] = None
    if embed is not None:
        v = embed(piece)
        vectors = v if isinstance(v, Mapping) else {"default": v}
    return PassageSpec(byte_start, len(piece.encode("utf-8")), vectors)


def chunk_paragraphs(text: str, embed: Optional[Embed] = None) -> list[PassageSpec]:
    """One passage per paragraph of ``text``.

    Paragraphs are separated by one or more blank lines (lines holding only
    whitespace); the leading and trailing whitespace of each paragraph is
    left out of its span, and empty paragraphs are skipped. ``embed``, when
    given, is called on each paragraph's text.
    """
    out: list[PassageSpec] = []
    pos = 0
    byte_pos = 0
    bounds = [(m.start(), m.end()) for m in _BLANK.finditer(text)] + [(len(text), len(text))]
    for sep_start, sep_end in bounds:
        para = text[pos:sep_start]
        stripped = para.strip()
        if stripped:
            lead = len(para) - len(para.lstrip())
            start = pos + lead
            byte_start = byte_pos + len(text[pos:start].encode("utf-8"))
            out.append(_spec(text, start, start + len(stripped), byte_start, embed))
        byte_pos += len(text[pos:sep_end].encode("utf-8"))
        pos = sep_end
    return out


def chunk_text(text: str, max_bytes: int, embed: Optional[Embed] = None) -> list[PassageSpec]:
    """Consecutive passages of at most ``max_bytes`` UTF-8 bytes covering
    ``text``, each cut on a character boundary (greedy, no overlap)."""
    if isinstance(max_bytes, bool) or not isinstance(max_bytes, int) or max_bytes < 4:
        raise invalid(f"max_bytes must be an integer >= 4, got {max_bytes!r}", param="max_bytes")
    out: list[PassageSpec] = []
    start = 0
    byte_start = 0
    size = 0
    for i, ch in enumerate(text):
        n = len(ch.encode("utf-8"))
        if size + n > max_bytes:
            out.append(_spec(text, start, i, byte_start, embed))
            start, byte_start, size = i, byte_start + size, 0
        size += n
    if size:
        out.append(_spec(text, start, len(text), byte_start, embed))
    return out
