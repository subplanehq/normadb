"""Embedding helper: adds vectors to records and queries, with the model's name and version."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from itertools import islice
from typing import Any

from .client import Namespace
from .errors import ModelError
from .models import EmbedFunction
from .records import Record, encode_vector
from .types import VectorQuery


def passage_text(record: Mapping[str, Any]) -> str | None:
    """The default text to embed: the text of passages, and nothing for other records."""
    return record["text"] if record.get("kind") == "passage" else None


class Embedder:
    """Embeds with the customer's model into one vector space.

    >>> server = OpenAICompatible("http://localhost:8000/v1", model="bge-m3")
    >>> embedder = Embedder(server.embed, space="text", name="bge-m3", version="2024-01")
    >>> ns.import_records(embedder.add(records))
    >>> ns.search(text=question, vectors=[embedder.query(question)])

    ``version`` is required, because vectors of two versions can't be compared and
    servers don't say which one they run. Some models want another prefix for
    queries than for documents. Give those a separate ``query_model``.
    """

    def __init__(
        self,
        model: EmbedFunction,
        *,
        space: str,
        name: str,
        version: str,
        query_model: EmbedFunction | None = None,
        batch_size: int = 64,
        dimensions: int | None = None,
    ) -> None:
        if not name or not version:
            raise ValueError("name and version of the model must not be empty")
        if batch_size < 1:
            raise ValueError("batch_size must be at least 1")
        self.space = space
        self.name = name
        self.version = version
        self._model = model
        self._query_model = query_model or model
        self._batch_size = batch_size
        self._dimensions = dimensions

    def add(
        self,
        records: Iterable[Record],
        *,
        text: Callable[[Mapping[str, Any]], str | None] = passage_text,
    ) -> Iterator[Record]:
        """The same records in the same order, with a vector where ``text`` gives a text.

        To embed entities, pass a function such as ``lambda r: r["properties"]["name"]``.
        """
        source = iter(records)
        while batch := list(islice(source, self._batch_size)):
            texts = [text(r) for r in batch]
            vectors = iter(self._run(self._model, [t for t in texts if t]))
            for record, t in zip(batch, texts, strict=True):
                if not t:
                    yield record
                    continue
                vector = {
                    "values": encode_vector(next(vectors)),
                    "model": self.name, "version": self.version,
                }
                yield {**record, "vectors": {**record.get("vectors", {}), self.space: vector}}

    def query(self, text: str, *, weight: float | None = None) -> VectorQuery:
        """An entry for ``vectors`` of a search."""
        (vector,) = self._run(self._query_model, [text])
        entry: VectorQuery = {"space": self.space, "values": encode_vector(vector)}
        if weight is not None:
            entry["weight"] = weight
        return entry

    def check(self, ns: Namespace, *, look_at: int = 100) -> None:
        """Raise ModelError if the namespace can't hold these vectors, or holds others.

        It compares the model and version of the first stored vector among
        ``look_at`` records, so it finds a wrong setting, not every stray vector.
        """
        spaces = {s["name"]: s for s in ns.info().get("vector_spaces") or ()}
        if self.space not in spaces:
            raise ModelError(f"the namespace has no vector space {self.space!r}")
        wanted = spaces[self.space].get("dimensions")
        got = len(self._run(self._model, ["dimension check"])[0])
        if wanted is not None and wanted != got:
            raise ModelError(f"space {self.space!r} has {wanted} dimensions, the model {got}")
        stored = ns.records(include={"vectors": True, "text": False}, limit=min(look_at, 1000))
        for record in islice(stored, look_at):
            vector = record.get("vectors", {}).get(self.space)
            if vector and vector.get("model"):
                theirs = (vector["model"], vector.get("version"))
                if theirs != (self.name, self.version):
                    raise ModelError(
                        f"space {self.space!r} holds vectors of {theirs[0]} {theirs[1]}, "
                        f"not {self.name} {self.version}"
                    )
                return

    def _run(self, model: EmbedFunction, texts: list[str]) -> Sequence[Sequence[float]]:
        if not texts:
            return []
        vectors = model(texts)
        if len(vectors) != len(texts):
            raise ModelError(f"asked for {len(texts)} vectors, got {len(vectors)}")
        for v in vectors:
            if self._dimensions is None:
                self._dimensions = len(v)
            if len(v) != self._dimensions:
                raise ModelError(f"expected {self._dimensions} dimensions, got {len(v)}")
        return vectors
