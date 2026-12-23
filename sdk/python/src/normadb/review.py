"""Review a branch by samples, then merge exactly what was reviewed.

Nobody can check millions of facts one by one. So the changes are sorted into
groups by kind, type and confidence. A person looks at a random sample of each
group, and accepts or rejects the whole group.

>>> review = Review.load(ns, "first-import")
>>> for group in review.groups:
...     show(group.sample)
...     group.accept()             # or group.reject()
>>> review.merge()

``group.wrong_at_most(2)`` tells how bad the whole group can be if 2 records of
its sample were wrong.
"""

from __future__ import annotations

import hashlib
import json
import math
import random
from collections.abc import Iterator, Sequence
from dataclasses import dataclass, field
from itertools import islice
from typing import Any

from .client import Json, Namespace
from .errors import ReviewError

BANDS = (0.5, 0.7, 0.9)
_CONFLICTS = 1000


@dataclass
class Group:
    """Changes of one kind. ``low`` and ``high`` bound the confidence (None: it has none)."""

    change: str  # created, changed or deleted
    kind: str
    type: str
    low: float | None
    high: float | None
    size: int = 0
    sample: list[Json] = field(default_factory=list)
    """Changes as in docs/api.md, section 8, with ``source``, ``target`` and ``fields``."""
    accepted: bool | None = None
    _ids: list[str] = field(default_factory=list, repr=False)

    def accept(self) -> None:
        self.accepted = True

    def reject(self) -> None:
        """Remove the whole group from the branch when the review is applied."""
        if self.change != "created":
            raise ReviewError(
                f"{self.change} records can't be rejected as a group, because deleting them "
                "would not bring the old ones back. Repair them on the branch, then load again"
            )
        self.accepted = False

    def wrong_at_most(self, wrong: int, *, sure: float = 0.95) -> float:
        """The highest share of wrong records that still fits the sample.

        With 20 checked and none wrong, up to 14% of a large group can still be wrong.
        """
        n = len(self.sample)
        if not 0 <= wrong <= n:
            raise ValueError(f"the sample has {n} records")
        if n == self.size:
            return wrong / n if n else 0.0
        return _upper_bound(n, wrong, sure)


class Review:
    """The changes of one branch, as they were when loaded."""

    def __init__(self, ns: Namespace, branch: str) -> None:
        self.ns = ns
        self.branch = branch
        self.source_version = 0
        self.target_version = 0
        self.conflicts: list[Json] = []
        """The first 1,000 changes that conflict with the parent."""
        self.widens_access = 0
        """How many changes let someone newly see a record."""
        self.groups: list[Group] = []
        self._content: dict[str, bytes] = {}
        self._rejected: set[str] = set()
        self._applied = False

    @classmethod
    def load(
        cls,
        ns: Namespace,
        branch: str,
        *,
        sample: int = 20,
        bands: Sequence[float] = BANDS,
        seed: int | None = None,
    ) -> Review:
        """Read every change of the branch, and draw a random sample of each group.

        The caller must be allowed to see every changed record. ``seed`` repeats
        the same samples.
        """
        if sample < 1:
            raise ValueError("sample must be at least 1")
        review = cls(ns, branch)
        edges = sorted(bands)
        chance = random.Random(seed)
        groups: dict[tuple[Any, ...], Group] = {}
        for change in review._read():
            record = change["source"] or change["base"] or change["target"]
            low, high = _band(record.get("confidence"), edges)
            key = (change["change"], record["kind"], record["type"], low)
            group = groups.get(key)
            if group is None:
                group = groups[key] = Group(change["change"], record["kind"], record["type"],
                                            low, high)
            group.size += 1
            group._ids.append(change["id"])
            review._content[change["id"]] = _digest(change)
            if change.get("widens_access"):
                review.widens_access += 1
            if change["conflicts"] and len(review.conflicts) < _CONFLICTS:
                review.conflicts.append(change)
            # Reservoir sampling: each record has the same chance, without keeping all.
            if len(group.sample) < sample:
                group.sample.append(change)
            else:
                place = chance.randrange(group.size)
                if place < sample:
                    group.sample[place] = change
        # Entities before relations, and the least certain first.
        order = {"entity": 0, "passage": 1, "relation": 2}
        review.groups = sorted(groups.values(), key=lambda g: (
            order.get(g.kind, 3), g.type, g.change, -1.0 if g.low is None else g.low))
        return review

    def reject_records(self, ids: Sequence[str]) -> None:
        """Reject single new records, also from an accepted group."""
        created = {i for g in self.groups if g.change == "created" for i in g._ids}
        unknown = [i for i in ids if i not in created]
        if unknown:
            raise ReviewError(f"not a new record of this review: {unknown[0]}")
        self._rejected.update(ids)

    def apply(self) -> int:
        """Delete everything rejected from the branch, and return how many records that was.

        Deleting an entity also deletes its relations, so accepted relations of a
        rejected entity go too.
        """
        undecided = [g for g in self.groups if g.accepted is None]
        if undecided:
            g = undecided[0]
            raise ReviewError(f"{len(undecided)} groups are undecided, such as {g.kind} {g.type}")
        gone = set(self._rejected)
        for g in self.groups:
            if g.accepted is False:
                gone.update(g._ids)
        # Relations first, so that no deletion depends on another one.
        ids = iter(sorted(gone, key=lambda i: (not i.startswith("~"), i)))
        while chunk := list(islice(ids, 10_000)):
            self.ns.delete(chunk, branch=self.branch)
        self._rejected = gone
        self._applied = True
        return len(gone)

    def merge(self, **options: Any) -> Json:
        """Apply the decisions, check that nothing else changed, and merge.

        If the branch or its parent changed since loading, this raises ReviewError and
        merges nothing: load a new review. ``options`` go to ``ns.merge``, such as
        ``resolutions`` and ``message``.
        """
        if not self._applied:
            self.apply()
        reviewed_target = self.target_version
        if self._rejected:
            # Our own deletions raised the version. Everything left must be as reviewed.
            now = Review(self.ns, self.branch)
            for change in now._read(min_seq=self.ns.last_seq):
                id_ = change["id"]
                if id_ in self._rejected or self._content.get(id_) != _digest(change):
                    raise ReviewError(f"{id_} changed on the branch after the review. Load it again")
            source_version = now.source_version
            if now.target_version != reviewed_target:
                raise ReviewError("the parent branch changed after the review. Load it again")
        else:
            source_version = self.source_version
        return self.ns.merge(
            self.branch, source_version=source_version, target_version=reviewed_target, **options
        )

    def _read(self, **options: Any) -> Iterator[Json]:
        cursor = None
        while True:
            page = self.ns.diff(self.branch, limit=1000, cursor=cursor, **options)
            versions = (page["source_version"], page["target_version"])
            if cursor is None:
                self.source_version, self.target_version = versions
            elif versions != (self.source_version, self.target_version):
                raise ReviewError("the branch or its parent changed while loading. Load it again")
            yield from page["changes"]
            cursor = page.get("next_cursor")
            if cursor is None:
                return


def _band(confidence: Any, edges: Sequence[float]) -> tuple[float | None, float | None]:
    if confidence is None:
        return None, None
    for low, high in zip([0.0, *edges], [*edges, 1.0], strict=True):
        if confidence < high:
            return low, high
    return (edges[-1] if edges else 0.0), 1.0


def _digest(change: Json) -> bytes:
    content = [change["change"], change["source"], change["target"], change["conflicts"]]
    return hashlib.blake2b(json.dumps(content, sort_keys=True).encode(), digest_size=16).digest()


def _upper_bound(n: int, wrong: int, sure: float) -> float:
    """Clopper-Pearson: the largest error rate that gives so few errors with chance 1 - sure."""
    if wrong == n:
        return 1.0
    low, high = 0.0, 1.0
    for _ in range(50):
        rate = (low + high) / 2
        seen = sum(math.comb(n, k) * rate**k * (1 - rate) ** (n - k) for k in range(wrong + 1))
        low, high = (rate, high) if seen > 1 - sure else (low, rate)
    return high
