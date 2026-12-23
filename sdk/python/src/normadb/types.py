"""Types of the search request, so that editors and type checkers know its fields.

docs/api.md, section 4, says what each field means.
"""

from __future__ import annotations

from typing import Any, Literal, TypedDict

Kind = Literal["entity", "passage", "relation"]


class ReadAt(TypedDict, total=False):
    branch: str
    snapshot: str
    at_seq: int
    min_seq: int
    latest: bool


class TextQuery(TypedDict, total=False):
    query: str
    fields: dict[str, float]
    match: Literal["any", "all"]


class VectorQuery(TypedDict, total=False):
    space: str
    values: list[float] | str
    weight: float


class SparseQuery(TypedDict, total=False):
    space: str
    indices: list[int]
    weights: list[float]
    weight: float


class Within(TypedDict, total=False):
    ids: list[str]
    hops: Literal[1, 2]
    relations: list[str]


class Expand(TypedDict, total=False):
    method: Literal["typed", "pagerank"]
    hops: Literal[1, 2]
    relations: list[str]
    per_node: int
    intermediates: int
    damping: float


class FollowChains(TypedDict, total=False):
    relations: list[str]
    max_steps: int


class AnswerType(TypedDict, total=False):
    type: str
    weight: float


class Fusion(TypedDict, total=False):
    method: Literal["rrf", "linear"]
    k: int
    weights: dict[str, float]


class MaxSim(TypedDict, total=False):
    space: str
    values: list[list[float]] | str
    count: int
    candidates: int


class Include(TypedDict, total=False):
    properties: bool | list[str]
    text: bool
    vectors: bool
    evidence: bool
    parent: bool
    linked: int


class SearchRequest(ReadAt, total=False):
    text: str | TextQuery
    vectors: list[VectorQuery]
    sparse: list[SparseQuery]
    aliases: bool
    start: list[str]
    kinds: list[Kind]
    types: list[str]
    filter: dict[str, Any]
    valid_at: str
    min_confidence: float
    within: Within
    expand: Expand
    follow_chains: FollowChains
    relation_weights: dict[str, float]
    answer_types: list[AnswerType]
    answer_types_only: bool
    fusion: Fusion
    maxsim: MaxSim
    exact: bool
    effort: int
    limit: int
    include: Include
    explain: bool
    deadline_ms: int
