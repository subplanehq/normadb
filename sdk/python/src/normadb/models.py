"""Typed read models.

Every model is a plain dataclass built with ``from_dict``, a field-for-field
mirror of the wire schema. Parsing is tolerant: unknown members are ignored
and every top-level result keeps the decoded JSON in ``raw``.
Integers are Python ``int``, so 64-bit IDs and scores are lossless.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Optional

from ._parse import JsonDict, _d, _l, _opt, _str_map
from .projection import EdgeDetails, VersionDetails, edge_details, version_details

__all__ = [
    "PackEcho",
    "ResponseContext",
    "ReplayInfo",
    "Source",
    "Node",
    "Version",
    "LocalSpan",
    "Span",
    "EffectiveInterval",
    "LookupVersion",
    "LookupItem",
    "LookupResult",
    "TextSpan",
    "TextResult",
    "EdgeState",
    "TraverseEntry",
    "TraverseResult",
    "ScanVersion",
    "ScanText",
    "ScanRow",
    "ScanEdge",
    "ScanEdgeRow",
    "MentionState",
    "ScanMention",
    "ScanMentionRow",
    "BudgetReport",
    "ScanResult",
    "HeadInfo",
    "Change",
    "ChangesResult",
]


@dataclass
class PackEcho:
    """The pack in force."""

    id: str = ""
    version: str = ""
    sha256: str = ""

    @classmethod
    def from_dict(cls, d: JsonDict) -> "PackEcho":
        return cls(id=d.get("id", ""), version=d.get("version", ""), sha256=d.get("sha256", ""))


@dataclass
class ResponseContext:
    """The resolved read context echoed in every read response."""

    db_id: str = ""
    tx: int = 0
    manifest_sha256: str = ""
    pack: PackEcho = field(default_factory=PackEcho)
    as_of: Optional[str] = None
    assertion_cutoff: Optional[str] = None
    lifecycle: list[str] = field(default_factory=list)
    min_tier: Optional[str] = None
    labels_sha256: str = ""
    overlay: Optional[str] = None

    @classmethod
    def from_dict(cls, d: JsonDict) -> "ResponseContext":
        return cls(
            db_id=d.get("db_id", ""),
            tx=d.get("tx", 0),
            manifest_sha256=d.get("manifest_sha256", ""),
            pack=PackEcho.from_dict(_d(d.get("pack"))),
            as_of=d.get("as_of"),
            assertion_cutoff=d.get("assertion_cutoff"),
            lifecycle=_l(d.get("lifecycle")),
            min_tier=d.get("min_tier"),
            labels_sha256=d.get("labels_sha256", ""),
            overlay=d.get("overlay"),
        )


@dataclass
class ReplayInfo:
    """``replay`` of an EvidencePack: ``exact``, ``reconstructed`` or ``overlay``."""

    level: str = ""
    token: str = ""

    @classmethod
    def from_dict(cls, d: JsonDict) -> "ReplayInfo":
        return cls(level=d.get("level", ""), token=d.get("token", ""))


@dataclass
class Source:
    """Provenance of a version, edge or mention."""

    uri: str = ""
    locator: Optional[str] = None
    retrieved_at: Optional[int] = None
    sha256: Optional[str] = None
    producer: Optional[str] = None
    producer_version: Optional[str] = None

    @classmethod
    def from_dict(cls, d: JsonDict) -> "Source":
        return cls(
            uri=d.get("uri", ""),
            locator=d.get("locator"),
            retrieved_at=d.get("retrieved_at"),
            sha256=d.get("sha256"),
            producer=d.get("producer"),
            producer_version=d.get("producer_version"),
        )


@dataclass
class Node:
    """A node as presented in a response (the survivor's identity)."""

    uri: str = ""
    node_id: int = 0
    kind: str = ""
    scope: str = ""
    authority: int = 0
    redirected_from: list[str] = field(default_factory=list)

    @classmethod
    def from_dict(cls, d: JsonDict) -> "Node":
        return cls(
            uri=d.get("uri", ""),
            node_id=d.get("node_id", 0),
            kind=d.get("kind", ""),
            scope=d.get("scope", ""),
            authority=d.get("authority", 0),
            redirected_from=_l(d.get("redirected_from")),
        )


@dataclass
class Version(VersionDetails):
    """A version as presented in a response (``EvidenceItem``,
    ``AttachedItem``, ``lookup`` with ``history=False``).

    ``valid_from``/``valid_to`` are the interval as asserted, ``None`` for the
    open ends (``DAY_MIN``/``DAY_MAX``). ``asserted_at`` is the assertion day
    (``None`` when unknown). ``effective_from``/``effective_to`` bound the
    maximal interval around ``as_of`` on which this is the effective version
    under the read context (``None`` for the open ends); they are absent from
    ``lookup(history=True)`` versions, which carry ``effective`` instead.
    """

    version_id: int = 0
    variant: str = ""
    title: Optional[str] = None
    valid_from: Optional[str] = None
    valid_to: Optional[str] = None
    asserted_at: Optional[str] = None
    effective_from: Optional[str] = None
    effective_to: Optional[str] = None
    lifecycle: str = ""
    tier: Optional[str] = None
    flags: list[str] = field(default_factory=list)
    text_sha256: str = ""
    source: Source = field(default_factory=Source)

    @classmethod
    def _kwargs(cls, d: JsonDict) -> dict[str, Any]:
        return dict(
            version_id=d.get("version_id", 0),
            variant=d.get("variant", ""),
            title=d.get("title"),
            valid_from=d.get("valid_from"),
            valid_to=d.get("valid_to"),
            asserted_at=d.get("asserted_at"),
            effective_from=d.get("effective_from"),
            effective_to=d.get("effective_to"),
            lifecycle=d.get("lifecycle", ""),
            tier=d.get("tier"),
            flags=_l(d.get("flags")),
            text_sha256=d.get("text_sha256", ""),
            source=Source.from_dict(_d(d.get("source"))),
            **version_details(d),
        )

    @classmethod
    def from_dict(cls, d: JsonDict) -> "Version":
        return cls(**cls._kwargs(d))


@dataclass
class LocalSpan:
    """A span within a known version."""

    byte_start: int = 0
    byte_len: int = 0

    @classmethod
    def from_dict(cls, d: JsonDict) -> "LocalSpan":
        return cls(byte_start=d.get("byte_start", 0), byte_len=d.get("byte_len", 0))


@dataclass
class Span:
    """A span of a version's text, by version ID."""

    version_id: int = 0
    byte_start: int = 0
    byte_len: int = 0

    @classmethod
    def from_dict(cls, d: JsonDict) -> "Span":
        return cls(
            version_id=d.get("version_id", 0),
            byte_start=d.get("byte_start", 0),
            byte_len=d.get("byte_len", 0),
        )

    def to_dict(self) -> dict[str, int]:
        return {"version_id": self.version_id, "byte_start": self.byte_start, "byte_len": self.byte_len}


@dataclass(frozen=True)
class EffectiveInterval:
    """One unsuperseded interval ``[from_, to)`` of a version under the read
    context. ``None`` marks an open end (``DAY_MIN``/``DAY_MAX``). JSON
    ``from`` is ``from_``."""

    from_: Optional[str] = None
    to: Optional[str] = None

    @classmethod
    def from_dict(cls, d: JsonDict) -> "EffectiveInterval":
        return cls(from_=d.get("from"), to=d.get("to"))

    def to_dict(self) -> dict[str, Optional[str]]:
        return {"from": self.from_, "to": self.to}

    def contains(self, day: str) -> bool:
        """Whether ISO day ``day`` lies in ``[from_, to)``."""
        return (self.from_ is None or self.from_ <= day) and (self.to is None or day < self.to)


@dataclass
class LookupVersion(Version):
    """A version in a lookup result, with its text when ``include_text``.

    One class parses both shapes:

    - ``history=False``: ``effective_from``/``effective_to`` are set (the
      interval around ``as_of`` on which it is effective) and ``effective``
      is ``None``.
    - ``history=True``: ``effective`` is the list of unsuperseded intervals
      under the cutoff (for a void version, where the void itself is
      unsuperseded), ``void`` tells whether it records a repeal, annulment or
      suspension, and ``effective_from``/``effective_to`` are ``None``.
    """

    void: bool = False
    effective: Optional[list[EffectiveInterval]] = None
    text: Optional[str] = None
    state_hash: Optional[str] = None

    @classmethod
    def from_dict(cls, d: JsonDict) -> "LookupVersion":
        eff = d.get("effective")
        return cls(
            **cls._kwargs(d),
            void=bool(d.get("void", False)),
            effective=[EffectiveInterval.from_dict(_d(e)) for e in eff] if isinstance(eff, list) else None,
            text=d.get("text"),
            state_hash=d.get("state_hash"),
        )

    @property
    def is_history(self) -> bool:
        """Whether this is the ``history=True`` shape (carries ``effective``)."""
        return self.effective is not None

    def effective_on(self, day: str) -> bool:
        """Whether the version is effective (unsuperseded) on ISO ``day``.

        Uses ``effective`` for history versions and
        ``effective_from``/``effective_to`` otherwise. A void version is never
        eligible, so this returns ``False`` for it.
        """
        if self.void:
            return False
        if self.effective is not None:
            return any(e.contains(day) for e in self.effective)
        return EffectiveInterval(self.effective_from, self.effective_to).contains(day)


@dataclass
class LookupItem:
    """One resolved node of a lookup."""

    node: Node = field(default_factory=Node)
    versions: list[LookupVersion] = field(default_factory=list)

    @classmethod
    def from_dict(cls, d: JsonDict) -> "LookupItem":
        return cls(
            node=Node.from_dict(_d(d.get("node"))),
            versions=[LookupVersion.from_dict(_d(v)) for v in _l(d.get("versions"))],
        )


@dataclass
class LookupResult:
    """A lookup response: one entry per requested URI then node ID, ``None``
    when the caller can see no version."""

    context: ResponseContext = field(default_factory=ResponseContext)
    results: list[Optional[LookupItem]] = field(default_factory=list)
    raw: dict[str, Any] = field(default_factory=dict, repr=False)

    @classmethod
    def from_dict(cls, d: JsonDict) -> "LookupResult":
        return cls(
            context=ResponseContext.from_dict(_d(d.get("context"))),
            results=[_opt(LookupItem, r) for r in _l(d.get("results"))],
            raw=dict(d),
        )


@dataclass
class TextSpan:
    """One fetched span."""

    span: Span = field(default_factory=Span)
    text: str = ""

    @classmethod
    def from_dict(cls, d: JsonDict) -> "TextSpan":
        return cls(span=Span.from_dict(_d(d.get("span"))), text=d.get("text", ""))


@dataclass
class TextResult:
    """A text response: one entry per requested span, ``None`` when not eligible."""

    context: ResponseContext = field(default_factory=ResponseContext)
    spans: list[Optional[TextSpan]] = field(default_factory=list)
    raw: dict[str, Any] = field(default_factory=dict, repr=False)

    @classmethod
    def from_dict(cls, d: JsonDict) -> "TextResult":
        return cls(
            context=ResponseContext.from_dict(_d(d.get("context"))),
            spans=[_opt(TextSpan, s) for s in _l(d.get("spans"))],
            raw=dict(d),
        )


@dataclass
class EdgeState:
    """The state of an edge, as returned by traverse."""

    valid_from: Optional[str] = None
    valid_to: Optional[str] = None
    asserted_at: Optional[str] = None
    end_asserted_at: Optional[str] = None
    lifecycle: str = ""
    tier: Optional[str] = None
    flags: list[str] = field(default_factory=list)

    @classmethod
    def from_dict(cls, d: JsonDict) -> "EdgeState":
        return cls(
            valid_from=d.get("valid_from"),
            valid_to=d.get("valid_to"),
            asserted_at=d.get("asserted_at"),
            end_asserted_at=d.get("end_asserted_at"),
            lifecycle=d.get("lifecycle", ""),
            tier=d.get("tier"),
            flags=_l(d.get("flags")),
        )


@dataclass
class TraverseEntry(EdgeDetails):
    """One traversable entry; the :class:`EdgeDetails` fields are set by the
    matching ``include_*`` flags."""

    edge_id: int = 0
    kind: str = ""
    severity: int = 0
    far: Node = field(default_factory=Node)
    state: EdgeState = field(default_factory=EdgeState)
    evidence: Optional[Span] = None
    created_tx: int = 0
    attrs: Optional[dict[str, str]] = None
    source: Optional[Source] = None

    @classmethod
    def from_dict(cls, d: JsonDict) -> "TraverseEntry":
        return cls(
            edge_id=d.get("edge_id", 0),
            kind=d.get("kind", ""),
            severity=d.get("severity", 0),
            far=Node.from_dict(_d(d.get("far"))),
            state=EdgeState.from_dict(_d(d.get("state"))),
            evidence=_opt(Span, d.get("evidence")),
            created_tx=d.get("created_tx", 0),
            attrs=_str_map(d["attrs"]) if "attrs" in d else None,
            source=_opt(Source, d.get("source")),
            **edge_details(d),
        )


@dataclass
class TraverseResult:
    """A traverse response."""

    context: ResponseContext = field(default_factory=ResponseContext)
    node: Optional[Node] = None
    entries: list[TraverseEntry] = field(default_factory=list)
    next_cursor: Optional[str] = None
    raw: dict[str, Any] = field(default_factory=dict, repr=False)

    @classmethod
    def from_dict(cls, d: JsonDict) -> "TraverseResult":
        return cls(
            context=ResponseContext.from_dict(_d(d.get("context"))),
            node=_opt(Node, d.get("node")),
            entries=[TraverseEntry.from_dict(_d(e)) for e in _l(d.get("entries"))],
            next_cursor=d.get("next_cursor"),
            raw=dict(d),
        )


@dataclass
class ScanVersion(VersionDetails):
    version_id: int = 0
    node_id: int = 0
    variant: str = ""
    title: Optional[str] = None
    valid_from: Optional[str] = None
    valid_to: Optional[str] = None
    asserted_at: Optional[str] = None
    effective: list[EffectiveInterval] = field(default_factory=list)
    superseded: bool = False
    lifecycle: str = ""
    tier: Optional[str] = None
    flags: list[str] = field(default_factory=list)
    text_sha256: str = ""
    source: Source = field(default_factory=Source)

    @classmethod
    def from_dict(cls, d: JsonDict) -> "ScanVersion":
        return cls(
            version_id=d.get("version_id", 0),
            node_id=d.get("node_id", 0),
            variant=d.get("variant", ""),
            title=d.get("title"),
            valid_from=d.get("valid_from"),
            valid_to=d.get("valid_to"),
            asserted_at=d.get("asserted_at"),
            effective=[EffectiveInterval.from_dict(_d(e)) for e in _l(d.get("effective"))],
            superseded=bool(d.get("superseded", False)),
            lifecycle=d.get("lifecycle", ""),
            tier=d.get("tier"),
            flags=_l(d.get("flags")),
            text_sha256=d.get("text_sha256", ""),
            source=Source.from_dict(_d(d.get("source"))),
            **version_details(d),
        )


@dataclass
class ScanText:
    text: str = ""
    truncated: bool = False

    @classmethod
    def from_dict(cls, d: JsonDict) -> "ScanText":
        return cls(text=d.get("text", ""), truncated=bool(d.get("truncated", False)))


@dataclass
class ScanRow:
    node: Node = field(default_factory=Node)
    version: ScanVersion = field(default_factory=ScanVersion)
    text: Optional[ScanText] = None

    @classmethod
    def from_dict(cls, d: JsonDict) -> "ScanRow":
        return cls(
            node=Node.from_dict(_d(d.get("node"))),
            version=ScanVersion.from_dict(_d(d.get("version"))),
            text=_opt(ScanText, d.get("text")),
        )


@dataclass
class ScanEdge(EdgeDetails):
    """An edge of an edge scan. ``attrs`` and ``created_tx`` are always
    present; the :class:`EdgeDetails` fields follow the ``include_*`` flags."""

    edge_id: int = 0
    kind: str = ""
    src_node: int = 0
    dst_node: Optional[int] = None
    dst_mention: Optional[int] = None
    severity: int = 0
    evidence: Optional[Span] = None
    target_span: Optional[Span] = None
    attrs: dict[str, str] = field(default_factory=dict)
    source: Source = field(default_factory=Source)
    created_tx: int = 0
    state: EdgeState = field(default_factory=EdgeState)

    @classmethod
    def from_dict(cls, d: JsonDict) -> "ScanEdge":
        return cls(
            edge_id=d.get("edge_id", 0),
            kind=d.get("kind", ""),
            src_node=d.get("src_node", 0),
            dst_node=d.get("dst_node"),
            dst_mention=d.get("dst_mention"),
            severity=d.get("severity", 0),
            evidence=_opt(Span, d.get("evidence")),
            target_span=_opt(Span, d.get("target_span")),
            attrs=_str_map(d.get("attrs")),
            source=Source.from_dict(_d(d.get("source"))),
            created_tx=d.get("created_tx", 0),
            state=EdgeState.from_dict(_d(d.get("state"))),
            **edge_details(d),
        )


@dataclass
class ScanEdgeRow:
    edge: ScanEdge = field(default_factory=ScanEdge)
    src: Node = field(default_factory=Node)
    dst: Optional[Node] = None

    @classmethod
    def from_dict(cls, d: JsonDict) -> "ScanEdgeRow":
        return cls(
            edge=ScanEdge.from_dict(_d(d.get("edge"))),
            src=Node.from_dict(_d(d.get("src"))),
            dst=_opt(Node, d.get("dst")),
        )

    @property
    def edge_id(self) -> int:
        """``edge.edge_id``."""
        return self.edge.edge_id

    @property
    def kind(self) -> str:
        """``edge.kind``."""
        return self.edge.kind


@dataclass
class MentionState:
    node_id: Optional[int] = None
    lifecycle: str = ""
    confidence: int = 0

    @classmethod
    def from_dict(cls, d: JsonDict) -> "MentionState":
        return cls(node_id=d.get("node_id"), lifecycle=d.get("lifecycle", ""), confidence=d.get("confidence", 0))


@dataclass
class ScanMention:
    mention_id: int = 0
    span: Span = field(default_factory=Span)
    surface: str = ""
    expected_kind: Optional[str] = None
    source: Source = field(default_factory=Source)
    created_tx: int = 0
    state: MentionState = field(default_factory=MentionState)

    @classmethod
    def from_dict(cls, d: JsonDict) -> "ScanMention":
        return cls(
            mention_id=d.get("mention_id", 0),
            span=Span.from_dict(_d(d.get("span"))),
            surface=d.get("surface", ""),
            expected_kind=d.get("expected_kind"),
            source=Source.from_dict(_d(d.get("source"))),
            created_tx=d.get("created_tx", 0),
            state=MentionState.from_dict(_d(d.get("state"))),
        )


@dataclass
class ScanMentionRow:
    mention: ScanMention = field(default_factory=ScanMention)
    node: Optional[Node] = None

    @classmethod
    def from_dict(cls, d: JsonDict) -> "ScanMentionRow":
        return cls(mention=ScanMention.from_dict(_d(d.get("mention"))), node=_opt(Node, d.get("node")))


@dataclass
class BudgetReport:
    """``budget`` of an EvidencePack or a scan page."""

    max_bytes: int = 0
    used_bytes: int = 0

    @classmethod
    def from_dict(cls, d: JsonDict) -> "BudgetReport":
        return cls(max_bytes=d.get("max_bytes", 0), used_bytes=d.get("used_bytes", 0))


@dataclass
class ScanResult:
    normadb: str = ""
    context: ResponseContext = field(default_factory=ResponseContext)
    request_sha256: str = ""
    replay: ReplayInfo = field(default_factory=ReplayInfo)
    target: str = "versions"
    mode: str = ""
    order: str = ""
    rows: list[ScanRow] = field(default_factory=list)
    edges: list[ScanEdgeRow] = field(default_factory=list)
    mentions: list[ScanMentionRow] = field(default_factory=list)
    total_count: Optional[int] = None
    next_cursor: Optional[str] = None
    budget: BudgetReport = field(default_factory=BudgetReport)
    result_sha256: str = ""
    raw: dict[str, Any] = field(default_factory=dict, repr=False)

    @classmethod
    def from_dict(cls, d: JsonDict) -> "ScanResult":
        return cls(
            normadb=d.get("normadb", ""),
            context=ResponseContext.from_dict(_d(d.get("context"))),
            request_sha256=d.get("request_sha256", ""),
            replay=ReplayInfo.from_dict(_d(d.get("replay"))),
            target=d.get("target", "versions"),
            mode=d.get("mode", ""),
            order=d.get("order", ""),
            rows=[ScanRow.from_dict(_d(r)) for r in _l(d.get("rows"))],
            edges=[ScanEdgeRow.from_dict(_d(r)) for r in _l(d.get("edges"))],
            mentions=[ScanMentionRow.from_dict(_d(r)) for r in _l(d.get("mentions"))],
            total_count=d.get("total_count"),
            next_cursor=d.get("next_cursor"),
            budget=BudgetReport.from_dict(_d(d.get("budget"))),
            result_sha256=d.get("result_sha256", ""),
            raw=dict(d),
        )


@dataclass
class HeadInfo:
    """``GET /head``: the head commit, the pack and the settings."""

    tx: int = 0
    manifest_sha256: Optional[str] = None
    db_id: Optional[str] = None
    pack: dict[str, Any] = field(default_factory=dict)
    settings: dict[str, Any] = field(default_factory=dict)
    raw: dict[str, Any] = field(default_factory=dict, repr=False)

    @classmethod
    def from_dict(cls, d: JsonDict, tx: Optional[int] = None) -> "HeadInfo":
        """Parses ``d``; ``tx`` (the response header) fills a missing ``tx``."""
        head = d.get("tx", tx)
        return cls(
            tx=head or 0,
            manifest_sha256=d.get("manifest_sha256"),
            db_id=d.get("db_id"),
            pack=dict(_d(d.get("pack"))),
            settings=dict(_d(d.get("settings"))),
            raw=dict(d),
        )


@dataclass
class Change:
    """A change-log row. ``created_by`` is set with ``include_created_by``:
    the author of the version, edge or mention an ``add`` creates, or the
    reviewer of a ``review``; any other row (state, node and the rest)
    carries the principal of its batch when another readable row of the
    batch names it, and ``None`` otherwise."""

    tx: int = 0
    seq: int = 0
    op: str = ""
    entity: str = ""
    id: int = 0
    uri: Optional[str] = None
    batch_id: str = ""
    cause: str = ""
    created_by: Optional[str] = None

    @classmethod
    def from_dict(cls, d: JsonDict) -> "Change":
        return cls(
            tx=d.get("tx", 0),
            seq=d.get("seq", 0),
            op=d.get("op", ""),
            entity=d.get("entity", ""),
            id=d.get("id", 0),
            uri=d.get("uri"),
            batch_id=d.get("batch_id", ""),
            cause=d.get("cause", ""),
            created_by=d.get("created_by"),
        )


@dataclass
class ChangesResult:
    """``GET /changes``: rows after ``from_tx`` and the cursor of the next page."""

    changes: list[Change] = field(default_factory=list)
    next_from_tx: int = 0
    head_tx: int = 0
    raw: dict[str, Any] = field(default_factory=dict, repr=False)

    @classmethod
    def from_dict(cls, d: JsonDict) -> "ChangesResult":
        return cls(
            changes=[Change.from_dict(_d(r)) for r in _l(d.get("changes"))],
            next_from_tx=d.get("next_from_tx", 0) or 0,
            head_tx=d.get("head_tx", 0) or 0,
            raw=dict(d),
        )
