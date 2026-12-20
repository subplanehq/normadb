"""Typed response models (spec 06 §8, §10; spec 08 §5, §6).

Every model is a plain dataclass built with ``from_dict``. Parsing is
tolerant: unknown response members are ignored (spec 08 §11) and every
top-level result keeps the decoded JSON in ``raw``. Integers are Python
``int``, so 64-bit IDs and scores are lossless.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any, Mapping, Optional

from .projection import VersionDetails, VersionReview, version_details

__all__ = [
    "ResponseMeta",
    "PackEcho",
    "ResponseContext",
    "ReplayInfo",
    "Source",
    "Node",
    "Version",
    "VersionDetails",
    "VersionReview",
    "LocalSpan",
    "Span",
    "Passage",
    "ChannelScore",
    "Scores",
    "Excerpt",
    "TreatmentFrom",
    "Treatment",
    "ClosureLink",
    "VariantInfo",
    "EvidenceItem",
    "AttachedItem",
    "OmittedItem",
    "OmittedClosure",
    "Omitted",
    "BudgetReport",
    "AuditRecord",
    "EvidencePack",
    "ReplayResult",
    "EffectiveInterval",
    "LookupVersion",
    "LookupEntry",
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
    "ScanResult",
    "HeadInfo",
    "Change",
    "ChangesResult",
    "BatchStatus",
    "CommitResult",
    "ReviewTargetOutcome",
    "ReviewsOutcome",
    "VerifyIssue",
    "CheckResult",
    "VerifyReport",
    "Pin",
    "ViewFile",
    "View",
    "DatabaseEntry",
    "DatabaseList",
    "DatabaseInfo",
    "DatabaseDeleted",
    "DatabaseMounted",
    "DatabaseUnmounted",
    "StateHashes",
    "MutationOutcome",
    "DraftCreated",
    "DraftSummary",
    "Draft",
    "DraftDeleted",
    "DraftPreview",
    "SyncCounts",
    "StateHashEntry",
    "SyncOutcome",
]

JsonDict = Mapping[str, Any]

def _d(v: Any) -> JsonDict:
    return v if isinstance(v, Mapping) else {}

def _l(v: Any) -> list[Any]:
    return list(v) if isinstance(v, list) else []

def _opt(cls: Any, v: Any) -> Any:
    return cls.from_dict(v) if isinstance(v, Mapping) else None

def _str_map(v: Any) -> dict[str, str]:
    return {str(k): str(x) for k, x in _d(v).items()}


@dataclass(frozen=True)
class ResponseMeta:
    """Response metadata carried by headers on every response (spec 08 §1)."""

    status: int
    tx: Optional[int] = None
    request_id: Optional[str] = None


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
    """The resolved read context echoed in every read response (spec 06 §1)."""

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


@dataclass
class Passage:
    """A returned passage."""

    seq: int = 0
    span: LocalSpan = field(default_factory=LocalSpan)
    text: str = ""
    truncated: bool = False

    @classmethod
    def from_dict(cls, d: JsonDict) -> "Passage":
        return cls(
            seq=d.get("seq", 0),
            span=LocalSpan.from_dict(_d(d.get("span"))),
            text=d.get("text", ""),
            truncated=bool(d.get("truncated", False)),
        )


@dataclass
class ChannelScore:
    """One channel's view of an item."""

    rank: int = 0
    score: int = 0

    @classmethod
    def from_dict(cls, d: JsonDict) -> "ChannelScore":
        return cls(rank=d.get("rank", 0), score=d.get("score", 0))


@dataclass
class Scores:
    """Integer scores of an item (``final`` is a Python keyword-free name here)."""

    final: int = 0
    base: int = 0
    rrf: int = 0
    channels: dict[str, ChannelScore] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, d: JsonDict) -> "Scores":
        return cls(
            final=d.get("final", 0),
            base=d.get("base", 0),
            rrf=d.get("rrf", 0),
            channels={k: ChannelScore.from_dict(_d(v)) for k, v in _d(d.get("channels")).items()},
        )


@dataclass
class Excerpt:
    """An excerpt with its span; ``mode`` is set on attached excerpts."""

    span: Span = field(default_factory=Span)
    text: str = ""
    truncated: bool = False
    mode: Optional[str] = None

    @classmethod
    def from_dict(cls, d: JsonDict) -> "Excerpt":
        return cls(
            span=Span.from_dict(_d(d.get("span"))),
            text=d.get("text", ""),
            truncated=bool(d.get("truncated", False)),
            mode=d.get("mode"),
        )


@dataclass
class TreatmentFrom:
    """The treating node of a treatment."""

    uri: str = ""
    kind: str = ""
    version_id: Optional[int] = None

    @classmethod
    def from_dict(cls, d: JsonDict) -> "TreatmentFrom":
        return cls(uri=d.get("uri", ""), kind=d.get("kind", ""), version_id=d.get("version_id"))


@dataclass
class Treatment:
    """A negative treatment (spec 06 §6.1). JSON ``from`` is ``from_``."""

    edge_id: int = 0
    kind: str = ""
    category: int = 0
    severity: int = 0
    valid_from: Optional[str] = None
    valid_to: Optional[str] = None
    asserted_at: Optional[str] = None
    end_asserted_at: Optional[str] = None
    from_: TreatmentFrom = field(default_factory=TreatmentFrom)
    excerpt: Optional[Excerpt] = None

    @classmethod
    def from_dict(cls, d: JsonDict) -> "Treatment":
        return cls(
            edge_id=d.get("edge_id", 0),
            kind=d.get("kind", ""),
            category=d.get("category", 0),
            severity=d.get("severity", 0),
            valid_from=d.get("valid_from"),
            valid_to=d.get("valid_to"),
            asserted_at=d.get("asserted_at"),
            end_asserted_at=d.get("end_asserted_at"),
            from_=TreatmentFrom.from_dict(_d(d.get("from"))),
            excerpt=_opt(Excerpt, d.get("excerpt")),
        )


@dataclass
class ClosureLink:
    """A closure reference of an item. ``ref`` is ``a<n>``, ``s<rank>`` or ``None``."""

    rule: str = ""
    ref: Optional[str] = None
    required: bool = False
    via: list[int] = field(default_factory=list)

    @classmethod
    def from_dict(cls, d: JsonDict) -> "ClosureLink":
        return cls(
            rule=d.get("rule", ""),
            ref=d.get("ref"),
            required=bool(d.get("required", False)),
            via=_l(d.get("via")),
        )


@dataclass
class VariantInfo:
    """Another eligible version of a collapsed node."""

    version_id: int = 0
    variant: str = ""
    final: int = 0

    @classmethod
    def from_dict(cls, d: JsonDict) -> "VariantInfo":
        return cls(version_id=d.get("version_id", 0), variant=d.get("variant", ""), final=d.get("final", 0))


@dataclass
class EvidenceItem:
    """A seed item of an EvidencePack."""

    rank: int = 0
    node: Node = field(default_factory=Node)
    version: Version = field(default_factory=Version)
    passages: list[Passage] = field(default_factory=list)
    scores: Scores = field(default_factory=Scores)
    verification_required: bool = False
    reasons: list[str] = field(default_factory=list)
    treatment: list[Treatment] = field(default_factory=list)
    closure: list[ClosureLink] = field(default_factory=list)
    variants: list[VariantInfo] = field(default_factory=list)
    restricted_context_omitted: bool = False

    @classmethod
    def from_dict(cls, d: JsonDict) -> "EvidenceItem":
        return cls(
            rank=d.get("rank", 0),
            node=Node.from_dict(_d(d.get("node"))),
            version=Version.from_dict(_d(d.get("version"))),
            passages=[Passage.from_dict(_d(p)) for p in _l(d.get("passages"))],
            scores=Scores.from_dict(_d(d.get("scores"))),
            verification_required=bool(d.get("verification_required", False)),
            reasons=_l(d.get("reasons")),
            treatment=[Treatment.from_dict(_d(t)) for t in _l(d.get("treatment"))],
            closure=[ClosureLink.from_dict(_d(c)) for c in _l(d.get("closure"))],
            variants=[VariantInfo.from_dict(_d(v)) for v in _l(d.get("variants"))],
            restricted_context_omitted=bool(d.get("restricted_context_omitted", False)),
        )

    @property
    def text(self) -> str:
        """The returned passages' text, concatenated in order."""
        return "".join(p.text for p in self.passages)


@dataclass
class AttachedItem:
    """An attached closure node."""

    ref: str = ""
    node: Node = field(default_factory=Node)
    version: Version = field(default_factory=Version)
    excerpt: Excerpt = field(default_factory=Excerpt)
    treatment: list[Treatment] = field(default_factory=list)
    verification_required: bool = False
    reasons: list[str] = field(default_factory=list)

    @classmethod
    def from_dict(cls, d: JsonDict) -> "AttachedItem":
        return cls(
            ref=d.get("ref", ""),
            node=Node.from_dict(_d(d.get("node"))),
            version=Version.from_dict(_d(d.get("version"))),
            excerpt=Excerpt.from_dict(_d(d.get("excerpt"))),
            treatment=[Treatment.from_dict(_d(t)) for t in _l(d.get("treatment"))],
            verification_required=bool(d.get("verification_required", False)),
            reasons=_l(d.get("reasons")),
        )


@dataclass
class OmittedItem:
    """A seed listed without text."""

    rank: int = 0
    uri: str = ""
    node_id: int = 0
    version_id: int = 0
    scores: Scores = field(default_factory=Scores)

    @classmethod
    def from_dict(cls, d: JsonDict) -> "OmittedItem":
        return cls(
            rank=d.get("rank", 0),
            uri=d.get("uri", ""),
            node_id=d.get("node_id", 0),
            version_id=d.get("version_id", 0),
            scores=Scores.from_dict(_d(d.get("scores"))),
        )


@dataclass
class OmittedClosure:
    """Closure context listed without text."""

    rank: int = 0
    rule: str = ""
    required: bool = False
    uri: str = ""
    node_id: int = 0
    version_id: int = 0
    reason: str = ""

    @classmethod
    def from_dict(cls, d: JsonDict) -> "OmittedClosure":
        return cls(
            rank=d.get("rank", 0),
            rule=d.get("rule", ""),
            required=bool(d.get("required", False)),
            uri=d.get("uri", ""),
            node_id=d.get("node_id", 0),
            version_id=d.get("version_id", 0),
            reason=d.get("reason", ""),
        )


@dataclass
class Omitted:
    """``omitted`` of an EvidencePack.

    ``undated_versions`` counts Stage 1 candidate versions excluded under a
    bounded ``assertion_cutoff`` because their ``asserted_at`` is unknown
    (``0`` when the cutoff is unbounded), so a client can answer "not
    assessed" rather than "not found".
    """

    items: list[OmittedItem] = field(default_factory=list)
    closure: list[OmittedClosure] = field(default_factory=list)
    undated_versions: int = 0

    @classmethod
    def from_dict(cls, d: JsonDict) -> "Omitted":
        return cls(
            items=[OmittedItem.from_dict(_d(i)) for i in _l(d.get("items"))],
            closure=[OmittedClosure.from_dict(_d(c)) for c in _l(d.get("closure"))],
            undated_versions=d.get("undated_versions", 0) or 0,
        )


@dataclass
class BudgetReport:
    """``budget`` of an EvidencePack."""

    max_bytes: int = 0
    used_bytes: int = 0

    @classmethod
    def from_dict(cls, d: JsonDict) -> "BudgetReport":
        return cls(max_bytes=d.get("max_bytes", 0), used_bytes=d.get("used_bytes", 0))


@dataclass
class AuditRecord:
    """What a client stores to prove later what the database returned
    (spec 06 §9): the exact request, the replay token and ``result_sha256``.

    Serialise it with :meth:`to_dict`/:meth:`to_json` and restore it with
    :meth:`from_dict`/:meth:`from_json`; pass it to ``Database.replay``.
    """

    request: dict[str, Any]
    token: str
    result_sha256: str

    def to_dict(self) -> dict[str, Any]:
        return {"request": self.request, "token": self.token, "result_sha256": self.result_sha256}

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), ensure_ascii=False, sort_keys=True, separators=(",", ":"))

    @classmethod
    def from_dict(cls, d: JsonDict) -> "AuditRecord":
        return cls(request=dict(_d(d.get("request"))), token=d.get("token", ""), result_sha256=d.get("result_sha256", ""))

    @classmethod
    def from_json(cls, s: str | bytes) -> "AuditRecord":
        return cls.from_dict(json.loads(s))


@dataclass
class EvidencePack:
    """The query response document (spec 06 §8).

    ``request`` is the exact request body the SDK sent; together with
    ``replay.token`` and ``result_sha256`` it forms the :class:`AuditRecord`.
    ``explain`` holds the per-stage counts when requested (outside
    ``result_sha256``).
    """

    normadb: str = ""
    context: ResponseContext = field(default_factory=ResponseContext)
    request_sha256: str = ""
    replay: ReplayInfo = field(default_factory=ReplayInfo)
    items: list[EvidenceItem] = field(default_factory=list)
    attached: list[AttachedItem] = field(default_factory=list)
    omitted: Omitted = field(default_factory=Omitted)
    budget: BudgetReport = field(default_factory=BudgetReport)
    result_sha256: str = ""
    explain: Optional[dict[str, Any]] = None
    request: dict[str, Any] = field(default_factory=dict, repr=False)
    raw: dict[str, Any] = field(default_factory=dict, repr=False)
    meta: Optional[ResponseMeta] = field(default=None, repr=False)

    @classmethod
    def from_dict(
        cls,
        d: JsonDict,
        *,
        request: Optional[Mapping[str, Any]] = None,
        explain: Optional[Mapping[str, Any]] = None,
        meta: Optional[ResponseMeta] = None,
    ) -> "EvidencePack":
        ex = explain if explain is not None else d.get("explain")
        return cls(
            normadb=d.get("normadb", ""),
            context=ResponseContext.from_dict(_d(d.get("context"))),
            request_sha256=d.get("request_sha256", ""),
            replay=ReplayInfo.from_dict(_d(d.get("replay"))),
            items=[EvidenceItem.from_dict(_d(i)) for i in _l(d.get("items"))],
            attached=[AttachedItem.from_dict(_d(a)) for a in _l(d.get("attached"))],
            omitted=Omitted.from_dict(_d(d.get("omitted"))),
            budget=BudgetReport.from_dict(_d(d.get("budget"))),
            result_sha256=d.get("result_sha256", ""),
            explain=dict(ex) if isinstance(ex, Mapping) else None,
            request=dict(request) if request is not None else {},
            raw=dict(d),
            meta=meta,
        )

    def audit_record(self) -> AuditRecord:
        """The request, replay token and result hash needed to replay this pack."""
        return AuditRecord(
            request=json.loads(json.dumps(self.request)),
            token=self.replay.token,
            result_sha256=self.result_sha256,
        )

    def attached_by_ref(self, ref: str) -> Optional[AttachedItem]:
        """The attached node named ``ref`` (``a1``...), if present."""
        for a in self.attached:
            if a.ref == ref:
                return a
        return None


@dataclass
class ReplayResult:
    """A replay response (spec 08 §5.4). ``match`` is ``None`` when no
    ``expect_result_sha256`` was sent."""

    pack: EvidencePack
    match: Optional[bool] = None
    meta: Optional[ResponseMeta] = field(default=None, repr=False)

    def __bool__(self) -> bool:
        return bool(self.match)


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
class LookupEntry:
    """One resolved node of a lookup."""

    node: Node = field(default_factory=Node)
    versions: list[LookupVersion] = field(default_factory=list)

    @classmethod
    def from_dict(cls, d: JsonDict) -> "LookupEntry":
        return cls(
            node=Node.from_dict(_d(d.get("node"))),
            versions=[LookupVersion.from_dict(_d(v)) for v in _l(d.get("versions"))],
        )


@dataclass
class LookupResult:
    """A lookup response: one entry per requested URI then node ID, ``None``
    when the caller can see no version."""

    context: ResponseContext = field(default_factory=ResponseContext)
    results: list[Optional[LookupEntry]] = field(default_factory=list)
    raw: dict[str, Any] = field(default_factory=dict, repr=False)
    meta: Optional[ResponseMeta] = field(default=None, repr=False)

    @classmethod
    def from_dict(cls, d: JsonDict, meta: Optional[ResponseMeta] = None) -> "LookupResult":
        return cls(
            context=ResponseContext.from_dict(_d(d.get("context"))),
            results=[_opt(LookupEntry, r) for r in _l(d.get("results"))],
            raw=dict(d),
            meta=meta,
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
    meta: Optional[ResponseMeta] = field(default=None, repr=False)

    @classmethod
    def from_dict(cls, d: JsonDict, meta: Optional[ResponseMeta] = None) -> "TextResult":
        return cls(
            context=ResponseContext.from_dict(_d(d.get("context"))),
            spans=[_opt(TextSpan, s) for s in _l(d.get("spans"))],
            raw=dict(d),
            meta=meta,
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
class TraverseEntry:
    """One traversable entry."""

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
        )


@dataclass
class TraverseResult:
    """A traverse response."""

    context: ResponseContext = field(default_factory=ResponseContext)
    node: Optional[Node] = None
    entries: list[TraverseEntry] = field(default_factory=list)
    next_cursor: Optional[str] = None
    raw: dict[str, Any] = field(default_factory=dict, repr=False)
    meta: Optional[ResponseMeta] = field(default=None, repr=False)

    @classmethod
    def from_dict(cls, d: JsonDict, meta: Optional[ResponseMeta] = None) -> "TraverseResult":
        return cls(
            context=ResponseContext.from_dict(_d(d.get("context"))),
            node=_opt(Node, d.get("node")),
            entries=[TraverseEntry.from_dict(_d(e)) for e in _l(d.get("entries"))],
            next_cursor=d.get("next_cursor"),
            raw=dict(d),
            meta=meta,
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
class ScanEdge:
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
    meta: Optional[ResponseMeta] = field(default=None, repr=False)

    @classmethod
    def from_dict(cls, d: JsonDict, meta: Optional[ResponseMeta] = None) -> "ScanResult":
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
            meta=meta,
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
    meta: Optional[ResponseMeta] = field(default=None, repr=False)

    @classmethod
    def from_dict(cls, d: JsonDict, meta: Optional[ResponseMeta] = None) -> "HeadInfo":
        tx = d.get("tx")
        if tx is None and meta is not None:
            tx = meta.tx
        return cls(
            tx=tx or 0,
            manifest_sha256=d.get("manifest_sha256"),
            db_id=d.get("db_id"),
            pack=dict(_d(d.get("pack"))),
            settings=dict(_d(d.get("settings"))),
            raw=dict(d),
            meta=meta,
        )


@dataclass
class Change:
    """A change-log row (spec 03 §9)."""

    tx: int = 0
    seq: int = 0
    op: str = ""
    entity: str = ""
    id: int = 0
    uri: Optional[str] = None
    batch_id: str = ""
    cause: str = ""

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
        )


@dataclass
class ChangesResult:
    """``GET /changes``: rows after ``from_tx`` and the cursor of the next page."""

    changes: list[Change] = field(default_factory=list)
    next_from_tx: Optional[int] = None
    raw: dict[str, Any] = field(default_factory=dict, repr=False)
    meta: Optional[ResponseMeta] = field(default=None, repr=False)

    @classmethod
    def from_dict(cls, d: JsonDict, meta: Optional[ResponseMeta] = None) -> "ChangesResult":
        rows = d.get("changes", d.get("rows"))
        nxt = d.get("next_from_tx", d.get("next_cursor", d.get("next")))
        return cls(
            changes=[Change.from_dict(_d(r)) for r in _l(rows)],
            next_from_tx=nxt,
            raw=dict(d),
            meta=meta,
        )


@dataclass
class BatchStatus:
    """Batch status (spec 08 §6.1). ``assigned`` maps each table to
    ``{local name: permanent ID}`` (URIs for nodes, refs for the rest)."""

    batch_id: str = ""
    state: str = ""
    tx: Optional[int] = None
    assigned: dict[str, dict[str, int]] = field(default_factory=dict)
    triggered: int = 0
    error: Optional[dict[str, Any]] = None
    raw: dict[str, Any] = field(default_factory=dict, repr=False)
    meta: Optional[ResponseMeta] = field(default=None, repr=False)

    TERMINAL = ("committed", "rejected")

    @classmethod
    def from_dict(cls, d: JsonDict, meta: Optional[ResponseMeta] = None) -> "BatchStatus":
        err = d.get("error")
        return cls(
            batch_id=d.get("batch_id", ""),
            state=d.get("state", ""),
            tx=d.get("tx"),
            assigned={k: dict(_d(v)) for k, v in _d(d.get("assigned")).items()},
            triggered=d.get("triggered", 0) or 0,
            error=dict(err) if isinstance(err, Mapping) else None,
            raw=dict(d),
            meta=meta,
        )

    @property
    def committed(self) -> bool:
        return self.state == "committed"

    @property
    def done(self) -> bool:
        return self.state in self.TERMINAL

    def id_of(self, local: Any) -> Optional[int]:
        """The permanent ID assigned to a local name: a node URI, a ref string
        or a :class:`~normadb.batch.LocalRef`."""
        table = getattr(local, "table", None)
        name = getattr(local, "ref", local)
        tables = [table] if table else list(self.assigned)
        for t in tables:
            v = self.assigned.get(t, {}).get(name)
            if v is not None:
                return v
        return None


@dataclass
class CommitResult:
    """The commit produced by rollback, erase or another direct write."""

    tx: Optional[int] = None
    manifest_sha256: Optional[str] = None
    batch_id: Optional[str] = None
    kind: Optional[str] = None
    assigned: dict[str, Any] = field(default_factory=dict)
    triggered: int = 0
    segments: list[Any] = field(default_factory=list)
    raw: dict[str, Any] = field(default_factory=dict, repr=False)
    meta: Optional[ResponseMeta] = field(default=None, repr=False)
    idempotent_replay: bool = False

    @classmethod
    def from_dict(cls, d: JsonDict, meta: Optional[ResponseMeta] = None) -> "CommitResult":
        tx = d.get("tx")
        if tx is None and meta is not None:
            tx = meta.tx
        return cls(
            tx=tx,
            manifest_sha256=d.get("manifest_sha256"),
            batch_id=d.get("batch_id"),
            kind=d.get("kind"),
            assigned=dict(_d(d.get("assigned"))),
            triggered=d.get("triggered", 0) or 0,
            segments=_l(d.get("segments")),
            raw=dict(d),
            meta=meta,
            idempotent_replay=bool(d.get("idempotent_replay", False)),
        )


@dataclass
class ReviewTargetOutcome:
    """What happened to one reviewed target."""

    target_type: str = ""
    target_id: int = 0
    verified: bool = False
    remaining_approvals: int = 0
    blocked_by_reject: bool = False

    @classmethod
    def from_dict(cls, d: JsonDict) -> "ReviewTargetOutcome":
        return cls(
            target_type=d.get("target_type", ""),
            target_id=d.get("target_id", 0),
            verified=bool(d.get("verified", False)),
            remaining_approvals=d.get("remaining_approvals", 0),
            blocked_by_reject=bool(d.get("blocked_by_reject", False)),
        )


@dataclass
class ReviewsOutcome:
    """The result of ``POST /reviews``."""

    tx: Optional[int] = None
    manifest_sha256: Optional[str] = None
    batch_id: Optional[str] = None
    review_ids: list[int] = field(default_factory=list)
    targets: list[ReviewTargetOutcome] = field(default_factory=list)
    triggered: int = 0
    raw: dict[str, Any] = field(default_factory=dict, repr=False)
    meta: Optional[ResponseMeta] = field(default=None, repr=False)
    kind: Optional[str] = None
    idempotent_replay: bool = False
    state_hashes: Optional["StateHashes"] = None
    rejected: list[dict[str, Any]] = field(default_factory=list)

    @classmethod
    def from_dict(cls, d: JsonDict, meta: Optional[ResponseMeta] = None) -> "ReviewsOutcome":
        sh = d.get("state_hashes")
        return cls(
            tx=d.get("tx", meta.tx if meta else None),
            manifest_sha256=d.get("manifest_sha256"),
            batch_id=d.get("batch_id"),
            review_ids=_l(d.get("review_ids")),
            targets=[ReviewTargetOutcome.from_dict(_d(t)) for t in _l(d.get("targets"))],
            triggered=d.get("triggered", 0) or 0,
            raw=dict(d),
            meta=meta,
            kind=d.get("kind"),
            idempotent_replay=bool(d.get("idempotent_replay", False)),
            state_hashes=StateHashes.from_dict(sh) if isinstance(sh, Mapping) else None,
            rejected=[dict(_d(t)) for t in _l(d.get("rejected"))],
        )


@dataclass
class VerifyIssue:
    """One verification finding."""

    rule: str = ""
    target: Optional[str] = None
    message: str = ""

    @classmethod
    def from_dict(cls, d: JsonDict) -> "VerifyIssue":
        return cls(rule=d.get("rule", ""), target=d.get("target"), message=d.get("message", ""))


@dataclass
class CheckResult:
    """The result of one verification check."""

    check: str = ""
    passed: bool = False
    checked: int = 0
    issues: list[VerifyIssue] = field(default_factory=list)

    @classmethod
    def from_dict(cls, d: JsonDict) -> "CheckResult":
        return cls(
            check=d.get("check", ""),
            passed=bool(d.get("passed", False)),
            checked=d.get("checked", 0),
            issues=[VerifyIssue.from_dict(_d(i)) for i in _l(d.get("issues"))],
        )


@dataclass
class VerifyReport:
    """The result of ``POST /verify``."""

    passed: bool = False
    tx: int = 0
    checks: list[CheckResult] = field(default_factory=list)
    raw: dict[str, Any] = field(default_factory=dict, repr=False)
    meta: Optional[ResponseMeta] = field(default=None, repr=False)

    @classmethod
    def from_dict(cls, d: JsonDict, meta: Optional[ResponseMeta] = None) -> "VerifyReport":
        return cls(
            passed=bool(d.get("passed", False)),
            tx=d.get("tx", 0),
            checks=[CheckResult.from_dict(_d(c)) for c in _l(d.get("checks"))],
            raw=dict(d),
            meta=meta,
        )

    def check(self, name: str) -> Optional[CheckResult]:
        """The result of check ``name`` (``chain``, ``files``...), if it ran."""
        for c in self.checks:
            if c.check == name:
                return c
        return None


@dataclass
class Pin:
    """A pin (spec 07 §3): keeps a commit's manifest and files retained."""

    pin_id: str = ""
    tx: Optional[int] = None
    reason: str = ""
    expires_at: Optional[int] = None
    raw: dict[str, Any] = field(default_factory=dict, repr=False)

    @classmethod
    def from_dict(cls, d: JsonDict) -> "Pin":
        return cls(
            pin_id=d.get("pin_id", d.get("id", "")),
            tx=d.get("tx"),
            reason=d.get("reason", "") or "",
            expires_at=d.get("expires_at"),
            raw=dict(d),
        )


@dataclass
class ViewFile:
    """One canonical file listed by a view."""

    path: str = ""
    format: str = ""
    rows: int = 0

    @classmethod
    def from_dict(cls, d: JsonDict) -> "ViewFile":
        return cls(path=d.get("path", ""), format=d.get("format", ""), rows=d.get("rows", 0))


@dataclass
class View:
    """``GET /views/{tx}``: canonical files live at a commit, per table (spec 02 §9)."""

    db_id: str = ""
    tx: int = 0
    manifest_sha256: str = ""
    tables: dict[str, list[ViewFile]] = field(default_factory=dict)
    raw: dict[str, Any] = field(default_factory=dict, repr=False)

    @classmethod
    def from_dict(cls, d: JsonDict) -> "View":
        return cls(
            db_id=d.get("db_id", ""),
            tx=d.get("tx", 0),
            manifest_sha256=d.get("manifest_sha256", ""),
            tables={k: [ViewFile.from_dict(_d(f)) for f in _l(v)] for k, v in _d(d.get("tables")).items()},
            raw=dict(d),
        )

    def files(self, table: str) -> list[ViewFile]:
        """The files of ``table``, in segment order (empty if none)."""
        return list(self.tables.get(table, []))


def _data(d: JsonDict) -> dict[str, Any]:
    return dict(d)


def _tx(d: JsonDict, meta: Optional[ResponseMeta]) -> Optional[int]:
    tx = d.get("tx")
    if tx is None and meta is not None:
        tx = meta.tx
    return tx


@dataclass
class DatabaseEntry:
    name: str = ""
    open: bool = False
    committer_active: bool = False
    configured: bool = False
    known: bool = False

    @classmethod
    def from_dict(cls, d: JsonDict) -> "DatabaseEntry":
        return cls(
            name=d.get("name", ""),
            open=bool(d.get("open", False)),
            committer_active=bool(d.get("committer_active", False)),
            configured=bool(d.get("configured", False)),
            known=bool(d.get("known", False)),
        )


@dataclass
class DatabaseList:
    databases: list[DatabaseEntry] = field(default_factory=list)
    next_cursor: Optional[str] = None
    raw: dict[str, Any] = field(default_factory=dict, repr=False)
    meta: Optional[ResponseMeta] = field(default=None, repr=False)

    @classmethod
    def from_dict(cls, d: JsonDict, meta: Optional[ResponseMeta] = None) -> "DatabaseList":
        return cls(
            databases=[DatabaseEntry.from_dict(_d(e)) for e in _l(d.get("databases"))],
            next_cursor=d.get("next_cursor"),
            raw=_data(d),
            meta=meta,
        )


@dataclass
class DatabaseInfo:
    database: str = ""
    db_id: Optional[str] = None
    tx: int = 0
    manifest_sha256: Optional[str] = None
    open: bool = False
    committer_active: bool = False
    configured: bool = False
    wal_entries: int = 0
    segments: int = 0
    pack: dict[str, Any] = field(default_factory=dict)
    settings: dict[str, Any] = field(default_factory=dict)
    raw: dict[str, Any] = field(default_factory=dict, repr=False)
    meta: Optional[ResponseMeta] = field(default=None, repr=False)

    @classmethod
    def from_dict(cls, d: JsonDict, meta: Optional[ResponseMeta] = None) -> "DatabaseInfo":
        return cls(
            database=d.get("database", ""),
            db_id=d.get("db_id"),
            tx=_tx(d, meta) or 0,
            manifest_sha256=d.get("manifest_sha256"),
            open=bool(d.get("open", False)),
            committer_active=bool(d.get("committer_active", False)),
            configured=bool(d.get("configured", False)),
            wal_entries=d.get("wal_entries", 0) or 0,
            segments=d.get("segments", 0) or 0,
            pack=dict(_d(d.get("pack"))),
            settings=dict(_d(d.get("settings"))),
            raw=_data(d),
            meta=meta,
        )


@dataclass
class DatabaseDeleted:
    database: str = ""
    deleted: bool = False
    data_deleted: bool = False
    lease_released: bool = False
    objects_deleted: int = 0
    resumed: bool = False
    raw: dict[str, Any] = field(default_factory=dict, repr=False)
    meta: Optional[ResponseMeta] = field(default=None, repr=False)

    @classmethod
    def from_dict(cls, d: JsonDict, meta: Optional[ResponseMeta] = None) -> "DatabaseDeleted":
        return cls(
            database=d.get("database", ""),
            deleted=bool(d.get("deleted", False)),
            data_deleted=bool(d.get("data_deleted", False)),
            lease_released=bool(d.get("lease_released", False)),
            objects_deleted=d.get("objects_deleted", 0) or 0,
            resumed=bool(d.get("resumed", False)),
            raw=_data(d),
            meta=meta,
        )


@dataclass
class DatabaseMounted:
    database: str = ""
    mounted: bool = False
    already_mounted: bool = False
    db_id: Optional[str] = None
    tx: int = 0
    manifest_sha256: Optional[str] = None
    raw: dict[str, Any] = field(default_factory=dict, repr=False)
    meta: Optional[ResponseMeta] = field(default=None, repr=False)

    @classmethod
    def from_dict(cls, d: JsonDict, meta: Optional[ResponseMeta] = None) -> "DatabaseMounted":
        return cls(
            database=d.get("database", ""),
            mounted=bool(d.get("mounted", False)),
            already_mounted=bool(d.get("already_mounted", False)),
            db_id=d.get("db_id"),
            tx=_tx(d, meta) or 0,
            manifest_sha256=d.get("manifest_sha256"),
            raw=_data(d),
            meta=meta,
        )


@dataclass
class DatabaseUnmounted:
    database: str = ""
    unmounted: bool = False
    lease_released: bool = False
    raw: dict[str, Any] = field(default_factory=dict, repr=False)
    meta: Optional[ResponseMeta] = field(default=None, repr=False)

    @classmethod
    def from_dict(cls, d: JsonDict, meta: Optional[ResponseMeta] = None) -> "DatabaseUnmounted":
        return cls(
            database=d.get("database", ""),
            unmounted=bool(d.get("unmounted", False)),
            lease_released=bool(d.get("lease_released", False)),
            raw=_data(d),
            meta=meta,
        )


@dataclass
class StateHashes:
    versions: dict[int, str] = field(default_factory=dict)
    edges: dict[int, str] = field(default_factory=dict)

    @staticmethod
    def _ids(v: Any) -> dict[int, str]:
        out: dict[int, str] = {}
        for k, h in _d(v).items():
            try:
                out[int(k)] = str(h)
            except (TypeError, ValueError):
                continue
        return out

    @classmethod
    def from_dict(cls, d: JsonDict) -> "StateHashes":
        return cls(versions=cls._ids(d.get("versions")), edges=cls._ids(d.get("edges")))

    def version(self, version_id: int) -> Optional[str]:
        return self.versions.get(version_id)

    def edge(self, edge_id: int) -> Optional[str]:
        return self.edges.get(edge_id)


@dataclass
class MutationOutcome:
    tx: Optional[int] = None
    manifest_sha256: Optional[str] = None
    batch_id: Optional[str] = None
    kind: Optional[str] = None
    idempotent_replay: bool = False
    assigned: dict[str, Any] = field(default_factory=dict)
    state_hashes: StateHashes = field(default_factory=StateHashes)
    triggered: int = 0
    version_id: Optional[int] = None
    draft_id: Optional[str] = None
    draft_deleted: Optional[bool] = None
    raw: dict[str, Any] = field(default_factory=dict, repr=False)
    meta: Optional[ResponseMeta] = field(default=None, repr=False)

    @classmethod
    def from_dict(cls, d: JsonDict, meta: Optional[ResponseMeta] = None) -> "MutationOutcome":
        dd = d.get("draft_deleted")
        return cls(
            tx=_tx(d, meta),
            manifest_sha256=d.get("manifest_sha256"),
            batch_id=d.get("batch_id"),
            kind=d.get("kind"),
            idempotent_replay=bool(d.get("idempotent_replay", False)),
            assigned=dict(_d(d.get("assigned"))),
            state_hashes=StateHashes.from_dict(_d(d.get("state_hashes"))),
            triggered=d.get("triggered", 0) or 0,
            version_id=d.get("version_id"),
            draft_id=d.get("draft_id"),
            draft_deleted=dd if isinstance(dd, bool) else None,
            raw=_data(d),
            meta=meta,
        )

    def _assigned(self, table: str, key: str) -> Optional[int]:
        v = _d(self.assigned.get(table)).get(key)
        return v if isinstance(v, int) and not isinstance(v, bool) else None

    def node(self, uri: str) -> Optional[int]:
        return self._assigned("nodes", uri)

    def version(self, ref: str) -> Optional[int]:
        return self._assigned("versions", ref)

    def edge(self, ref: str) -> Optional[int]:
        return self._assigned("edges", ref)

    def mention(self, ref: str) -> Optional[int]:
        return self._assigned("mentions", ref)


@dataclass
class DraftCreated:
    draft_id: str = ""
    draft_rev: int = 0
    owner_principal: str = ""
    updated_at: int = 0
    raw: dict[str, Any] = field(default_factory=dict, repr=False)

    @classmethod
    def from_dict(cls, d: JsonDict) -> "DraftCreated":
        return cls(
            draft_id=d.get("draft_id", ""),
            draft_rev=d.get("draft_rev", 0) or 0,
            owner_principal=d.get("owner_principal", ""),
            updated_at=d.get("updated_at", 0) or 0,
            raw=_data(d),
        )


@dataclass
class DraftSummary:
    draft_id: str = ""
    draft_rev: int = 0
    owner_principal: str = ""
    acl: Optional[dict[str, Any]] = None
    updated_at: int = 0
    raw: dict[str, Any] = field(default_factory=dict, repr=False)

    @classmethod
    def from_dict(cls, d: JsonDict) -> "DraftSummary":
        acl = d.get("acl")
        return cls(
            draft_id=d.get("draft_id", ""),
            draft_rev=d.get("draft_rev", 0) or 0,
            owner_principal=d.get("owner_principal", ""),
            acl=dict(acl) if isinstance(acl, Mapping) else None,
            updated_at=d.get("updated_at", 0) or 0,
            raw=_data(d),
        )


@dataclass
class Draft(DraftSummary):
    payload: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, d: JsonDict) -> "Draft":
        base = DraftSummary.from_dict(d)
        return cls(
            draft_id=base.draft_id,
            draft_rev=base.draft_rev,
            owner_principal=base.owner_principal,
            acl=base.acl,
            updated_at=base.updated_at,
            raw=base.raw,
            payload=dict(_d(d.get("payload"))),
        )


@dataclass
class DraftDeleted:
    draft_id: str = ""
    deleted: bool = False

    @classmethod
    def from_dict(cls, d: JsonDict) -> "DraftDeleted":
        return cls(draft_id=d.get("draft_id", ""), deleted=bool(d.get("deleted", False)))


@dataclass
class DraftPreview:
    draft_id: str = ""
    draft_rev: int = 0
    valid: bool = False
    violations: list[Any] = field(default_factory=list)
    triggered: int = 0
    base_tx: Optional[int] = None
    assigned: dict[str, Any] = field(default_factory=dict)
    code: Optional[str] = None
    message: Optional[str] = None
    raw: dict[str, Any] = field(default_factory=dict, repr=False)
    meta: Optional[ResponseMeta] = field(default=None, repr=False)

    @classmethod
    def from_dict(cls, d: JsonDict, meta: Optional[ResponseMeta] = None) -> "DraftPreview":
        return cls(
            draft_id=d.get("draft_id", ""),
            draft_rev=d.get("draft_rev", 0) or 0,
            valid=bool(d.get("valid", False)),
            violations=_l(d.get("violations")),
            triggered=d.get("triggered", 0) or 0,
            base_tx=d.get("base_tx"),
            assigned=dict(_d(d.get("assigned"))),
            code=d.get("code"),
            message=d.get("message"),
            raw=_data(d),
            meta=meta,
        )


_SYNC_COUNTS = (
    "nodes_added",
    "versions_added",
    "versions_superseded",
    "versions_state_updated",
    "versions_retracted",
    "versions_voided",
    "versions_unchanged",
    "edges_added",
    "edges_state_updated",
    "edges_retracted",
    "edges_closed",
    "edges_unchanged",
)


@dataclass
class SyncCounts:
    nodes_added: int = 0
    versions_added: int = 0
    versions_superseded: int = 0
    versions_state_updated: int = 0
    versions_retracted: int = 0
    versions_voided: int = 0
    versions_unchanged: int = 0
    edges_added: int = 0
    edges_state_updated: int = 0
    edges_retracted: int = 0
    edges_closed: int = 0
    edges_unchanged: int = 0

    @classmethod
    def from_dict(cls, d: JsonDict) -> "SyncCounts":
        return cls(**{k: d.get(k, 0) or 0 for k in _SYNC_COUNTS})


@dataclass
class StateHashEntry:
    target_type: str = ""
    target_id: int = 0
    state_hash: str = ""

    @classmethod
    def from_dict(cls, d: JsonDict) -> "StateHashEntry":
        return cls(
            target_type=d.get("target_type", ""),
            target_id=d.get("target_id", 0) or 0,
            state_hash=d.get("state_hash", ""),
        )


@dataclass
class SyncOutcome:
    tx: Optional[int] = None
    manifest_sha256: Optional[str] = None
    batch_id: Optional[str] = None
    dry_run: bool = False
    idempotent_replay: bool = False
    counts: SyncCounts = field(default_factory=SyncCounts)
    assigned: dict[str, Any] = field(default_factory=dict)
    state_hashes: list[StateHashEntry] = field(default_factory=list)
    triggered: int = 0
    violations: list[Any] = field(default_factory=list)
    raw: dict[str, Any] = field(default_factory=dict, repr=False)
    meta: Optional[ResponseMeta] = field(default=None, repr=False)

    @classmethod
    def from_dict(cls, d: JsonDict, meta: Optional[ResponseMeta] = None) -> "SyncOutcome":
        return cls(
            tx=d.get("tx"),
            manifest_sha256=d.get("manifest_sha256"),
            batch_id=d.get("batch_id"),
            dry_run=bool(d.get("dry_run", False)),
            idempotent_replay=bool(d.get("idempotent_replay", False)),
            counts=SyncCounts.from_dict(_d(d.get("counts"))),
            assigned=dict(_d(d.get("assigned"))),
            state_hashes=[StateHashEntry.from_dict(_d(e)) for e in _l(d.get("state_hashes"))],
            triggered=d.get("triggered", 0) or 0,
            violations=_l(d.get("violations")),
            raw=_data(d),
            meta=meta,
        )

    def version(self, uri: str, variant: str = "") -> Optional[int]:
        v = _d(self.assigned.get("versions")).get(f"{uri}#{variant}")
        return v if isinstance(v, int) and not isinstance(v, bool) else None
