"""The EvidencePack and its pure helpers.

A pack remembers the exact request the SDK sent, so
:meth:`EvidencePack.audit_record` needs no arguments, and
:meth:`EvidencePack.format_context` renders the cross-SDK context text.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any, Mapping, Optional, Union

from ._parse import JsonDict, _d, _l, _opt
from .models import BudgetReport, LocalSpan, Node, ReplayInfo, ResponseContext, Span, Version

__all__ = [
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
    "AuditRecord",
    "EvidencePack",
    "ReplayResult",
]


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
    """A negative treatment. JSON ``from`` is ``from_``."""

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
class AuditRecord:
    """What a client stores to prove later what the database returned: the
    exact request, the replay token and ``result_sha256``.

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
    """The query response document.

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

    @classmethod
    def from_dict(cls, d: JsonDict, *, request: Optional[Mapping[str, Any]] = None) -> "EvidencePack":
        """Parses a pack; ``request`` is the body that produced it."""
        ex = d.get("explain")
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
            request=json.loads(json.dumps(request)) if request is not None else {},
            raw=dict(d),
        )

    @property
    def tx(self) -> int:
        """``context.tx``: the commit this pack was read at."""
        return self.context.tx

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

    @property
    def has_warnings(self) -> bool:
        """Whether any item or attached entry carries a negative treatment."""
        return any(e.treatment for e in self._entries())

    @property
    def has_omissions(self) -> bool:
        """Whether anything was omitted: ``omitted.items`` or
        ``omitted.closure`` is non-empty or ``omitted.undated_versions`` is
        positive."""
        o = self.omitted
        return bool(o.items or o.closure or o.undated_versions)

    @property
    def needs_verification(self) -> bool:
        """Whether any item or attached entry has ``verification_required``."""
        return any(e.verification_required for e in self._entries())

    def contains(self, uri: str, version_id: Optional[int] = None) -> bool:
        """Whether an item or attached entry is node ``uri`` (at
        ``version_id`` when given)."""
        return any(
            e.node.uri == uri and (version_id is None or e.version.version_id == version_id)
            for e in self._entries()
        )

    def format_context(self) -> str:
        """The pack as prompt context: the read context, then every item and
        attached entry with its citation, intervals, treatments, verification
        flags and passages, then what was omitted. The text is identical
        across the Python, TypeScript and Rust SDKs."""
        c = self.context
        blocks = [
            f"NormaDB evidence | tx {c.tx} | as_of {_s(c.as_of, 'now')} "
            f"| assertion_cutoff {_s(c.assertion_cutoff, 'none')} | pack {c.pack.id}@{c.pack.version}"
        ]
        for it in self.items:
            restricted = ["NOTE: restricted context omitted"] if it.restricted_context_omitted else []
            blocks.append(_entry(str(it.rank), it, [(p.text, p.truncated) for p in it.passages], restricted))
        for n, a in enumerate(self.attached, 1):
            blocks.append(_entry(f"A{n}", a, [(a.excerpt.text, a.excerpt.truncated)], []))
        o = self.omitted
        if self.has_omissions:
            lines = [f"OMITTED: {len(o.items)} ranked, {len(o.closure)} closure, {o.undated_versions} undated"]
            lines += [f"- {oc.uri}: {oc.reason}" for oc in o.closure if oc.required]
            blocks.append("\n".join(lines))
        return "\n\n".join(blocks)

    def _entries(self) -> list[Union[EvidenceItem, AttachedItem]]:
        return [*self.items, *self.attached]


def _s(v: Optional[str], missing: str = "-") -> str:
    return missing if v is None else v


def _entry(
    label: str,
    e: Union[EvidenceItem, AttachedItem],
    passages: list[tuple[str, bool]],
    notes: list[str],
) -> str:
    v = e.version
    src = v.source
    lines = [
        f"[{label}] {e.node.uri} | version {v.version_id} | {v.variant} "
        f"| valid {_s(v.valid_from)}..{_s(v.valid_to, 'open')} "
        f"| effective {_s(v.effective_from)}..{_s(v.effective_to, 'open')} "
        f"| tier {_s(v.tier)} | {v.lifecycle}",
        f"source: {src.uri}" + (f" ({src.locator})" if src.locator is not None else ""),
    ]
    for t in e.treatment:
        lines.append(f"WARNING: {t.category} by {t.from_.uri} ({t.kind}, {t.severity})")
    if e.verification_required:
        lines.append(f"VERIFICATION REQUIRED: {'; '.join(e.reasons) or '-'}")
    lines += notes
    for text, truncated in passages:
        lines += ["> " + line for line in text.split("\n")]
        if truncated:
            lines.append("> [truncated]")
    return "\n".join(lines)


@dataclass
class ReplayResult:
    """A replay response. ``match`` is ``None`` when no
    ``expect_result_sha256`` was sent."""

    pack: EvidencePack
    match: Optional[bool] = None
