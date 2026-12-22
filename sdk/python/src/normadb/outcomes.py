"""Typed outcomes of writes, batches, drafts and administration calls.

Write outcomes resolve local refs to :class:`ItemHandle` values that carry
the permanent ID and the ``state_hash`` to pass as ``expect_state_hash``.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Mapping, Optional, Union

from ._parse import JsonDict, _d, _l
from ._values import LocalRef

__all__ = [
    "ItemHandle",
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

RefLike = Union[str, LocalRef]


@dataclass(frozen=True)
class ItemHandle:
    """A committed version or edge: ``type`` (``version``/``edge``), ``id``
    and ``state_hash`` (``None`` when the outcome carries none). Pass it as a
    ``target`` to ``review`` or ``erase``."""

    type: str
    id: int
    state_hash: Optional[str] = None

    def target(self) -> dict[str, Any]:
        """The wire target ``{"type", "id"}``."""
        return {"type": self.type, "id": self.id}


def _ref(ref: RefLike) -> str:
    return ref.ref if isinstance(ref, LocalRef) else ref


def _assigned(assigned: Mapping[str, Any], table: str, key: str) -> int:
    v = _d(assigned.get(table)).get(key)
    if isinstance(v, int) and not isinstance(v, bool):
        return v
    raise KeyError(f"{table}: nothing assigned to {key!r}")


@dataclass
class BatchStatus:
    """Batch status. ``assigned`` maps each table to
    ``{local name: permanent ID}`` (URIs for nodes, refs for the rest)."""

    batch_id: str = ""
    state: str = ""
    tx: Optional[int] = None
    assigned: dict[str, dict[str, int]] = field(default_factory=dict)
    triggered: int = 0
    error: Optional[dict[str, Any]] = None
    raw: dict[str, Any] = field(default_factory=dict, repr=False)

    TERMINAL = ("committed", "rejected")

    @classmethod
    def from_dict(cls, d: JsonDict) -> "BatchStatus":
        err = d.get("error")
        return cls(
            batch_id=d.get("batch_id", ""),
            state=d.get("state", ""),
            tx=d.get("tx"),
            assigned={k: dict(_d(v)) for k, v in _d(d.get("assigned")).items()},
            triggered=d.get("triggered", 0) or 0,
            error=dict(err) if isinstance(err, Mapping) else None,
            raw=dict(d),
        )

    @property
    def committed(self) -> bool:
        return self.state == "committed"

    @property
    def commit_failed(self) -> bool:
        """Whether the last commit failed for a reason that is not the
        batch's own (``error`` says which): ``commit()`` tries again."""
        return self.state == "open" and self.error is not None

    @property
    def done(self) -> bool:
        """Whether a commit has ended: committed, rejected or failed."""
        return self.state in self.TERMINAL or self.commit_failed

    def node(self, uri: str) -> int:
        """The node ID assigned to ``uri``; ``KeyError`` when absent."""
        return _assigned(self.assigned, "nodes", uri)

    def version(self, ref: RefLike) -> ItemHandle:
        """The committed version of local ref ``ref``; ``KeyError`` when absent."""
        return ItemHandle("version", _assigned(self.assigned, "versions", _ref(ref)))

    def edge(self, ref: RefLike) -> ItemHandle:
        """The committed edge of local ref ``ref``; ``KeyError`` when absent."""
        return ItemHandle("edge", _assigned(self.assigned, "edges", _ref(ref)))

    def mention(self, ref: RefLike) -> int:
        """The mention ID assigned to ``ref``; ``KeyError`` when absent."""
        return _assigned(self.assigned, "mentions", _ref(ref))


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
    idempotent_replay: bool = False

    @classmethod
    def from_dict(cls, d: JsonDict, tx: Optional[int] = None) -> "CommitResult":
        """Parses ``d``; ``tx`` (the response header) fills a missing ``tx``."""
        return cls(
            tx=d.get("tx", tx),
            manifest_sha256=d.get("manifest_sha256"),
            batch_id=d.get("batch_id"),
            kind=d.get("kind"),
            assigned=dict(_d(d.get("assigned"))),
            triggered=d.get("triggered", 0) or 0,
            segments=_l(d.get("segments")),
            raw=dict(d),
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
    kind: Optional[str] = None
    idempotent_replay: bool = False
    state_hashes: Optional["StateHashes"] = None
    rejected: list[dict[str, Any]] = field(default_factory=list)

    @classmethod
    def from_dict(cls, d: JsonDict) -> "ReviewsOutcome":
        sh = d.get("state_hashes")
        return cls(
            tx=d.get("tx"),
            manifest_sha256=d.get("manifest_sha256"),
            batch_id=d.get("batch_id"),
            review_ids=_l(d.get("review_ids")),
            targets=[ReviewTargetOutcome.from_dict(_d(t)) for t in _l(d.get("targets"))],
            triggered=d.get("triggered", 0) or 0,
            raw=dict(d),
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
    warnings: list[VerifyIssue] = field(default_factory=list)
    """Findings that never fail the check, such as ``bucket_versioning``."""

    @classmethod
    def from_dict(cls, d: JsonDict) -> "CheckResult":
        return cls(
            check=d.get("check", ""),
            passed=bool(d.get("passed", False)),
            checked=d.get("checked", 0),
            issues=[VerifyIssue.from_dict(_d(i)) for i in _l(d.get("issues"))],
            warnings=[VerifyIssue.from_dict(_d(i)) for i in _l(d.get("warnings"))],
        )


@dataclass
class VerifyReport:
    """The result of ``POST /verify``."""

    passed: bool = False
    tx: int = 0
    checks: list[CheckResult] = field(default_factory=list)
    raw: dict[str, Any] = field(default_factory=dict, repr=False)

    @classmethod
    def from_dict(cls, d: JsonDict) -> "VerifyReport":
        return cls(
            passed=bool(d.get("passed", False)),
            tx=d.get("tx", 0),
            checks=[CheckResult.from_dict(_d(c)) for c in _l(d.get("checks"))],
            raw=dict(d),
        )

    def check(self, name: str) -> Optional[CheckResult]:
        """The result of check ``name`` (``chain``, ``files``...), if it ran."""
        for c in self.checks:
            if c.check == name:
                return c
        return None


@dataclass
class Pin:
    """A pin: keeps a commit's manifest and files retained."""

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
    """``GET /views/{tx}``: canonical files live at a commit, per table."""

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

    @classmethod
    def from_dict(cls, d: JsonDict) -> "DatabaseList":
        return cls(
            databases=[DatabaseEntry.from_dict(_d(e)) for e in _l(d.get("databases"))],
            next_cursor=d.get("next_cursor"),
            raw=dict(d),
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

    @classmethod
    def from_dict(cls, d: JsonDict) -> "DatabaseInfo":
        return cls(
            database=d.get("database", ""),
            db_id=d.get("db_id"),
            tx=d.get("tx") or 0,
            manifest_sha256=d.get("manifest_sha256"),
            open=bool(d.get("open", False)),
            committer_active=bool(d.get("committer_active", False)),
            configured=bool(d.get("configured", False)),
            wal_entries=d.get("wal_entries", 0) or 0,
            segments=d.get("segments", 0) or 0,
            pack=dict(_d(d.get("pack"))),
            settings=dict(_d(d.get("settings"))),
            raw=dict(d),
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

    @classmethod
    def from_dict(cls, d: JsonDict) -> "DatabaseDeleted":
        return cls(
            database=d.get("database", ""),
            deleted=bool(d.get("deleted", False)),
            data_deleted=bool(d.get("data_deleted", False)),
            lease_released=bool(d.get("lease_released", False)),
            objects_deleted=d.get("objects_deleted", 0) or 0,
            resumed=bool(d.get("resumed", False)),
            raw=dict(d),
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

    @classmethod
    def from_dict(cls, d: JsonDict) -> "DatabaseMounted":
        return cls(
            database=d.get("database", ""),
            mounted=bool(d.get("mounted", False)),
            already_mounted=bool(d.get("already_mounted", False)),
            db_id=d.get("db_id"),
            tx=d.get("tx") or 0,
            manifest_sha256=d.get("manifest_sha256"),
            raw=dict(d),
        )


@dataclass
class DatabaseUnmounted:
    database: str = ""
    unmounted: bool = False
    lease_released: bool = False
    raw: dict[str, Any] = field(default_factory=dict, repr=False)

    @classmethod
    def from_dict(cls, d: JsonDict) -> "DatabaseUnmounted":
        return cls(
            database=d.get("database", ""),
            unmounted=bool(d.get("unmounted", False)),
            lease_released=bool(d.get("lease_released", False)),
            raw=dict(d),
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

    @classmethod
    def from_dict(cls, d: JsonDict) -> "MutationOutcome":
        dd = d.get("draft_deleted")
        return cls(
            tx=d.get("tx"),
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
            raw=dict(d),
        )

    def node(self, uri: str) -> int:
        """The node ID assigned to ``uri``; ``KeyError`` when absent."""
        return _assigned(self.assigned, "nodes", uri)

    def version(self, ref: RefLike) -> ItemHandle:
        """The version written for local ref ``ref``, with its ``state_hash``;
        ``KeyError`` when absent."""
        vid = _assigned(self.assigned, "versions", _ref(ref))
        return ItemHandle("version", vid, self.state_hashes.versions.get(vid))

    def edge(self, ref: RefLike) -> ItemHandle:
        """The edge written for local ref ``ref``, with its ``state_hash``;
        ``KeyError`` when absent."""
        eid = _assigned(self.assigned, "edges", _ref(ref))
        return ItemHandle("edge", eid, self.state_hashes.edges.get(eid))

    def mention(self, ref: RefLike) -> int:
        """The mention ID assigned to ``ref``; ``KeyError`` when absent."""
        return _assigned(self.assigned, "mentions", _ref(ref))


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
            raw=dict(d),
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
            raw=dict(d),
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

    @classmethod
    def from_dict(cls, d: JsonDict) -> "DraftPreview":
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
            raw=dict(d),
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

    @classmethod
    def from_dict(cls, d: JsonDict) -> "SyncOutcome":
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
            raw=dict(d),
        )

    def node(self, uri: str) -> int:
        """The node ID assigned to ``uri``; ``KeyError`` when absent."""
        return _assigned(self.assigned, "nodes", uri)

    def version(self, uri: str, variant: str = "") -> ItemHandle:
        """The version synced for item ``(uri, variant)``, with its
        ``state_hash``; ``KeyError`` when absent."""
        vid = _assigned(self.assigned, "versions", f"{uri}#{variant}")
        return ItemHandle("version", vid, self._hash("version", vid))

    def _hash(self, target_type: str, target_id: int) -> Optional[str]:
        for e in self.state_hashes:
            if e.target_type == target_type and e.target_id == target_id:
                return e.state_hash
        return None
