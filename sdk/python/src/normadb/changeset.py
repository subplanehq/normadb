"""``ChangeSet``: the pure write builder behind ``mutate``, drafts and batches.

A ChangeSet holds the rows of one write in their wire form and never does
I/O. Every ``add`` method checks its row before keeping it, so a refused row
leaves the set unchanged:

* K4: every span into a version of this set lies within its UTF-8 text and
  starts and ends on character boundaries;
* K13: a ``correction`` note is a non-empty string;
* K14: an edge's ``end_asserted_at`` needs a finite ``valid_to`` and is not
  before its ``asserted_at``;
* K15: a void version has empty text and no evidence or passages.

Versions, edges and mentions get local refs (``~v1``, ``~e1``, ``~m1``...
unless the caller names one; ``~`` is reserved for generated refs) and are
returned as :class:`~normadb.LocalRef` values that later rows, and the write
outcome, accept.
"""

from __future__ import annotations

import copy
from dataclasses import dataclass, field
from typing import Any, Mapping, Optional, Sequence, Union

from ._values import UNSET, LocalRef, day, day_or_none, item_ref, str_list, target_id, target_ref, uint
from .errors import invalid, violation
from .vectors import Vector, encode_vector

__all__ = ["ChangeSet", "PassageSpec", "SourceLike", "patch_set", "check_correction"]

SourceLike = Union[str, Mapping[str, Any]]
SpanLike = Union[Mapping[str, Any], tuple[Any, int, int]]

TABLES = (
    "nodes",
    "versions",
    "passages",
    "vectors",
    "edges",
    "mentions",
    "state_changes",
    "reviews",
    "resolutions",
    "redirects",
    "erasures",
)
_PREFIX = {"versions": "~v", "edges": "~e", "mentions": "~m"}
_ERASE_TYPES = ("version", "edge", "mention", "node", "node_attrs")


@dataclass(frozen=True)
class PassageSpec:
    """A passage of a version: its exact UTF-8 span, optional ``seq`` (the
    position by default) and vectors by space."""

    byte_start: int
    byte_len: int
    vectors: Optional[Mapping[str, Vector]] = None
    seq: Optional[int] = None


@dataclass
class _Refs:
    """Local ref numbering, shared by the change sets of one batch."""

    used: dict[str, set[str]] = field(default_factory=lambda: {t: set() for t in _PREFIX})
    next: dict[str, int] = field(default_factory=lambda: {t: 0 for t in _PREFIX})

    def take(self, table: str, ref: Optional[str], param: str) -> str:
        """The ref a new row of ``table`` gets; nothing is claimed yet."""
        if ref is None:
            n = self.next[table] + 1
            while f"{_PREFIX[table]}{n}" in self.used[table]:
                n += 1
            return f"{_PREFIX[table]}{n}"
        if not isinstance(ref, str) or not ref:
            raise invalid(f"{param} must be a non-empty string, got {ref!r}", param="ref")
        if ref.startswith("~"):
            raise invalid(f"{param}: refs starting with '~' are reserved for generated refs, got {ref!r}",
                          param="ref")
        if ref in self.used[table]:
            raise invalid(f"{param}: ref {ref!r} is already used", param="ref")
        return ref

    def claim(self, table: str, ref: str) -> None:
        """Marks ``ref`` used once its row is kept."""
        self.used[table].add(ref)
        tail = ref[len(_PREFIX[table]):]
        if ref.startswith(_PREFIX[table]) and tail.isdigit() and int(tail) == self.next[table] + 1:
            self.next[table] += 1


def check_correction(correction: Optional[str], param: str, set_: Optional[Mapping[str, Any]] = None) -> None:
    """K13: a correction note, when given, is a non-empty string, and a patch
    moving ``valid_to`` to a date needs one (closing an open edge with
    ``valid_to`` and ``end_asserted_at`` together is exempt)."""
    hint = "explain why the dates change, e.g. correction='Amended by 2025 session law'"
    if correction is not None and (not isinstance(correction, str) or not correction.strip()):
        raise violation("K13", f"{param} must be a non-empty note, got {correction!r}", param=param, hint=hint)
    if correction is None and set_ is not None and set_.get("valid_to") is not None \
            and set_.get("end_asserted_at") is None:
        raise violation("K13", "changing valid_to to a date requires a non-empty correction note", param=param,
                        hint=hint)


def _acl(v: Optional[Mapping[str, Any]], param: str) -> Optional[dict[str, Any]]:
    if v is None:
        return None
    if not isinstance(v, Mapping) or set(v) - {"allow", "deny"}:
        raise invalid(f"{param} must be {{allow: [...], deny: [...]}}, got {v!r}", param=param)
    return {k: str_list(x, f"{param}.{k}") for k, x in v.items()}


def patch_set(
    param: str,
    *,
    valid_from: Any = UNSET,
    valid_to: Any = UNSET,
    asserted_at: Any = UNSET,
    end_asserted_at: Any = UNSET,
    lifecycle: Optional[str] = None,
    tier: Optional[str] = None,
    acl: Optional[Mapping[str, Any]] = None,
    flags_set: Optional[Sequence[str]] = None,
    flags_clear: Optional[Sequence[str]] = None,
) -> dict[str, Any]:
    """The ``set`` of a state change; ``UNSET`` keeps a field, ``None`` sends
    ``null`` (an open end, or an unknown assertion day)."""
    s: dict[str, Any] = {}
    for key, v in (
        ("valid_from", valid_from),
        ("valid_to", valid_to),
        ("asserted_at", asserted_at),
        ("end_asserted_at", end_asserted_at),
    ):
        if v is not UNSET:
            s[key] = day_or_none(v, f"{param}.{key}")
    if lifecycle is not None:
        s["lifecycle"] = lifecycle
    if tier is not None:
        s["tier"] = tier
    a = _acl(acl, f"{param}.acl")
    if a is not None:
        s["acl"] = a
    if flags_set:
        s["flags_set"] = str_list(flags_set, f"{param}.flags_set")
    if flags_clear:
        s["flags_clear"] = str_list(flags_clear, f"{param}.flags_clear")
    if not s:
        raise invalid(f"{param}: set at least one field", param=param)
    end, start = s.get("end_asserted_at"), s.get("asserted_at")
    if end is not None and start is not None and end < start:
        raise violation("K14", f"{param}: end_asserted_at {end} is before asserted_at {start}",
                        param=f"{param}.end_asserted_at")
    return s


def _state(
    param: str,
    *,
    tier: str,
    valid_from: Any,
    valid_to: Any,
    asserted_at: Any,
    end_asserted_at: Any = None,
    lifecycle: Optional[str],
    flags: Optional[Sequence[str]],
    acl: Optional[Mapping[str, Any]],
) -> dict[str, Any]:
    if not isinstance(tier, str) or not tier:
        raise invalid(f"{param}.tier is required (e.g. 'machine')", param=f"{param}.tier")
    s: dict[str, Any] = {"tier": tier}
    for key, v in (
        ("valid_from", valid_from),
        ("valid_to", valid_to),
        ("asserted_at", asserted_at),
        ("end_asserted_at", end_asserted_at),
    ):
        if v is not None:
            s[key] = day(v, f"{param}.{key}")
    if lifecycle is not None:
        s["lifecycle"] = lifecycle
    if flags:
        s["flags"] = str_list(flags, f"{param}.flags")
    a = _acl(acl, f"{param}.acl")
    if a is not None:
        s["acl"] = a
    end = s.get("end_asserted_at")
    if end is not None:
        if "valid_to" not in s:
            raise violation("K14", f"{param}: end_asserted_at needs a finite valid_to",
                            param=f"{param}.end_asserted_at")
        if "asserted_at" in s and end < s["asserted_at"]:
            raise violation("K14", f"{param}: end_asserted_at {end} is before asserted_at {s['asserted_at']}",
                            param=f"{param}.end_asserted_at")
    return s


def _boundary(data: bytes, pos: int) -> bool:
    return pos == len(data) or (data[pos] & 0xC0) != 0x80


def _strs(v: Optional[Mapping[str, str]], param: str) -> Optional[dict[str, str]]:
    if not v:
        return None
    if not all(isinstance(k, str) and isinstance(x, str) for k, x in v.items()):
        raise invalid(f"{param} maps strings to strings, got {v!r}", param=param)
    return dict(v)


def _vectors(v: Optional[Mapping[str, Vector]], param: str) -> Optional[dict[str, str]]:
    if not v:
        return None
    if not isinstance(v, Mapping) or not all(isinstance(k, str) and k for k in v):
        raise invalid(f"{param} maps space names to vectors, got {v!r}", param=param)
    return {space: encode_vector(vec, f"{param}[{space!r}]") for space, vec in v.items()}


class ChangeSet:
    """A pure, locally validated write. See the module docstring.

    ``producer`` (and ``producer_version``) fill the ``source`` of every
    version, edge and mention given as a URI string, and are sent as the
    write's producer.
    """

    def __init__(self, *, producer: Optional[str] = None, producer_version: Optional[str] = None,
                 _refs: Optional[_Refs] = None) -> None:
        self.producer = producer
        self.producer_version = producer_version
        self._rows: dict[str, list[dict[str, Any]]] = {t: [] for t in TABLES}
        self._refs = _refs if _refs is not None else _Refs()
        self._texts: dict[str, bytes] = {}
        self._voids: set[str] = set()

    def __repr__(self) -> str:
        counts = ", ".join(f"{t}={len(r)}" for t, r in self._rows.items() if r)
        return f"ChangeSet({counts})"

    def __len__(self) -> int:
        return sum(len(r) for r in self._rows.values())

    def rows(self, table: str) -> list[dict[str, Any]]:
        """A copy of the rows of ``table``, in their wire form."""
        return copy.deepcopy(self._rows[table])

    def _source(self, source: SourceLike, param: str) -> dict[str, Any]:
        s: dict[str, Any] = {"uri": source} if isinstance(source, str) else dict(source)
        if self.producer is not None:
            s.setdefault("producer", self.producer)
        if self.producer_version is not None:
            s.setdefault("producer_version", self.producer_version)
        if not s.get("uri") or not s.get("producer"):
            raise invalid(f"{param} needs a uri and a producer; pass ChangeSet(producer=...)", param=param)
        return s

    def _span(self, version: Any, start: Any, length: Any, param: str) -> None:
        uint(start, f"{param}.byte_start")
        uint(length, f"{param}.byte_len")
        ref = version.get("ref") if isinstance(version, Mapping) else None
        data = self._texts.get(ref) if isinstance(ref, str) else None
        if data is None:
            return
        end = start + length
        if end > len(data):
            raise violation("K4", f"{param}: bytes {start}..{end} exceed the {len(data)}-byte text of {ref!r}",
                            param=param)
        if not _boundary(data, start) or not _boundary(data, end):
            raise violation("K4", f"{param}: bytes {start}..{end} split a UTF-8 character of {ref!r}", param=param)

    def _input_span(self, span: SpanLike, param: str) -> dict[str, Any]:
        parts: tuple[Any, Any, Any]
        if isinstance(span, tuple) and len(span) == 3:
            parts = (span[0], span[1], span[2])
        elif isinstance(span, Mapping):
            parts = (span.get("version"), span.get("byte_start"), span.get("byte_len"))
        else:
            raise invalid(f"{param} must be (version, byte_start, byte_len), got {span!r}", param=param)
        version, start, length = parts
        out = {"version": item_ref(version, f"{param}.version"), "byte_start": start, "byte_len": length}
        self._span(out["version"], start, length, param)
        return out

    def _add(self, table: str, row: dict[str, Any]) -> None:
        self._rows[table].append(row)

    def node(self, uri: str, *, kind: str, scope: Optional[str] = None,
             attrs: Optional[Mapping[str, str]] = None, aliases: Optional[Sequence[str]] = None) -> str:
        """Adds (or re-asserts) node ``uri``; returns the URI."""
        param = f"nodes[{len(self._rows['nodes'])}]"
        if not isinstance(uri, str) or not uri or not isinstance(kind, str) or not kind:
            raise invalid(f"{param} needs a uri and a kind", param=param)
        row: dict[str, Any] = {"uri": uri, "kind": kind}
        if scope is not None:
            row["scope"] = scope
        a = _strs(attrs, f"{param}.attrs")
        if a:
            row["attrs"] = a
        if aliases:
            row["aliases"] = str_list(aliases, f"{param}.aliases")
        self._add("nodes", row)
        return uri

    def version(
        self,
        node: str,
        *,
        tier: str,
        source: SourceLike,
        text: str = "",
        variant: Optional[str] = None,
        title: Optional[str] = None,
        valid_from: Any = None,
        valid_to: Any = None,
        asserted_at: Any = None,
        lifecycle: Optional[str] = None,
        flags: Optional[Sequence[str]] = None,
        acl: Optional[Mapping[str, Any]] = None,
        attrs: Optional[Mapping[str, str]] = None,
        evidence: Optional[Sequence[SpanLike]] = None,
        passages: Optional[Sequence[Union[PassageSpec, Mapping[str, Any]]]] = None,
        void: bool = False,
        ref: Optional[str] = None,
    ) -> LocalRef:
        """Adds a version of ``node``; returns its :class:`~normadb.LocalRef`.

        ``passages`` are exact spans of ``text`` (see
        :func:`~normadb.chunk_paragraphs`). ``void=True`` records a repeal,
        annulment or suspension over the valid interval (K15: empty text, no
        evidence, no passages).
        """
        param = f"versions[{len(self._rows['versions'])}]"
        if not isinstance(text, str):
            raise invalid(f"{param}.text must be a str", param=f"{param}.text")
        try:
            data = text.encode("utf-8")
        except UnicodeEncodeError as e:
            raise invalid(f"{param}.text is not encodable as UTF-8: {e}", param=f"{param}.text") from e
        if not isinstance(void, bool):
            raise invalid(f"{param}.void must be a bool, got {void!r}", param=f"{param}.void")
        if void and (text or evidence or passages):
            raise violation("K15", f"{param}: a void version has empty text, no evidence and no passages",
                            param=param)
        r = self._refs.take("versions", ref, f"{param}.ref")
        row: dict[str, Any] = {"ref": r, "node": node}
        if variant is not None:
            row["variant"] = variant
        if title is not None:
            row["title"] = title
        row["text"] = text
        if void:
            row["void"] = True
        a = _strs(attrs, f"{param}.attrs")
        if a:
            row["attrs"] = a
        row["source"] = self._source(source, f"{param}.source")
        row["state"] = _state(param + ".state", tier=tier, valid_from=valid_from, valid_to=valid_to,
                              asserted_at=asserted_at, lifecycle=lifecycle, flags=flags, acl=acl)
        self._texts[r] = data
        try:
            if evidence:
                row["evidence"] = [self._input_span(e, f"{param}.evidence[{i}]") for i, e in enumerate(evidence)]
            if passages:
                row["passages"] = [self._passage(p, i, r, f"{param}.passages[{i}]") for i, p in enumerate(passages)]
        except BaseException:
            del self._texts[r]
            raise
        self._refs.claim("versions", r)
        if void:
            self._voids.add(r)
        self._add("versions", row)
        return LocalRef("version", r)

    def _passage(self, p: Union[PassageSpec, Mapping[str, Any]], i: int, ref: str, param: str) -> dict[str, Any]:
        if isinstance(p, Mapping):
            p = PassageSpec(p.get("byte_start", -1), p.get("byte_len", -1), p.get("vectors"), p.get("seq"))
        self._span({"ref": ref}, p.byte_start, p.byte_len, param)
        row: dict[str, Any] = {"seq": uint(i if p.seq is None else p.seq, f"{param}.seq"),
                               "byte_start": p.byte_start, "byte_len": p.byte_len}
        vec = _vectors(p.vectors, f"{param}.vectors")
        if vec:
            row["vectors"] = vec
        return row

    def passage(self, version: Union[LocalRef, int], *, seq: int, byte_start: int, byte_len: int,
                vectors: Optional[Mapping[str, Vector]] = None) -> None:
        """Adds a passage to a version of this set or an existing version."""
        param = f"passages[{len(self._rows['passages'])}]"
        v = item_ref(version, f"{param}.version")
        if v.get("ref") in self._voids:
            raise violation("K15", f"{param}: version {v['ref']!r} is void and takes no passages", param=param)
        self._span(v, byte_start, byte_len, param)
        row: dict[str, Any] = {"version": v, "seq": uint(seq, f"{param}.seq"),
                               "byte_start": byte_start, "byte_len": byte_len}
        vec = _vectors(vectors, f"{param}.vectors")
        if vec:
            row["vectors"] = vec
        self._add("passages", row)

    def vector(self, version: int, *, seq: int, space: str, vector: Vector) -> None:
        """Adds a vector in a new ``space`` to passage ``seq`` of an existing version."""
        param = f"vectors[{len(self._rows['vectors'])}]"
        if isinstance(version, bool) or not isinstance(version, int) or version <= 0:
            raise invalid(f"{param}.version must be an existing version ID", param=f"{param}.version")
        self._add("vectors", {"version": version, "seq": uint(seq, f"{param}.seq"), "space": space,
                              "vector": encode_vector(vector, f"{param}.vector")})

    def edge(
        self,
        kind: str,
        src: str,
        dst: Optional[str] = None,
        *,
        tier: str,
        source: SourceLike,
        dst_mention: Union[LocalRef, int, None] = None,
        severity: Optional[int] = None,
        evidence: Optional[SpanLike] = None,
        target_span: Optional[SpanLike] = None,
        attrs: Optional[Mapping[str, str]] = None,
        valid_from: Any = None,
        valid_to: Any = None,
        asserted_at: Any = None,
        end_asserted_at: Any = None,
        lifecycle: Optional[str] = None,
        flags: Optional[Sequence[str]] = None,
        acl: Optional[Mapping[str, Any]] = None,
        ref: Optional[str] = None,
    ) -> LocalRef:
        """Adds an edge from node ``src`` to node ``dst`` or to ``dst_mention``."""
        param = f"edges[{len(self._rows['edges'])}]"
        if (dst is None) == (dst_mention is None):
            raise invalid(f"{param}: give exactly one of dst and dst_mention", param=param)
        row: dict[str, Any] = {"kind": kind, "src": src}
        if dst is not None:
            row["dst"] = dst
        if dst_mention is not None:
            row["dst_mention"] = item_ref(dst_mention, f"{param}.dst_mention")
        if severity is not None:
            row["severity"] = uint(severity, f"{param}.severity", 255)
        if evidence is not None:
            row["evidence"] = self._input_span(evidence, f"{param}.evidence")
        if target_span is not None:
            row["target_span"] = self._input_span(target_span, f"{param}.target_span")
        a = _strs(attrs, f"{param}.attrs")
        if a:
            row["attrs"] = a
        row["source"] = self._source(source, f"{param}.source")
        row["state"] = _state(param + ".state", tier=tier, valid_from=valid_from, valid_to=valid_to,
                              asserted_at=asserted_at, end_asserted_at=end_asserted_at, lifecycle=lifecycle,
                              flags=flags, acl=acl)
        r = self._refs.take("edges", ref, f"{param}.ref")
        self._refs.claim("edges", r)
        self._add("edges", {"ref": r, **row})
        return LocalRef("edge", r)

    def mention(
        self,
        version: Union[LocalRef, int],
        *,
        byte_start: int,
        byte_len: int,
        surface: str,
        source: SourceLike,
        expected_kind: Optional[str] = None,
        resolution: Optional[Mapping[str, Any]] = None,
        ref: Optional[str] = None,
    ) -> LocalRef:
        """Adds a mention: a span of a version's text that refers to a node."""
        param = f"mentions[{len(self._rows['mentions'])}]"
        v = item_ref(version, f"{param}.version")
        self._span(v, byte_start, byte_len, param)
        row: dict[str, Any] = {"version": v, "byte_start": byte_start, "byte_len": byte_len, "surface": surface}
        if expected_kind is not None:
            row["expected_kind"] = expected_kind
        row["source"] = self._source(source, f"{param}.source")
        if resolution is not None:
            row["resolution"] = dict(resolution)
        r = self._refs.take("mentions", ref, f"{param}.ref")
        self._refs.claim("mentions", r)
        self._add("mentions", {"ref": r, **row})
        return LocalRef("mention", r)

    def state_change(
        self,
        target: Any,
        *,
        valid_from: Any = UNSET,
        valid_to: Any = UNSET,
        asserted_at: Any = UNSET,
        end_asserted_at: Any = UNSET,
        lifecycle: Optional[str] = None,
        tier: Optional[str] = None,
        acl: Optional[Mapping[str, Any]] = None,
        flags_set: Optional[Sequence[str]] = None,
        flags_clear: Optional[Sequence[str]] = None,
        correction: Optional[str] = None,
        state_note: Optional[str] = None,
        expect_tx: Optional[int] = None,
        expect_state_hash: Optional[str] = None,
    ) -> None:
        """Changes the state of an existing version or edge (``UNSET`` keeps a
        field; ``None`` sends ``null``). ``correction`` explains a date change
        of a dated item (K13)."""
        param = f"state_changes[{len(self._rows['state_changes'])}]"
        row: dict[str, Any] = {
            "target": target_id(target, f"{param}.target", ("version", "edge")),
            "set": patch_set(f"{param}.set", valid_from=valid_from, valid_to=valid_to, asserted_at=asserted_at,
                             end_asserted_at=end_asserted_at, lifecycle=lifecycle, tier=tier, acl=acl,
                             flags_set=flags_set, flags_clear=flags_clear),
        }
        check_correction(correction, f"{param}.correction", row["set"])
        for key, v in (("expect_tx", expect_tx), ("correction", correction), ("state_note", state_note),
                       ("expect_state_hash", expect_state_hash)):
            if v is not None:
                row[key] = v
        self._add("state_changes", row)

    def review(self, target: Any, *, verdict: str, tier: Optional[str] = None, note: Optional[str] = None) -> None:
        """Reviews an item; ``target`` may be a ref of this set."""
        param = f"reviews[{len(self._rows['reviews'])}]"
        if verdict not in ("approve", "reject"):
            raise invalid(f"{param}.verdict must be 'approve' or 'reject', got {verdict!r}", param=f"{param}.verdict")
        row: dict[str, Any] = {"target": target_ref(target, f"{param}.target"), "verdict": verdict}
        if tier is not None:
            row["tier"] = tier
        if note is not None:
            row["note"] = note
        self._add("reviews", row)

    def resolution(self, mention: int, *, node: Optional[str], confidence: Optional[int] = None,
                   lifecycle: Optional[str] = None) -> None:
        """Resolves existing mention ``mention`` to ``node`` (``None`` unresolves)."""
        param = f"resolutions[{len(self._rows['resolutions'])}]"
        row: dict[str, Any] = {"mention": uint(mention, f"{param}.mention", 2**64 - 1), "node": node}
        if confidence is not None:
            row["confidence"] = uint(confidence, f"{param}.confidence", 10_000)
        if lifecycle is not None:
            row["lifecycle"] = lifecycle
        self._add("resolutions", row)

    def redirect(self, node: str, *, to: Optional[str]) -> None:
        """Redirects node ``node`` to ``to`` (``None`` splits it again)."""
        self._add("redirects", {"node": node, "to": to})

    def erasure(self, target: Any, *, reason: str, immediate: bool = False) -> None:
        """Erases the content of an existing item (``node`` and ``node_attrs`` included)."""
        param = f"erasures[{len(self._rows['erasures'])}]"
        if not isinstance(reason, str) or not reason:
            raise invalid(f"{param}.reason is required", param=f"{param}.reason")
        row: dict[str, Any] = {"target": target_id(target, f"{param}.target", _ERASE_TYPES), "reason": reason}
        if immediate:
            row["immediate"] = True
        self._add("erasures", row)

    def to_mutate(self) -> dict[str, Any]:
        """The ``POST /mutate`` body (without idempotency members)."""
        if not len(self):
            raise invalid("the change set is empty")
        body: dict[str, Any] = {}
        if self.producer is not None:
            body["producer"] = self.producer
        if self.producer_version is not None:
            body["producer_version"] = self.producer_version
        for t, rows in self._rows.items():
            if rows:
                body[t] = copy.deepcopy(rows)
        return body

    def to_tables(self) -> dict[str, list[dict[str, Any]]]:
        """The batch input tables: inline passages become ``passages`` rows;
        batches take no ``expect_state_hash`` or ``state_note``."""
        out: dict[str, list[dict[str, Any]]] = {t: [] for t in TABLES}
        for t, rows in self._rows.items():
            for i, row in enumerate(rows):
                row = copy.deepcopy(row)
                if t == "versions":
                    for p in row.pop("passages", []):
                        out["passages"].append({"version": {"ref": row["ref"]}, **p})
                if t == "state_changes":
                    for key in ("expect_state_hash", "state_note"):
                        if key in row:
                            raise invalid(f"state_changes[{i}].{key} is not accepted by batches; use mutate",
                                          param=f"state_changes[{i}].{key}")
                out[t].append(row)
        return {t: rows for t, rows in out.items() if rows}

    def refs(self) -> dict[str, list[str]]:
        """The local refs defined by this set, per table."""
        return {t: [r["ref"] for r in self._rows[t]] for t in _PREFIX}
