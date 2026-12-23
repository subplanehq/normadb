"""The client: a thin layer over the HTTP API in docs/api.md."""

from __future__ import annotations

import copy
import json
import ssl
import threading
from collections.abc import Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from itertools import count
from typing import Any, Self, Unpack
from urllib.parse import quote

from ._http import Caller, RetryPolicy, Transport, encode_json
from .errors import ImportFailed, RequestFailed
from .records import Record, new_request_id
from .types import SearchRequest

Json = dict[str, Any]

IMPORT_BYTES = 8 * 1024 * 1024
IMPORT_LINES = 10_000


class Client:
    """A connection to NormaDB. Safe to share between threads.

    >>> db = Client("https://norma.example", key="...")
    >>> ns = db.namespace("acme")
    >>> ns.search(text="supplier contract", limit=5)

    ``timeout`` is for each attempt and must be longer than the longest query
    deadline in use (30 s at most).
    """

    def __init__(
        self,
        url: str,
        *,
        key: str | None = None,
        timeout: float = 40.0,
        retry: RetryPolicy | None = None,
        ssl_context: ssl.SSLContext | None = None,
    ) -> None:
        self._http = Transport(
            url, key=key, timeout=timeout, retry=retry or RetryPolicy(), ssl_context=ssl_context
        )
        self._caller: Caller | None = None

    def as_caller(
        self,
        *,
        user: str | None = None,
        groups: Iterable[str] | None = None,
        rights: Iterable[str] | None = None,
    ) -> Client:
        """The same connection, acting for one person.

        Always pass that person's complete group list. ``groups=[]`` means "in no
        group", and leaving it out sends no list, which a namespace with
        permissions refuses.
        """
        if isinstance(groups, str) or isinstance(rights, str):
            raise TypeError("groups and rights are lists, not a string")
        other = copy.copy(self)
        other._caller = Caller(
            user,
            None if groups is None else tuple(groups),
            None if rights is None else tuple(rights),
        )
        return other

    def namespace(self, name: str) -> Namespace:
        return Namespace(self, name)

    def namespaces(self) -> list[str]:
        return list(self.call("GET", "/v1/ns")["namespaces"])

    def create_namespace(
        self, name: str, *, permissions: bool, request_id: str | None = None, **settings: Any
    ) -> Namespace:
        """Create a namespace. ``permissions`` can't be changed later.

        ``settings`` are ``strict_bm25``, ``vector_spaces`` and ``ontology``.
        """
        rid = request_id or new_request_id()
        body = {"request_id": rid, "permissions": permissions, **settings}
        self.call("PUT", f"/v1/ns/{_segment(name)}", body=body, request_id=rid)
        return self.namespace(name)

    def me(self) -> Json:
        return dict(self.call("GET", "/v1/me"))

    def version(self) -> Json:
        return dict(self.call("GET", "/v1/version"))

    def close(self) -> None:
        """Close the calling thread's connection."""
        self._http.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def call(
        self,
        method: str,
        path: str,
        *,
        query: Mapping[str, Any] | None = None,
        body: Any = None,
        request_id: str | None = None,
    ) -> Any:
        """Call any endpoint, with the same retries as everything else."""
        r = self._http.request(
            method, path, query=query, body=None if body is None else encode_json(body),
            caller=self._caller, request_id=request_id,
        )
        return r.json() if r.body else None


@dataclass
class ImportReport:
    """What an import did. ``rejected`` has the line numbers of the whole input, from 1."""

    import_id: str
    parts: int = 0
    lines: int = 0
    seq: int | None = None
    rejected: list[Json] = field(default_factory=list)
    warnings: list[Json] = field(default_factory=list)


class Namespace:
    """One namespace. Keep the object: it remembers the newest commit it has seen.

    That number goes along with each write as ``base``. The engine uses it to
    refuse writes that would bring purged records back. If a write fails with
    ``base_too_old``, the data behind it is too old to trust: read it again, and
    only then send a new write.
    """

    def __init__(self, client: Client, name: str) -> None:
        self.client = client
        self.name = name
        self._path = f"/v1/ns/{_segment(name)}"
        self._seen: int | None = None
        self._lock = threading.Lock()

    @property
    def last_seq(self) -> int | None:
        """The newest commit seen. Pass it as ``min_seq`` to read your own writes."""
        return self._seen

    def refresh(self) -> int:
        """Look up the newest commit now, and use it as the ``base`` of later writes.

        Call this only when no data read before will be written back.
        """
        self._saw(self.info().get("seq"))
        assert self._seen is not None
        return self._seen

    def _saw(self, seq: Any) -> None:
        if isinstance(seq, int):
            with self._lock:
                self._seen = seq if self._seen is None else max(self._seen, seq)

    def _get(self, path: str, query: Mapping[str, Any] | None = None) -> Any:
        return self._note(self.client.call("GET", self._path + path, query=query))

    def _read(self, path: str, body: Mapping[str, Any]) -> Any:
        clean = {k: v for k, v in body.items() if v is not None}
        return self._note(self.client.call("POST", self._path + path, body=clean))

    def _change(
        self, method: str, path: str, body: Mapping[str, Any], request_id: str | None
    ) -> Any:
        rid = request_id or new_request_id()
        clean = {"request_id": rid, **{k: v for k, v in body.items() if v is not None}}
        return self._note(
            self.client.call(method, self._path + path, body=clean, request_id=rid)
        )

    def _delete(self, path: str, request_id: str | None) -> None:
        rid = request_id or new_request_id()
        self.client.call(
            "DELETE", self._path + path, query={"request_id": rid}, request_id=rid
        )

    def _note(self, answer: Any) -> Any:
        if isinstance(answer, dict):
            self._saw(answer.get("seq"))
            snapshot = answer.get("snapshot")
            if isinstance(snapshot, dict):
                self._saw(snapshot.get("seq"))
        return answer

    # -- reading ----------------------------------------------------------

    def info(self) -> Json:
        return dict(self._get(""))

    def search(self, **request: Unpack[SearchRequest]) -> Json:
        """Search. The fields are those of ``SearchRequest`` in docs/api.md, section 4."""
        return dict(self._read("/search", request))

    def get(self, ids: Sequence[str], **options: Any) -> list[Record | None]:
        """Records by ID, in the same order. None means missing or not visible.

        Each 1,000 IDs are one request, and later ones may see a newer commit. Pass
        ``snapshot`` if all must come from the same one.
        """
        if isinstance(ids, str):
            raise TypeError("ids is a list. Use get_one() for one record")
        found: list[Record | None] = []
        for start in range(0, len(ids), 1000):
            answer = self._read(
                "/records/get", {**options, "ids": list(ids[start : start + 1000])}
            )
            found.extend(answer["records"])
        return found

    def get_one(self, id: str, **options: Any) -> Record | None:
        return self.get([id], **options)[0]

    def neighbors(self, id: str, **options: Any) -> Json:
        return dict(self._read("/neighbors", {**options, "id": id}))

    def records(self, **options: Any) -> Iterator[Record]:
        """Every matching record, page by page, from one snapshot."""
        yield from self._pages("/records/list", "records", options)

    def count(self, **options: Any) -> Json:
        return dict(self._read("/count", options))

    def duplicates(self, **options: Any) -> Iterator[Json]:
        """Pairs of entities that may be the same."""
        yield from self._pages("/duplicates", "pairs", options)

    def _pages(self, path: str, name: str, options: Mapping[str, Any]) -> Iterator[Json]:
        body = dict(options)
        while True:
            answer = self._read(path, body)
            yield from answer[name]
            if answer.get("next_cursor") is None:
                return
            body["cursor"] = answer["next_cursor"]

    # -- writing ----------------------------------------------------------

    def write(
        self,
        operations: Iterable[Mapping[str, Any]],
        *,
        branch: str | None = None,
        mode: str | None = None,
        base: int | None = None,
        request_id: str | None = None,
    ) -> Json:
        """Apply up to 10,000 operations, all or none.

        If this raises with ``outcome_unknown``, calling it again with the error's
        ``request_id`` and the same arguments is safe.
        """
        return dict(self._change("POST", "/write", {
            "branch": branch, "mode": mode, "base": self._seen if base is None else base,
            "operations": list(operations),
        }, request_id))

    def put(self, records: Iterable[Record], **options: Any) -> Json:
        """Create the records, or replace them completely."""
        return self.write([{"op": "put", "record": r} for r in records], **options)

    def delete(self, ids: Iterable[str], **options: Any) -> Json:
        """Delete records and their relations. History keeps them. See also :meth:`purge`."""
        if isinstance(ids, str):
            raise TypeError("ids is a list")
        return self.write([{"op": "delete", "id": i} for i in ids], **options)

    def request_status(self, request_id: str) -> Json:
        return dict(self._get(f"/requests/{_segment(request_id)}"))

    # -- import and export ------------------------------------------------

    def import_records(
        self,
        records: Iterable[Mapping[str, Any]],
        *,
        branch: str | None = None,
        mode: str | None = None,
        on_error: str | None = None,
        import_id: str | None = None,
        resume_from: int = 0,
        max_lines: int = IMPORT_LINES,
    ) -> ImportReport:
        """Import records or operations of any number, in parts.

        Each part is applied completely or not at all, but the whole import isn't.
        Entities must come in the same part as the relations that need them, or in
        an earlier one. If a part fails, :class:`ImportFailed` says how to go on.
        """
        if not 1 <= max_lines <= IMPORT_LINES:
            raise ValueError(f"max_lines is 1 to {IMPORT_LINES}")
        report = ImportReport(import_id or new_request_id())
        first_line = 1
        parts = _parts(records, max_lines)
        for number in count():
            try:
                part = next(parts, None)
            except Exception as e:  # the input itself failed, after some parts were sent
                raise ImportFailed(report.import_id, number, e) from e
            if part is None:
                break
            lines, body = part
            if number >= resume_from:
                rid = f"{report.import_id}-{number:06d}"
                query = {
                    "request_id": rid, "branch": branch, "mode": mode,
                    "base": self._seen, "on_error": on_error,
                }
                try:
                    answer = self._note(self.client._http.request(
                        "POST", self._path + "/import", query=query, body=body,
                        content_type="application/x-ndjson", caller=self.client._caller,
                        request_id=rid,
                    ).json())
                except RequestFailed as e:
                    raise ImportFailed(report.import_id, number, e) from e
                report.parts += 1
                report.lines += lines
                if answer.get("seq") is not None:
                    report.seq = answer["seq"]
                report.warnings.extend(answer.get("warnings", ()))
                report.rejected.extend(
                    {**r, "line": r["line"] + first_line - 1} for r in answer.get("rejected", ())
                )
            first_line += lines
        return report

    @contextmanager
    def export(self, **options: Any) -> Iterator[Iterator[Record]]:
        """Read everything from one snapshot, however long it takes.

        >>> with ns.export(types=["Company"]) as records:
        ...     write_parquet(records, "companies.parquet")
        """
        started = self._read("/exports", options)
        path = f"/exports/{_segment(started['export'])}"
        try:
            yield self._export_pages(path, started["cursor"])
        finally:
            try:
                self.client.call("DELETE", self._path + path)
            except RequestFailed:
                pass  # it expires by itself, and this must not hide an earlier error

    def _export_pages(self, path: str, cursor: str | None) -> Iterator[Record]:
        while cursor is not None:
            r = self.client._http.request(
                "GET", self._path + path, query={"cursor": cursor}, caller=self.client._caller
            )
            # Not splitlines(): it also splits at characters that are legal in JSON strings.
            for line in r.body.split(b"\n"):
                if line.strip():
                    yield json.loads(line)
            cursor = r.headers.get("x-norma-next-cursor")

    # -- branches and merges ----------------------------------------------

    def branches(self) -> list[Json]:
        answer = self._get("/branches")
        return list(answer["branches"])

    def branch(self, name: str) -> Json:
        return dict(self._get(f"/branches/{_segment(name)}"))

    def create_branch(
        self, name: str, *, from_: Mapping[str, Any] | None = None, request_id: str | None = None
    ) -> Json:
        """Create a branch from ``main``, or from ``from_``, such as ``{"snapshot": "q3"}``."""
        return dict(self._change("POST", "/branches", {"name": name, "from": from_}, request_id))

    def delete_branch(self, name: str, *, request_id: str | None = None) -> None:
        self._delete(f"/branches/{_segment(name)}", request_id)

    def diff(self, branch: str, **options: Any) -> Json:
        """One page of changes between a branch and its parent."""
        return dict(self._read(f"/branches/{_segment(branch)}/diff", options))

    def check_merge(self, branch: str, **request: Any) -> Json:
        return dict(self._read(f"/branches/{_segment(branch)}/merge/check", request))

    def merge(
        self,
        branch: str,
        *,
        source_version: int,
        target_version: int,
        request_id: str | None = None,
        **options: Any,
    ) -> Json:
        """Merge exactly the two versions that were reviewed. This is the approval."""
        return dict(self._change("POST", f"/branches/{_segment(branch)}/merge", {
            **options, "source_version": source_version, "target_version": target_version,
        }, request_id))

    # -- retained snapshots -----------------------------------------------

    def snapshots(self) -> list[Json]:
        return list(self._get("/snapshots")["snapshots"])

    def create_snapshot(
        self,
        name: str,
        *,
        branch: str | None = None,
        expires_in_s: int | None = None,
        request_id: str | None = None,
    ) -> Json:
        return dict(self._change(
            "POST", "/snapshots",
            {"name": name, "branch": branch, "expires_in_s": expires_in_s}, request_id,
        ))

    def delete_snapshot(self, name: str, *, request_id: str | None = None) -> None:
        self._delete(f"/snapshots/{_segment(name)}", request_id)

    # -- permissions and purges -------------------------------------------

    def acls(self) -> Iterator[Json]:
        yield from self._get_pages("/acls", "acls")

    def acl(self, name: str) -> Json:
        return dict(self._get(f"/acls/{_segment(name)}"))

    def put_acl(
        self,
        name: str,
        *,
        allow: Sequence[str],
        deny: Sequence[str] = (),
        request_id: str | None = None,
    ) -> Json:
        if isinstance(allow, str) or isinstance(deny, str):
            raise TypeError("allow and deny are lists, not a string")
        return dict(self._change(
            "PUT", f"/acls/{_segment(name)}", {"allow": [*allow], "deny": [*deny]}, request_id
        ))

    def put_acls(self, acls: Iterable[Mapping[str, Any]], *, request_id: str | None = None) -> Json:
        return dict(self._change("POST", "/acls/batch", {"acls": [*acls]}, request_id))

    def restrictions(self) -> Iterator[str]:
        yield from self._get_pages("/restrictions", "ids")

    def restrict(
        self,
        *,
        add: Sequence[str] = (),
        remove: Sequence[str] = (),
        request_id: str | None = None,
    ) -> Json:
        """Hide records from everyone, on every branch and snapshot, without deleting them."""
        return dict(self._change(
            "POST", "/restrictions", {"add": [*add], "remove": [*remove]}, request_id
        ))

    def purge(
        self, ids: Sequence[str], *, reason: str | None = None, request_id: str | None = None
    ) -> Json:
        """Remove records for good, from every branch and snapshot. **This can't be undone.**"""
        if isinstance(ids, str):
            raise TypeError("ids is a list")
        return dict(self._change("POST", "/purges", {"ids": [*ids], "reason": reason}, request_id))

    def purges(self) -> list[Json]:
        return list(self._get("/purges")["purges"])

    def purge_status(self, purge_id: str) -> Json:
        return dict(self._get(f"/purges/{_segment(purge_id)}"))

    def _get_pages(self, path: str, name: str) -> Iterator[Any]:
        cursor = None
        while True:
            answer = self._get(path, {"cursor": cursor})
            yield from answer[name]
            cursor = answer.get("next_cursor")
            if cursor is None:
                return

    # -- ontology and operations ------------------------------------------

    def ontology(self, *, branch: str | None = None) -> Json:
        """The deployed ontology: ``version``, ``source`` and ``compiled``."""
        return dict(self._get("/ontology", {"branch": branch}))

    def check_ontology(self, source: str, *, branch: str | None = None) -> Json:
        return dict(self._read("/ontology/check", {"source": source, "branch": branch}))

    def put_ontology(
        self,
        source: str,
        *,
        base_version: int,
        branch: str | None = None,
        request_id: str | None = None,
    ) -> Json:
        return dict(self._change(
            "PUT", "/ontology",
            {"source": source, "base_version": base_version, "branch": branch}, request_id,
        ))

    def update_settings(self, *, request_id: str | None = None, **settings: Any) -> Json:
        return dict(self._change("PATCH", "", settings, request_id))

    def status(self) -> Json:
        return dict(self._get("/status"))

    def usage(self) -> Json:
        return dict(self._get("/usage"))


def _segment(name: str) -> str:
    if name in ("", ".", ".."):
        raise ValueError(f"not a name: {name!r}")
    return quote(name, safe="")


def _parts(
    records: Iterable[Mapping[str, Any]], max_lines: int
) -> Iterator[tuple[int, bytes]]:
    lines: list[bytes] = []
    size = 0
    for index, record in enumerate(records, 1):
        line = encode_json(record) + b"\n"
        if len(line) > IMPORT_BYTES:
            raise ValueError(f"record {index} is larger than {IMPORT_BYTES} bytes")
        if lines and (size + len(line) > IMPORT_BYTES or len(lines) == max_lines):
            yield len(lines), b"".join(lines)
            lines, size = [], 0
        lines.append(line)
        size += len(line)
    if lines:
        yield len(lines), b"".join(lines)
