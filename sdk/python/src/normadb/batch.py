"""``BatchSession``: large writes staged as input tables, then built or
committed asynchronously by the server.

Add rows with ChangeSets (``batch.changeset()`` shares the batch's ref
numbering and producer), or whole tables with ``upload_table``::

    with db.batch(producer="statute-extractor", producer_version="3.1") as batch:
        cs = batch.changeset()
        cs.node("/us/ny/lab/s201", kind="statute_section", scope="us/ny")
        v = cs.version("/us/ny/lab/s201", text=text, tier="machine", source="https://gazette.example/201",
                       passages=chunk_paragraphs(text))
        batch.add_changeset(cs)
    print(batch.result.tx, batch.result.version(v).id)

Leaving the block normally commits (unless the batch was already committed);
leaving it with an exception discards the batch, unless a commit of it failed
for a reason that is not its own (:attr:`BatchStatus.commit_failed`): the server
keeps that batch, and ``commit()`` tries again.
"""

from __future__ import annotations

import json
import time
from typing import Any, Optional, TypeVar

from ._http import Request, seg
from ._ops import Async, Op, Runtime, Sleep, Surface, Sync, arun, endpoint, fetch, run
from .changeset import TABLES, ChangeSet, _Refs
from .errors import NormaError, NormaTimeoutError, error_from_response, invalid
from .outcomes import BatchStatus

__all__ = ["BatchSession", "NDJSON", "PARQUET", "ARROW_STREAM"]

M = TypeVar("M")

NDJSON = "application/x-ndjson"
PARQUET = "application/vnd.apache.parquet"
ARROW_STREAM = "application/vnd.apache.arrow.stream"
MAX_UPLOAD_BYTES = 8 * 1024 * 1024

_ERROR_STATUS = {
    "invalid_request": 400,
    "unauthenticated": 401,
    "forbidden": 403,
    "not_found": 404,
    "conflict": 409,
    "replay_unavailable": 410,
    "not_committer": 421,
    "unavailable": 503,
    "corrupt": 500,
}


class BatchSession(Surface[M]):
    """A batch of database ``name``; create it with ``db.batch(...)``.

    Attributes:
        state: ``new``, ``open``, ``built``, ``committed``, ``rejected`` or
            ``discarded``.
        last_status: The last :class:`~normadb.BatchStatus` received.
        result: The final status once committed (``tx``, ``assigned``),
            else ``None``.
    """

    def __init__(
        self,
        rt: Runtime,
        mode: type[M],
        name: str,
        *,
        producer: str,
        producer_version: Optional[str] = None,
        note: Optional[str] = None,
        import_: bool = False,
        batch_id: Optional[str] = None,
        poll_timeout: float = 60.0,
    ) -> None:
        super().__init__(rt, mode)
        if not isinstance(producer, str) or not producer:
            raise invalid("a batch needs a producer", param="producer")
        self._name = name
        self.producer = producer
        self.producer_version = producer_version
        self.note = note
        self.import_mode = bool(import_)
        self.poll_timeout = poll_timeout
        self.poll_interval = 0.05
        self.batch_id = batch_id
        self.state = "open" if batch_id else "new"
        self.last_status: Optional[BatchStatus] = None
        self.result: Optional[BatchStatus] = None
        self._refs = _Refs()
        self._pending: dict[str, list[dict[str, Any]]] = {t: [] for t in TABLES}

    def __repr__(self) -> str:
        return f"BatchSession(batch_id={self.batch_id!r}, state={self.state!r})"

    def _path(self, *parts: Any) -> str:
        return "/db/" + seg(self._name) + "".join("/" + seg(p) for p in parts)

    def _mutable(self) -> None:
        if self.state not in ("new", "open"):
            raise invalid(f"batch {self.batch_id} is {self.state}; no more rows can be added")
        if self._commit_failed():
            raise invalid(f"a commit of batch {self.batch_id} failed; commit it again or discard it")

    def _commit_failed(self) -> bool:
        return self.last_status is not None and self.last_status.commit_failed

    @property
    def pending_rows(self) -> int:
        """Rows staged locally and not uploaded yet."""
        return sum(len(rows) for rows in self._pending.values())

    def changeset(self) -> ChangeSet:
        """A new ChangeSet with this batch's producer, numbering refs after
        every ref of the batch so far."""
        return ChangeSet(producer=self.producer, producer_version=self.producer_version, _refs=self._refs)

    def add_changeset(self, changeset: ChangeSet) -> None:
        """Stages the rows of ``changeset`` (no request; :meth:`flush` or
        :meth:`commit` uploads them). Refs must not repeat refs already in
        the batch."""
        self._mutable()
        tables = changeset.to_tables()
        if changeset._refs is not self._refs:
            for table, refs in changeset.refs().items():
                clash = sorted(set(refs) & self._refs.used[table])
                if clash:
                    raise invalid(f"{table}: refs {clash} are already used in this batch; build change sets "
                                  "with batch.changeset()", param=table)
            for table, refs in changeset.refs().items():
                for r in refs:
                    self._refs.claim(table, r)
        for table, rows in tables.items():
            self._pending[table].extend(rows)

    def _open(self) -> Op[str]:
        if self.batch_id is None:
            body: dict[str, Any] = {"producer": self.producer}
            if self.producer_version is not None:
                body["producer_version"] = self.producer_version
            if self.note is not None:
                body["note"] = self.note
            if self.import_mode:
                body["import"] = True
            resp = yield from fetch(Request("POST", self._path("batches"), json=body))
            bid = resp.body().get("batch_id")
            if not isinstance(bid, str) or not bid:
                raise NormaError(f"POST /batches returned no batch_id: {resp.data!r}")
            self.batch_id = bid
            self.state = "open"
        return self.batch_id

    def _upload(self, table: str, body: bytes, content_type: str) -> Op[None]:
        bid = yield from self._open()
        yield from fetch(Request("PUT", self._path("batches", bid, "records", table), body=body,
                                 content_type=content_type))
        return None

    def _flush(self) -> Op[None]:
        for table in TABLES:
            rows = self._pending[table]
            chunk: list[bytes] = []
            size = 0
            for row in rows:
                line = json.dumps(row, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")
                if chunk and size + len(line) + 1 > MAX_UPLOAD_BYTES:
                    yield from self._upload(table, b"\n".join(chunk) + b"\n", NDJSON)
                    chunk, size = [], 0
                chunk.append(line)
                size += len(line) + 1
            if chunk:
                yield from self._upload(table, b"\n".join(chunk) + b"\n", NDJSON)
            rows.clear()
        return None

    @endpoint
    def open(self) -> Op[str]:
        """``POST /batches`` unless the batch is open; returns its ID."""
        return (yield from self._open())

    @endpoint
    def flush(self) -> Op[None]:
        """Uploads every staged row as NDJSON, table by table."""
        self._mutable()
        return (yield from self._flush())

    @endpoint
    def upload_table(self, table: str, data: Any, *, content_type: Optional[str] = None) -> Op[None]:
        """Uploads a whole input table in one request: a ``pyarrow.Table``
        or ``RecordBatch`` (sent as Parquet, ``pip install 'normadb[arrow]'``)
        or encoded ``bytes`` with ``content_type`` NDJSON, Parquet or Arrow
        IPC stream. The server validates its rows."""
        if table not in TABLES:
            raise invalid(f"unknown input table {table!r}; expected one of {list(TABLES)}", param="table")
        self._mutable()
        if isinstance(data, (bytes, bytearray, memoryview)):
            if content_type not in (NDJSON, PARQUET, ARROW_STREAM):
                raise invalid(f"bytes need content_type {NDJSON!r}, {PARQUET!r} or {ARROW_STREAM!r}",
                              param="content_type")
            body, ct = bytes(data), content_type
        else:
            body, ct = _parquet(data), PARQUET
        yield from self._flush()
        return (yield from self._upload(table, body, ct))

    def _keep(self, resp_data: Any, tx: Optional[int]) -> BatchStatus:
        st = BatchStatus.from_dict(resp_data if isinstance(resp_data, dict) else {})
        if st.tx is None:
            st.tx = tx if st.state == "committed" else None
        self.last_status = st
        return st

    def _status(self) -> Op[BatchStatus]:
        bid = yield from self._open()
        resp = yield from fetch(Request("GET", self._path("batches", bid), retry="idempotent"))
        return self._keep(resp.data, resp.tx)

    def _poll(self, st: BatchStatus, until: tuple[str, ...]) -> Op[BatchStatus]:
        deadline = time.monotonic() + self.poll_timeout
        delay = self.poll_interval
        while st.state not in until and not st.done:
            if time.monotonic() >= deadline:
                raise NormaTimeoutError(f"batch {self.batch_id} still {st.state!r} after {self.poll_timeout}s; "
                                        "call status() or commit() again")
            yield Sleep(delay)
            delay = min(delay * 1.5, 1.0)
            st = yield from self._status()
        if st.state not in until:
            if st.state == "rejected":
                self.state = "rejected"
            err = st.error or {"code": "invariant_violation", "message": f"batch {st.batch_id} was rejected"}
            code = err.get("code") if isinstance(err.get("code"), str) else "invariant_violation"
            raise error_from_response(_ERROR_STATUS.get(str(code), 422), {"error": err}, tx=st.tx)
        return st

    @endpoint
    def status(self) -> Op[BatchStatus]:
        """``GET /batches/{id}``."""
        return (yield from self._status())

    @endpoint
    def build(self) -> Op[BatchStatus]:
        """Uploads staged rows and builds the batch without committing it, so
        ``db.with_overlay(batch)`` can read it."""
        if self.state not in ("new", "open", "built"):
            raise invalid(f"batch {self.batch_id} is {self.state}")
        yield from self._flush()
        bid = yield from self._open()
        resp = yield from fetch(Request("POST", self._path("batches", bid, "build"), json={}, retry="idempotent"))
        st = self._keep(resp.data, resp.tx)
        st = yield from self._poll(st if st.state else (yield from self._status()), ("open", "built", "committed"))
        self.state = "built"
        return st

    @endpoint
    def commit(self) -> Op[BatchStatus]:
        """Uploads staged rows, commits and waits until the batch is
        ``committed`` (returning :attr:`result`) or ``rejected`` (raising the
        typed error with every violation). Committing again returns the
        result again. A failure that is not the batch's own (such as
        ``unavailable``) raises its typed error too, and keeps the uploaded
        rows: call ``commit()`` again, or ``discard()``. Repeating a commit
        never writes the rows twice."""
        if self.state == "committed" and self.result is not None:
            return self.result
        if self.state in ("discarded", "rejected"):
            raise invalid(f"batch {self.batch_id} is {self.state}")
        if self.state in ("new", "open"):
            yield from self._flush()
        bid = yield from self._open()
        resp = yield from fetch(Request("POST", self._path("batches", bid, "commit"), json={}, retry="idempotent"))
        st = self._keep(resp.data, resp.tx)
        st = yield from self._poll(st if st.state else (yield from self._status()), ("committed",))
        self.state = "committed"
        self.result = st
        return st

    @endpoint
    def discard(self) -> Op[None]:
        """``DELETE /batches/{id}``: discards an uncommitted batch."""
        if self.batch_id is not None and self.state not in ("committed", "discarded"):
            yield from fetch(Request("DELETE", self._path("batches", self.batch_id)))
        for rows in self._pending.values():
            rows.clear()
        self.state = "discarded"
        return None

    def _exit(self, failing: bool) -> Op[None]:
        if failing:
            if self.state in ("new", "open", "built") and not self._commit_failed():
                try:
                    yield from BatchSession.discard.op(self)
                except NormaError:
                    pass
            return None
        if self.state in ("new", "open"):
            yield from BatchSession.commit.op(self)
        return None

    def __enter__(self: BatchSession[Sync]) -> BatchSession[Sync]:
        return self

    def __exit__(self: BatchSession[Sync], exc_type: Any, exc: Any, tb: Any) -> None:
        run(self._rt, self._exit(exc_type is not None))

    async def __aenter__(self: BatchSession[Async]) -> BatchSession[Async]:
        return self

    async def __aexit__(self: BatchSession[Async], exc_type: Any, exc: Any, tb: Any) -> None:
        await arun(self._rt, self._exit(exc_type is not None))


def _parquet(data: Any) -> bytes:
    try:
        import pyarrow as pa
        import pyarrow.parquet as pq
    except ImportError as e:
        raise ImportError("uploading a pyarrow.Table needs pyarrow: pip install 'normadb[arrow]'") from e
    if isinstance(data, pa.RecordBatch):
        data = pa.Table.from_batches([data])
    if not isinstance(data, pa.Table):
        raise invalid(f"upload_table takes a pyarrow.Table, a RecordBatch or bytes, got {type(data).__name__}",
                      param="data")
    sink = pa.BufferOutputStream()
    pq.write_table(data, sink)
    return bytes(sink.getvalue().to_pybytes())
