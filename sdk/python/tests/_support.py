"""Test support: a scriptable mock ``normad`` on 127.0.0.1.

Importing this module also puts ``sdk/python/src`` on ``sys.path`` so the
suite runs with plain ``python3 -m unittest discover -s sdk/python/tests``.
"""

from __future__ import annotations

import json
import os
import re
import sys
import threading
import unittest
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable, Optional
from urllib.parse import parse_qs, urlsplit

_SRC = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "src"))
if _SRC not in sys.path:
    sys.path.insert(0, _SRC)

TOKEN = "test-token"
BIG_ID = 2**53 + 12345


@dataclass
class Recorded:
    """One request received by the mock server."""

    method: str
    path: str
    query: dict[str, list[str]]
    headers: dict[str, str]
    body: bytes

    @property
    def json(self) -> Any:
        return json.loads(self.body.decode("utf-8"))

    @property
    def ndjson(self) -> list[Any]:
        return [json.loads(line) for line in self.body.decode("utf-8").splitlines() if line.strip()]


@dataclass
class Reply:
    """A scripted reply. ``body`` is JSON-encoded unless it is ``bytes``/``str``."""

    status: int = 200
    body: Any = None
    headers: dict[str, str] = field(default_factory=dict)
    tx: Optional[int] = 42


Handler = Callable[[Recorded, "re.Match[str]"], Any]


class MockServer:
    """A ThreadingHTTPServer with routes ``(METHOD, regex) -> handler``.

    A handler returns a :class:`Reply`, or any JSON value (sent with 200).
    Unmatched requests get a 404 ``not_found`` error body.
    """

    def __init__(self) -> None:
        self.requests: list[Recorded] = []
        self.routes: list[tuple[str, re.Pattern[str], Handler]] = []
        self._counter = 0
        self._lock = threading.Lock()
        server = self

        class _H(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *a: Any) -> None:
                pass

            def _handle(self) -> None:
                n = int(self.headers.get("Content-Length") or 0)
                body = self.rfile.read(n) if n else b""
                parts = urlsplit(self.path)
                rec = Recorded(
                    method=self.command,
                    path=parts.path,
                    query=parse_qs(parts.query),
                    headers={k.lower(): v for k, v in self.headers.items()},
                    body=body,
                )
                with server._lock:
                    server.requests.append(rec)
                    server._counter += 1
                    rid = f"req-{server._counter}"
                reply = server._dispatch(rec)
                if not isinstance(reply, Reply):
                    reply = Reply(body=reply)
                if isinstance(reply.body, bytes):
                    payload = reply.body
                elif isinstance(reply.body, str):
                    payload = reply.body.encode()
                elif reply.body is None:
                    payload = b""
                else:
                    payload = json.dumps(reply.body).encode()
                self.send_response(reply.status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                if reply.tx is not None:
                    self.send_header("x-normadb-tx", str(reply.tx))
                self.send_header("x-normadb-request-id", rid)
                for k, v in reply.headers.items():
                    self.send_header(k, v)
                self.end_headers()
                self.wfile.write(payload)

            do_GET = do_POST = do_PUT = do_PATCH = do_DELETE = _handle

        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), _H)
        self.httpd.daemon_threads = True
        self.thread = threading.Thread(target=self.httpd.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)

    @property
    def url(self) -> str:
        host, port = self.httpd.server_address[:2]
        return f"http://{host}:{port}"

    def start(self) -> "MockServer":
        self.thread.start()
        return self

    def stop(self) -> None:
        self.httpd.shutdown()
        self.httpd.server_close()

    def route(self, method: str, pattern: str, handler: Any) -> None:
        """Adds a route; ``handler`` is a callable or a constant reply."""
        fn = handler if callable(handler) else (lambda _r, _m, h=handler: h)
        self.routes.insert(0, (method, re.compile("^" + pattern + "$"), fn))

    def _dispatch(self, rec: Recorded) -> Any:
        for method, pat, fn in self.routes:
            m = pat.match(rec.path)
            if method == rec.method and m:
                try:
                    return fn(rec, m)
                except Exception as e:
                    return Reply(500, {"error": {"code": "corrupt", "message": f"mock handler error: {e!r}"}})
        return Reply(404, {"error": {"code": "not_found", "message": f"no route for {rec.method} {rec.path}"}})

    def find(self, method: str, path: str) -> list[Recorded]:
        return [r for r in self.requests if r.method == method and r.path == path]

    def calls(self) -> list[tuple[str, str]]:
        return [(r.method, r.path) for r in self.requests]


def context(tx: int = 42) -> dict[str, Any]:
    return {
        "db_id": "6f1c0000-0000-4000-8000-000000000000",
        "tx": tx,
        "manifest_sha256": "aa" * 32,
        "pack": {"id": "legal", "version": "1.0.0", "sha256": "bb" * 32},
        "as_of": "2024-03-01",
        "assertion_cutoff": None,
        "lifecycle": ["verified"],
        "min_tier": "reviewed",
        "labels_sha256": "cc" * 32,
        "overlay": None,
    }


def node(uri: str = "/us/ny/lab/s201", node_id: int = 8812) -> dict[str, Any]:
    return {"uri": uri, "node_id": node_id, "kind": "statute_section", "scope": "us/ny", "authority": 80, "redirected_from": []}


def version(version_id: int = BIG_ID) -> dict[str, Any]:
    return {
        "version_id": version_id,
        "variant": "en",
        "title": "§ 201",
        "valid_from": "2019-01-01",
        "valid_to": None,
        "asserted_at": "2018-11-20",
        "effective_from": "2019-01-01",
        "effective_to": None,
        "lifecycle": "verified",
        "tier": "counsel",
        "flags": [],
        "text_sha256": "dd" * 32,
        "source": {"uri": "https://gazette.example/201", "locator": "p. 14"},
    }


def evidence_pack(result_sha256: str = "ee" * 32, token: str = "dG9rZW4") -> dict[str, Any]:
    """The reference EvidencePack example, with a VersionId above 2^53."""
    return {
        "normadb": "0.1",
        "context": context(),
        "request_sha256": "ff" * 32,
        "replay": {"level": "exact", "token": token},
        "items": [
            {
                "rank": 1,
                "node": node(),
                "version": version(),
                "passages": [{"seq": 0, "span": {"byte_start": 0, "byte_len": 612}, "text": "An employer…", "truncated": False}],
                "scores": {
                    "final": 141812345,
                    "base": 141812345,
                    "rrf": 138312345,
                    "channels": {
                        "vector:default": {"rank": 1, "score": 9120},
                        "lexical": {"rank": 3, "score": 51234567890},
                    },
                },
                "verification_required": True,
                "reasons": ["negative_treatment"],
                "treatment": [
                    {
                        "edge_id": BIG_ID + 1,
                        "kind": "invalidates",
                        "category": 3,
                        "severity": 255,
                        "valid_from": "2023-06-30",
                        "valid_to": None,
                        "asserted_at": "2023-07-02",
                        "end_asserted_at": None,
                        "from": {"uri": "/us/ny/ca/2023/45", "kind": "judgment", "version_id": 300881},
                        "excerpt": {"span": {"version_id": 300881, "byte_start": 9040, "byte_len": 380}, "text": "…", "truncated": False},
                    }
                ],
                "closure": [{"rule": "definitions", "ref": "a1", "required": True, "via": [650012, 650990]}],
                "variants": [],
                "restricted_context_omitted": False,
                "future_member": "ignored",
            }
        ],
        "attached": [
            {
                "ref": "a1",
                "node": node("/us/ny/lab/s190", 8790),
                "version": version(220101),
                "excerpt": {"mode": "target_span", "span": {"version_id": 220101, "byte_start": 120, "byte_len": 240}, "text": "…", "truncated": False},
                "treatment": [],
                "verification_required": False,
                "reasons": [],
            }
        ],
        "omitted": {"items": [], "closure": [], "undated_versions": 0},
        "budget": {"max_bytes": 24000, "used_bytes": 1232},
        "result_sha256": result_sha256,
    }


class ThreadTransport:
    """An asynchronous transport running the blocking urllib transport in a
    worker thread, so the asynchronous client is tested without httpx."""

    def __init__(self) -> None:
        from normadb import UrllibTransport

        self._inner = UrllibTransport()

    async def request(self, method: str, url: str, *, headers: Any, body: Optional[bytes], timeout: Optional[float]) -> Any:
        import asyncio

        return await asyncio.to_thread(self._inner.request, method, url, headers=headers, body=body, timeout=timeout)


class ServerTestCase(unittest.TestCase):
    """Starts a fresh :class:`MockServer` per test and a client on it
    (``max_retries=0`` unless a test builds its own client)."""

    def setUp(self) -> None:
        from normadb import NormaClient

        self.server = MockServer().start()
        self.addCleanup(self.server.stop)
        self.client = NormaClient(self.server.url, token=TOKEN, timeout=5.0, max_retries=0)
        self.db = self.client.database("ny-law")

    def async_client(self, **kw: Any) -> Any:
        """An AsyncNormaClient on the mock server over :class:`ThreadTransport`."""
        from normadb import AsyncNormaClient

        kw.setdefault("max_retries", 0)
        return AsyncNormaClient(self.server.url, token=TOKEN, timeout=5.0, transport=ThreadTransport(), **kw)

    def last(self) -> Recorded:
        return self.server.requests[-1]
