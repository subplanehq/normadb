"""The retry and idempotency contract, against a scripted transport."""

from __future__ import annotations

import asyncio
import json
import unittest
from typing import Any, Optional
from unittest import mock

import _support

from normadb import (
    AsyncNormaClient,
    ChangeSet,
    ConflictError,
    InvalidRequestError,
    NormaClient,
    NormaConnectionError,
    NormaError,
    NormaTimeoutError,
    TransportResponse,
    UnavailableError,
)
from normadb._http import retry_delay, Request
from normadb.errors import error_from_response



def _err(status: int, code: str, rule: Optional[str] = None, headers: Optional[dict[str, str]] = None) -> TransportResponse:
    body: dict[str, Any] = {"code": code, "message": f"{code} happened"}
    if rule is not None:
        body["rule"] = rule
    return TransportResponse(status, headers or {}, json.dumps({"error": body}).encode())


def _busy(rule: Optional[str] = None) -> TransportResponse:
    """A 503 that clears with time: it carries ``Retry-After``."""
    return _err(503, "unavailable", rule, headers={"Retry-After": "1"})


def _ok(body: Any = None, tx: int = 7) -> TransportResponse:
    return TransportResponse(200, {"x-normadb-tx": str(tx), "x-normadb-request-id": "rid"},
                             json.dumps(body if body is not None else {"tx": tx}).encode())


class Scripted:
    """A transport that replays a script of responses (or exceptions)."""

    def __init__(self, *script: Any) -> None:
        self.script = list(script)
        self.calls: list[tuple[str, str, dict[str, str], Optional[bytes]]] = []

    def request(self, method: str, url: str, *, headers: Any, body: Optional[bytes], timeout: Optional[float]) -> TransportResponse:
        self.calls.append((method, url, dict(headers), body))
        step = self.script.pop(0)
        if isinstance(step, BaseException):
            raise step
        return step


class AsyncScripted(Scripted):
    async def request(self, method: str, url: str, *, headers: Any, body: Optional[bytes],
                      timeout: Optional[float]) -> TransportResponse:
        return Scripted.request(self, method, url, headers=headers, body=body, timeout=timeout)


def _changeset() -> ChangeSet:
    cs = ChangeSet(producer="p")
    cs.node("/a", kind="statute_section")
    return cs


class RetryTests(unittest.TestCase):
    def setUp(self) -> None:
        self.sleeps: list[float] = []
        patcher = mock.patch("normadb._http.time.sleep", side_effect=self.sleeps.append)
        patcher.start()
        self.addCleanup(patcher.stop)

    def client(self, t: Scripted, **kw: Any) -> NormaClient:
        return NormaClient("http://normad.test", token="t", transport=t, **kw)

    def test_reads_retry_on_every_retryable_outcome(self) -> None:
        for outcome in (NormaConnectionError("reset"), NormaTimeoutError("slow"), _err(429, "unavailable"),
                        _err(502, "unavailable"), _busy(), _err(504, "unavailable")):
            with self.subTest(outcome=outcome):
                t = Scripted(outcome, _ok({"tx": 9}))
                self.assertEqual(self.client(t).database("d").admin.head().tx, 9)
                self.assertEqual(len(t.calls), 2)

    def test_reads_never_retry_other_errors(self) -> None:
        for status, code in ((400, "invalid_request"), (401, "unauthenticated"), (403, "forbidden"),
                             (404, "not_found"), (409, "conflict"), (422, "invariant_violation"), (500, "corrupt")):
            with self.subTest(status=status):
                t = Scripted(_err(status, code), _ok())
                with self.assertRaises(Exception):
                    self.client(t).database("d").admin.head()
                self.assertEqual(len(t.calls), 1)

    def test_a_503_without_retry_after_is_never_retried(self) -> None:
        cases = {
            "read": lambda db: db.admin.head(),
            "keyed write": lambda db: db.mutate(_changeset()),
            "plain write": lambda db: db.retract_version(1),
        }
        for name, call in cases.items():
            for rule in (None, "wal_backpressure"):
                with self.subTest(call=name, rule=rule):
                    t = Scripted(_err(503, "unavailable", rule), _ok())
                    with self.assertRaises(UnavailableError) as cm:
                        call(self.client(t).database("d"))
                    self.assertIsNone(cm.exception.retry_after)
                    self.assertEqual(len(t.calls), 1)

    def test_health_probes_never_retry(self) -> None:
        for outcome in (_busy(), _err(429, "rate_limited", headers={"Retry-After": "1"}), NormaConnectionError("reset")):
            with self.subTest(outcome=outcome):
                t = Scripted(outcome, _ok())
                with self.assertRaises(NormaError):
                    self.client(t).health()
                self.assertEqual(len(t.calls), 1)

    def test_max_retries_bounds_attempts_and_zero_disables(self) -> None:
        t = Scripted(*[_busy()] * 4)
        with self.assertRaises(UnavailableError) as cm:
            self.client(t).database("d").admin.head()
        self.assertEqual(len(t.calls), 3)
        self.assertEqual(cm.exception.status, 503)
        t = Scripted(_busy(), _ok())
        with self.assertRaises(UnavailableError):
            self.client(t, max_retries=0).database("d").admin.head()
        self.assertEqual(len(t.calls), 1)

    def test_backoff_is_full_jitter_doubling_and_capped(self) -> None:
        req = Request("GET", "/x", retry="idempotent")
        err = error_from_response(502, {"error": {"code": "unavailable", "message": "m"}})
        with mock.patch("normadb._http.random.uniform", side_effect=lambda lo, hi: hi):
            delays = [retry_delay(req, err, n, 10) for n in range(7)]
        self.assertEqual(delays, [0.5, 1.0, 2.0, 4.0, 8.0, 8.0, 8.0])
        self.assertIsNone(retry_delay(req, err, 10, 10))

    def test_retry_after_overrides_backoff_and_is_capped(self) -> None:
        t = Scripted(_err(429, "unavailable", headers={"Retry-After": "3"}),
                     _err(503, "unavailable", headers={"Retry-After": "120"}), _ok())
        self.client(t).database("d").admin.head()
        self.assertEqual(self.sleeps, [3.0, 30.0])

    def test_plain_writes_retry_only_on_429_and_wal_backpressure(self) -> None:
        t = Scripted(_err(429, "unavailable"), _busy("wal_backpressure"), _ok({"tx": 5}))
        out = self.client(t).database("d").retract_version(1, note="n")
        self.assertEqual(out.tx, 5)
        self.assertEqual(len(t.calls), 3)
        for outcome in (_busy(), _err(503, "unavailable", rule="wal_backpressure"), _err(502, "unavailable"),
                        _err(504, "unavailable"), NormaConnectionError("reset"), NormaTimeoutError("slow")):
            with self.subTest(outcome=outcome):
                t = Scripted(outcome, _ok())
                with self.assertRaises(Exception):
                    self.client(t).database("d").retract_version(1)
                self.assertEqual(len(t.calls), 1)

    def test_writes_with_a_caller_key_retry_like_reads(self) -> None:
        t = Scripted(NormaConnectionError("reset"), _err(502, "unavailable"), _ok({"tx": 5}))
        self.client(t).database("d").retract_version(1, idempotency_key="job-1")
        self.assertEqual(len(t.calls), 3)
        self.assertEqual({c[2]["Idempotency-Key"] for c in t.calls}, {"job-1"})

    def test_mutate_generates_one_key_reused_across_retries(self) -> None:
        t = Scripted(NormaConnectionError("reset"), _busy(), _ok({"tx": 5}))
        self.client(t).database("d").mutate(_changeset())
        keys = [c[2]["Idempotency-Key"] for c in t.calls]
        self.assertEqual(len(keys), 3)
        self.assertEqual(len(set(keys)), 1)
        self.assertRegex(keys[0], r"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$")
        t2 = Scripted(_ok())
        self.client(t2).database("d").mutate(_changeset())
        self.assertNotEqual(t2.calls[0][2]["Idempotency-Key"], keys[0])

    def test_auto_keyed_calls(self) -> None:
        cases = {
            "sync": lambda db: db.sync([{"node": {"uri": "/a", "kind": "k"}, "versions": []}], mode="upsert"),
            "sync_bulk": lambda db: db.sync_bulk([], mode="upsert"),
            "submit": lambda db: db.drafts.submit("d1"),
            "resolve_mention": lambda db: db.resolve_mention(3, node_uri="/a"),
            "redirect_node": lambda db: db.redirect_node("/a", to_uri="/b"),
        }
        for name, call in cases.items():
            with self.subTest(call=name):
                t = Scripted(_err(504, "unavailable"), _ok())
                call(self.client(t).database("d"))
                self.assertEqual(len(t.calls), 2)
                self.assertEqual(t.calls[0][2]["Idempotency-Key"], t.calls[1][2]["Idempotency-Key"])

    def test_caller_key_is_sent_and_validated(self) -> None:
        t = Scripted(_ok())
        self.client(t).database("d").mutate(_changeset(), idempotency_key="import-2026-01")
        self.assertEqual(t.calls[0][2]["Idempotency-Key"], "import-2026-01")
        with self.assertRaises(InvalidRequestError) as cm:
            self.client(Scripted()).database("d").mutate(_changeset(), idempotency_key="bad\nkey")
        self.assertEqual(cm.exception.param, "idempotency_key")

    def test_conflict_is_never_retried(self) -> None:
        t = Scripted(_err(409, "conflict"), _ok())
        with self.assertRaises(ConflictError):
            self.client(t).database("d").update_version_state(1, lifecycle="verified", expect_state_hash="h",
                                                              idempotency_key="k")
        self.assertEqual(len(t.calls), 1)

    def test_error_fields_with_and_without_enrichment(self) -> None:
        body = {"error": {"code": "invariant_violation", "rule": "K13", "param": "state_changes[0].correction",
                          "hint": "pass a correction", "message": "needs a note", "details": [{"k": 1}]}}
        t = Scripted(TransportResponse(422, {"x-normadb-request-id": "r-1", "x-normadb-tx": "4"},
                                       json.dumps(body).encode()))
        with self.assertRaises(NormaError) as cm:
            self.client(t).database("d").mutate(_changeset())
        e = cm.exception
        self.assertEqual((e.status, e.code, e.rule, e.param, e.hint, e.request_id, e.tx),
                         (422, "invariant_violation", "K13", "state_changes[0].correction", "pass a correction",
                          "r-1", 4))
        t = Scripted(_err(400, "invalid_request"))
        with self.assertRaises(InvalidRequestError) as cm2:
            self.client(t).database("d").admin.head()
        self.assertEqual((cm2.exception.rule, cm2.exception.param, cm2.exception.hint), (None, None, None))


class AsyncRetryTests(unittest.TestCase):
    def test_async_client_shares_the_retry_core(self) -> None:
        sleeps: list[float] = []

        async def fake_sleep(s: float) -> None:
            sleeps.append(s)

        async def go() -> None:
            t = AsyncScripted(NormaConnectionError("reset"), _err(429, "unavailable", headers={"Retry-After": "2"}),
                              _ok({"tx": 5}))
            client = AsyncNormaClient("http://normad.test", transport=t)
            out = await client.database("d").mutate(_changeset())
            self.assertEqual(out.tx, 5)
            self.assertEqual(len({c[2]["Idempotency-Key"] for c in t.calls}), 1)
            self.assertEqual(len(t.calls), 3)
            self.assertEqual(sleeps[-1], 2.0)
            t2 = AsyncScripted(_busy(), _ok())
            with self.assertRaises(UnavailableError):
                await AsyncNormaClient("http://normad.test", transport=t2).database("d").retract_edge(4)
            self.assertEqual(len(t2.calls), 1)

        with mock.patch("normadb._http.asyncio.sleep", side_effect=fake_sleep):
            asyncio.run(go())


if __name__ == "__main__":
    unittest.main()
