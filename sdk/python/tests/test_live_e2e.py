"""Live end-to-end tests against the real ``normad`` binary.

Spawns ``target/debug/normad serve`` on a free localhost port with a static
token file and a temporary data directory, then drives the Legal and
Clinical reference packs through the public SDK surface: create, batch
ingest, reviews, hybrid queries with closure and negative treatment,
replay, lookup, text, traverse, changes, pins, overlays, compaction,
verification, rollback and erasure, through the blocking and the
asynchronous client.

The binary is located at ``$NORMAD_BIN`` or ``<repo>/target/debug/normad``.
The test is skipped only when that file does not exist (build it with
``cargo build -p normad``); whenever it exists, the test runs.
"""

from __future__ import annotations

import asyncio
import math
import os
import random
import shutil
import socket
import subprocess
import tempfile
import time
import unittest
import urllib.request
from pathlib import Path
from typing import Any, Optional

import _support
import normadb
from normadb import (
    AsyncNormaClient,
    AuditRecord,
    ChangeSet,
    ConflictError,
    ForbiddenError,
    InvariantViolationError,
    NormaClient,
    NormaError,
    NotFoundError,
    PassageSpec,
    UnauthenticatedError,
    chunk_paragraphs,
)

REPO = Path(__file__).resolve().parents[3]
NORMAD = Path(os.environ.get("NORMAD_BIN", REPO / "target" / "debug" / "normad"))
LEGAL_PACK = (REPO / "packs" / "legal.pack.toml").read_text(encoding="utf-8")
CLINICAL_PACK = (REPO / "packs" / "clinical.pack.toml").read_text(encoding="utf-8")

ALL_PERMS = ["read", "write", "review", "admin", "erase", "audit"]
TOKENS = {
    "admin": ("admin-token", "alice", ALL_PERMS),
    "bob": ("bob-token", "bob", ["read", "review"]),
    "carol": ("carol-token", "carol", ["read", "review"]),
    "reader": ("reader-token", "reader", ["read"]),
    "wanda": ("wanda-token", "wanda", ["read", "write"]),
    "walt": ("walt-token", "walt", ["read", "write"]),
    "rex": ("rex-token", "rex", ["read", "write", "review"]),
}

ANY_LIFE = ["proposed", "verified"]
AS_OF = "2024-03-01"


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def unit_vector(seed: int, dim: int) -> list[float]:
    """A deterministic L2-normalised vector."""
    rng = random.Random(seed)
    v = [rng.gauss(0.0, 1.0) for _ in range(dim)]
    n = math.sqrt(sum(x * x for x in v))
    return [x / n for x in v]


def blend(a: list[float], b: list[float], w: float) -> list[float]:
    """``normalise(a + w*b)``: a query vector close to ``a``."""
    v = [x + w * y for x, y in zip(a, b)]
    n = math.sqrt(sum(x * x for x in v))
    return [x / n for x in v]


def span(version: Any, start: int, length: int) -> dict[str, Any]:
    return {"version": version, "byte_start": start, "byte_len": length}


def whole(text: str, vector: Optional[list[float]] = None) -> list[PassageSpec]:
    """One passage covering ``text``, with ``vector`` in space ``default``."""
    return [PassageSpec(0, len(text.encode()), {"default": vector} if vector is not None else None)]


class NormadServer:
    """A ``normad serve`` child process in a temporary directory."""

    def __init__(self) -> None:
        self.dir = Path(tempfile.mkdtemp(prefix="normad-live-py-"))
        self.port = _free_port()
        self.url = f"http://127.0.0.1:{self.port}"
        lines = []
        for token, principal, perms in TOKENS.values():
            lines += [
                "[[tokens]]",
                f'token = "{token}"',
                f'principal = "{principal}"',
                'principal_class = "human"',
                'databases = ["*"]',
                "permissions = [" + ", ".join(f'"{p}"' for p in perms) + "]",
                "",
            ]
        self.auth_file = self.dir / "tokens.toml"
        self.auth_file.write_text("\n".join(lines), encoding="utf-8")
        self.log_path = self.dir / "normad.log"
        self._log = open(self.log_path, "wb")
        self.proc = subprocess.Popen(
            [
                str(NORMAD),
                "serve",
                "--listen",
                f"127.0.0.1:{self.port}",
                "--auth-file",
                str(self.auth_file),
                "--data-dir",
                str(self.dir / "data"),
            ],
            stdout=self._log,
            stderr=subprocess.STDOUT,
            env={**os.environ, "RUST_LOG": os.environ.get("RUST_LOG", "warn")},
        )
        self._wait_ready()

    def _wait_ready(self) -> None:
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                raise RuntimeError(f"normad exited with {self.proc.returncode}:\n{self.log()}")
            try:
                with urllib.request.urlopen(self.url + "/v1/healthz", timeout=1) as r:
                    if r.status == 200:
                        return
            except OSError:
                time.sleep(0.05)
        raise RuntimeError(f"normad did not become healthy:\n{self.log()}")

    def log(self) -> str:
        try:
            return self.log_path.read_text(encoding="utf-8", errors="replace")[-4000:]
        except OSError:
            return ""

    def client(self, who: str) -> NormaClient:
        return NormaClient(self.url, token=TOKENS[who][0], timeout=60)

    def async_client(self, who: str) -> AsyncNormaClient:
        return AsyncNormaClient(self.url, token=TOKENS[who][0], timeout=60, transport=_support.ThreadTransport())

    def stop(self) -> None:
        if self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
        self._log.close()
        shutil.rmtree(self.dir, ignore_errors=True)


@unittest.skipUnless(NORMAD.is_file(), f"normad binary not built at {NORMAD} (cargo build -p normad)")
class LiveNormadTests(unittest.TestCase):
    server: NormadServer

    @classmethod
    def setUpClass(cls) -> None:
        cls.server = NormadServer()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.server.stop()

    def _fail_with_log(self, e: BaseException) -> None:
        raise AssertionError(f"{e}\n--- normad log ---\n{self.server.log()}") from e

    def test_legal_pack_end_to_end(self) -> None:
        try:
            self._legal()
        except NormaError as e:
            self._fail_with_log(e)

    def _legal(self) -> None:
        admin = self.server.client("admin")
        reader_c = self.server.client("reader")
        self.assertEqual(admin.health()["status"], "ready")

        db = admin.create_database("law", LEGAL_PACK)
        self.assertEqual(db.created["name"], "law")
        self.assertEqual(db.created["pack"]["id"], "legal")
        self.assertEqual(db.created["tx"], 1)
        raw_head = db.with_raw_response.admin.head()
        head = raw_head.data
        self.assertGreaterEqual(head.tx, 1)
        self.assertEqual(head.pack["id"], "legal")
        self.assertEqual(raw_head.tx, head.tx)
        self.assertIsNotNone(raw_head.request_id)

        S1, S2, S3 = "/us/ny/lab/s201", "/us/ny/lab/s202", "/us/ny/lab/s203"
        TERM, J0, J1, H1 = "/terms/employee", "/j/2010-1", "/j/2020-7", "/h/2010-1-a"
        t_main = "An employee shall receive a written wage statement with every payment of wages."
        t_def = 'In this chapter, "employee" means any individual employed by an employer.'
        t_exc = "This section does not apply to domestic employees of a household."
        t_j0 = "Judgment of 2010 on wage statements for seasonal workers."
        t_h1 = "Wage statements may be delivered electronically to seasonal workers."
        t_j1 = "The court overrules the 2010 holding and invalidates section 201 in part."
        at = t_def.index('"employee"')
        dim = 1024
        vec_main = unit_vector(201, dim)

        def vec(i: int) -> list[float]:
            return unit_vector(1000 + i, dim)

        with db.batch(producer="alice", producer_version="3.1", note="seed") as b:
            cs = b.changeset()
            cs.node(S1, kind="statute_section", scope="us/ny", attrs={"instrument": "lab"})
            cs.node(S2, kind="statute_section", scope="us/ny", attrs={"instrument": "lab"})
            cs.node(S3, kind="statute_section", scope="us/ny", attrs={"instrument": "lab"})
            cs.node(TERM, kind="defined_term", scope="us/ny")
            cs.node(J0, kind="judgment", scope="us/ny", attrs={"decision_date": "2010-05-01"})
            cs.node(J1, kind="judgment", scope="us/ny", attrs={"decision_date": "2020-03-01"})
            cs.node(H1, kind="holding", scope="us/ny")
            common: dict[str, Any] = {"tier": "machine", "valid_from": "2000-01-01"}
            v_main = cs.version(S1, text=t_main, variant="en", ref="main", title="Wage statements",
                                source="https://example.org/ny/lab/201", passages=whole(t_main, vec_main), **common)
            v_def = cs.version(S2, text=t_def, variant="en", ref="def", source="https://example.org/ny/lab/202",
                               passages=whole(t_def, vec(1)), **common)
            v_exc = cs.version(S3, text=t_exc, variant="en", ref="exc", source="https://example.org/ny/lab/203",
                               passages=whole(t_exc, vec(2)), **common)
            v_j0 = cs.version(J0, text=t_j0, variant="en", ref="j0", source="https://example.org/j/2010-1",
                              tier="machine", valid_from="2010-05-01", passages=whole(t_j0, vec(3)))
            v_h1 = cs.version(H1, text=t_h1, variant="en", ref="h1", source="https://example.org/h/2010-1-a",
                              evidence=[span(v_j0, 0, 12)], tier="machine", valid_from="2010-05-01",
                              passages=whole(t_h1, vec(4)))
            v_j1 = cs.version(J1, text=t_j1, variant="en", ref="j1", source="https://example.org/j/2020-7",
                              tier="machine", valid_from="2020-03-01", passages=whole(t_j1, vec(5)))
            src = "https://example.org/edges"
            cs.edge("uses_term", S1, TERM, ref="uses", source=src, **common)
            cs.edge("defined_by", TERM, S2, ref="defby", source=src,
                    evidence=span(v_def, at, 10), target_span=span(v_def, at, 40), **common)
            cs.edge("exception_to", S3, S1, ref="exc_to", source=src, evidence=span(v_exc, 0, 12), **common)
            cs.edge("decided_in", H1, J0, ref="dec", source=src, evidence=span(v_h1, 0, 15),
                    tier="machine", valid_from="2010-05-01")
            cs.edge("overrules", J1, H1, ref="ovr", source=src, severity=255, evidence=span(v_j1, 0, 40),
                    tier="machine", valid_from="2020-03-01", asserted_at="2020-03-01")
            inv = cs.edge("invalidates", J1, S1, ref="inv", source=src, severity=200, evidence=span(v_j1, 0, 73),
                          tier="machine", valid_from="2020-03-01", asserted_at="2020-03-01")
            b.add_changeset(cs)
        res = b.result
        assert res is not None
        self.assertEqual(res.state, "committed", res.raw)
        tx_seed = res.tx
        assert tx_seed is not None and tx_seed > 1
        vid_main = res.version(v_main).id
        vid_def = res.version(v_def).id
        self.assertNotEqual(vid_main, vid_def)
        for r in ("uses", "defby", "exc_to", "dec", "ovr", "inv"):
            self.assertIsInstance(res.assigned["edges"][r], int)
        eid_uses, eid_defby = res.edge("uses").id, res.edge("defby").id
        eid_inv = res.edge(inv).id
        self.assertIsInstance(res.node(S1), int)

        main = ("version", vid_main)
        own = admin.database("law").review(main, verdict="approve")
        self.assertFalse(own.targets[0].verified)
        self.assertEqual(own.targets[0].remaining_approvals, 2, "a self-review is not counted")
        bob = self.server.client("bob").database("law")
        out = bob.review(main, verdict="approve", tier="reviewed", note="gazette")
        self.assertFalse(out.targets[0].verified)
        self.assertEqual(out.targets[0].remaining_approvals, 1)
        again = bob.review(main, verdict="approve")
        self.assertFalse(again.targets[0].verified)
        raw_out = self.server.client("carol").database("law").with_raw_response.review(
            main, verdict="approve", tier="reviewed"
        )
        out = raw_out.data
        self.assertTrue(out.targets[0].verified, out)
        self.assertEqual(raw_out.tx, out.tx)
        with self.assertRaises(ForbiddenError) as ctx:
            reader_c.database("law").review(main, verdict="approve")
        self.assertEqual(ctx.exception.status, 403)

        rdb = reader_c.database("law")
        qvec = blend(vec_main, unit_vector(7, dim), 0.2)
        raw_pack = rdb.with_raw_response.query("written wage statement", vector=qvec, as_of=AS_OF,
                                               lifecycle=ANY_LIFE, filter={"nodes": [S1]})
        pack = raw_pack.data
        self.assertEqual(pack.normadb, "0.1")
        self.assertEqual([i.node.uri for i in pack.items], [S1])
        item = pack.items[0]
        self.assertEqual(item.version.version_id, vid_main)
        self.assertEqual(item.version.lifecycle, "verified")
        self.assertEqual(sorted(item.scores.channels), ["lexical", "vector:default"])
        self.assertEqual(item.scores.channels["vector:default"].rank, 1)
        self.assertEqual(item.scores.channels["lexical"].rank, 1)
        rules = {c.rule: c for c in item.closure}
        self.assertIn("definitions", rules)
        self.assertIn("exceptions", rules)
        d = rules["definitions"]
        self.assertTrue(d.required)
        self.assertEqual(d.via, [eid_uses, eid_defby], "2-hop definitions closure")
        a_def = pack.attached_by_ref(d.ref or "")
        assert a_def is not None
        self.assertEqual(a_def.node.uri, S2)
        self.assertEqual(a_def.excerpt.mode, "target_span")
        self.assertEqual(a_def.excerpt.text, t_def.encode()[at:at + 40].decode())
        a_exc = pack.attached_by_ref(rules["exceptions"].ref or "")
        assert a_exc is not None
        self.assertEqual(a_exc.excerpt.mode, "full")
        self.assertEqual(a_exc.excerpt.text, t_exc)
        self.assertTrue(item.verification_required)
        self.assertIn("negative_treatment", item.reasons)
        self.assertEqual(len(item.treatment), 1)
        t = item.treatment[0]
        self.assertEqual((t.edge_id, t.kind, t.category, t.severity), (eid_inv, "invalidates", 3, 200))
        self.assertEqual(t.from_.uri, J1)
        self.assertLess(item.scores.final, item.scores.base)
        self.assertEqual(raw_pack.tx, pack.context.tx)
        self.assertIsNone(pack.explain)
        self.assertTrue(pack.has_warnings)
        self.assertTrue(pack.needs_verification)
        self.assertTrue(pack.contains(S1, vid_main))
        self.assertTrue(pack.contains(S2))
        self.assertFalse(pack.contains(S1, vid_def))
        context = pack.format_context()
        self.assertTrue(context.startswith(f"NormaDB evidence | tx {pack.context.tx} | as_of {AS_OF} "), context)
        self.assertIn(f"[1] {S1} | version {vid_main} | en |", context)
        self.assertIn(f"WARNING: 3 by {J1} (invalidates, 200)", context)
        self.assertIn("VERIFICATION REQUIRED: negative_treatment", context)
        self.assertIn(f"[A1] {pack.attached[0].node.uri} |", context)

        ex = rdb.query("written wage statement", vector=qvec, as_of=AS_OF, lifecycle=ANY_LIFE,
                       filter={"nodes": [S1]}, explain=True)
        assert ex.explain is not None
        self.assertNotIn("segments_total", ex.explain, "storage layout is for audit or admin callers")
        self.assertIn("candidates_per_channel", ex.explain)
        audited = db.query("written wage statement", vectors={"default": qvec}, as_of=AS_OF, lifecycle=ANY_LIFE,
                           filter={"nodes": [S1]}, explain=True)
        assert audited.explain is not None
        self.assertGreaterEqual(audited.explain["segments_total"], 1)
        self.assertEqual(ex.result_sha256, pack.result_sha256, "explain is outside result_sha256")

        early = rdb.query("written wage statement", as_of="2015-01-01", lifecycle=ANY_LIFE, filter={"nodes": [S1]})
        self.assertEqual(early.items[0].treatment, [])
        self.assertFalse(early.items[0].verification_required)

        hp = rdb.query("wage statements delivered electronically", as_of=AS_OF, lifecycle=ANY_LIFE,
                       filter={"nodes": [H1]})
        self.assertEqual(hp.items[0].node.uri, H1)
        self.assertTrue(hp.items[0].verification_required)
        self.assertEqual(hp.items[0].treatment[0].kind, "overrules")
        self.assertIn("source_judgment", [c.rule for c in hp.items[0].closure])

        record = pack.audit_record()
        restored = normadb.AuditRecord.from_json(record.to_json())
        replay = rdb.replay(restored)
        self.assertIs(replay.match, True)
        self.assertEqual(replay.pack.result_sha256, pack.result_sha256)
        self.assertEqual(replay.pack.request_sha256, pack.request_sha256)
        self.assertEqual(replay.pack.replay.level, "exact")
        self.assertNotIn("match", replay.pack.raw.get("items", [{}])[0])
        replay2 = db.replay(pack)
        self.assertIs(replay2.match, True)
        bad = rdb.replay(AuditRecord(record.request, record.token, "00" * 32))
        self.assertIs(bad.match, False)
        with self.assertRaises(ForbiddenError) as ctx:
            rdb.replay(record, labels=["group:secret"])
        self.assertEqual(ctx.exception.code, "forbidden")

        view = rdb.at(as_of=AS_OF, lifecycle=ANY_LIFE)
        self.assertFalse(hasattr(view, "mutate"))
        self.assertFalse(hasattr(view, "admin"))
        vp = view.query("written wage statement", filter={"nodes": [S1]})
        self.assertEqual(vp.request["as_of"], AS_OF)
        self.assertEqual(vp.context.lifecycle, ANY_LIFE)
        self.assertIs(rdb.replay(vp.audit_record()).match, True)
        snap = rdb.snapshot(as_of=AS_OF, lifecycle=ANY_LIFE)
        self.assertIsNotNone(snap.context.tx)
        sp = snap.query("written wage statement", filter={"nodes": [S1]})
        self.assertEqual(sp.context.tx, snap.context.tx)
        self.assertEqual(sp.request["tx"], snap.context.tx)
        self.assertIs(rdb.replay(sp.audit_record()).match, True)
        self.assertEqual(snap.get(S1).versions[0].version_id if snap.get(S1) else None, vid_main)
        self.assertIsNone(snap.get("/us/ny/lab/none"))
        early_view = snap.at(as_of="2015-01-01")
        self.assertEqual(early_view.context.tx, snap.context.tx)
        self.assertEqual(early_view.query("written wage statement", filter={"nodes": [S1]}).items[0].treatment, [])
        self.assertIsNone(snap.at(tx=None).query("written wage statement", filter={"nodes": [S1]}).request.get("tx"))

        lk = rdb.lookup([S1, "/us/ny/lab/none"], as_of=AS_OF, history=True, include_text=True, lifecycle=ANY_LIFE)
        assert lk.results[0] is not None
        self.assertIsNone(lk.results[1])
        self.assertEqual(lk.results[0].node.uri, S1)
        self.assertEqual(lk.results[0].versions[0].version_id, vid_main)
        self.assertEqual(lk.results[0].versions[0].text, t_main)
        tx_res = rdb.text(vid_main, span=(3, 8), as_of=AS_OF, lifecycle=ANY_LIFE)
        assert tx_res.spans[0] is not None
        self.assertEqual(tx_res.spans[0].text, "employee")
        tr = rdb.traverse(S1, direction="in", kinds=["exception_to", "invalidates"], as_of=AS_OF,
                          lifecycle=ANY_LIFE)
        self.assertEqual(sorted(e.kind for e in tr.entries), ["exception_to", "invalidates"])
        self.assertEqual({e.far.uri for e in tr.entries}, {S3, J1})
        tr_out = rdb.traverse(S1, direction="out", as_of=AS_OF, lifecycle=ANY_LIFE, limit=10)
        self.assertEqual([e.kind for e in tr_out.entries], ["uses_term"])

        edges = list(view.scan(target="edges", mode="in_force", limit=2))
        self.assertEqual(sorted(e.kind for e in edges if isinstance(e, normadb.ScanEdgeRow)),
                         sorted(["uses_term", "defined_by", "exception_to", "decided_in", "overrules", "invalidates"]))
        first_page = view.with_raw_response.scan(target="edges", limit=2)
        self.assertEqual(len(first_page.data.edges), 2)
        self.assertIsNotNone(first_page.data.next_cursor)
        rows = list(view.scan(limit=1))
        self.assertEqual(len(rows), 6)
        self.assertTrue(all(isinstance(r, normadb.ScanRow) for r in rows))

        first = rdb.with_raw_response.changes(from_tx=0, limit=1000)
        ch = first.data
        self.assertTrue(any(c.op == "add" and c.entity == "version" and c.id == vid_main for c in ch.changes))
        self.assertTrue(any(c.op == "review" for c in ch.changes))
        self.assertEqual(ch.next_from_tx, first.tx)
        self.assertEqual(ch.head_tx, first.tx)
        everything = list(rdb.changes(from_tx=0, limit=1000))
        self.assertEqual([(c.tx, c.seq) for c in everything], [(c.tx, c.seq) for c in ch.changes])
        paged_rows = list(rdb.changes(from_tx=0, limit=1))
        self.assertEqual([(c.tx, c.seq) for c in paged_rows], [(c.tx, c.seq) for c in everything])
        self.assertGreaterEqual(len(list(db.changes(from_tx=0, limit=1000))), len(everything))
        self.assertEqual(list(rdb.changes(from_tx=ch.next_from_tx)), [])
        upto = list(rdb.at(tx=tx_seed).changes(from_tx=0))
        self.assertTrue(upto and all(c.tx <= tx_seed for c in upto))

        storage = self.server.dir / "data" / "law"
        with db.pin(reason="monthly analytics", storage=str(storage)) as pinned:
            files = pinned.parquet_files("versions")
            self.assertTrue(files and all(f.endswith(".parquet") for f in files), files)
            self.assertTrue(all(Path(f).is_file() for f in files), files)
            self.assertIn("versions", pinned.tables())
            self.assertEqual(pinned.tx, pinned.pin.tx)
            pin_id = pinned.pin.pin_id
            self.assertIn(pin_id, [p.pin_id for p in db.admin.list_pins()])
        self.assertNotIn(pin_id, [p.pin_id for p in db.admin.list_pins()])
        pin = db.admin.create_pin("regulatory audit", tx=tx_seed, pin_id="audit-2026-q4")
        self.assertEqual((pin.pin_id, pin.tx), ("audit-2026-q4", tx_seed))
        self.assertEqual(pin.raw.get("created_by"), "alice")
        db.admin.delete_pin("audit-2026-q4")
        auto = db.admin.create_pin("head")
        self.assertTrue(auto.pin_id.startswith("sdk-"))
        db.admin.delete_pin(auto.pin_id)
        for call in (lambda: rdb.admin.manifest(tx_seed), lambda: rdb.admin.view(tx_seed),
                     lambda: rdb.admin.list_pins()):
            with self.assertRaises(ForbiddenError) as ctx:
                call()
            self.assertEqual(ctx.exception.status, 403)
        self.assertEqual(db.admin.manifest(tx_seed)["tx"], tx_seed)

        S4 = "/us/ny/lab/s204"
        t4 = "Holiday pay accrues monthly for seasonal workers."
        ob = db.batch(producer="overlay-test")
        with ob:
            ocs = ob.changeset()
            ocs.node(S4, kind="statute_section", scope="us/ny")
            ocs.version(S4, text=t4, variant="en", tier="machine", valid_from="2000-01-01",
                        source="https://example.org/ny/lab/204", passages=whole(t4, unit_vector(204, dim)))
            ob.add_changeset(ocs)
            st = ob.build()
            self.assertEqual(st.state, "open")
            self.assertTrue(st.raw["overlay_ready"])
            overlay = rdb.with_overlay(ob).at(as_of=AS_OF, lifecycle=ANY_LIFE)
            self.assertFalse(hasattr(overlay, "mutate"))
            op = overlay.query("holiday seasonal")
            self.assertEqual(op.replay.level, "overlay")
            self.assertEqual(op.context.overlay, ob.batch_id)
            self.assertEqual(op.items[0].node.uri, S4)
            with self.assertRaises(NormaError):
                rdb.replay(op.audit_record())
        self.assertEqual(ob.state, "built")
        ob.discard()
        self.assertEqual(ob.state, "discarded")

        st2 = db.admin.update_settings({"hidden_context": "flag", "compaction": {"fanout": 4}})
        self.assertEqual(st2["settings"]["hidden_context"], "flag")
        self.assertEqual(db.admin.settings()["hidden_context"], "flag")
        up = db.admin.update_pack(LEGAL_PACK.replace('version = "1.0.0"', 'version = "1.0.1"', 1))
        self.assertEqual(up["pack"]["version"], "1.0.1")
        with db.batch(producer="statute-extractor") as b2:
            cs2 = b2.changeset()
            cs2.node(S4, kind="statute_section", scope="us/ny")
            v4b = cs2.version(S4, text=t4, variant="en", tier="machine", valid_from="2000-01-01",
                              source="https://example.org/ny/lab/204", passages=whole(t4, unit_vector(204, dim)))
            b2.add_changeset(cs2)
        assert b2.result is not None and b2.batch_id is not None
        b2_id, vid4 = b2.batch_id, b2.result.version(v4b).id
        self.assertTrue(v4b.ref.startswith("~v"))
        comp = db.admin.compact(all=True)
        self.assertTrue(comp["compacted"], comp)
        self.assertGreaterEqual(len(comp["removed_segments"]), 2)
        rep = db.admin.verify()
        self.assertTrue(rep.passed, rep.raw)
        self.assertEqual(len(rep.checks), 5)
        self.assertIs(rdb.replay(record).match, True)

        rb = db.admin.rollback(b2_id, reason="bad extraction")
        assert rb.tx is not None
        lk = rdb.lookup([S4], as_of=AS_OF, lifecycle=ANY_LIFE)
        self.assertTrue(lk.results[0] is None or not lk.results[0].versions)
        er = db.erase(("version", vid4), reason="gdpr request")
        assert er.tx is not None and er.tx > rb.tx
        with self.assertRaises(ForbiddenError):
            reader_c.database("law").erase(("version", vid_main), reason="nope")
        self.assertTrue(db.admin.verify(["chain", "files"]).passed)

    def test_clinical_pack_end_to_end(self) -> None:
        try:
            self._clinical()
        except NormaError as e:
            self._fail_with_log(e)

    def _clinical(self) -> None:
        admin = self.server.client("admin")
        db = admin.create_database("clinic", CLINICAL_PACK)
        self.assertEqual(db.admin.head().pack["id"], "clinical")
        DOSING, BOXED, WARF = "/label/warfarin/dosing", "/label/warfarin/boxed", "/substance/warfarin"
        CI, TRIAL, COMM = "/ci/warfarin-pregnancy", "/trial/1", "/comm/2023-1"
        t_dose = "Individualize warfarin dosing based on INR response."
        t_boxed = "WARNING: BLEEDING RISK. Warfarin can cause major or fatal bleeding."
        t_ci = "Warfarin is contraindicated in pregnancy except in women with mechanical heart valves."
        t_trial = "Trial result on warfarin in pregnancy."
        t_comm = "The dosing section is withdrawn pending relabelling."
        dim = 768
        vec_dose = unit_vector(31, dim)
        m: dict[str, Any] = {"tier": "machine", "valid_from": "2000-01-01"}
        src = "https://example.org/label"
        with db.batch(producer="label-extractor", producer_version="2.0") as b:
            cs = b.changeset()
            cs.node(DOSING, kind="label_section", scope="us")
            cs.node(BOXED, kind="label_section", scope="us")
            cs.node(WARF, kind="substance", scope="us", attrs={"inn": "warfarin"})
            cs.node(CI, kind="contraindication", scope="us")
            cs.node(TRIAL, kind="trial_result", scope="us", attrs={"registry_id": "NCT000001"})
            cs.node(COMM, kind="safety_communication", scope="us")
            cs.version(DOSING, text=t_dose, variant="en", ref="dose", source=src, passages=whole(t_dose, vec_dose), **m)
            v_boxed = cs.version(BOXED, text=t_boxed, variant="en", ref="boxed", source=src,
                                 passages=whole(t_boxed, unit_vector(501, dim)), **m)
            v_ci = cs.version(CI, text=t_ci, variant="en", ref="ci", source=src, evidence=[span("boxed", 0, 22)],
                              passages=whole(t_ci, unit_vector(502, dim)), **m)
            cs.version(TRIAL, text=t_trial, variant="en", ref="trial", source=src, evidence=[span("boxed", 0, 9)],
                       passages=whole(t_trial, unit_vector(503, dim)), **m)
            v_comm = cs.version(COMM, text=t_comm, variant="en", ref="comm", source=src, tier="machine",
                                valid_from="2023-05-01", passages=whole(t_comm, unit_vector(504, dim)))
            cs.edge("about_substance", DOSING, WARF, ref="d_about", source=src, **m)
            cs.edge("about_substance", BOXED, WARF, ref="b_about", source=src, **m)
            cs.edge("boxed_warning_for", BOXED, WARF, ref="bw", source=src, evidence=span(v_boxed, 0, 22), **m)
            cs.edge("about_substance", CI, WARF, ref="ci_about", source=src, **m)
            cs.edge("contraindicated_with", CI, WARF, ref="ci_with", source=src, evidence=span(v_ci, 0, 30), **m)
            cs.edge("supported_by", CI, TRIAL, ref="ci_sup", source=src, evidence=span(v_ci, 0, 8), **m)
            cs.edge("withdraws", COMM, DOSING, ref="wd", source=src, severity=200, evidence=span(v_comm, 0, 26),
                    tier="machine", valid_from="2023-05-01")
            b.add_changeset(cs)
        res = b.result
        assert res is not None and res.committed
        eid = res.assigned["edges"]

        for who in ("bob", "carol"):
            out = self.server.client(who).database("clinic").review(("edge", eid["bw"]), verdict="approve")
        self.assertTrue(out.targets[0].verified)

        rdb = self.server.client("reader").database("clinic")
        pack = rdb.query("warfarin dosing INR", vector=blend(vec_dose, unit_vector(9, dim), 0.2),
                         as_of=AS_OF, lifecycle=ANY_LIFE, filter={"nodes": [DOSING]})
        self.assertEqual([i.node.uri for i in pack.items], [DOSING])
        it = pack.items[0]
        rules = {c.rule: c for c in it.closure}
        bw = rules["boxed_warnings"]
        self.assertTrue(bw.required)
        self.assertEqual(bw.via, [eid["d_about"], eid["bw"]], "2-hop boxed_warnings closure")
        a = pack.attached_by_ref(bw.ref or "")
        assert a is not None
        self.assertEqual((a.node.uri, a.excerpt.mode, a.excerpt.text), (BOXED, "full", t_boxed))
        ci = rules["contraindications"]
        self.assertTrue(ci.required)
        self.assertEqual(ci.via, [eid["d_about"], eid["ci_with"]], "2-hop contraindications closure")
        a = pack.attached_by_ref(ci.ref or "")
        assert a is not None
        self.assertEqual((a.node.uri, a.excerpt.text), (CI, t_ci))
        self.assertTrue(it.verification_required)
        self.assertEqual(it.reasons[0], "negative_treatment")
        self.assertEqual((it.treatment[0].kind, it.treatment[0].category, it.treatment[0].severity),
                         ("withdraws", 1, 200))
        self.assertEqual(it.treatment[0].edge_id, eid["wd"])
        assert it.treatment[0].excerpt is not None
        self.assertEqual(it.treatment[0].excerpt.text, t_comm[:26])
        self.assertIn(f"WARNING: 1 by {COMM} (withdraws, 200)", pack.format_context())
        replay = rdb.replay(pack.audit_record())
        self.assertIs(replay.match, True)
        self.assertEqual(replay.pack.result_sha256, pack.result_sha256)
        early = rdb.query("warfarin dosing INR", as_of="2022-01-01", lifecycle=ANY_LIFE, filter={"nodes": [DOSING]})
        self.assertEqual(early.items[0].treatment, [])
        self.assertTrue(db.admin.verify().passed)

    def test_errors_carry_codes_and_tx(self) -> None:
        admin = self.server.client("admin")
        with self.assertRaises(NotFoundError) as ctx:
            admin.database("missing-db").admin.head()
        self.assertEqual((ctx.exception.status, ctx.exception.code), (404, "not_found"))
        self.assertIsNotNone(ctx.exception.request_id)
        with self.assertRaises(ForbiddenError) as forbidden:
            self.server.client("reader").create_database("nope", LEGAL_PACK)
        self.assertEqual(forbidden.exception.status, 403)
        with self.assertRaises(UnauthenticatedError) as unauth:
            NormaClient(self.server.url, token="bad").database("x").admin.head()
        self.assertEqual(unauth.exception.status, 401)

    def test_async_client_end_to_end(self) -> None:
        try:
            asyncio.run(self._async())
        except NormaError as e:
            self._fail_with_log(e)

    async def _async(self) -> None:
        async with self.server.async_client("admin") as client:
            self.assertEqual((await client.health())["status"], "ready")
            db = await client.create_database("async-law", LEGAL_PACK)
            self.assertEqual(db.created["name"], "async-law")
            uri = "/us/ny/lab/s501"
            text = "Employers shall post the notice.\n\nThe notice lists every paid holiday."
            cs = ChangeSet(producer="async-extractor", producer_version="1.0")
            cs.node(uri, kind="statute_section", scope="us/ny")
            v = cs.version(uri, text=text, variant="en", tier="machine", valid_from="2000-01-01",
                           source="https://example.org/ny/lab/501", passages=chunk_paragraphs(text))
            cs.node("/us/ny/lab/s502", kind="statute_section", scope="us/ny")
            cs.version("/us/ny/lab/s502", text="Holiday pay doubles on public holidays.", variant="en",
                       tier="machine", valid_from="2000-01-01", source="https://example.org/ny/lab/502")
            out = await db.mutate(cs)
            handle = out.version(v)
            self.assertIsNotNone(handle.state_hash)
            view = db.at(tx=out.tx, as_of=AS_OF, lifecycle=ANY_LIFE)
            pack = await view.query("paid holiday notice", filter={"nodes": [uri]})
            self.assertEqual([i.node.uri for i in pack.items], [uri])
            self.assertEqual(pack.context.tx, out.tx)
            self.assertIs((await db.replay(pack.audit_record())).match, True)
            rows = [r async for r in view.scan(limit=1)]
            self.assertEqual(len(rows), 2)
            raw = await view.with_raw_response.lookup([uri])
            self.assertEqual(raw.data.results[0].versions[0].version_id if raw.data.results[0] else None, handle.id)
            item = await view.get(uri, include_text=True)
            assert item is not None
            self.assertEqual(item.versions[0].text, text)
            snap = await db.snapshot(as_of=AS_OF, lifecycle=ANY_LIFE)
            self.assertEqual(snap.context.tx, out.tx)
            changes = [c async for c in db.changes(from_tx=0, limit=1)]
            self.assertTrue(any(c.id == handle.id and c.entity == "version" for c in changes))
            patched = await db.update_version_state(handle.id, valid_to="2030-01-01", correction="sunset clause",
                                                    expect_state_hash=handle.state_hash)
            self.assertNotEqual(patched.state_hashes.version(handle.id), handle.state_hash)
            with self.assertRaises(ConflictError):
                await db.update_version_state(handle.id, valid_to="2031-01-01", correction="again",
                                              expect_state_hash=handle.state_hash)
            async with db.pin("async audit") as pinned:
                self.assertEqual(pinned.tx, pinned.pin.tx)
                self.assertGreater(pinned.tx, out.tx)
                self.assertIn(pinned.pin.pin_id, [p.pin_id for p in await db.admin.list_pins()])
            self.assertNotIn(pinned.pin.pin_id, [p.pin_id for p in await db.admin.list_pins()])
            async with db.batch(producer="async-batch") as batch:
                bcs = batch.changeset()
                bcs.node("/us/ny/lab/s503", kind="statute_section", scope="us/ny")
                bv = bcs.version("/us/ny/lab/s503", text="Batched via async.", tier="machine",
                                 valid_from="2000-01-01", source="https://example.org/ny/lab/503")
                batch.add_changeset(bcs)
            assert batch.result is not None
            self.assertIsInstance(batch.result.version(bv).id, int)
            self.assertTrue((await db.admin.verify(["chain"])).passed)

    def test_system_of_record_end_to_end(self) -> None:
        try:
            self._system_of_record()
        except NormaError as e:
            self._fail_with_log(e)

    def test_only_the_creator_withdraws_and_reviewers_reject(self) -> None:
        try:
            self._withdrawals()
        except NormaError as e:
            self._fail_with_log(e)

    def _withdrawals(self) -> None:
        self.server.client("admin").create_database("withdrawals", LEGAL_PACK)
        wanda, walt, rex = (self.server.client(w).database("withdrawals") for w in ("wanda", "walt", "rex"))

        def propose(uri: str) -> int:
            cs = ChangeSet(producer="drafting-desk")
            cs.node(uri, kind="guidance", scope="us/ny")
            v = cs.version(uri, text="Employers shall post the notice.", source=f"https://example.org{uri}",
                           tier="machine", valid_from="2020-01-01")
            return wanda.mutate(cs).version(v).id

        def reviews_of(uri: str) -> list[tuple[str, str, int]]:
            got = rex.get(uri, as_of="2024-06-01", lifecycle=["rejected"], include_reviews=True)
            assert got is not None and got.versions[0].reviews is not None
            return [(r.principal, r.verdict, r.tx) for r in got.versions[0].reviews]

        a = propose("/g/a")
        with self.assertRaises(ForbiddenError) as refused:
            walt.withdraw_version(a, note="not mine")
        self.assertEqual((refused.exception.status, refused.exception.rule), (403, "reject_needs_review"))
        self.assertEqual(refused.exception.param, "set.lifecycle")
        wanda.withdraw_version(a, note="superseded draft")
        self.assertEqual(reviews_of("/g/a"), [])

        b = propose("/g/b")
        out = rex.withdraw_version(b)
        assert out.tx is not None
        self.assertEqual(reviews_of("/g/b"), [("rex", "reject", out.tx)])

    def _expect_error(self, status: int, code: str, fn: Any, *args: Any, **kwargs: Any) -> None:
        with self.assertRaises(NormaError) as ctx:
            fn(*args, **kwargs)
        self.assertEqual((ctx.exception.status, ctx.exception.code), (status, code))

    def _system_of_record(self) -> None:
        admin = self.server.client("admin")
        created = admin.create_database("sor", LEGAL_PACK, start_committer=True)
        self.assertEqual(created.created["name"], "sor")
        self.assertIn("sor", [d.name for d in admin.list_databases(prefix="so")])
        self.assertIn("sor", [d.name for d in admin.list_databases(limit=1)])
        first_page = admin.with_raw_response.list_databases(prefix="so")
        self.assertIn("sor", [d.name for d in first_page.data.databases])
        db = admin.database("sor")
        info = db.admin.info()
        self.assertEqual(info.pack["id"], "legal")
        self.assertGreaterEqual(info.tx, 1)

        bob = self.server.client("bob").database("sor")
        carol = self.server.client("carol").database("sor")
        s1, s2, s3, instr = "/us/ny/lab/s301", "/us/ny/lab/s302", "/us/ny/lab/s303", "/us/ny/lab"

        def src(u: str) -> str:
            return f"https://example.org{u}"

        m: dict[str, Any] = {"tier": "machine", "valid_from": "2020-01-01"}
        t1 = "Employers shall pay wages at least monthly."
        seed = ChangeSet(producer="extractor")
        seed.node(s1, kind="statute_section", scope="us/ny")
        seed.node(instr, kind="instrument", scope="us/ny")
        rv1 = seed.version(s1, ref="v1", text=t1, source=src(s1), passages=whole(t1, unit_vector(301, 1024)), **m)
        re1 = seed.edge("part_of", s1, instr, ref="e1", source=src(s1), **m)
        rm1 = seed.mention(rv1, byte_start=0, byte_len=9, surface="Employers", source=src(s1))
        out = db.mutate(seed, idempotency_key="sor-seed")
        self.assertFalse(out.idempotent_replay)
        hv1, he1 = out.version(rv1), out.edge(re1)
        v1, e1 = hv1.id, he1.id
        h1 = hv1.state_hash
        assert h1 is not None
        self.assertEqual(out.state_hashes.version(v1), h1)
        self.assertEqual(out.version("v1"), hv1)
        mention_id = out.mention(rm1)
        replay = db.mutate(seed, idempotency_key="sor-seed")
        self.assertTrue(replay.idempotent_replay)
        self.assertEqual(replay.tx, out.tx)
        seed_batch = normadb.idempotency_batch_id("alice", "sor-seed")
        keyed = [r for r in db.scan(lifecycle=ANY_LIFE, include_batch_id=True, include_committed_at=True)
                 if isinstance(r, normadb.ScanRow) and r.version.batch_id == seed_batch]
        self.assertEqual([r.version.version_id for r in keyed], [v1])
        self.assertIsInstance(keyed[0].version.committed_at, int)
        edges = [r for r in db.scan(target="edges", lifecycle=ANY_LIFE, include_batch_id=True, include_created_by=True)
                 if isinstance(r, normadb.ScanEdgeRow)]
        self.assertEqual([(r.edge_id, r.edge.batch_id, r.edge.created_by) for r in edges], [(e1, seed_batch, "alice")])
        adds = [c for c in db.changes(include_created_by=True) if c.batch_id == seed_batch and c.op == "add"]
        self.assertIn(("version", v1, "alice"), [(c.entity, c.id, c.created_by) for c in adds])
        near = db.query(vector=unit_vector(301, 1024), as_of="2024-06-01", lifecycle=ANY_LIFE)
        self.assertEqual(near.items[0].version.version_id, v1)

        looked = db.get(s1, as_of="2024-06-01", lifecycle=ANY_LIFE)
        assert looked is not None
        self.assertEqual(looked.versions[0].version_id, v1)
        self.assertEqual(looked.versions[0].state_hash, h1)

        resolved = db.resolve_mention(mention_id, node_uri=instr)
        assert resolved.tx is not None and out.tx is not None
        self.assertGreater(resolved.tx, out.tx)

        t2 = "Overtime is paid at time and a half."
        single = ChangeSet(producer="extractor")
        single.node(s2, kind="statute_section", scope="us/ny")
        rv2 = single.version(s2, variant="en", text=t2, source=src(s2), **m)
        cv = db.mutate(single, idempotency_key="sor-cv")
        v2 = cv.version(rv2).id
        assert cv.tx is not None
        self.assertGreater(cv.tx, resolved.tx)

        with self.assertRaises(InvariantViolationError) as k13:
            db.update_version_state(v1, valid_to="2030-01-01", correction="  ", expect_state_hash=h1)
        self.assertEqual((k13.exception.status, k13.exception.rule), (None, "K13"))
        patched = db.update_version_state(v1, valid_to="2030-01-01", correction="sunset clause enacted",
                                          expect_state_hash=h1)
        h2 = patched.state_hashes.version(v1)
        assert h2 is not None
        self.assertNotEqual(h1, h2)
        with self.assertRaises(ConflictError) as conflict:
            db.update_version_state(v1, valid_to="2030-01-01", correction="sunset clause enacted",
                                    expect_state_hash=h1)
        self.assertEqual((conflict.exception.status, conflict.exception.code), (409, "conflict"))

        first = bob.review(("version", v1), verdict="approve", idempotency_key="sor-review-bob")
        self.assertFalse(first.idempotent_replay)
        self.assertFalse(first.targets[0].verified)
        again = bob.review(("version", v1), verdict="approve", idempotency_key="sor-review-bob")
        self.assertTrue(again.idempotent_replay)
        self.assertEqual(again.tx, first.tx)
        done = carol.review(("version", v1), verdict="approve")
        self.assertTrue(done.targets[0].verified, done.raw)
        edge_ok = bob.review(he1, verdict="approve", idempotency_key="sor-edge-bob")
        self.assertTrue(edge_ok.targets[0].verified, edge_ok.raw)

        retracted = db.retract_version(v1, note="repealed")
        assert retracted.tx is not None and done.tx is not None
        self.assertGreater(retracted.tx, done.tx)
        db.retract_edge(e1, idempotency_key="sor-re")
        gone = db.get(s1, as_of="2024-06-01", lifecycle="retracted")
        assert gone is not None
        self.assertEqual(gone.versions[0].lifecycle, "retracted")

        e_first = db.erase(("version", v2), reason="duplicate", idempotency_key="sor-erase")
        self.assertFalse(e_first.idempotent_replay)
        e_again = db.erase(("version", v2), reason="duplicate", idempotency_key="sor-erase")
        self.assertTrue(e_again.idempotent_replay)
        self.assertEqual(e_again.tx, e_first.tx)

        def payload(text: str) -> ChangeSet:
            cs = ChangeSet(producer="extractor")
            cs.node(s3, kind="statute_section", scope="us/ny")
            cs.version(s3, ref="d1", variant="en", text=text, source=src(s3), passages=whole(text), **m)
            return cs

        draft = db.drafts.create(payload("Rest breaks (draft)"))
        self.assertEqual(draft.draft_rev, 1)
        self.assertIn(draft.draft_id, [d.draft_id for d in db.drafts.list()])
        saved = db.drafts.update(draft.draft_id, payload("Rest breaks of thirty minutes."), expect_rev=1)
        self.assertEqual(saved.draft_rev, 2)
        self._expect_error(409, "conflict", db.drafts.update, draft.draft_id, payload("stale"), expect_rev=1)
        got = db.drafts.get(draft.draft_id)
        self.assertEqual(got.payload["nodes"][0]["uri"], s3)
        preview = db.drafts.preview(draft.draft_id)
        self.assertTrue(preview.valid, preview.raw)
        submitted = db.drafts.submit(draft.draft_id)
        self.assertTrue(submitted.draft_deleted)
        self.assertIsInstance(submitted.version("d1").id, int)
        self._expect_error(404, "not_found", db.drafts.get, draft.draft_id)

        def item(uri: str, text: str) -> dict[str, Any]:
            return {"uri": uri, "kind": "statute_section", "scope": "us/ny", "variant": "en", "text": text,
                    "source": {"uri": src(uri), "producer": "extractor"}, "state": dict(m)}

        s310 = "/us/ny/lab/s310"
        synced = db.sync([item(s310, "Synced text.")], mode="upsert", idempotency_key="sor-sync")
        self.assertEqual(synced.counts.versions_added, 1, synced.raw)
        self.assertIsNotNone(synced.tx)
        self.assertIsInstance(synced.version(s310, "en").id, int)
        unchanged = db.sync([item(s310, "Synced text.")], mode="upsert")
        self.assertEqual(unchanged.counts.versions_unchanged, 1, unchanged.raw)
        dry = db.sync([item(s310, "Changed text.")], mode="upsert", dry_run=True)
        self.assertTrue(dry.dry_run)
        self.assertIsNone(dry.tx)
        bulk = db.sync_bulk([item("/us/ny/lab/s311", "Bulk synced.")], mode="upsert")
        self.assertEqual(bulk.counts.versions_added, 1, bulk.raw)

        redirected = db.redirect_node("/us/ny/lab/s311", to_uri=s310)
        assert redirected.tx is not None and bulk.tx is not None
        self.assertGreater(redirected.tx, bulk.tx)
        moved = db.get("/us/ny/lab/s311", as_of="2024-06-01", lifecycle=ANY_LIFE)
        assert moved is not None
        self.assertEqual(moved.node.uri, s310)

        storage = f"file://{self.server.dir / 'data' / 'sor'}"
        self.assertTrue(admin.unmount_database("sor").unmounted)
        mounted = admin.mount_database("sor", storage)
        self.assertTrue(mounted.mounted)
        self.assertFalse(mounted.already_mounted)
        self.assertGreaterEqual(mounted.tx, redirected.tx)
        self.assertTrue(admin.mount_database("sor", storage).already_mounted)
        deleted = admin.delete_database("sor")
        self.assertTrue(deleted.deleted)
        self.assertFalse(deleted.data_deleted)
        self._expect_error(404, "not_found", admin.unmount_database, "sor")


if __name__ == "__main__":
    unittest.main()
