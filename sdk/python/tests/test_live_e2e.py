"""Live end-to-end tests against the real ``normad`` binary.

Spawns ``target/debug/normad serve`` on a free localhost port with a static
token file and a temporary data directory, then drives the Legal and
Clinical reference packs through the public SDK surface: create, batch
ingest, reviews, hybrid queries with closure and negative treatment,
replay, lookup, text, traverse, changes, pins, overlays, compaction,
verification, rollback and erasure.

The binary is located at ``$NORMAD_BIN`` or ``<repo>/target/debug/normad``.
The test is skipped only when that file does not exist (build it with
``cargo build -p normad``); whenever it exists, the test runs.
"""

from __future__ import annotations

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
from normadb import Client, NormaApiError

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

    def client(self, who: str) -> Client:
        return Client(self.url, token=TOKENS[who][0], timeout=60)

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
        except NormaApiError as e:
            self._fail_with_log(e)

    def _legal(self) -> None:
        admin = self.server.client("admin")
        reader_c = self.server.client("reader")
        self.assertTrue(admin.healthz())
        self.assertTrue(admin.readyz())

        db = admin.create_database("law", LEGAL_PACK)
        self.assertEqual(db.created["name"], "law")
        self.assertEqual(db.created["pack"]["id"], "legal")
        self.assertEqual(db.created["tx"], 1)
        head = db.head()
        self.assertGreaterEqual(head.tx, 1)
        self.assertEqual(head.pack["id"], "legal")
        self.assertEqual(head.meta.tx, head.tx)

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

        with db.batch(producer="alice", producer_version="3.1", note="seed") as b:
            b.nodes.add(S1, "statute_section", "us/ny", attrs={"instrument": "lab"})
            b.nodes.add(S2, "statute_section", "us/ny", attrs={"instrument": "lab"})
            b.nodes.add(S3, "statute_section", "us/ny", attrs={"instrument": "lab"})
            b.nodes.add(TERM, "defined_term", "us/ny")
            b.nodes.add(J0, "judgment", "us/ny", attrs={"decision_date": "2010-05-01"})
            b.nodes.add(J1, "judgment", "us/ny", attrs={"decision_date": "2020-03-01"})
            b.nodes.add(H1, "holding", "us/ny")
            common = {"tier": "machine", "valid_from": "2000-01-01"}
            v_main = b.versions.add(S1, t_main, "en", ref="main", title="Wage statements",
                                    source="https://example.org/ny/lab/201", **common)
            v_def = b.versions.add(S2, t_def, "en", ref="def", source="https://example.org/ny/lab/202", **common)
            v_exc = b.versions.add(S3, t_exc, "en", ref="exc", source="https://example.org/ny/lab/203", **common)
            v_j0 = b.versions.add(J0, t_j0, "en", ref="j0", source="https://example.org/j/2010-1",
                                  tier="machine", valid_from="2010-05-01")
            v_h1 = b.versions.add(H1, t_h1, "en", ref="h1", source="https://example.org/h/2010-1-a",
                                  evidence=[span(v_j0, 0, 12)], tier="machine", valid_from="2010-05-01")
            v_j1 = b.versions.add(J1, t_j1, "en", ref="j1", source="https://example.org/j/2020-7",
                                  tier="machine", valid_from="2020-03-01")
            for i, (v, t) in enumerate([(v_main, t_main), (v_def, t_def), (v_exc, t_exc),
                                        (v_j0, t_j0), (v_h1, t_h1), (v_j1, t_j1)]):
                vec = vec_main if v is v_main else unit_vector(1000 + i, dim)
                b.passages.add(v, 0, 0, len(t.encode()), vectors={"default": vec})
            src = "https://example.org/edges"
            b.edges.add("uses_term", S1, TERM, ref="uses", source=src, **common)
            b.edges.add("defined_by", TERM, S2, ref="defby", source=src,
                        evidence=span(v_def, at, 10), target_span=span(v_def, at, 40), **common)
            b.edges.add("exception_to", S3, S1, ref="exc_to", source=src, evidence=span(v_exc, 0, 12), **common)
            b.edges.add("decided_in", H1, J0, ref="dec", source=src, evidence=span(v_h1, 0, 15),
                        tier="machine", valid_from="2010-05-01")
            b.edges.add("overrules", J1, H1, ref="ovr", source=src, severity=255, evidence=span(v_j1, 0, 40),
                        tier="machine", valid_from="2020-03-01", asserted_at="2020-03-01")
            b.edges.add("invalidates", J1, S1, ref="inv", source=src, severity=200, evidence=span(v_j1, 0, 73),
                        tier="machine", valid_from="2020-03-01", asserted_at="2020-03-01")
        res = b.result
        assert res is not None
        self.assertEqual(res.state, "committed", res.raw)
        tx_seed = res.tx
        assert tx_seed is not None and tx_seed > 1
        vid_main = res.id_of(v_main)
        vid_def = res.id_of(v_def)
        assert vid_main is not None and vid_def is not None
        for r in ("uses", "defby", "exc_to", "dec", "ovr", "inv"):
            self.assertIsInstance(res.assigned["edges"][r], int)
        eid_uses, eid_defby = res.assigned["edges"]["uses"], res.assigned["edges"]["defby"]
        eid_inv = res.assigned["edges"]["inv"]
        self.assertIsInstance(res.id_of(S1), int)

        own = admin.database("law").reviews([{"target": ("version", vid_main), "verdict": "approve"}], apply=True)
        self.assertFalse(own.targets[0].verified)
        self.assertEqual(own.targets[0].remaining_approvals, 2, "a self-review is not counted")
        out = self.server.client("bob").database("law").reviews(
            [{"target": ("version", vid_main), "verdict": "approve", "tier": "reviewed", "note": "gazette"}],
            apply=True,
        )
        self.assertFalse(out.targets[0].verified)
        self.assertEqual(out.targets[0].remaining_approvals, 1)
        again = self.server.client("bob").database("law").reviews(
            [{"target": ("version", vid_main), "verdict": "approve"}], apply=True
        )
        self.assertFalse(again.targets[0].verified)
        out = self.server.client("carol").database("law").reviews(
            [{"target": ("version", vid_main), "verdict": "approve", "tier": "reviewed"}], apply=True
        )
        self.assertTrue(out.targets[0].verified, out)
        self.assertEqual(out.meta.tx, out.tx)
        with self.assertRaises(NormaApiError) as ctx:
            reader_c.database("law").reviews([{"target": ("version", vid_main), "verdict": "approve"}])
        self.assertEqual(ctx.exception.status, 403)

        rdb = reader_c.database("law")
        qvec = blend(vec_main, unit_vector(7, dim), 0.2)
        pack = rdb.query("written wage statement", {"default": qvec}, as_of=AS_OF, lifecycle=ANY_LIFE,
                         filter={"nodes": [S1]})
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
        self.assertEqual(pack.meta.tx, pack.context.tx)
        self.assertIsNone(pack.explain)

        ex = rdb.query("written wage statement", {"default": qvec}, as_of=AS_OF, lifecycle=ANY_LIFE,
                       filter={"nodes": [S1]}, explain=True)
        assert ex.explain is not None
        self.assertNotIn("segments_total", ex.explain, "storage layout is for audit or admin callers")
        self.assertIn("candidates_per_channel", ex.explain)
        audited = db.query("written wage statement", {"default": qvec}, as_of=AS_OF, lifecycle=ANY_LIFE,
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
        bad = rdb.replay(record, expect_result_sha256="00" * 32)
        self.assertIs(bad.match, False)
        with self.assertRaises(NormaApiError) as ctx:
            rdb.replay(record, labels=["group:secret"])
        self.assertEqual(ctx.exception.code, "forbidden")

        lk = rdb.lookup([S1, "/us/ny/lab/none"], as_of=AS_OF, history=True, lifecycle=ANY_LIFE)
        assert lk.results[0] is not None
        self.assertIsNone(lk.results[1])
        self.assertEqual(lk.results[0].node.uri, S1)
        self.assertEqual(lk.results[0].versions[0].version_id, vid_main)
        self.assertEqual(lk.results[0].versions[0].text, t_main)
        tx_res = rdb.text([{"version_id": vid_main, "byte_start": 3, "byte_len": 8}], as_of=AS_OF,
                          lifecycle=ANY_LIFE)
        assert tx_res.spans[0] is not None
        self.assertEqual(tx_res.spans[0].text, "employee")
        tr = rdb.traverse(S1, "in", edge_kinds=["exception_to", "invalidates"], as_of=AS_OF, lifecycle=ANY_LIFE)
        self.assertEqual(sorted(e.kind for e in tr.entries), ["exception_to", "invalidates"])
        self.assertEqual({e.far.uri for e in tr.entries}, {S3, J1})
        tr_out = rdb.traverse(S1, "out", as_of=AS_OF, lifecycle=ANY_LIFE, limit=10)
        self.assertEqual([e.kind for e in tr_out.entries], ["uses_term"])

        ch = rdb.changes(from_tx=0, limit=1000)
        self.assertTrue(any(c.op == "add" and c.entity == "version" and c.id == vid_main for c in ch.changes))
        self.assertTrue(any(c.op == "review" for c in ch.changes))
        self.assertEqual(ch.next_from_tx, ch.meta.tx if ch.meta else None)
        self.assertGreaterEqual(len(db.changes(from_tx=0, limit=1000).changes), len(ch.changes))
        self.assertEqual(rdb.changes(from_tx=ch.next_from_tx or 0).changes, [])

        with db.pin(reason="monthly analytics") as snap:
            files = snap.canonical_files("versions")
            self.assertTrue(files and all(f.endswith(".parquet") for f in files), files)
            self.assertIn("versions", snap.tables())
            self.assertIn(snap.pin_id, [p.pin_id for p in db.list_pins()])
        self.assertNotIn(snap.pin_id, [p.pin_id for p in db.list_pins()])
        pin = db.create_pin(reason="regulatory audit", tx=tx_seed, pin_id="audit-2026-q4")
        self.assertEqual((pin.pin_id, pin.tx), ("audit-2026-q4", tx_seed))
        self.assertEqual(pin.raw.get("created_by"), "alice")
        db.delete_pin("audit-2026-q4")
        auto = db.create_pin(reason="head")
        self.assertTrue(auto.pin_id.startswith("sdk-"))
        db.delete_pin(auto.pin_id)
        for call in (lambda: rdb.manifest(tx_seed), lambda: rdb.view(tx_seed), lambda: rdb.list_pins()):
            with self.assertRaises(NormaApiError) as ctx:
                call()
            self.assertEqual(ctx.exception.status, 403)
        self.assertEqual(db.manifest(tx_seed)["tx"], tx_seed)

        S4 = "/us/ny/lab/s204"
        t4 = "Holiday pay accrues monthly for seasonal workers."
        ob = db.batch(producer="overlay-test", commit_on_exit=False)
        with ob:
            ob.nodes.add(S4, "statute_section", "us/ny")
            v4 = ob.versions.add(S4, t4, "en", tier="machine", valid_from="2000-01-01",
                                 source="https://example.org/ny/lab/204")
            ob.passages.add(v4, 0, 0, len(t4.encode()), vectors={"default": unit_vector(204, dim)})
            st = ob.build()
            self.assertEqual(st.state, "open")
            self.assertTrue(st.raw["overlay_ready"])
            op = rdb.query("holiday seasonal", as_of=AS_OF, lifecycle=ANY_LIFE, overlay=ob.batch_id)
            self.assertEqual(op.replay.level, "overlay")
            self.assertEqual(op.context.overlay, ob.batch_id)
            self.assertEqual(op.items[0].node.uri, S4)
            with self.assertRaises(NormaApiError):
                rdb.replay(op.audit_record())
        ob.discard()

        st = db.update_settings({"hidden_context": "flag", "compaction": {"fanout": 4}})
        self.assertEqual(st["settings"]["hidden_context"], "flag")
        up = db.update_pack(LEGAL_PACK.replace('version = "1.0.0"', 'version = "1.0.1"', 1))
        self.assertEqual(up["pack"]["version"], "1.0.1")
        with db.batch(producer="statute-extractor") as b2:
            b2.nodes.add(S4, "statute_section", "us/ny")
            v4b = b2.versions.add(S4, t4, "en", tier="machine", valid_from="2000-01-01",
                                  source="https://example.org/ny/lab/204")
            b2.passages.add(v4b, 0, 0, len(t4.encode()), vectors={"default": unit_vector(204, dim)})
        assert b2.result is not None
        b2_id, vid4 = b2.batch_id, b2.result.id_of(v4b)
        comp = db.compact(all_segments=True)
        self.assertTrue(comp["compacted"], comp)
        self.assertGreaterEqual(len(comp["removed_segments"]), 2)
        rep = db.verify()
        self.assertTrue(rep.passed, rep.raw)
        self.assertEqual(len(rep.checks), 5)
        self.assertIs(rdb.replay(record).match, True)

        rb = db.rollback(b2_id, reason="bad extraction")
        assert rb.tx is not None
        lk = rdb.lookup([S4], as_of=AS_OF, lifecycle=ANY_LIFE)
        self.assertTrue(lk.results[0] is None or not lk.results[0].versions)
        er = db.erase([("version", vid4)], reason="gdpr request")
        assert er.tx is not None and er.tx > rb.tx
        with self.assertRaises(NormaApiError):
            reader_c.database("law").erase([("version", vid_main)], reason="nope")
        self.assertTrue(db.verify(["chain", "files"]).passed)


    def test_clinical_pack_end_to_end(self) -> None:
        try:
            self._clinical()
        except NormaApiError as e:
            self._fail_with_log(e)

    def _clinical(self) -> None:
        admin = self.server.client("admin")
        db = admin.create_database("clinic", CLINICAL_PACK)
        self.assertEqual(db.head().pack["id"], "clinical")
        DOSING, BOXED, WARF = "/label/warfarin/dosing", "/label/warfarin/boxed", "/substance/warfarin"
        CI, TRIAL, COMM = "/ci/warfarin-pregnancy", "/trial/1", "/comm/2023-1"
        t_dose = "Individualize warfarin dosing based on INR response."
        t_boxed = "WARNING: BLEEDING RISK. Warfarin can cause major or fatal bleeding."
        t_ci = "Warfarin is contraindicated in pregnancy except in women with mechanical heart valves."
        t_trial = "Trial result on warfarin in pregnancy."
        t_comm = "The dosing section is withdrawn pending relabelling."
        dim = 768
        vec_dose = unit_vector(31, dim)
        m = {"tier": "machine", "valid_from": "2000-01-01"}
        src = "https://example.org/label"
        with db.batch(producer="label-extractor", producer_version="2.0") as b:
            b.nodes.add(DOSING, "label_section", "us")
            b.nodes.add(BOXED, "label_section", "us")
            b.nodes.add(WARF, "substance", "us", attrs={"inn": "warfarin"})
            b.nodes.add(CI, "contraindication", "us")
            b.nodes.add(TRIAL, "trial_result", "us", attrs={"registry_id": "NCT000001"})
            b.nodes.add(COMM, "safety_communication", "us")
            v_dose = b.versions.add(DOSING, t_dose, "en", ref="dose", source=src, **m)
            v_boxed = b.versions.add(BOXED, t_boxed, "en", ref="boxed", source=src, **m)
            v_ci = b.versions.add(CI, t_ci, "en", ref="ci", source=src, evidence=[span("boxed", 0, 22)], **m)
            v_trial = b.versions.add(TRIAL, t_trial, "en", ref="trial", source=src, evidence=[span("boxed", 0, 9)], **m)
            v_comm = b.versions.add(COMM, t_comm, "en", ref="comm", source=src, tier="machine", valid_from="2023-05-01")
            for i, (v, t) in enumerate([(v_dose, t_dose), (v_boxed, t_boxed), (v_ci, t_ci),
                                        (v_trial, t_trial), (v_comm, t_comm)]):
                b.passages.add(v, 0, 0, len(t.encode()),
                               vectors={"default": vec_dose if v is v_dose else unit_vector(500 + i, dim)})
            b.edges.add("about_substance", DOSING, WARF, ref="d_about", source=src, **m)
            b.edges.add("about_substance", BOXED, WARF, ref="b_about", source=src, **m)
            b.edges.add("boxed_warning_for", BOXED, WARF, ref="bw", source=src, evidence=span(v_boxed, 0, 22), **m)
            b.edges.add("about_substance", CI, WARF, ref="ci_about", source=src, **m)
            b.edges.add("contraindicated_with", CI, WARF, ref="ci_with", source=src, evidence=span(v_ci, 0, 30), **m)
            b.edges.add("supported_by", CI, TRIAL, ref="ci_sup", source=src, evidence=span(v_ci, 0, 8), **m)
            b.edges.add("withdraws", COMM, DOSING, ref="wd", source=src, severity=200, evidence=span(v_comm, 0, 26),
                        tier="machine", valid_from="2023-05-01")
        res = b.result
        assert res is not None and res.committed
        eid = res.assigned["edges"]

        for who in ("bob", "carol"):
            out = self.server.client(who).database("clinic").reviews(
                [{"target": ("edge", eid["bw"]), "verdict": "approve"}], apply=True
            )
        self.assertTrue(out.targets[0].verified)

        rdb = self.server.client("reader").database("clinic")
        pack = rdb.query("warfarin dosing INR", {"default": blend(vec_dose, unit_vector(9, dim), 0.2)},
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
        replay = rdb.replay(pack.audit_record())
        self.assertIs(replay.match, True)
        self.assertEqual(replay.pack.result_sha256, pack.result_sha256)
        early = rdb.query("warfarin dosing INR", as_of="2022-01-01", lifecycle=ANY_LIFE, filter={"nodes": [DOSING]})
        self.assertEqual(early.items[0].treatment, [])
        self.assertTrue(db.verify().passed)


    def test_errors_carry_codes_and_tx(self) -> None:
        admin = self.server.client("admin")
        with self.assertRaises(NormaApiError) as ctx:
            admin.database("missing-db").head()
        self.assertEqual((ctx.exception.status, ctx.exception.code), (404, "not_found"))
        with self.assertRaises(NormaApiError) as ctx:
            self.server.client("reader").create_database("nope", LEGAL_PACK)
        self.assertEqual(ctx.exception.status, 403)
        with self.assertRaises(NormaApiError) as ctx:
            Client(self.server.url, token="bad").database("x").head()
        self.assertEqual(ctx.exception.status, 401)

    def test_system_of_record_end_to_end(self) -> None:
        try:
            self._system_of_record()
        except NormaApiError as e:
            self._fail_with_log(e)

    def _expect_error(self, status: int, code: str, fn: Any, *args: Any, **kwargs: Any) -> None:
        with self.assertRaises(NormaApiError) as ctx:
            fn(*args, **kwargs)
        self.assertEqual((ctx.exception.status, ctx.exception.code), (status, code))

    def _system_of_record(self) -> None:
        admin = self.server.client("admin")
        created = admin.create_database("sor", LEGAL_PACK, start_committer=True)
        self.assertEqual(created.created["name"], "sor")
        page = admin.list_databases(prefix="so")
        self.assertIn("sor", [d.name for d in page.databases])
        self.assertIn("sor", [d.name for d in admin.list_all_databases()])
        info = admin.get_database("sor")
        self.assertEqual(info.pack["id"], "legal")
        self.assertGreaterEqual(info.tx, 1)

        db = admin.database("sor")
        bob = self.server.client("bob").database("sor")
        carol = self.server.client("carol").database("sor")
        s1, s2, s3, instr = "/us/ny/lab/s301", "/us/ny/lab/s302", "/us/ny/lab/s303", "/us/ny/lab"

        def src(u: str) -> dict[str, Any]:
            return {"uri": f"https://example.org{u}", "producer": "extractor"}

        def m() -> dict[str, Any]:
            return {"tier": "machine", "valid_from": "2020-01-01"}

        mutation = {
            "nodes": [
                {"uri": s1, "kind": "statute_section", "scope": "us/ny"},
                {"uri": instr, "kind": "instrument", "scope": "us/ny"},
            ],
            "versions": [
                {
                    "ref": "v1",
                    "node": s1,
                    "text": "Employers shall pay wages at least monthly.",
                    "source": src(s1),
                    "state": m(),
                    "passages": [{"vectors": {"default": unit_vector(301, 1024)}}],
                }
            ],
            "edges": [{"ref": "e1", "kind": "part_of", "src": s1, "dst": instr, "source": src(s1), "state": m()}],
        }
        out = db.mutate(mutation, idempotency_key="sor-seed")
        self.assertFalse(out.idempotent_replay)
        v1, e1 = out.version("v1"), out.edge("e1")
        assert v1 is not None and e1 is not None
        h1 = out.state_hashes.version(v1)
        assert h1 is not None
        replay = db.mutate(mutation, idempotency_key="sor-seed")
        self.assertTrue(replay.idempotent_replay)
        self.assertEqual(replay.tx, out.tx)
        near = db.query(vectors={"default": unit_vector(301, 1024)}, as_of="2024-06-01", lifecycle=ANY_LIFE)
        self.assertEqual(near.items[0].version.version_id, v1)

        looked = db.lookup(uris=[s1], as_of="2024-06-01", lifecycle=ANY_LIFE).results[0]
        assert looked is not None
        self.assertEqual(looked.versions[0].version_id, v1)
        self.assertEqual(looked.versions[0].state_hash, h1)

        cv = db.create_version(
            {
                "node": {"uri": s2, "kind": "statute_section", "scope": "us/ny"},
                "variant": "en",
                "text": "Overtime is paid at time and a half.",
                "source": src(s2),
                "state": m(),
            },
            idempotency_key="sor-cv",
        )
        v2 = cv.version_id
        assert v2 is not None and cv.tx is not None and out.tx is not None
        self.assertGreater(cv.tx, out.tx)

        patched = db.update_version_state(v1, {"valid_to": "2030-01-01"}, expect_state_hash=h1)
        h2 = patched.state_hashes.version(v1)
        assert h2 is not None
        self.assertNotEqual(h1, h2)
        self._expect_error(409, "conflict", db.update_version_state, v1, {"valid_to": "2030-01-01"}, expect_state_hash=h1)

        review = [{"target": ("version", v1), "verdict": "approve", "expect_state_hash": h2}]
        first = bob.reviews(review, apply=True, idempotency_key="sor-review-bob")
        self.assertFalse(first.idempotent_replay)
        self.assertFalse(first.targets[0].verified)
        again = bob.reviews(review, apply=True, idempotency_key="sor-review-bob")
        self.assertTrue(again.idempotent_replay)
        self.assertEqual(again.tx, first.tx)
        done = carol.reviews([{"target": ("version", v1), "verdict": "approve"}], apply=True)
        self.assertTrue(done.targets[0].verified, done.raw)
        edge_ok = bob.reviews([{"target": ("edge", e1), "verdict": "approve"}], apply=True, idempotency_key="sor-edge-bob")
        self.assertTrue(edge_ok.targets[0].verified, edge_ok.raw)

        retracted = db.retract_version(v1, note="withdrawn")
        assert retracted.tx is not None and done.tx is not None
        self.assertGreater(retracted.tx, done.tx)
        db.retract_edge(e1, idempotency_key="sor-re")
        gone = db.lookup(uris=[s1], as_of="2024-06-01", lifecycle="retracted").results[0]
        assert gone is not None
        self.assertEqual(gone.versions[0].lifecycle, "retracted")

        e_first = db.erase([("version", v2)], reason="duplicate", idempotency_key="sor-erase")
        self.assertFalse(e_first.idempotent_replay)
        e_again = db.erase([("version", v2)], reason="duplicate", idempotency_key="sor-erase")
        self.assertTrue(e_again.idempotent_replay)
        self.assertEqual(e_again.tx, e_first.tx)

        def payload(text: str) -> dict[str, Any]:
            return {
                "nodes": [{"uri": s3, "kind": "statute_section", "scope": "us/ny"}],
                "versions": [
                    {"ref": "d1", "node": s3, "variant": "en", "text": text, "source": src(s3), "state": m(), "passages": [{}]}
                ],
            }

        draft = db.create_draft(payload("Rest breaks (draft)"))
        self.assertEqual(draft.draft_rev, 1)
        self.assertIn(draft.draft_id, [d.draft_id for d in db.list_drafts()])
        saved = db.save_draft(draft.draft_id, payload("Rest breaks of thirty minutes."), expect_rev=1)
        self.assertEqual(saved.draft_rev, 2)
        self._expect_error(409, "conflict", db.save_draft, draft.draft_id, payload("stale"), expect_rev=1)
        got = db.get_draft(draft.draft_id)
        self.assertEqual(got.payload["nodes"][0]["uri"], s3)
        preview = db.preview_draft(draft.draft_id)
        self.assertTrue(preview.valid, preview.raw)
        submitted = db.submit_draft(draft.draft_id)
        self.assertTrue(submitted.draft_deleted)
        self.assertIsNotNone(submitted.version("d1"))
        self._expect_error(404, "not_found", db.get_draft, draft.draft_id)

        def item(uri: str, text: str) -> dict[str, Any]:
            return {"uri": uri, "kind": "statute_section", "scope": "us/ny", "variant": "en", "text": text,
                    "source": src(uri), "state": m()}

        s310 = "/us/ny/lab/s310"
        synced = db.sync({"mode": "upsert", "items": [item(s310, "Synced text.")]}, idempotency_key="sor-sync")
        self.assertEqual(synced.counts.versions_added, 1, synced.raw)
        self.assertIsNotNone(synced.tx)
        self.assertIsNotNone(synced.version(s310, "en"))
        unchanged = db.sync({"mode": "upsert", "items": [item(s310, "Synced text.")]})
        self.assertEqual(unchanged.counts.versions_unchanged, 1, unchanged.raw)
        dry = db.sync({"mode": "upsert", "dry_run": True, "items": [item(s310, "Changed text.")]})
        self.assertTrue(dry.dry_run)
        self.assertIsNone(dry.tx)
        bulk = db.sync_bulk({"mode": "upsert", "items": [item("/us/ny/lab/s311", "Bulk synced.")]})
        self.assertEqual(bulk.counts.versions_added, 1, bulk.raw)

        storage = f"file://{self.server.dir / 'data' / 'sor'}"
        self.assertTrue(admin.unmount_database("sor").unmounted)
        mounted = admin.mount_database("sor", storage)
        self.assertTrue(mounted.mounted)
        self.assertFalse(mounted.already_mounted)
        self.assertGreaterEqual(mounted.tx, bulk.tx or 0)
        self.assertTrue(admin.mount_database("sor", storage).already_mounted)
        deleted = admin.delete_database("sor")
        self.assertTrue(deleted.deleted)
        self.assertFalse(deleted.data_deleted)
        self._expect_error(404, "not_found", admin.unmount_database, "sor")


if __name__ == "__main__":
    unittest.main()
