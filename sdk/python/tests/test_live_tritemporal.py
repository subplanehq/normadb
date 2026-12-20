"""Live tritemporal tests against the real ``normad`` binary.

Drives the assertion-time axis (``asserted_at`` / ``assertion_cutoff``)
through the public SDK surface on both reference packs:

- the motivating amendment: an original in force from 2020
  and an amendment asserted 2024-12-01, valid from 2024-01-01, read with an
  unbounded and a bounded cutoff through ``query``, ``lookup`` (current and
  history shapes), ``text``, ``traverse`` and ``replay``;
- void versions (repeal, suspension window) and their ``effective`` lists;
- K13 corrections with a ``correction`` note, logged as ``op = correct``;
- undated rows excluded under a bounded cutoff and counted in
  ``omitted.undated_versions``;
- edge ends asserted after the cutoff (``end_asserted_at``).

Uses the same server harness as ``test_live_e2e`` and is skipped only when
the binary does not exist.
"""

from __future__ import annotations

import unittest
from typing import Any

import _support
from normadb import (
    AuditRecord,
    InvalidRequestError,
    InvariantViolationError,
    LookupVersion,
    NormaClient,
    NormaError,
    PassageSpec,
)
from test_live_e2e import CLINICAL_PACK, LEGAL_PACK, NORMAD, NormadServer, whole

ANY_LIFE = ["proposed", "verified"]
AS_OF = "2024-05-01"
CUTOFF = "2024-05-01"


def _approve(server: NormadServer, db_name: str, reviewers: list[str], targets: list[tuple[str, int]]) -> None:
    for who in reviewers:
        db = server.client(who).database(db_name)
        for t in targets:
            db.review(t, verdict="approve")


def _only(lk: Any) -> list[LookupVersion]:
    """The versions of the single lookup entry (``[]`` when ``None``)."""
    entry = lk.results[0]
    return [] if entry is None else entry.versions


@unittest.skipUnless(NORMAD.is_file(), f"normad binary not built at {NORMAD} (cargo build -p normad)")
class LiveTritemporalTests(unittest.TestCase):
    server: NormadServer

    @classmethod
    def setUpClass(cls) -> None:
        cls.server = NormadServer()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.server.stop()

    def _run(self, fn: Any) -> None:
        try:
            fn()
        except NormaError as e:
            raise AssertionError(f"{e}\n--- normad log ---\n{self.server.log()}") from e


    def test_legal_tritemporal(self) -> None:
        self._run(self._legal)

    def _legal(self) -> None:
        admin = self.server.client("admin")
        db = admin.create_database("law-tt", LEGAL_PACK)
        rdb = self.server.client("reader").database("law-tt")

        S, K, U, J = "/us/ny/lab/s301", "/us/ny/lab/s302", "/us/ny/lab/s303", "/j/2024-9"
        t_orig = "Overtime premium is one and a half times the regular rate."
        t_amd = "Overtime premium is twice the regular rate after ten hours."
        t_k = "Seasonal overtime exemption for agricultural employers."
        t_u = "Undated overtime notice requirement for employers."
        t_j = "The court invalidates the overtime premium provision."
        src = "https://example.org/gazette"

        with db.batch(producer="alice", note="originals") as b:
            cs = b.changeset()
            for uri in (S, K, U):
                cs.node(uri, kind="statute_section", scope="us/ny")
            cs.node(J, kind="judgment", scope="us/ny", attrs={"decision_date": "2024-03-01"})
            v_orig = cs.version(S, text=t_orig, variant="en", valid_from="2020-01-01", asserted_at="2019-12-01",
                                tier="machine", source=src, passages=whole(t_orig))
            v_k = cs.version(K, text=t_k, variant="en", valid_from="2015-01-01", asserted_at="2014-12-01",
                             tier="machine", source=src, passages=whole(t_k))
            v_u = cs.version(U, text=t_u, variant="en", valid_from="2000-01-01", tier="machine", source=src,
                             passages=whole(t_u))
            v_j = cs.version(J, text=t_j, variant="en", valid_from="2024-03-01", asserted_at="2024-06-01",
                             tier="machine", source=src, passages=whole(t_j))
            cs.edge("invalidates", J, S, ref="inv", severity=200, source=src,
                    evidence={"version": v_j, "byte_start": 0, "byte_len": 9},
                    tier="machine", valid_from="2024-03-01", asserted_at="2024-06-01")
            b.add_changeset(cs)
        r1 = b.result
        assert r1 is not None and r1.committed
        vid_orig, vid_k, vid_u = r1.version(v_orig).id, r1.version(v_k).id, r1.version(v_u).id
        eid_inv = r1.edge("inv").id
        _approve(self.server, "law-tt", ["bob", "carol"],
                 [("version", vid_orig), ("version", vid_k), ("version", vid_u)])

        with db.batch(producer="alice", note="amendment and repeal") as b:
            cs = b.changeset()
            v_amd = cs.version(S, text=t_amd, variant="en", valid_from="2024-01-01", asserted_at="2024-12-01",
                               tier="machine", source=src, passages=whole(t_amd))
            v_rep = cs.version(K, text="", variant="en", void=True, valid_from="2023-01-01",
                               asserted_at="2022-11-01", tier="machine", source=src)
            b.add_changeset(cs)
        r2 = b.result
        assert r2 is not None and r2.committed
        vid_amd, vid_rep = r2.version(v_amd).id, r2.version(v_rep).id
        _approve(self.server, "law-tt", ["bob", "carol"], [("version", vid_amd), ("version", vid_rep)])

        q = dict(as_of=AS_OF, lifecycle=ANY_LIFE, filter={"nodes": [S]})
        pu = rdb.query("overtime premium regular rate", **q)
        self.assertIsNone(pu.context.assertion_cutoff)
        self.assertNotIn("assertion_cutoff", pu.request)
        self.assertEqual([i.version.version_id for i in pu.items], [vid_amd])
        iv = pu.items[0].version
        self.assertEqual((iv.valid_from, iv.valid_to, iv.asserted_at), ("2024-01-01", None, "2024-12-01"))
        self.assertEqual((iv.effective_from, iv.effective_to), ("2024-01-01", None))
        self.assertEqual(pu.omitted.undated_versions, 0)
        self.assertEqual(len(pu.items[0].treatment), 1)
        tr = pu.items[0].treatment[0]
        self.assertEqual((tr.edge_id, tr.kind, tr.valid_from, tr.valid_to), (eid_inv, "invalidates", "2024-03-01", None))
        self.assertEqual((tr.asserted_at, tr.end_asserted_at), ("2024-06-01", None))

        pb = rdb.query("overtime premium regular rate", assertion_cutoff=CUTOFF, **q)
        self.assertEqual(pb.request["assertion_cutoff"], CUTOFF)
        self.assertEqual(pb.context.assertion_cutoff, CUTOFF)
        self.assertEqual([i.version.version_id for i in pb.items], [vid_orig])
        bv = pb.items[0].version
        self.assertEqual((bv.asserted_at, bv.effective_from, bv.effective_to), ("2019-12-01", "2020-01-01", None))
        self.assertEqual(pb.items[0].treatment, [], "the judgment was asserted after the cutoff")
        self.assertNotEqual(pb.request_sha256, pu.request_sha256)

        early = rdb.query("overtime premium regular rate", as_of="2023-06-01", lifecycle=ANY_LIFE,
                          filter={"nodes": [S]})
        self.assertEqual(early.items[0].version.version_id, vid_orig)
        self.assertEqual(early.items[0].version.effective_to, "2024-01-01")

        rp = rdb.replay(pb.audit_record())
        self.assertIs(rp.match, True)
        self.assertEqual(rp.pack.context.assertion_cutoff, CUTOFF)
        self.assertEqual(rp.pack.request_sha256, pb.request_sha256)
        self.assertIs(rdb.replay(pu).match, True)
        nul = rdb.replay(AuditRecord(dict(pu.request, assertion_cutoff=None), pu.replay.token, pu.result_sha256))
        self.assertIs(nul.match, True)
        self.assertEqual(nul.pack.request_sha256, pu.request_sha256)
        with self.assertRaises(InvalidRequestError):
            rdb.replay(AuditRecord(dict(pu.request, assertion_cutoff=CUTOFF), pu.replay.token, pu.result_sha256))

        view = rdb.at(as_of=AS_OF, lifecycle=ANY_LIFE, assertion_cutoff=CUTOFF)
        vb = view.query("overtime premium regular rate", filter={"nodes": [S]})
        self.assertEqual(vb.result_sha256, pb.result_sha256)
        self.assertEqual(vb.request_sha256, pb.request_sha256)
        wide = view.at(assertion_cutoff=None).query("overtime premium regular rate", filter={"nodes": [S]})
        self.assertNotIn("assertion_cutoff", wide.request)
        self.assertEqual(wide.result_sha256, pu.result_sha256)
        per_call = view.query("overtime premium regular rate", filter={"nodes": [S]}, assertion_cutoff=None)
        self.assertEqual(per_call.result_sha256, pu.result_sha256)
        self.assertIs(rdb.replay(wide.audit_record()).match, True)

        lu = _only(rdb.lookup([S], as_of=AS_OF, include_text=True))
        self.assertEqual([v.version_id for v in lu], [vid_amd])
        self.assertFalse(lu[0].is_history)
        self.assertIsNone(lu[0].effective)
        self.assertEqual((lu[0].effective_from, lu[0].effective_to, lu[0].text), ("2024-01-01", None, t_amd))
        lb = rdb.lookup([S], as_of=AS_OF, assertion_cutoff=CUTOFF)
        self.assertEqual(lb.context.assertion_cutoff, CUTOFF)
        lbv = _only(lb)
        self.assertEqual([v.version_id for v in lbv], [vid_orig])
        self.assertEqual((lbv[0].asserted_at, lbv[0].effective_from, lbv[0].effective_to),
                         ("2019-12-01", "2020-01-01", None))
        self.assertTrue(lbv[0].effective_on(AS_OF))

        hu = _only(rdb.lookup([S], as_of=AS_OF, history=True))
        self.assertEqual([v.version_id for v in hu], [vid_orig, vid_amd])
        self.assertTrue(all(v.is_history and not v.void for v in hu))
        self.assertTrue(all(v.effective_from is None and v.effective_to is None for v in hu))
        self.assertEqual([e.to_dict() for e in hu[0].effective or []], [{"from": "2020-01-01", "to": "2024-01-01"}])
        self.assertEqual([e.to_dict() for e in hu[1].effective or []], [{"from": "2024-01-01", "to": None}])
        self.assertTrue(hu[0].effective_on("2023-06-01"))
        self.assertFalse(hu[0].effective_on(AS_OF))
        hb = _only(rdb.lookup([S], as_of=AS_OF, history=True, assertion_cutoff=CUTOFF))
        self.assertEqual([v.version_id for v in hb], [vid_orig], "the amendment is after the cutoff")
        self.assertEqual([e.to_dict() for e in hb[0].effective or []], [{"from": "2020-01-01", "to": None}])

        tu_orig = rdb.text(vid_orig, span=(0, 8), as_of=AS_OF)
        tu_amd = rdb.text(vid_amd, span=[(0, 8)], as_of=AS_OF)
        self.assertIsNone(tu_orig.spans[0], "the original is superseded on as_of")
        self.assertEqual(tu_amd.spans[0].text if tu_amd.spans[0] else None, "Overtime")
        tb_orig = rdb.text(vid_orig, span=(0, 8), as_of=AS_OF, assertion_cutoff=CUTOFF)
        tb_amd = rdb.text(vid_amd, span=(0, 8), as_of=AS_OF, assertion_cutoff=CUTOFF)
        self.assertEqual(tb_orig.context.assertion_cutoff, CUTOFF)
        self.assertEqual(tb_orig.spans[0].text if tb_orig.spans[0] else None, "Overtime")
        self.assertIsNone(tb_amd.spans[0])

        xu = rdb.traverse(S, direction="in", kinds=["invalidates"], as_of=AS_OF, lifecycle=ANY_LIFE)
        self.assertEqual([e.edge_id for e in xu.entries], [eid_inv])
        st = xu.entries[0].state
        self.assertEqual((st.valid_from, st.valid_to, st.asserted_at, st.end_asserted_at),
                         ("2024-03-01", None, "2024-06-01", None))
        xb = rdb.traverse(S, direction="in", kinds=["invalidates"], as_of=AS_OF, lifecycle=ANY_LIFE,
                          assertion_cutoff=CUTOFF)
        self.assertEqual(xb.context.assertion_cutoff, CUTOFF)
        self.assertEqual(xb.entries, [])

        self.assertEqual(_only(rdb.lookup([K], as_of=AS_OF)), [], "repealed from 2023-01-01")
        self.assertEqual([v.version_id for v in _only(rdb.lookup([K], as_of="2022-06-01"))], [vid_k])
        self.assertEqual([v.version_id for v in _only(rdb.lookup([K], as_of=AS_OF, assertion_cutoff="2022-06-01"))],
                         [vid_k])
        hk = _only(rdb.lookup([K], as_of=AS_OF, history=True))
        self.assertEqual([(v.version_id, v.void) for v in hk], [(vid_k, False), (vid_rep, True)])
        self.assertEqual([e.to_dict() for e in hk[0].effective or []], [{"from": "2015-01-01", "to": "2023-01-01"}])
        self.assertEqual([e.to_dict() for e in hk[1].effective or []], [{"from": "2023-01-01", "to": None}])
        self.assertFalse(hk[1].effective_on(AS_OF), "a void version is never effective content")
        self.assertIn(hk[1].text, ("", None))
        self.assertEqual(rdb.query("seasonal overtime exemption", as_of=AS_OF, filter={"nodes": [K]}).items, [])

        uu = rdb.query("overtime notice requirement", as_of=AS_OF, filter={"nodes": [U]})
        self.assertEqual([i.version.version_id for i in uu.items], [vid_u])
        self.assertIsNone(uu.items[0].version.asserted_at)
        self.assertEqual(uu.omitted.undated_versions, 0)
        ub = rdb.query("overtime notice requirement", as_of=AS_OF, assertion_cutoff=CUTOFF, filter={"nodes": [U]})
        self.assertEqual(ub.items, [])
        self.assertEqual(ub.omitted.undated_versions, 1)
        self.assertTrue(ub.has_omissions)
        self.assertIn("OMITTED: 0 ranked, 0 closure, 1 undated", ub.format_context())
        self.assertFalse(uu.has_omissions)
        self.assertNotIn("OMITTED:", uu.format_context())
        self.assertEqual(_only(rdb.lookup([U], as_of=AS_OF, assertion_cutoff=CUTOFF)), [])
        with db.batch(producer="alice") as b:
            cs = b.changeset()
            cs.state_change(("version", vid_u), asserted_at="1999-12-01")
            b.add_changeset(cs)
        ub2 = rdb.query("overtime notice requirement", as_of=AS_OF, assertion_cutoff=CUTOFF, filter={"nodes": [U]})
        self.assertEqual([i.version.version_id for i in ub2.items], [vid_u])
        self.assertEqual(ub2.omitted.undated_versions, 0)

        bad = db.batch(producer="alice")
        with self.assertRaises(InvariantViolationError) as ctx:
            with bad:
                cs = bad.changeset()
                cs.state_change(("version", vid_amd), asserted_at="2024-11-15")
                bad.add_changeset(cs)
        self.assertIn("K13", str(ctx.exception))
        self.assertEqual(bad.state, "rejected")
        with db.batch(producer="alice") as b:
            cs = b.changeset()
            cs.state_change(("version", vid_amd), asserted_at="2024-11-15",
                            correction="gazette date entered as 2024-12-01 by the extractor")
            b.add_changeset(cs)
        assert b.result is not None and b.result.committed
        lc = _only(rdb.lookup([S], as_of=AS_OF))
        self.assertEqual(lc[0].asserted_at, "2024-11-15")
        changes = list(db.changes(from_tx=(b.result.tx or 1) - 1, limit=100))
        self.assertTrue(any(c.op == "correct" and c.id == vid_amd for c in changes),
                        [(c.op, c.entity, c.id) for c in changes])


    def test_clinical_tritemporal(self) -> None:
        self._run(self._clinical)

    def _clinical(self) -> None:
        admin = self.server.client("admin")
        db = admin.create_database("clinic-tt", CLINICAL_PACK)
        rdb = self.server.client("reader").database("clinic-tt")

        DOSE, SUSP, UND, WARF = "/label/w/dosing", "/label/w/storage", "/label/w/undated", "/substance/w"
        t0 = "Initial dosing is five milligrams daily."
        t1 = "Initial dosing is two milligrams daily in the elderly."
        t_s = "Store refrigerated between two and eight degrees."
        t_u = "Undated dosing note for renal impairment."
        src = "https://example.org/label"

        with db.batch(producer="label-extractor") as b:
            cs = b.changeset()
            for uri in (DOSE, SUSP, UND):
                cs.node(uri, kind="label_section", scope="us")
            cs.node(WARF, kind="substance", scope="us")
            v0 = cs.version(DOSE, text=t0, variant="en", valid_from="2020-01-01", asserted_at="2019-12-01",
                            tier="machine", source=src, passages=whole(t0))
            vs = cs.version(SUSP, text=t_s, variant="en", valid_from="2010-01-01", asserted_at="2009-12-01",
                            tier="machine", source=src, passages=whole(t_s))
            vu = cs.version(UND, text=t_u, variant="en", valid_from="2000-01-01", tier="machine", source=src,
                            passages=whole(t_u))
            cs.edge("about_substance", DOSE, WARF, ref="hist", source=src, tier="machine",
                    valid_from="2020-01-01", valid_to="2022-01-01",
                    asserted_at="2019-12-01", end_asserted_at="2024-06-01")
            cs.edge("about_substance", SUSP, WARF, ref="open", source=src, tier="machine",
                    valid_from="2010-01-01", asserted_at="2009-12-01")
            b.add_changeset(cs)
        r1 = b.result
        assert r1 is not None and r1.committed
        vid0, vids, vidu = r1.version(v0).id, r1.version(vs).id, r1.version(vu).id
        e_hist, e_open = r1.edge("hist").id, r1.edge("open").id
        _approve(self.server, "clinic-tt", ["bob"], [("version", vid0), ("version", vids), ("version", vidu)])

        with db.batch(producer="label-extractor") as b:
            cs = b.changeset()
            v1 = cs.version(DOSE, text=t1, variant="en", valid_from="2024-01-01", asserted_at="2024-12-01",
                            tier="machine", source=src, passages=[PassageSpec(0, len(t1.encode()))])
            vv = cs.version(SUSP, text="", variant="en", void=True, valid_from="2023-01-01", valid_to="2024-01-01",
                            asserted_at="2022-12-01", tier="machine", source=src)
            b.add_changeset(cs)
        r2 = b.result
        assert r2 is not None and r2.committed
        vid1, vidv = r2.version(v1).id, r2.version(vv).id
        _approve(self.server, "clinic-tt", ["bob"], [("version", vid1), ("version", vidv)])

        q = dict(as_of=AS_OF, filter={"nodes": [DOSE]})
        pu = rdb.query("initial dosing milligrams daily", **q)
        self.assertEqual([i.version.version_id for i in pu.items], [vid1])
        self.assertEqual(pu.items[0].version.effective_from, "2024-01-01")
        pb = rdb.query("initial dosing milligrams daily", assertion_cutoff=CUTOFF, **q)
        self.assertEqual([i.version.version_id for i in pb.items], [vid0])
        self.assertIsNone(pb.items[0].version.effective_to)
        self.assertEqual(pb.context.assertion_cutoff, CUTOFF)
        self.assertIs(rdb.replay(pb.audit_record()).match, True)
        self.assertIs(rdb.replay(pu.audit_record()).match, True)

        hu = _only(rdb.lookup([DOSE], as_of=AS_OF, history=True))
        self.assertEqual([(v.version_id, [e.to_dict() for e in v.effective or []]) for v in hu],
                         [(vid0, [{"from": "2020-01-01", "to": "2024-01-01"}]),
                          (vid1, [{"from": "2024-01-01", "to": None}])])
        hb = _only(rdb.lookup([DOSE], as_of=AS_OF, history=True, assertion_cutoff=CUTOFF))
        self.assertEqual([(v.version_id, [e.to_dict() for e in v.effective or []]) for v in hb],
                         [(vid0, [{"from": "2020-01-01", "to": None}])])
        cur = _only(rdb.lookup([DOSE], as_of="2023-06-01"))
        self.assertEqual((cur[0].version_id, cur[0].effective_to), (vid0, "2024-01-01"))

        initial = rdb.text(vid1, span=(0, 7), as_of=AS_OF).spans[0]
        self.assertEqual(initial.text if initial else None, "Initial")
        self.assertIsNone(rdb.text(vid1, span=(0, 7), as_of=AS_OF, assertion_cutoff=CUTOFF).spans[0])

        self.assertEqual(_only(rdb.lookup([SUSP], as_of="2023-06-01")), [])
        self.assertEqual([v.version_id for v in _only(rdb.lookup([SUSP], as_of=AS_OF))], [vids])
        self.assertEqual([v.version_id for v in _only(rdb.lookup([SUSP], as_of="2023-06-01",
                                                                assertion_cutoff="2022-06-01"))], [vids])
        hs = _only(rdb.lookup([SUSP], as_of=AS_OF, history=True))
        by_id = {v.version_id: v for v in hs}
        self.assertTrue(by_id[vidv].void)
        self.assertFalse(by_id[vids].void)
        self.assertEqual([e.to_dict() for e in by_id[vids].effective or []],
                         [{"from": "2010-01-01", "to": "2023-01-01"}, {"from": "2024-01-01", "to": None}])
        self.assertEqual([e.to_dict() for e in by_id[vidv].effective or []],
                         [{"from": "2023-01-01", "to": "2024-01-01"}])
        cs = _only(rdb.lookup([SUSP], as_of=AS_OF))
        self.assertEqual((cs[0].effective_from, cs[0].effective_to), ("2024-01-01", None))

        day = "2023-06-01"
        xu = rdb.traverse(DOSE, direction="out", kinds=["about_substance"], as_of=day, lifecycle=ANY_LIFE)
        self.assertEqual(xu.entries, [], "the edge ended on 2022-01-01")
        xb = rdb.traverse(DOSE, direction="out", kinds=["about_substance"], as_of=day, lifecycle=ANY_LIFE,
                          assertion_cutoff=CUTOFF)
        self.assertEqual([e.edge_id for e in xb.entries], [e_hist], "its end was published after the cutoff")
        st = xb.entries[0].state
        self.assertEqual((st.valid_to, st.asserted_at, st.end_asserted_at), ("2022-01-01", "2019-12-01", "2024-06-01"))

        with db.batch(producer="label-extractor") as b:
            cs = b.changeset()
            cs.state_change(("edge", e_open), valid_to="2025-01-01", end_asserted_at="2024-11-01")
            b.add_changeset(cs)
        assert b.result is not None and b.result.committed
        xo = rdb.traverse(SUSP, direction="out", kinds=["about_substance"], as_of=AS_OF, lifecycle=ANY_LIFE)
        self.assertEqual((xo.entries[0].state.valid_to, xo.entries[0].state.end_asserted_at),
                         ("2025-01-01", "2024-11-01"))
        bad = db.batch(producer="label-extractor")
        with self.assertRaises(InvariantViolationError) as ctx:
            with bad:
                cs = bad.changeset()
                cs.state_change(("edge", e_open), end_asserted_at="2024-10-01")
                bad.add_changeset(cs)
        self.assertIn("K13", str(ctx.exception))
        with self.assertRaises(InvariantViolationError) as server:
            db.update_edge_state(e_open, valid_to="2026-01-01")
        self.assertEqual((server.exception.status, server.exception.rule), (422, "K13"))
        with db.batch(producer="label-extractor") as b:
            cs = b.changeset()
            cs.state_change(("edge", e_open), end_asserted_at="2024-10-01",
                            correction="end notice dated 2024-10-01, not 2024-11-01")
            b.add_changeset(cs)
        assert b.result is not None and b.result.committed and b.result.tx is not None
        changes = list(db.changes(from_tx=b.result.tx - 1, limit=100))
        self.assertTrue(any(c.op == "correct" and c.entity == "edge" and c.id == e_open for c in changes),
                        [(c.op, c.entity, c.id) for c in changes])

        uq = dict(as_of=AS_OF, filter={"nodes": [UND, DOSE]})
        uu = rdb.query("dosing", **uq)
        self.assertEqual(uu.omitted.undated_versions, 0)
        self.assertIn(vidu, [i.version.version_id for i in uu.items])
        ub = rdb.query("dosing", assertion_cutoff=CUTOFF, **uq)
        self.assertNotIn(vidu, [i.version.version_id for i in ub.items])
        self.assertEqual(ub.omitted.undated_versions, 1)
        self.assertIs(rdb.replay(ub.audit_record()).match, True)
        self.assertTrue(db.admin.verify().passed)


    def test_invalid_cutoff_is_rejected_locally(self) -> None:
        c: NormaClient = self.server.client("reader")
        with self.assertRaises(InvalidRequestError) as ctx:
            c.database("whatever").lookup(["/x"], assertion_cutoff="May 2024")
        self.assertIn("assertion_cutoff", str(ctx.exception))
        self.assertEqual((ctx.exception.status, ctx.exception.param), (None, "assertion_cutoff"))
        with self.assertRaises(InvalidRequestError):
            c.database("whatever").at(assertion_cutoff="May 2024")


if __name__ == "__main__":
    unittest.main()
