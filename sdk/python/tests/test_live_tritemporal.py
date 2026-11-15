"""Live tritemporal tests against the real ``normad`` binary.

Drives the assertion-time axis (``asserted_at`` / ``assertion_cutoff``)
through the public SDK surface on both reference packs:

- the motivating amendment (spec plan §6.1): an original in force from 2020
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
from normadb import Client, InvalidRequestError, InvariantViolationError, LookupVersion, NormaApiError
from test_live_e2e import CLINICAL_PACK, LEGAL_PACK, NORMAD, NormadServer

ANY_LIFE = ["proposed", "verified"]
AS_OF = "2024-05-01"
CUTOFF = "2024-05-01"


def _approve(server: NormadServer, db_name: str, reviewers: list[str], targets: list[tuple[str, int]]) -> None:
    for who in reviewers:
        server.client(who).database(db_name).reviews(
            [{"target": t, "verdict": "approve"} for t in targets], apply=True
        )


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
        except NormaApiError as e:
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
            for uri in (S, K, U):
                b.nodes.add(uri, "statute_section", "us/ny")
            b.nodes.add(J, "judgment", "us/ny", attrs={"decision_date": "2024-03-01"})
            v_orig = b.versions.add(S, t_orig, "en", valid_from="2020-01-01", asserted_at="2019-12-01",
                                    tier="machine", source=src)
            v_k = b.versions.add(K, t_k, "en", valid_from="2015-01-01", asserted_at="2014-12-01",
                                 tier="machine", source=src)
            v_u = b.versions.add(U, t_u, "en", valid_from="2000-01-01", tier="machine", source=src)
            v_j = b.versions.add(J, t_j, "en", valid_from="2024-03-01", asserted_at="2024-06-01",
                                 tier="machine", source=src)
            for v, t in ((v_orig, t_orig), (v_k, t_k), (v_u, t_u), (v_j, t_j)):
                b.passages.add(v, 0, 0, len(t.encode()))
            b.edges.add("invalidates", J, S, ref="inv", severity=200, source=src,
                        evidence={"version": v_j, "byte_start": 0, "byte_len": 9},
                        tier="machine", valid_from="2024-03-01", asserted_at="2024-06-01")
        r1 = b.result
        assert r1 is not None and r1.committed
        vid_orig, vid_k, vid_u = r1.id_of(v_orig), r1.id_of(v_k), r1.id_of(v_u)
        eid_inv = r1.assigned["edges"]["inv"]
        assert vid_orig is not None and vid_k is not None and vid_u is not None
        _approve(self.server, "law-tt", ["bob", "carol"],
                 [("version", vid_orig), ("version", vid_k), ("version", vid_u)])

        with db.batch(producer="alice", note="amendment and repeal") as b:
            v_amd = b.versions.add(S, t_amd, "en", valid_from="2024-01-01", asserted_at="2024-12-01",
                                   tier="machine", source=src)
            b.passages.add(v_amd, 0, 0, len(t_amd.encode()))
            v_rep = b.versions.add(K, "", "en", void=True, valid_from="2023-01-01", asserted_at="2022-11-01",
                                   tier="machine", source=src)
        r2 = b.result
        assert r2 is not None and r2.committed
        vid_amd, vid_rep = r2.id_of(v_amd), r2.id_of(v_rep)
        assert vid_amd is not None and vid_rep is not None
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
        raw = dict(pu.request, assertion_cutoff=None)
        nul = rdb.replay(raw, token=pu.replay.token, expect_result_sha256=pu.result_sha256)
        self.assertIs(nul.match, True)
        self.assertEqual(nul.pack.request_sha256, pu.request_sha256)
        with self.assertRaises(InvalidRequestError):
            rdb.replay(pu.audit_record(), assertion_cutoff=CUTOFF)
        self.assertIs(rdb.replay(pb.audit_record(), assertion_cutoff=CUTOFF).match, True)
        self.assertIs(rdb.replay(pu.audit_record(), assertion_cutoff=None).match, True)

        lu = _only(rdb.lookup([S], as_of=AS_OF))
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

        def span(vid: int) -> dict[str, int]:
            return {"version_id": vid, "byte_start": 0, "byte_len": 8}

        tu = rdb.text([span(vid_orig), span(vid_amd)], as_of=AS_OF)
        self.assertIsNone(tu.spans[0], "the original is superseded on as_of")
        self.assertEqual(tu.spans[1].text if tu.spans[1] else None, "Overtime")
        tb = rdb.text([span(vid_orig), span(vid_amd)], as_of=AS_OF, assertion_cutoff=CUTOFF)
        self.assertEqual(tb.context.assertion_cutoff, CUTOFF)
        self.assertEqual(tb.spans[0].text if tb.spans[0] else None, "Overtime")
        self.assertIsNone(tb.spans[1])

        xu = rdb.traverse(S, "in", edge_kinds=["invalidates"], as_of=AS_OF, lifecycle=ANY_LIFE)
        self.assertEqual([e.edge_id for e in xu.entries], [eid_inv])
        st = xu.entries[0].state
        self.assertEqual((st.valid_from, st.valid_to, st.asserted_at, st.end_asserted_at),
                         ("2024-03-01", None, "2024-06-01", None))
        xb = rdb.traverse(S, "in", edge_kinds=["invalidates"], as_of=AS_OF, lifecycle=ANY_LIFE,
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
        self.assertEqual(_only(rdb.lookup([U], as_of=AS_OF, assertion_cutoff=CUTOFF)), [])
        with db.batch(producer="alice") as b:
            b.state_changes.add(("version", vid_u), asserted_at="1999-12-01")
        ub2 = rdb.query("overtime notice requirement", as_of=AS_OF, assertion_cutoff=CUTOFF, filter={"nodes": [U]})
        self.assertEqual([i.version.version_id for i in ub2.items], [vid_u])
        self.assertEqual(ub2.omitted.undated_versions, 0)

        bad = db.batch(producer="alice")
        with self.assertRaises(InvariantViolationError) as ctx:
            with bad:
                bad.state_changes.add(("version", vid_amd), asserted_at="2024-11-15")
        self.assertIn("K13", str(ctx.exception))
        with db.batch(producer="alice") as b:
            b.state_changes.add(("version", vid_amd), asserted_at="2024-11-15",
                                correction="gazette date entered as 2024-12-01 by the extractor")
        assert b.result is not None and b.result.committed
        lc = _only(rdb.lookup([S], as_of=AS_OF))
        self.assertEqual(lc[0].asserted_at, "2024-11-15")
        changes = db.changes(from_tx=(b.result.tx or 1) - 1, limit=100).changes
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
            for uri in (DOSE, SUSP, UND):
                b.nodes.add(uri, "label_section", "us")
            b.nodes.add(WARF, "substance", "us")
            v0 = b.versions.add(DOSE, t0, "en", valid_from="2020-01-01", asserted_at="2019-12-01",
                                tier="machine", source=src)
            vs = b.versions.add(SUSP, t_s, "en", valid_from="2010-01-01", asserted_at="2009-12-01",
                                tier="machine", source=src)
            vu = b.versions.add(UND, t_u, "en", valid_from="2000-01-01", tier="machine", source=src)
            for v, t in ((v0, t0), (vs, t_s), (vu, t_u)):
                b.passages.add(v, 0, 0, len(t.encode()))
            b.edges.add("about_substance", DOSE, WARF, ref="hist", source=src, tier="machine",
                        valid_from="2020-01-01", valid_to="2022-01-01",
                        asserted_at="2019-12-01", end_asserted_at="2024-06-01")
            b.edges.add("about_substance", SUSP, WARF, ref="open", source=src, tier="machine",
                        valid_from="2010-01-01", asserted_at="2009-12-01")
        r1 = b.result
        assert r1 is not None and r1.committed
        vid0, vids, vidu = r1.id_of(v0), r1.id_of(vs), r1.id_of(vu)
        assert vid0 is not None and vids is not None and vidu is not None
        e_hist, e_open = r1.assigned["edges"]["hist"], r1.assigned["edges"]["open"]
        _approve(self.server, "clinic-tt", ["bob"], [("version", vid0), ("version", vids), ("version", vidu)])

        with db.batch(producer="label-extractor") as b:
            v1 = b.versions.add(DOSE, t1, "en", valid_from="2024-01-01", asserted_at="2024-12-01",
                                tier="machine", source=src)
            b.passages.add(v1, 0, 0, len(t1.encode()))
            vv = b.versions.add(SUSP, "", "en", void=True, valid_from="2023-01-01", valid_to="2024-01-01",
                                asserted_at="2022-12-01", tier="machine", source=src)
        r2 = b.result
        assert r2 is not None and r2.committed
        vid1, vidv = r2.id_of(v1), r2.id_of(vv)
        assert vid1 is not None and vidv is not None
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

        sp = [{"version_id": vid1, "byte_start": 0, "byte_len": 7}]
        self.assertEqual(rdb.text(sp, as_of=AS_OF).spans[0].text, "Initial")
        self.assertIsNone(rdb.text(sp, as_of=AS_OF, assertion_cutoff=CUTOFF).spans[0])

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
        xu = rdb.traverse(DOSE, "out", edge_kinds=["about_substance"], as_of=day, lifecycle=ANY_LIFE)
        self.assertEqual(xu.entries, [], "the edge ended on 2022-01-01")
        xb = rdb.traverse(DOSE, "out", edge_kinds=["about_substance"], as_of=day, lifecycle=ANY_LIFE,
                          assertion_cutoff=CUTOFF)
        self.assertEqual([e.edge_id for e in xb.entries], [e_hist], "its end was published after the cutoff")
        st = xb.entries[0].state
        self.assertEqual((st.valid_to, st.asserted_at, st.end_asserted_at), ("2022-01-01", "2019-12-01", "2024-06-01"))

        with db.batch(producer="label-extractor") as b:
            b.state_changes.add(("edge", e_open), valid_to="2025-01-01", end_asserted_at="2024-11-01")
        assert b.result is not None and b.result.committed
        xo = rdb.traverse(SUSP, "out", edge_kinds=["about_substance"], as_of=AS_OF, lifecycle=ANY_LIFE)
        self.assertEqual((xo.entries[0].state.valid_to, xo.entries[0].state.end_asserted_at),
                         ("2025-01-01", "2024-11-01"))
        bad = db.batch(producer="label-extractor")
        with self.assertRaises(InvariantViolationError) as ctx:
            with bad:
                bad.state_changes.add(("edge", e_open), end_asserted_at="2024-10-01")
        self.assertIn("K13", str(ctx.exception))
        with db.batch(producer="label-extractor") as b:
            b.state_changes.add(("edge", e_open), end_asserted_at="2024-10-01",
                                correction="end notice dated 2024-10-01, not 2024-11-01")
        assert b.result is not None and b.result.committed and b.result.tx is not None
        changes = db.changes(from_tx=b.result.tx - 1, limit=100).changes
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
        self.assertTrue(db.verify().passed)


    def test_invalid_cutoff_is_rejected_locally(self) -> None:
        c: Client = self.server.client("reader")
        with self.assertRaises(Exception) as ctx:
            c.database("whatever").lookup(["/x"], assertion_cutoff="May 2024")
        self.assertIn("assertion_cutoff", str(ctx.exception))


if __name__ == "__main__":
    unittest.main()
