"""ChangeSet local validation, refs, wire forms, chunking and outcome handles."""

from __future__ import annotations

import base64
import struct
import unittest

from _support import ServerTestCase

from normadb import (
    ChangeSet,
    InvalidRequestError,
    InvariantViolationError,
    ItemHandle,
    LocalRef,
    MutationOutcome,
    PassageSpec,
    chunk_paragraphs,
    chunk_text,
)

TEXT = "Héllo wörld.\n\n  Second paragraph €.  \n \n\nThird"


def _cs() -> ChangeSet:
    cs = ChangeSet(producer="extractor", producer_version="2.0")
    cs.node("/a", kind="statute_section", scope="us/ny")
    return cs


def _version(cs: ChangeSet, **kw: object) -> LocalRef:
    args: dict[str, object] = {"text": TEXT, "tier": "machine", "source": "https://gazette.example/a"}
    args.update(kw)
    return cs.version("/a", **args)


class RefTests(unittest.TestCase):
    def test_generated_refs_and_caller_refs(self) -> None:
        cs = _cs()
        self.assertEqual(_version(cs), LocalRef("version", "~v1"))
        self.assertEqual(_version(cs, ref="mine"), LocalRef("version", "mine"))
        self.assertEqual(_version(cs), LocalRef("version", "~v2"))
        e = cs.edge("cites", "/a", "/b", tier="machine", source="s")
        m = cs.mention(LocalRef("version", "~v1"), byte_start=0, byte_len=6, surface="Héllo", source="s")
        self.assertEqual((e.ref, m.ref), ("~e1", "~m1"))
        self.assertEqual(cs.refs(), {"versions": ["~v1", "mine", "~v2"], "edges": ["~e1"], "mentions": ["~m1"]})

    def test_reserved_and_duplicate_refs_are_refused(self) -> None:
        cs = _cs()
        _version(cs, ref="v")
        for bad in ("~v9", "v", ""):
            with self.subTest(ref=bad), self.assertRaises(InvalidRequestError) as cm:
                _version(cs, ref=bad)
            self.assertEqual(cm.exception.param, "ref")
            self.assertEqual(cm.exception.code, "invalid_request")

    def test_a_refused_row_leaves_the_set_unchanged(self) -> None:
        cs = _cs()
        before = cs.to_mutate()
        with self.assertRaises(InvariantViolationError):
            _version(cs, passages=[PassageSpec(0, 2)])
        with self.assertRaises(InvalidRequestError):
            _version(cs, tier="")
        self.assertEqual(cs.to_mutate(), before)
        self.assertEqual(_version(cs).ref, "~v1")


class ValidationTests(unittest.TestCase):
    def assertRule(self, rule: str, param_prefix: str, fn: object) -> None:
        with self.assertRaises(InvariantViolationError) as cm:
            fn()
        e = cm.exception
        self.assertEqual((e.code, e.rule, e.status), ("invariant_violation", rule, None))
        self.assertTrue((e.param or "").startswith(param_prefix), e.param)

    def test_k4_spans_on_char_boundaries_and_in_bounds(self) -> None:
        cs = _cs()
        n = len(TEXT.encode())
        self.assertRule("K4", "versions[0].passages[0]", lambda: _version(cs, passages=[PassageSpec(0, 2)]))
        self.assertRule("K4", "versions[0].passages[0]", lambda: _version(cs, passages=[PassageSpec(0, n + 1)]))
        self.assertRule("K4", "versions[0].evidence[0]",
                        lambda: _version(cs, ref="x", evidence=[({"ref": "x"}, 0, 2)]))
        v = _version(cs, passages=[PassageSpec(0, n)])
        self.assertRule("K4", "mentions[0]", lambda: cs.mention(v, byte_start=2, byte_len=1, surface="é", source="s"))
        self.assertRule("K4", "edges[0].evidence",
                        lambda: cs.edge("cites", "/a", "/b", tier="machine", source="s", evidence=(v, n, 1)))
        cs.mention(12345, byte_start=1, byte_len=2, surface="é", source="s")
        self.assertEqual(len(cs.rows("mentions")), 1)

    def test_k13_correction_notes(self) -> None:
        cs = _cs()
        self.assertRule("K13", "state_changes[0].correction",
                        lambda: cs.state_change(("version", 1), valid_to="2030-01-01", correction=" "))
        self.assertRule("K13", "state_changes[0].correction",
                        lambda: cs.state_change(("version", 1), valid_to="2030-01-01", correction=""))
        cs.state_change(("version", 1), valid_to="2030-01-01")
        cs.state_change(("version", 1), valid_to="2030-01-01", correction="Amended by 2025 session law")
        cs.state_change(("version", 1), valid_to=None)
        cs.state_change(("edge", 2), valid_to="2030-01-01", end_asserted_at="2030-02-01")
        cs.state_change(("version", 1), lifecycle="verified")
        self.assertEqual(len(cs.rows("state_changes")), 5)

    def test_k14_edge_end_bounds(self) -> None:
        cs = _cs()
        self.assertRule("K14", "edges[0].state.end_asserted_at",
                        lambda: cs.edge("cites", "/a", "/b", tier="machine", source="s", end_asserted_at="2024-01-01"))
        self.assertRule("K14", "edges[0].state.end_asserted_at",
                        lambda: cs.edge("cites", "/a", "/b", tier="machine", source="s", valid_to="2025-01-01",
                                        asserted_at="2024-06-01", end_asserted_at="2024-01-01"))
        self.assertRule("K14", "state_changes[0].set.end_asserted_at",
                        lambda: cs.state_change(("edge", 1), asserted_at="2024-06-01", end_asserted_at="2024-01-01"))
        cs.edge("cites", "/a", "/b", tier="machine", source="s", valid_to="2025-01-01", asserted_at="2024-06-01",
                end_asserted_at="2025-01-02")

    def test_k15_void_versions(self) -> None:
        cs = _cs()
        self.assertRule("K15", "versions[0]", lambda: _version(cs, void=True))
        self.assertRule("K15", "versions[0]", lambda: _version(cs, text="", void=True, passages=[PassageSpec(0, 0)]))
        v = _version(cs, text="", void=True)
        self.assertRule("K15", "passages[0]", lambda: cs.passage(v, seq=0, byte_start=0, byte_len=0))
        self.assertTrue(cs.rows("versions")[0]["void"])

    def test_shape_errors_are_invalid_request(self) -> None:
        cs = _cs()
        cases = {
            "versions[0].source": lambda: ChangeSet().version("/a", text="t", tier="machine", source="s"),
            "versions[0].state.valid_from": lambda: _version(cs, valid_from="2024-13"),
            "edges[0]": lambda: cs.edge("cites", "/a", tier="machine", source="s"),
            "reviews[0].verdict": lambda: cs.review(("version", 1), verdict="maybe"),
            "state_changes[0].set": lambda: cs.state_change(("version", 1)),
            "erasures[0].target": lambda: cs.erasure(("passage", 1), reason="r"),
        }
        for param, fn in cases.items():
            with self.subTest(param=param), self.assertRaises(InvalidRequestError) as cm:
                fn()
            self.assertTrue((cm.exception.param or "").startswith(param), cm.exception.param)
        with self.assertRaises(InvalidRequestError):
            ChangeSet().to_mutate()


class WireFormTests(unittest.TestCase):
    def test_mutate_body(self) -> None:
        cs = _cs()
        v = _version(cs, variant="en", valid_from="2019-01-01", asserted_at="2018-11-20",
                     passages=[PassageSpec(0, 5, {"default": [1.0, 2.0]})])
        cs.edge("cites", "/a", "/b", tier="machine", source={"uri": "s", "locator": "p. 1"}, evidence=(v, 0, 5))
        cs.state_change(("version", 9), lifecycle="verified", expect_state_hash="h", state_note="ok")
        cs.review(v, verdict="approve")
        cs.erasure(("node", 4), reason="gdpr")
        body = cs.to_mutate()
        self.assertEqual((body["producer"], body["producer_version"]), ("extractor", "2.0"))
        ver = body["versions"][0]
        self.assertEqual(ver["source"], {"uri": "https://gazette.example/a", "producer": "extractor",
                                         "producer_version": "2.0"})
        self.assertEqual(ver["state"], {"tier": "machine", "valid_from": "2019-01-01", "asserted_at": "2018-11-20"})
        vec = base64.b64encode(struct.pack("<2f", 1.0, 2.0)).decode()
        self.assertEqual(ver["passages"], [{"seq": 0, "byte_start": 0, "byte_len": 5, "vectors": {"default": vec}}])
        self.assertEqual(body["edges"][0]["evidence"], {"version": {"ref": "~v1"}, "byte_start": 0, "byte_len": 5})
        self.assertEqual(body["edges"][0]["source"]["locator"], "p. 1")
        self.assertEqual(body["reviews"], [{"target": {"type": "version", "ref": "~v1"}, "verdict": "approve"}])
        self.assertEqual(body["erasures"], [{"target": {"type": "node", "id": 4}, "reason": "gdpr"}])
        body["nodes"].clear()
        self.assertEqual(len(cs.rows("nodes")), 1)

    def test_batch_tables_flatten_passages_and_refuse_mutate_only_members(self) -> None:
        cs = _cs()
        _version(cs, passages=[PassageSpec(0, 5), PassageSpec(7, 3, seq=9)])
        tables = cs.to_tables()
        self.assertNotIn("passages", tables["versions"][0])
        self.assertEqual(tables["passages"], [{"version": {"ref": "~v1"}, "seq": 0, "byte_start": 0, "byte_len": 5},
                                              {"version": {"ref": "~v1"}, "seq": 9, "byte_start": 7, "byte_len": 3}])
        cs.state_change(("version", 1), lifecycle="verified", expect_state_hash="h")
        with self.assertRaises(InvalidRequestError) as cm:
            cs.to_tables()
        self.assertEqual(cm.exception.param, "state_changes[0].expect_state_hash")


class ChunkingTests(unittest.TestCase):
    def test_chunk_paragraphs_exact_utf8_spans(self) -> None:
        data = TEXT.encode()
        specs = chunk_paragraphs(TEXT)
        self.assertEqual([data[s.byte_start:s.byte_start + s.byte_len].decode() for s in specs],
                         ["Héllo wörld.", "Second paragraph €.", "Third"])
        self.assertEqual(chunk_paragraphs("\n\n  \n"), [])
        self.assertEqual(chunk_paragraphs("one\ntwo"), [PassageSpec(0, 7)])

    def test_chunk_paragraphs_embed(self) -> None:
        seen: list[str] = []

        def embed(t: str) -> list[float]:
            seen.append(t)
            return [float(len(t))]

        specs = chunk_paragraphs("ab\n\ncd", embed=embed)
        self.assertEqual(seen, ["ab", "cd"])
        self.assertEqual(specs[0].vectors, {"default": [2.0]})
        multi = chunk_paragraphs("ab", embed=lambda t: {"dense": [1.0], "sparse": [0.0]})
        self.assertEqual(multi[0].vectors, {"dense": [1.0], "sparse": [0.0]})

    def test_chunk_text_windows(self) -> None:
        text = "aéb€c" * 3
        data = text.encode()
        specs = chunk_text(text, 4)
        self.assertTrue(all(s.byte_len <= 4 for s in specs))
        self.assertEqual(b"".join(data[s.byte_start:s.byte_start + s.byte_len] for s in specs), data)
        for s in specs:
            data[s.byte_start:s.byte_start + s.byte_len].decode()
        with self.assertRaises(InvalidRequestError):
            chunk_text(text, 3)

    def test_chunks_feed_a_version(self) -> None:
        cs = _cs()
        _version(cs, passages=chunk_paragraphs(TEXT))
        _version(cs, passages=chunk_text(TEXT, 7))
        self.assertEqual(len(cs.rows("versions")[1]["passages"]), len(chunk_text(TEXT, 7)))


class OutcomeTests(ServerTestCase):
    def test_version_and_edge_handles(self) -> None:
        out = MutationOutcome.from_dict({
            "tx": 12,
            "assigned": {"nodes": {"/a": 1}, "versions": {"~v1": 220145}, "edges": {"~e1": 77}, "mentions": {"~m1": 5}},
            "state_hashes": {"versions": {"220145": "sh-v"}, "edges": {"77": "sh-e"}},
        })
        self.assertEqual(out.version(LocalRef("version", "~v1")), ItemHandle("version", 220145, "sh-v"))
        self.assertEqual(out.edge("~e1"), ItemHandle("edge", 77, "sh-e"))
        self.assertEqual((out.node("/a"), out.mention("~m1")), (1, 5))
        with self.assertRaises(KeyError):
            out.version("~v2")
        self.assertEqual(out.version("~v1").target(), {"type": "version", "id": 220145})

    def test_handles_feed_follow_up_writes(self) -> None:
        self.server.route("PATCH", r"/v1/db/ny-law/versions/(\d+)/state", {"tx": 13})
        self.server.route("POST", "/v1/db/ny-law/reviews", {"tx": 14, "targets": []})
        h = ItemHandle("version", 220145, "sh-v")
        self.db.update_version_state(h.id, valid_to="2030-01-01", correction="Amended", expect_state_hash=h.state_hash)
        self.assertEqual(self.last().json, {"set": {"valid_to": "2030-01-01"}, "correction": "Amended",
                                            "expect_state_hash": "sh-v"})
        self.db.review(h, verdict="approve", note="ok")
        self.assertEqual(self.last().json, {"reviews": [{"target": {"type": "version", "id": 220145},
                                                         "verdict": "approve", "note": "ok"}], "apply": True})

    def test_update_state_k13_is_local(self) -> None:
        with self.assertRaises(InvariantViolationError) as cm:
            self.db.update_version_state(1, valid_to="2030-01-01", correction="  ")
        self.assertEqual((cm.exception.rule, cm.exception.status), ("K13", None))
        with self.assertRaises(InvariantViolationError):
            self.db.update_edge_state(1, valid_to="2030-01-01", correction="")
        self.assertEqual(self.server.requests, [])


if __name__ == "__main__":
    unittest.main()
