"""Cross-SDK HTTP contract test against a live ``normad`` binary.

Executes the declarative fixture in ``conformance/http-contract/fixtures.json``
through the public Python SDK: database creation, head monotonicity, interactive
mutate idempotency, lookup, text, query, exact replay, and typed error shapes.

The binary is ``$NORMAD_BIN`` or ``<repo>/target/debug/normad``; the test is
skipped only when that file does not exist.
"""

from __future__ import annotations

import json
import unittest
from pathlib import Path
from typing import Any, Callable

import _support
from normadb import ChangeSet, InvalidRequestError, InvariantViolationError, NormaError, NotFoundError, PassageSpec
from test_live_e2e import NORMAD, NormadServer

REPO = Path(__file__).resolve().parents[3]
FIXTURE_PATH = REPO / "conformance" / "http-contract" / "fixtures.json"
FIXTURE: dict[str, Any] = json.loads(FIXTURE_PATH.read_text(encoding="utf-8"))


@unittest.skipUnless(NORMAD.is_file(), f"normad binary not built at {NORMAD} (cargo build -p normad)")
class HttpContractTests(unittest.TestCase):
    server: NormadServer

    @classmethod
    def setUpClass(cls) -> None:
        cls.server = NormadServer()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.server.stop()

    def _expect_error(self, case: dict[str, Any], expected_type: type[NormaError], call: Callable[[], Any]) -> None:
        with self.assertRaises(NormaError, msg=case["name"]) as ctx:
            call()
        error = ctx.exception
        self.assertIsInstance(error, expected_type, case["name"])
        self.assertEqual((error.status, error.code), (case["status"], case["code"]), case["name"])
        for field in ("rule", "param"):
            if field in case:
                self.assertEqual(getattr(error, field), case[field], f"{case['name']}: {field}")
        self.assertIsNotNone(error.request_id)

    def test_http_contract_fixture(self) -> None:
        try:
            self._contract()
        except NormaError as e:
            raise AssertionError(f"{e}\n--- normad log ---\n{self.server.log()}") from e

    def _contract(self) -> None:
        fixture = FIXTURE
        self.assertEqual(fixture["contract"], "http-v1")
        pack_toml = (REPO / fixture["pack_path"]).read_text(encoding="utf-8")
        admin = self.server.client("admin")
        created = admin.create_database(fixture["database"], pack_toml, start_committer=True)
        self.assertEqual(created.created.get("name"), fixture["database"])
        self.assertEqual(created.created.get("pack", {}).get("id"), fixture["pack_id"])
        db = admin.database(fixture["database"])

        head_before = db.admin.head()
        self.assertGreaterEqual(head_before.tx, 1)
        self.assertEqual(head_before.pack.get("id"), fixture["pack_id"])

        seed = fixture["seed"]
        node = seed["node"]
        version = seed["version"]
        passage = seed["passage"]
        source = version["source"]
        cs = ChangeSet(producer=fixture["producer"])
        cs.node(node["uri"], kind=node["kind"], scope=node["scope"])
        ref = cs.version(
            node["uri"],
            ref=version["ref"],
            variant=version["variant"],
            title=version["title"],
            text=version["text"],
            source={"uri": source["uri"], "producer": source["producer"]},
            tier=version["tier"],
            valid_from=version["valid_from"],
            asserted_at=version["asserted_at"],
            passages=[PassageSpec(passage["byte_start"], passage["byte_len"], seq=passage["seq"])],
        )
        self.assertEqual(ref.ref, version["ref"])
        key = seed["idempotency_key"]
        first = db.mutate(cs, idempotency_key=key)
        self.assertFalse(first.idempotent_replay)
        self.assertIsNotNone(first.tx)
        assert first.tx is not None
        self.assertGreater(first.tx, head_before.tx)
        handle = first.version(ref)
        version_id = handle.id
        state_hash = handle.state_hash
        self.assertIsNotNone(state_hash)
        self.assertEqual(first.state_hashes.version(version_id), state_hash)

        head_after = db.admin.head()
        self.assertGreaterEqual(head_after.tx, first.tx)
        self.assertGreater(head_after.tx, head_before.tx)

        again = db.mutate(cs, idempotency_key=key)
        self.assertTrue(again.idempotent_replay)
        self.assertEqual(again.tx, first.tx)
        self.assertEqual(again.version(version["ref"]).id, version_id)
        self.assertEqual(db.admin.head().tx, head_after.tx)

        as_of = fixture["as_of"]
        cutoff = fixture["assertion_cutoff"]
        lifecycle = fixture["lifecycle"]
        view = db.at(as_of=as_of, assertion_cutoff=cutoff, lifecycle=lifecycle)

        looked = view.lookup([node["uri"]], include_text=True)
        self.assertEqual(looked.context.as_of, as_of)
        self.assertEqual(looked.context.assertion_cutoff, cutoff)
        self.assertEqual(len(looked.results), 1)
        entry = looked.results[0]
        assert entry is not None
        self.assertEqual(entry.node.uri, node["uri"])
        self.assertEqual(len(entry.versions), 1)
        found = entry.versions[0]
        self.assertEqual(found.version_id, version_id)
        self.assertEqual(found.variant, version["variant"])
        self.assertEqual(found.title, version["title"])
        self.assertEqual(found.valid_from, version["valid_from"])
        self.assertEqual(found.asserted_at, version["asserted_at"])
        self.assertEqual(found.lifecycle, "proposed")
        self.assertEqual(found.tier, version["tier"])
        self.assertEqual(found.source.uri, source["uri"])
        self.assertEqual(found.source.producer, source["producer"])
        self.assertEqual(found.state_hash, state_hash)
        self.assertEqual(found.text, version["text"])
        got = view.get(node["uri"])
        assert got is not None
        self.assertEqual(got.versions[0].version_id, version_id)

        fetched = view.text(version_id, span=(passage["byte_start"], passage["byte_len"]))
        self.assertEqual(fetched.context.as_of, as_of)
        self.assertEqual(len(fetched.spans), 1)
        span = fetched.spans[0]
        assert span is not None
        self.assertEqual(span.span.version_id, version_id)
        self.assertEqual(span.span.byte_start, passage["byte_start"])
        self.assertEqual(span.span.byte_len, passage["byte_len"])
        self.assertEqual(span.text, version["text"])
        self.assertEqual(len(span.text.encode("utf-8")), version["byte_len"])

        qtext = fixture["query"]["text"]
        pack = view.query(qtext, filter={"nodes": [node["uri"]]}, top_k=fixture["query"]["top_k"])
        self.assertEqual(pack.normadb, fixture["api_version"])
        self.assertEqual(pack.context.as_of, as_of)
        self.assertEqual(pack.context.assertion_cutoff, cutoff)
        self.assertEqual([item.node.uri for item in pack.items], [node["uri"]])
        self.assertEqual(pack.items[0].version.version_id, version_id)
        self.assertEqual(pack.items[0].version.lifecycle, "proposed")
        replay = db.replay(pack.audit_record())
        self.assertIs(replay.match, True)
        self.assertEqual(replay.pack.result_sha256, pack.result_sha256)

        for case in fixture["errors"]:
            target = admin.database(case["database"])
            operation = case["operation"]
            if operation == "query":
                self._expect_error(case, NotFoundError,
                                   lambda t=target: t.at(as_of=as_of, lifecycle=lifecycle).query(qtext))
            elif operation == "lookup":
                self._expect_error(case, NotFoundError,
                                   lambda t=target: t.lookup([node["uri"]], as_of=as_of, lifecycle=lifecycle))
            elif operation == "compact":
                self._expect_error(case, InvalidRequestError,
                                   lambda t=target, c=case: t.admin.compact(all=False, segment_ids=list(c["segment_ids"])))
            elif operation == "update_version_state":
                self._expect_error(case, InvariantViolationError,
                                   lambda t=target, c=case: t.update_version_state(version_id, valid_to=c["valid_to"]))
            elif operation == "mutate_state_change":
                change = ChangeSet(producer=fixture["producer"])
                change.state_change(("version", version_id), valid_to=case["valid_to"])
                self._expect_error(case, InvariantViolationError, lambda t=target, c=change: t.mutate(c))
            else:
                self.fail(f"unknown error operation {operation!r}")

if __name__ == "__main__":
    unittest.main()
