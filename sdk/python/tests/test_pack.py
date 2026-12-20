"""EvidencePack helpers and the exact format_context text."""

from __future__ import annotations

import copy
import json
import unittest
from pathlib import Path
from typing import Any

from _support import evidence_pack

from normadb import AuditRecord, EvidencePack


def _pack() -> dict[str, Any]:
    d = evidence_pack()
    d["context"]["tx"] = 7
    item = d["items"][0]
    item["passages"] = [
        {"seq": 0, "span": {"byte_start": 0, "byte_len": 10}, "text": "line one\nline two", "truncated": True},
        {"seq": 1, "span": {"byte_start": 20, "byte_len": 3}, "text": "end", "truncated": False},
    ]
    item["treatment"][0]["severity"] = 0
    item["reasons"] = []
    item["restricted_context_omitted"] = True
    second = copy.deepcopy(item)
    second.update(rank=2, verification_required=False, restricted_context_omitted=False, treatment=[], passages=[])
    second["version"].update(valid_from=None, effective_from=None, tier=None, valid_to="2030-01-01",
                             effective_to="2025-01-01")
    second["version"]["source"] = {"uri": "https://other.example", "producer": "statute-extractor"}
    d["items"].append(second)
    d["omitted"] = {
        "items": [{"rank": 3, "uri": "/x", "node_id": 1, "version_id": 2,
                   "scores": {"final": 1000, "base": 1000, "rrf": 900, "channels": {"lexical": {"rank": 3, "score": 1000}}}}],
        "closure": [
            {"rank": 1, "rule": "definitions", "required": True, "uri": "/us/ny/lab/s190", "node_id": 10,
             "version_id": 20, "reason": "budget"},
            {"rank": 1, "rule": "see_also", "required": False, "uri": "/y", "node_id": 11, "version_id": 21,
             "reason": "budget"},
        ],
        "undated_versions": 4,
    }
    return d


EXPECTED = "\n".join([
    "NormaDB evidence | tx 7 | as_of 2024-03-01 | assertion_cutoff none | pack legal@1.0.0",
    "",
    "[1] /us/ny/lab/s201 | version 9007199254753337 | en | valid 2019-01-01..open | effective 2019-01-01..open"
    " | tier counsel | verified",
    "source: https://gazette.example/201 (p. 14)",
    "WARNING: 3 by /us/ny/ca/2023/45 (invalidates, 0)",
    "VERIFICATION REQUIRED: -",
    "NOTE: restricted context omitted",
    "> line one",
    "> line two",
    "> [truncated]",
    "> end",
    "",
    "[2] /us/ny/lab/s201 | version 9007199254753337 | en | valid -..2030-01-01 | effective -..2025-01-01"
    " | tier - | verified",
    "source: https://other.example",
    "",
    "[A1] /us/ny/lab/s190 | version 220101 | en | valid 2019-01-01..open | effective 2019-01-01..open"
    " | tier counsel | verified",
    "source: https://gazette.example/201 (p. 14)",
    "> …",
    "",
    "OMITTED: 1 ranked, 2 closure, 4 undated",
    "- /us/ny/lab/s190: budget",
])


GOLDEN = Path(__file__).resolve().parents[3] / "conformance" / "http-contract" / "format-context.json"


class FormatContextTests(unittest.TestCase):
    def test_shared_golden_fixture(self) -> None:
        fixture = json.loads(GOLDEN.read_text(encoding="utf-8"))
        rendered = EvidencePack.from_dict(fixture["pack"]).format_context()
        self.assertEqual(rendered, "\n".join(fixture["expected"]))

    def test_exact_text(self) -> None:
        self.assertEqual(EvidencePack.from_dict(_pack()).format_context(), EXPECTED)

    def test_reference_pack(self) -> None:
        text = EvidencePack.from_dict(evidence_pack()).format_context()
        self.assertTrue(text.startswith("NormaDB evidence | tx 42 | as_of 2024-03-01 | assertion_cutoff none"))
        self.assertIn("WARNING: 3 by /us/ny/ca/2023/45 (invalidates, 255)", text)
        self.assertIn("VERIFICATION REQUIRED: negative_treatment", text)
        self.assertNotIn("OMITTED", text)
        self.assertFalse(text.endswith("\n"))

    def test_omitted_block_for_undated_only(self) -> None:
        d = evidence_pack()
        d["omitted"]["undated_versions"] = 2
        d["context"]["assertion_cutoff"] = "2024-05-01"
        text = EvidencePack.from_dict(d).format_context()
        self.assertIn("assertion_cutoff 2024-05-01", text)
        self.assertTrue(text.endswith("\n\nOMITTED: 0 ranked, 0 closure, 2 undated"))

    def test_empty_pack(self) -> None:
        d = evidence_pack()
        d["items"], d["attached"] = [], []
        self.assertEqual(EvidencePack.from_dict(d).format_context(),
                         "NormaDB evidence | tx 42 | as_of 2024-03-01 | assertion_cutoff none | pack legal@1.0.0")


class HelperTests(unittest.TestCase):
    def test_flags(self) -> None:
        pack = EvidencePack.from_dict(evidence_pack())
        self.assertTrue(pack.has_warnings)
        self.assertTrue(pack.needs_verification)
        self.assertFalse(pack.has_omissions)
        d = evidence_pack()
        d["items"][0].update(treatment=[], verification_required=False)
        quiet = EvidencePack.from_dict(d)
        self.assertFalse(quiet.has_warnings)
        self.assertFalse(quiet.needs_verification)
        d["attached"][0]["verification_required"] = True
        self.assertTrue(EvidencePack.from_dict(d).needs_verification)
        for omitted in ({"items": [{"rank": 1}]}, {"closure": [{"rank": 1}]}, {"undated_versions": 1}):
            with self.subTest(omitted=omitted):
                d = evidence_pack()
                d["omitted"] = omitted
                self.assertTrue(EvidencePack.from_dict(d).has_omissions)

    def test_contains(self) -> None:
        pack = EvidencePack.from_dict(evidence_pack())
        self.assertTrue(pack.contains("/us/ny/lab/s201"))
        self.assertTrue(pack.contains("/us/ny/lab/s201", 2**53 + 12345))
        self.assertFalse(pack.contains("/us/ny/lab/s201", 1))
        self.assertTrue(pack.contains("/us/ny/lab/s190", 220101))
        self.assertFalse(pack.contains("/nope"))

    def test_audit_record_takes_no_arguments(self) -> None:
        request = {"query": {"text": "x"}, "tx": 42}
        pack = EvidencePack.from_dict(evidence_pack(), request=request)
        rec = pack.audit_record()
        self.assertEqual(rec, AuditRecord(request, "dG9rZW4", "ee" * 32))
        request["tx"] = 1
        rec.request["query"]["text"] = "changed"
        self.assertEqual(pack.audit_record().request, {"query": {"text": "x"}, "tx": 42})
        self.assertEqual(AuditRecord.from_json(rec.to_json()), rec)

    def test_explain_is_none_unless_present(self) -> None:
        self.assertIsNone(EvidencePack.from_dict(evidence_pack()).explain)
        d = evidence_pack()
        d["explain"] = {"stage1": {"candidates": 3}}
        self.assertEqual(EvidencePack.from_dict(d).explain, {"stage1": {"candidates": 3}})


if __name__ == "__main__":
    unittest.main()
