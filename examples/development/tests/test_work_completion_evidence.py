"""Completion evidence bounds and replay."""
import hashlib
import sys
from pathlib import Path
import unittest
from unittest.mock import patch

from mizu_development.completion import MAX_EVIDENCE_BYTES, MAX_EVIDENCE_DEPTH

DEVELOPMENT = Path(__file__).resolve().parents[1]
with patch.object(sys, "path", [str(DEVELOPMENT), *sys.path]):
    from work_records import ConversionError, canonical, chain_body, declaration
    import work_completion_evidence as userland
    import work_view

def proof_body(bundle, *, status="done"):
    payload = canonical(bundle)
    return {"status": status, "proof": hashlib.sha256(payload).hexdigest(),
            "proof_bundle": payload.decode("utf-8")}


class AttestationTests(unittest.TestCase):
    def test_minimal_statement_accepted_with_attachments_kept(self):
        evidence = {"statement": "done", "attachment": {"n": 1, "tags": ["a"], "ok": True,
                                                       "nothing": None}}
        userland.validate_attestation(evidence)

    def test_non_dict_refused(self):
        for bad in (None, [], "x", [ {"statement": "ok"} ]):
            with self.subTest(bad=bad):
                with self.assertRaisesRegex(
                        userland.CompletionEvidenceError, "evidence object is required"):
                    userland.validate_attestation(bad)

    def test_blank_statement_refused(self):
        for bad in ({}, {"statement": ""}, {"statement": "  \t "},
                    {"statement": None}, {"statement": 1}):
            with self.subTest(bad=bad):
                with self.assertRaisesRegex(
                        userland.CompletionEvidenceError, r"evidence\.statement is required"):
                    userland.validate_attestation(bad)

    def test_nonfinite_and_foreign_types_refused(self):
        for evidence in ({"statement": "ok", "value": float("inf")},
                        {"statement": "ok", "value": float("nan")},
                        {"statement": "ok", "value": b"bytes"},
                        {"statement": "ok", "value": ("tuple",)}):
            with self.subTest(evidence=str(evidence)):
                with self.assertRaisesRegex(
                        userland.CompletionEvidenceError,
                        "finite JSON within format depth"):
                    userland.validate_attestation(evidence)

    def test_non_string_key_refused(self):
        with self.assertRaisesRegex(
                userland.CompletionEvidenceError, "finite JSON within format depth"):
            userland.validate_attestation({1: "x", "statement": "ok"})

    def test_depth_boundary(self):
        nested_ok = None
        for _ in range(MAX_EVIDENCE_DEPTH - 1):
            nested_ok = [nested_ok]
        userland.validate_attestation({"statement": "ok", "attachment": nested_ok})
        with self.assertRaisesRegex(
                userland.CompletionEvidenceError, "finite JSON within format depth"):
            userland.validate_attestation(
                {"statement": "ok", "attachment": [nested_ok]})

    def test_byte_ceiling_boundary(self):
        evidence = {"statement": ""}
        evidence["statement"] = "a" * (MAX_EVIDENCE_BYTES - len(canonical(evidence)))
        userland.validate_attestation(evidence)
        evidence["statement"] += "a"
        with self.assertRaisesRegex(
                userland.CompletionEvidenceError, "exceeds maximum_evidence_bytes"):
            userland.validate_attestation(evidence)

    def test_configured_limit_counts_utf8_bytes(self):
        evidence = {"statement": "é"}
        size = len(canonical(evidence))
        userland.validate_attestation(evidence, maximum_bytes=size)
        with self.assertRaisesRegex(
                userland.CompletionEvidenceError, "exceeds maximum_evidence_bytes"):
            userland.validate_attestation(evidence, maximum_bytes=size - 1)


class CompletionBundleTests(unittest.TestCase):
    def test_verified_snapshot_without_evidence_accepted(self):
        bundle = {"completion_policy": userland.VERIFIED_SNAPSHOT}
        self.assertEqual(work_view.checked_completion_bundle(proof_body(bundle)), bundle)

    def test_writer_and_replay_reject_invalid_contracts(self):
        schema = declaration()
        cases = [({}, "unknown completion contract"),
                 ({"completion_policy": userland.VERIFIED_SNAPSHOT,
                   "completion_evidence": {"statement": "ok"}}, "inline evidence"),
                 ({"completion_policy": userland.HOLDER_ATTESTATION}, "evidence object is required")]
        for policy in (None, "", "unknown", []):
            cases.append(({"completion_policy": policy}, "unknown completion contract"))
        for bundle, error in cases:
            with self.subTest(bundle=bundle), self.assertRaisesRegex(ConversionError, error):
                work_view.checked_completion_bundle(proof_body(bundle))
            for kind in ("transition", "completion"):
                record = {"title": "Work", "status": "done", **bundle}
                with self.subTest(bundle=bundle, kind=kind), self.assertRaisesRegex(ConversionError, error):
                    chain_body(record, "wi_" + "a" * 32, 2, kind, schema)

    def test_non_done_with_completion_fields_refused_and_done_without_bundle_refused(self):
        bundle = {"completion_policy": userland.VERIFIED_SNAPSHOT}
        with self.assertRaisesRegex(ConversionError, "only done completions"):
            work_view.checked_completion_bundle(proof_body(bundle, status="open"))
        with self.assertRaisesRegex(ConversionError, "no digest-bound proof bundle"):
            work_view.checked_completion_bundle({"status": "done"})


if __name__ == "__main__":
    unittest.main()
