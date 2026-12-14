"""Bounded acceptance/refusal and runtime-parity cover for completion evidence."""
import hashlib
import sys
from pathlib import Path
import unittest
from unittest.mock import patch

DEVELOPMENT = Path(__file__).resolve().parents[1]
with patch.object(sys, "path", [str(DEVELOPMENT), *sys.path]):
    from work_records import ConversionError, canonical, chain_body, declaration
    import work_completion_evidence as userland
    import work_view

from mizu_development import completion
from mizu.errors import Denied


def _result(call):
    try:
        return ("accepted", call())
    except (Denied, userland.CompletionEvidenceError):
        return ("refused", None)


def proof_body(bundle, *, status="done"):
    payload = canonical(bundle)
    return {"status": status, "proof": hashlib.sha256(payload).hexdigest(),
            "proof_bundle": payload.decode("utf-8")}


class KernelParityTests(unittest.TestCase):
    def assert_same_result(self, userland_call, runtime_call):
        self.assertEqual(_result(userland_call), _result(runtime_call))

    def test_attestation_acceptance_refusal_and_boundaries_match(self):
        self.assertEqual(userland.MAX_EVIDENCE_BYTES, completion.MAX_EVIDENCE_BYTES)
        self.assertEqual(userland.MAX_EVIDENCE_DEPTH, completion.MAX_EVIDENCE_DEPTH)

        nested_ok = None
        for _ in range(userland.MAX_EVIDENCE_DEPTH - 1):
            nested_ok = [nested_ok]
        nested_bad = [nested_ok]
        exact = {"statement": "a" * (userland.MAX_EVIDENCE_BYTES - 17)}
        oversized = {"statement": "a" * (userland.MAX_EVIDENCE_BYTES - 16)}
        accepted = [
            {"statement": "done"},
            {"statement": "é", "attachment": {"items": [1, True, None]}},
            {"statement": "ok", "attachment": nested_ok},
            exact,
        ]
        refused = [
            None, [], {"statement": "  "},
            {"statement": "ok", "value": float("inf")},
            {1: "bad", "statement": "ok"},
            {"statement": "ok", "attachment": nested_bad},
            oversized,
        ]
        for evidence in accepted + refused:
            with self.subTest(evidence=repr(evidence)[:80]):
                self.assert_same_result(
                    lambda: userland.validate_attestation(evidence),
                    lambda: completion.validate_attestation(evidence))
        self.assert_same_result(
            lambda: userland.validate_attestation({"statement": "ok"}, maximum_bytes=1),
            lambda: completion.validate_attestation({"statement": "ok"}, maximum_bytes=1))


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
        for _ in range(userland.MAX_EVIDENCE_DEPTH - 1):
            nested_ok = [nested_ok]
        userland.validate_attestation({"statement": "ok", "attachment": nested_ok})
        nested_bad = None
        for _ in range(userland.MAX_EVIDENCE_DEPTH):
            nested_bad = [nested_bad]
        with self.assertRaisesRegex(
                userland.CompletionEvidenceError, "finite JSON within format depth"):
            userland.validate_attestation(
                {"statement": "ok", "attachment": nested_bad})

    def test_byte_ceiling_boundary(self):
        # canonical({"statement": "a" * n}) is 17 + n bytes; solve the ceiling directly.
        n = userland.MAX_EVIDENCE_BYTES - 17
        exact = {"statement": "a" * n}
        self.assertEqual(len(canonical(exact)), userland.MAX_EVIDENCE_BYTES)
        userland.validate_attestation(exact)
        oversized = {"statement": "a" * (n + 1)}
        self.assertGreater(len(canonical(oversized)),
                           userland.MAX_EVIDENCE_BYTES)
        with self.assertRaisesRegex(
                userland.CompletionEvidenceError, "exceeds maximum_evidence_bytes"):
            userland.validate_attestation(oversized)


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
