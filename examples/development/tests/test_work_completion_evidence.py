"""Bounded acceptance/refusal and kernel-parity cover for completion evidence."""
import hashlib
import sys
from pathlib import Path
import unittest
from unittest.mock import patch

DEVELOPMENT = Path(__file__).resolve().parents[1]
with patch.object(sys, "path", [str(DEVELOPMENT), *sys.path]):
    import work_completion_evidence as userland
    import work_view
    from convert_work import ConversionError

from mizu.completion_evidence import (
    HOLDER_ATTESTATION as KERNEL_HOLDER_ATTESTATION,
    MAX_EVIDENCE_BYTES as KERNEL_MAX_EVIDENCE_BYTES,
    MAX_EVIDENCE_DEPTH as KERNEL_MAX_EVIDENCE_DEPTH,
    POLICIES as KERNEL_POLICIES,
    VERIFIED_SNAPSHOT as KERNEL_VERIFIED_SNAPSHOT,
    recorded_policy as kernel_recorded_policy,
    validate_attestation as kernel_validate_attestation,
)
from mizu.errors import Denied
from mizu.fs import canonical as kernel_canonical


def _result(call):
    try:
        return ("accepted", call())
    except (Denied, userland.CompletionEvidenceError):
        return ("refused", None)


def proof_body(bundle, *, status="done"):
    payload = userland.canonical(bundle).decode("utf-8")
    body = {"status": status, "proof": hashlib.sha256(
        userland.canonical(bundle)).hexdigest(), "proof_bundle": payload}
    return body


class PolicyTests(unittest.TestCase):
    def test_policy_names_and_default(self):
        self.assertEqual(userland.VERIFIED_SNAPSHOT, "verified_snapshot_v1")
        self.assertEqual(userland.HOLDER_ATTESTATION, "holder_attestation_v1")
        self.assertEqual(userland.POLICIES,
                         ("verified_snapshot_v1", "holder_attestation_v1"))
        self.assertEqual(userland.recorded_policy({}), "verified_snapshot_v1")
        self.assertEqual(userland.recorded_policy(
            {"completion_policy": "verified_snapshot_v1"}), "verified_snapshot_v1")
        self.assertEqual(userland.recorded_policy(
            {"completion_policy": "holder_attestation_v1"}), "holder_attestation_v1")

    def test_unknown_policy_refused(self):
        for record in ({"completion_policy": "unknown"},
                       {"completion_policy": ""},
                       {"completion_policy": None}):
            with self.subTest(record=record):
                with self.assertRaisesRegex(
                        userland.CompletionEvidenceError, "unknown completion contract"):
                    userland.recorded_policy(record)

    def test_ceilings(self):
        self.assertEqual(userland.MAX_EVIDENCE_BYTES, 65536)
        self.assertEqual(userland.MAX_EVIDENCE_DEPTH, 32)

    def test_work_view_uses_userland_validator(self):
        self.assertIs(work_view.validate_attestation, userland.validate_attestation)
        self.assertIs(work_view.recorded_policy, userland.recorded_policy)
        self.assertEqual(work_view.validate_attestation.__module__,
                         userland.__name__)


class KernelParityTests(unittest.TestCase):
    def assert_same_result(self, userland_call, kernel_call):
        self.assertEqual(_result(userland_call), _result(kernel_call))

    def test_policy_names_defaults_and_refusals_match(self):
        self.assertEqual(userland.VERIFIED_SNAPSHOT, KERNEL_VERIFIED_SNAPSHOT)
        self.assertEqual(userland.HOLDER_ATTESTATION, KERNEL_HOLDER_ATTESTATION)
        self.assertEqual(userland.POLICIES, KERNEL_POLICIES)
        for record in ({}, {"completion_policy": userland.VERIFIED_SNAPSHOT},
                       {"completion_policy": userland.HOLDER_ATTESTATION},
                       {"completion_policy": "unknown"}, {"completion_policy": None}):
            with self.subTest(record=record):
                self.assert_same_result(
                    lambda: userland.recorded_policy(record),
                    lambda: kernel_recorded_policy(record))

    def test_attestation_acceptance_refusal_and_boundaries_match(self):
        self.assertEqual(userland.MAX_EVIDENCE_BYTES, KERNEL_MAX_EVIDENCE_BYTES)
        self.assertEqual(userland.MAX_EVIDENCE_DEPTH, KERNEL_MAX_EVIDENCE_DEPTH)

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
        for evidence in accepted:
            with self.subTest(evidence=repr(evidence)[:80]):
                self.assertEqual(userland.canonical(evidence), kernel_canonical(evidence))
        for evidence in accepted + refused:
            with self.subTest(evidence=repr(evidence)[:80]):
                self.assert_same_result(
                    lambda: userland.validate_attestation(evidence),
                    lambda: kernel_validate_attestation(evidence))
        self.assert_same_result(
            lambda: userland.validate_attestation({"statement": "ok"}, maximum_bytes=1),
            lambda: kernel_validate_attestation({"statement": "ok"}, maximum_bytes=1))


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
        self.assertEqual(len(userland.canonical(exact)), userland.MAX_EVIDENCE_BYTES)
        userland.validate_attestation(exact)
        oversized = {"statement": "a" * (n + 1)}
        self.assertGreater(len(userland.canonical(oversized)),
                           userland.MAX_EVIDENCE_BYTES)
        with self.assertRaisesRegex(
                userland.CompletionEvidenceError, "exceeds maximum_evidence_bytes"):
            userland.validate_attestation(oversized)


class CompletionBundleTests(unittest.TestCase):
    def test_verified_snapshot_without_evidence_accepted(self):
        bundle = {"completion_policy": userland.VERIFIED_SNAPSHOT}
        self.assertEqual(work_view.checked_completion_bundle(proof_body(bundle)), bundle)

    def test_default_policy_without_evidence_accepted(self):
        self.assertEqual(work_view.checked_completion_bundle(proof_body({})), {})

    def test_verified_snapshot_rejects_inline_evidence(self):
        evidence = {"statement": "ok"}
        for bundle in ({"completion_policy": userland.VERIFIED_SNAPSHOT,
                        "completion_evidence": evidence},
                       {"completion_evidence": evidence}):
            with self.subTest(bundle=bundle):
                with self.assertRaisesRegex(ConversionError, "inline evidence"):
                    work_view.checked_completion_bundle(proof_body(bundle))

    def test_holder_attestation_accepted_and_refused(self):
        good = {"completion_policy": userland.HOLDER_ATTESTATION,
                "completion_evidence": {"statement": "holder confirms"}}
        self.assertEqual(work_view.checked_completion_bundle(proof_body(good)), good)
        bad = {"completion_policy": userland.HOLDER_ATTESTATION,
               "completion_evidence": {"statement": "  "}}
        with self.assertRaisesRegex(ConversionError, r"evidence\.statement is required"):
            work_view.checked_completion_bundle(proof_body(bad))
        missing = {"completion_policy": userland.HOLDER_ATTESTATION}
        with self.assertRaisesRegex(ConversionError, "evidence object is required"):
            work_view.checked_completion_bundle(proof_body(missing))

    def test_unknown_policy_refused(self):
        bundle = {"completion_policy": "nope"}
        with self.assertRaisesRegex(ConversionError, "unknown completion contract"):
            work_view.checked_completion_bundle(proof_body(bundle))

    def test_non_done_with_completion_fields_refused_and_done_without_bundle_refused(self):
        bundle = {"completion_policy": userland.VERIFIED_SNAPSHOT}
        with self.assertRaisesRegex(ConversionError, "only done completions"):
            work_view.checked_completion_bundle(proof_body(bundle, status="open"))
        with self.assertRaisesRegex(ConversionError, "no digest-bound proof bundle"):
            work_view.checked_completion_bundle({"status": "done"})


if __name__ == "__main__":
    unittest.main()
