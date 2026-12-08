"""Parity between userland wait-shape validators and kernel stored_wait.

Test-only migration evidence: compares the new userland validators against
the current kernel validator on accepted/refused fixtures without letting
product code depend on the kernel.
"""
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

DEVELOPMENT = Path(__file__).resolve().parents[1]
with patch.object(sys, "path", [str(DEVELOPMENT), *sys.path]):
    from convert_work import ConversionError, canonical
    from work_wait_shapes import (
        validate_code_change_wait,
        validate_deadline_wait,
        validate_outside_fact_wait,
    )

from mizu.work_item_waits import stored_wait as kernel_stored_wait

DUE_AT = "2025-01-01T00:00:00+00:00"
DIGEST_OLD = "b" * 64


def kernel_accepts(wait):
    try:
        result = kernel_stored_wait(dict(wait) if isinstance(wait, dict) else wait)
    except Exception:
        return None
    return result


def stored_accepts(kind, wait):
    """Mirror work_ready's stored-form check: validated must equal input."""
    try:
        if kind == "deadline":
            validated = validate_deadline_wait(
                dict(wait) if isinstance(wait, dict) else wait)
        elif kind == "code_change":
            validated = validate_code_change_wait(
                dict(wait) if isinstance(wait, dict) else wait)
        else:
            validated = validate_outside_fact_wait(wait)
    except ConversionError:
        return None
    if isinstance(wait, dict) and validated != wait:
        return None
    return validated


def userland_accepts(kind, wait):
    return stored_accepts(kind, wait)


class DeadlineParityTests(unittest.TestCase):
    accepted = [
        {"kind": "deadline", "at": DUE_AT},
        {"kind": "deadline", "at": "2025-01-01T01:00:00+01:00"},
        {"kind": "deadline", "at": DUE_AT, "smoke_refs": ["b" * 32]},
        {"kind": "deadline", "at": DUE_AT, "smoke_refs": []},
    ]
    refused = [
        {"kind": "deadline"},
        {"kind": "deadline", "at": DUE_AT, "extra": 1},
        {"kind": "deadline", "at": "2025-01-01T00:00:00"},
        {"kind": "deadline", "at": "not-a-time"},
        {"kind": "deadline", "at": 123},
        {"kind": "deadline", "at": "2025-01-01T00:00:00.000+00:00"},
        {"kind": "deadline", "at": "2025-01-01T00:00:00.000000+00:00"},
        {"kind": "deadline", "at": DUE_AT, "smoke_refs": ["bad"]},
        {"kind": "deadline", "at": DUE_AT, "smoke_refs": ["b" * 32, "b" * 32]},
        {"kind": "deadline", "at": DUE_AT, "smoke_refs": "b" * 32},
        {"kind": "deadline", "at": DUE_AT, "smoke_refs": None},
        {"kind": "deadline", "at": DUE_AT, "smoke_refs": ["B" * 32]},
        "not-a-dict",
        None,
    ]

    def test_accepted_matches_kernel_and_is_normalized(self):
        for wait in self.accepted:
            with self.subTest(wait=wait):
                kernel = kernel_accepts(wait)
                userland = userland_accepts("deadline", wait)
                self.assertIsNotNone(kernel, f"kernel refused accepted fixture {wait!r}")
                self.assertIsNotNone(userland, f"userland refused {wait!r}")
                self.assertEqual(userland, kernel)
                self.assertEqual(userland, wait)

    def test_refused_matches_kernel(self):
        for wait in self.refused:
            with self.subTest(wait=wait):
                self.assertIsNone(kernel_accepts(wait), f"kernel accepted {wait!r}")
                self.assertIsNone(userland_accepts("deadline", wait), f"userland accepted {wait!r}")

    def test_non_normalized_form_is_refused_by_both(self):
        # Same instant with fractional seconds is valid ISO but not stored form.
        # Both validators normalize, so the stored-form check must refuse it.
        wait = {"kind": "deadline", "at": "2025-01-01T00:00:00.000+00:00"}
        self.assertIsNone(kernel_accepts(wait))
        self.assertIsNone(stored_accepts("deadline", wait))
        self.assertEqual(validate_deadline_wait(dict(wait)),
                         {"kind": "deadline", "at": DUE_AT})
        # Normalized re-encoding is accepted by both.
        fixed = {"kind": "deadline", "at": DUE_AT}
        self.assertIsNotNone(kernel_accepts(fixed))
        self.assertEqual(stored_accepts("deadline", fixed), fixed)


class CodeChangeParityTests(unittest.TestCase):
    accepted = [
        {"kind": "code_change", "digest": DIGEST_OLD},
        {"kind": "code_change", "digest": DIGEST_OLD, "smoke_refs": []},
        {"kind": "code_change", "digest": DIGEST_OLD, "smoke_refs": ["e" * 32]},
    ]
    refused = [
        {"kind": "code_change"},
        {"kind": "code_change", "digest": "bad"},
        {"kind": "code_change", "digest": "G" * 64},
        {"kind": "code_change", "digest": "b" * 63},
        {"kind": "code_change", "digest": 123},
        {"kind": "code_change", "digest": DIGEST_OLD, "extra": 1},
        {"kind": "code_change", "digest": DIGEST_OLD, "smoke_refs": ["invalid"]},
        {"kind": "code_change", "digest": DIGEST_OLD, "smoke_refs": ["e" * 32, "e" * 32]},
        {"kind": "code_change", "digest": DIGEST_OLD, "smoke_refs": None},
        {"kind": "code_change", "digest": DIGEST_OLD, "smoke_refs": "e" * 32},
        "not-a-dict",
    ]

    def test_accepted_matches_kernel(self):
        for wait in self.accepted:
            with self.subTest(wait=wait):
                kernel = kernel_accepts(wait)
                userland = userland_accepts("code_change", wait)
                self.assertIsNotNone(kernel)
                self.assertIsNotNone(userland)
                self.assertEqual(userland, kernel)
                self.assertEqual(userland, wait)

    def test_refused_matches_kernel(self):
        for wait in self.refused:
            with self.subTest(wait=wait):
                self.assertIsNone(kernel_accepts(wait), f"kernel accepted {wait!r}")
                self.assertIsNone(userland_accepts("code_change", wait))

    def test_wrong_kind_is_refused(self):
        with self.assertRaisesRegex(ConversionError, "exact code_change wait"):
            validate_code_change_wait({"kind": "deadline", "at": DUE_AT})

    def test_shared_validator_message_contract(self):
        with self.assertRaisesRegex(ConversionError, "exact code_change wait"):
            validate_code_change_wait({"kind": "code_change", "digest": "bad"})
        with self.assertRaisesRegex(ConversionError, "smoke_refs"):
            validate_code_change_wait(
                {"kind": "code_change", "digest": DIGEST_OLD,
                 "smoke_refs": ["invalid"]})


class OutsideFactParityTests(unittest.TestCase):
    def test_small_wait_is_inert_and_unchanged(self):
        wait = {"kind": "outside_fact", "queue": "notices", "observation": "hi"}
        kernel = kernel_accepts(wait)
        userland = userland_accepts("outside_fact", wait)
        self.assertEqual(kernel, wait)
        self.assertIs(userland, wait)
        self.assertEqual(userland, kernel)

    def test_malformed_fields_still_pass_bound_in_both(self):
        # The inert validator only bounds bytes; field checks stay with
        # _wait_observation. Both layers must agree on bound-only acceptance.
        for wait in [
            {"kind": "outside_fact", "queue": "notices", "observation": "   "},
            {"kind": "outside_fact"},
            {"kind": "outside_fact", "queue": "", "observation": ""},
        ]:
            with self.subTest(wait=wait):
                self.assertIsNotNone(kernel_accepts(wait))
                self.assertIsNotNone(userland_accepts("outside_fact", wait))

    def test_oversized_is_refused_by_both(self):
        wait = {"kind": "outside_fact", "queue": "notices",
                "observation": "Release installed", "extra": "x" * 5000}
        self.assertGreater(len(canonical(wait)), 4096)
        self.assertIsNone(kernel_accepts(wait))
        self.assertIsNone(userland_accepts("outside_fact", wait))

    def test_non_dict_is_refused_by_both(self):
        for bad in [None, "x", 123, []]:
            with self.subTest(bad=bad):
                self.assertIsNone(kernel_accepts(bad))
                self.assertIsNone(userland_accepts("outside_fact", bad))


class NoKernelImportTests(unittest.TestCase):
    def test_work_ready_has_no_work_item_waits_import(self):
        text = (DEVELOPMENT / "work_ready.py").read_text(encoding="utf-8")
        self.assertNotIn("mizu.work_item_waits", text)
        self.assertNotIn("stored_wait", text.replace(
            "WorkItems._stored_wait strips", ""))

    def test_resolutions_shares_exact_validator(self):
        text = (DEVELOPMENT / "work_code_change_resolutions.py").read_text(
            encoding="utf-8")
        self.assertIn("from work_wait_shapes import", text)
        self.assertNotIn("work_view.is_digest(wait.get", text)
        with patch.object(sys, "path", [str(DEVELOPMENT), *sys.path]):
            import work_code_change_resolutions as resolutions
            self.assertIs(resolutions._validated_code_change_wait,
                          validate_code_change_wait)


if __name__ == "__main__":
    unittest.main()
