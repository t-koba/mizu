"""Compare rehearsal validators with the runtime without sharing its interpreter."""
import ast
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

from mizu_development import waits

DEVELOPMENT = Path(__file__).resolve().parents[1]
with patch.object(sys, "path", [str(DEVELOPMENT), *sys.path]):
    from work_records import ConversionError, canonical
    from work_wait_shapes import (
        validate_code_change_wait,
        validate_outside_fact_wait,
    )

DIGEST_OLD = "b" * 64


def runtime_accepts(wait):
    try:
        result = waits.stored(None, wait)
    except Exception:
        return None
    return result


def stored_accepts(kind, wait):
    """Mirror work_ready's stored-form check: validated must equal input."""
    try:
        if kind == "code_change":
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

    def test_accepted_matches_runtime(self):
        for wait in self.accepted:
            with self.subTest(wait=wait):
                runtime = runtime_accepts(wait)
                userland = userland_accepts("code_change", wait)
                self.assertIsNotNone(runtime)
                self.assertIsNotNone(userland)
                self.assertEqual(userland, runtime)
                self.assertEqual(userland, wait)

    def test_refused_matches_runtime(self):
        for wait in self.refused:
            with self.subTest(wait=wait):
                self.assertIsNone(runtime_accepts(wait), f"runtime accepted {wait!r}")
                self.assertIsNone(userland_accepts("code_change", wait))

    def test_wrong_kind_is_refused(self):
        with self.assertRaisesRegex(ConversionError, "exact code_change wait"):
            validate_code_change_wait({"kind": "outside_fact", "queue": "notices",
                                       "observation": "hi"})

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
        runtime = runtime_accepts(wait)
        userland = userland_accepts("outside_fact", wait)
        self.assertEqual(runtime, wait)
        self.assertIs(userland, wait)
        self.assertEqual(userland, runtime)

    def test_malformed_fields_still_pass_bound_in_both(self):
        # The inert validator only bounds bytes; field checks stay with
        # _wait_observation. Both layers must agree on bound-only acceptance.
        for wait in [
            {"kind": "outside_fact", "queue": "notices", "observation": "   "},
            {"kind": "outside_fact"},
            {"kind": "outside_fact", "queue": "", "observation": ""},
        ]:
            with self.subTest(wait=wait):
                self.assertIsNotNone(runtime_accepts(wait))
                self.assertIsNotNone(userland_accepts("outside_fact", wait))

    def test_oversized_is_refused_by_both(self):
        wait = {"kind": "outside_fact", "queue": "notices",
                "observation": "Release installed", "extra": "x" * 5000}
        self.assertGreater(len(canonical(wait)), 4096)
        self.assertIsNone(runtime_accepts(wait))
        self.assertIsNone(userland_accepts("outside_fact", wait))

    def test_non_dict_is_refused_by_both(self):
        for bad in [None, "x", 123, []]:
            with self.subTest(bad=bad):
                self.assertIsNone(runtime_accepts(bad))
                self.assertIsNone(userland_accepts("outside_fact", bad))


class WaitImportTests(unittest.TestCase):
    def test_work_ready_does_not_import_runtime_wait_interpreter(self):
        tree = ast.parse((DEVELOPMENT / "work_ready.py").read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                names = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom):
                names = [f"{node.module}.{alias.name}" for alias in node.names]
            else:
                continue
            for name in names:
                self.assertFalse((name + ".").startswith(
                    ("mizu_development.waits.", "mizu.work_item_waits.")), name)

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
