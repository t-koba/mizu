"""Compare rehearsal validators with the runtime without sharing its interpreter."""
import ast
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

from mizu_development import waits

DEVELOPMENT = Path(__file__).resolve().parents[1]
LIBRARY = Path(__file__).resolve().parents[3] / "src" / "mizu_development"
with patch.object(sys, "path", [str(DEVELOPMENT), *sys.path]):
    from mizu_development.work_records import ConversionError
    from mizu_development.work_wait_shapes import validate_code_change_wait

DIGEST_OLD = "b" * 64


def runtime_accepts(wait):
    try:
        result = waits.stored(None, wait)
    except Exception:
        return None
    return result


def userland_accepts(wait):
    """Mirror work_ready's stored-form check: validated must equal input."""
    try:
        validated = validate_code_change_wait(
            dict(wait) if isinstance(wait, dict) else wait)
    except ConversionError:
        return None
    if isinstance(wait, dict) and validated != wait:
        return None
    return validated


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
        {"kind": "retired_kind"},
        {"kind": "deadline", "at": "2030-01-01T00:00:00+00:00"},
        {"kind": "outside_fact", "queue": "notices", "observation": "Release installed"},
        "not-a-dict",
    ]

    def test_accepted_matches_runtime(self):
        for wait in self.accepted:
            with self.subTest(wait=wait):
                runtime = runtime_accepts(wait)
                userland = userland_accepts(wait)
                self.assertIsNotNone(runtime)
                self.assertIsNotNone(userland)
                self.assertEqual(userland, runtime)
                self.assertEqual(userland, wait)

    def test_refused_matches_runtime(self):
        for wait in self.refused:
            with self.subTest(wait=wait):
                self.assertIsNone(runtime_accepts(wait), f"runtime accepted {wait!r}")
                self.assertIsNone(userland_accepts(wait))

    def test_wrong_kind_is_refused(self):
        with self.assertRaisesRegex(ConversionError, "exact code_change wait"):
            validate_code_change_wait({"kind": "ci", "publication_id": "a" * 64,
                                       "branch": "main", "sha": "b" * 40,
                                       "checks": ["build"]})

    def test_shared_validator_message_contract(self):
        with self.assertRaisesRegex(ConversionError, "exact code_change wait"):
            validate_code_change_wait({"kind": "code_change", "digest": "bad"})
        with self.assertRaisesRegex(ConversionError, "smoke_refs"):
            validate_code_change_wait(
                {"kind": "code_change", "digest": DIGEST_OLD,
                 "smoke_refs": ["invalid"]})


class WaitImportTests(unittest.TestCase):
    def test_work_ready_does_not_import_runtime_wait_interpreter(self):
        tree = ast.parse((LIBRARY / "work_ready.py").read_text(encoding="utf-8"))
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
        text = (LIBRARY / "work_code_change_resolutions.py").read_text(
            encoding="utf-8")
        self.assertIn("from mizu_development.work_wait_shapes import", text)
        self.assertNotIn("work_replay.is_digest(wait.get", text)
        with patch.object(sys, "path", [str(DEVELOPMENT), *sys.path]):
            from mizu_development import work_code_change_resolutions as resolutions
            self.assertIs(resolutions._validated_code_change_wait,
                          validate_code_change_wait)


if __name__ == "__main__":
    unittest.main()
