"""Bounded parity between userland origin checks and the policy seed validator.

Test-only migration evidence: compares ``convert_work.origin_field`` and
``work_ready._origin`` against ``mizu_development.creation.validate_origin`` with
``stored=True`` on fixed accept/refuse fixtures. Product code does not depend
on the policy; only this test imports it.
"""
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

DEVELOPMENT = Path(__file__).resolve().parents[1]
with patch.object(sys, "path", [str(DEVELOPMENT), *sys.path]):
    from convert_work import (
        MAX_ORIGIN_CHARS,
        ConversionError,
        canonical,
        origin_field,
    )
    from work_ready import _origin

from mizu_development.creation import (
    MAX_ORIGIN_CHARS as POLICY_MAX_ORIGIN_CHARS,
)
from mizu_development.creation import validate_origin as policy_validate_origin


def policy_accepts(value):
    try:
        policy_validate_origin(value, stored=True)
    except Exception:
        return False
    return True


def convert_accepts(value):
    try:
        origin_field(value)
    except ConversionError:
        return False
    return True


def ready_accepts(value):
    return bool(_origin(value))


SMALL_DICT = {"k": "v"}
EXACT_BOUND_DICT = {"k": "x" * 503}
OVER_BOUND_DICT = {"k": "x" * 504}
# Keep a larger case too, without allocating unbounded test data.
LARGE_DICT = {"k": "x" * 600}

ACCEPTED = [
    None,
    "x",
    " hello ",
    "a" * 512,
    "é" * 512,  # strings use character count, not UTF-8 byte count
    SMALL_DICT,
    EXACT_BOUND_DICT,
    {"text": "y" * 400},
]

REFUSED = [
    "",
    "   ",
    "\n\t ",
    "a" * 513,
    "é" * 513,
    "bad\x00origin",
    "\x00",
    OVER_BOUND_DICT,
    LARGE_DICT,
    {"k": "x" * 600, "extra": [1, 2, 3]},
    0,
    1.5,
    True,
    ["x"],
    ("x",),
]


class OriginBoundTests(unittest.TestCase):
    def test_bound_matches_policy(self):
        self.assertEqual(MAX_ORIGIN_CHARS, 512)
        self.assertEqual(MAX_ORIGIN_CHARS, POLICY_MAX_ORIGIN_CHARS)
        self.assertLessEqual(len(canonical(SMALL_DICT)), MAX_ORIGIN_CHARS)
        self.assertEqual(len(canonical(EXACT_BOUND_DICT)), MAX_ORIGIN_CHARS)
        self.assertGreater(len(canonical(OVER_BOUND_DICT)), MAX_ORIGIN_CHARS)
        self.assertGreater(len(canonical(LARGE_DICT)), MAX_ORIGIN_CHARS)
        self.assertEqual(len("a" * MAX_ORIGIN_CHARS), 512)
        self.assertEqual(len(("é" * MAX_ORIGIN_CHARS).encode("utf-8")), 1024)

    def test_policy_import_is_test_only(self):
        for name in ("convert_work.py", "work_ready.py"):
            text = (DEVELOPMENT / name).read_text(encoding="utf-8")
            self.assertNotIn("mizu_development.creation", text)


class OriginParityTests(unittest.TestCase):
    def test_accepted_fixtures_agree(self):
        for value in ACCEPTED:
            with self.subTest(value=repr(value)[:80]):
                self.assertTrue(policy_accepts(value))
                self.assertTrue(convert_accepts(value))
                self.assertTrue(ready_accepts(value))

    def test_refused_fixtures_agree(self):
        for value in REFUSED:
            with self.subTest(value=repr(value)[:80]):
                self.assertFalse(policy_accepts(value))
                self.assertFalse(convert_accepts(value))
                self.assertFalse(ready_accepts(value))


if __name__ == "__main__":
    unittest.main()
