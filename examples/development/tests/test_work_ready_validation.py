"""Ensure invalid readiness inputs fail before external observations."""
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

DEVELOPMENT = Path(__file__).resolve().parents[1]
with patch.object(sys, "path", [str(DEVELOPMENT), *sys.path]):
    from convert_work import ConversionError
    from work_ready import project_ready

WORKER = "role:worker"
ITEM = "wi_" + "f" * 32
CURRENT = "c" * 64
BASELINE = "b" * 64


def candidate():
    wait = {"kind": "code_change", "digest": BASELINE}
    view = {"item": ITEM, "status": "blocked", "rev": 2,
            "title": "Example", "holder": WORKER, "wait": wait}
    return {"view": view, "item": ITEM, "seed_event": "a" * 32,
            "id": "d" * 32}


def catalog():
    return {"item_filter": None, "coverage_incomplete": False,
            "incomplete": [], "active": [candidate()], "stale": []}


class ValidationOrderingTests(unittest.TestCase):
    def test_invalid_cursor_and_catalog_fail_before_snapshot_lookup(self):
        calls = []

        def lookup(snapshot_id):
            calls.append(snapshot_id)
            return {"id": CURRENT, "code_digest": "e" * 64}

        params = {"role": WORKER, "capacity_limit": 10,
                  "current_snapshot_id": CURRENT, "snapshot_lookup": lookup}
        # Positive control: the valid candidate consumes one observation.
        result = project_ready(catalog(), **params)
        self.assertEqual(result["total"], 1)
        self.assertEqual(calls, [CURRENT])

        valid = catalog()
        incomplete_without_flag = {**valid, "incomplete": [{"item": ITEM}]}
        incomplete_missing = {key: value for key, value in valid.items()
                              if key != "incomplete"}
        incomplete_malformed = {**valid, "incomplete": None}
        invalid_inputs = (
            ("cursor", valid, {"cursor": "not-a-cursor"}),
            ("coverage_flag", {**valid, "coverage_incomplete": True}, {}),
            # The incomplete list is an independent fail-closed signal.
            ("incomplete_nonempty", incomplete_without_flag, {}),
            ("incomplete_missing", incomplete_missing, {}),
            ("incomplete_malformed", incomplete_malformed, {}),
            ("filtered", {**valid, "item_filter": ITEM}, {}),
        )
        for label, source, extra in invalid_inputs:
            with self.subTest(label=label):
                calls.clear()
                with self.assertRaises(ConversionError):
                    project_ready(source, **params, **extra)
                self.assertEqual(calls, [])


if __name__ == "__main__":
    import unittest
    unittest.main()
