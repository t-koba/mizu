"""Ensure invalid readiness inputs fail before external observations."""
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

DEVELOPMENT = Path(__file__).resolve().parents[1]
with patch.object(sys, "path", [str(DEVELOPMENT), *sys.path]):
    from mizu_development import work_records
    from mizu_development import work_ready
    from mizu_development.work_records import ConversionError
    from mizu_development.work_ready import _row, project_ready

WORKER = "role:worker"
ITEM = "wi_" + "f" * 32
CURRENT = "c" * 64
BASELINE = "b" * 64


def candidate():
    wait = {"kind": "code_change", "digest": BASELINE}
    view = {"item": ITEM, "status": "blocked", "rev": 2,
            "title": "Example", "holder": WORKER, "wait": wait,
            "created_at": "2026-01-01T00:00:00+00:00"}
    return {"view": view, "item": ITEM, "seed_event": "a" * 32,
            "id": "d" * 32}


def catalog():
    return {"item_filter": None, "coverage_incomplete": False,
            "incomplete": [], "active": [candidate()], "stale": []}


class RevisionCeilingTests(unittest.TestCase):
    def test_revision_ceiling_matches_work_records(self):
        self.assertEqual(work_records.MAX_REVISIONS, 256)
        self.assertEqual(work_ready.MAX_REVISIONS, work_records.MAX_REVISIONS)
        entry = candidate()
        entry["view"]["rev"] = work_records.MAX_REVISIONS
        _row(entry)
        entry["view"]["rev"] = work_records.MAX_REVISIONS + 1
        with self.assertRaises(ConversionError):
            _row(entry)


class TitleCeilingTests(unittest.TestCase):
    def test_title_ceiling_matches_work_records(self):
        self.assertEqual(work_records.MAX_TITLE, 200)
        self.assertEqual(work_ready.MAX_TITLE, work_records.MAX_TITLE)
        entry = candidate()
        entry["view"]["title"] = "x" * work_records.MAX_TITLE
        _row(entry)
        entry["view"]["title"] = "x" * (work_records.MAX_TITLE + 1)
        with self.assertRaises(ConversionError):
            _row(entry)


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
        invalid_inputs = (
            ("cursor", valid, {"cursor": "not-a-cursor"}),
            ("coverage_flag", {**valid, "coverage_incomplete": True}, {}),
            ("filtered", {**valid, "item_filter": ITEM}, {}),
        )
        for label, source, extra in invalid_inputs:
            with self.subTest(label=label):
                calls.clear()
                with self.assertRaises(ConversionError):
                    project_ready(source, **params, **extra)
                self.assertEqual(calls, [])


class WriterRoleValidationTests(unittest.TestCase):
    def test_invalid_writer_roles_fail_before_snapshot_lookup(self):
        calls = []

        def lookup(snapshot_id):
            calls.append(snapshot_id)
            return {"id": CURRENT, "code_digest": "e" * 64}

        for writer_roles in ([], {"role:worker"}, {"bad role"}, {None}):
            with self.subTest(writer_roles=writer_roles):
                with self.assertRaises(ConversionError):
                    project_ready(catalog(), role=WORKER, capacity_limit=10,
                                  writer_roles=writer_roles,
                                  current_snapshot_id=CURRENT, snapshot_lookup=lookup)
                self.assertEqual(calls, [])


if __name__ == "__main__":
    unittest.main()
