"""Cursor grammar and fail-closed catalog validation for work_ready."""

import hashlib
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

DEVELOPMENT = Path(__file__).resolve().parents[1]
with patch.object(sys, "path", [str(DEVELOPMENT), *sys.path]):
    from convert_work import ConversionError
    from work_ready import project_ready

WORKER = "role:worker"
WAITER = "wi_" + "f" * 32
OPEN_ID = "wi_" + "a" * 32
PUB = "d" * 64
SHA = "a" * 40
BRANCH = "main"
CODE_DIGEST = "c" * 64


def entry_for(item, *, status="blocked", holder=WORKER, wait=None,
              created_at=None, seed="a", ident="b"):
    view = {"item": item, "status": status, "rev": 2, "title": "Example", "holder": holder}
    if wait is not None:
        view["wait"] = wait
    if created_at is not None:
        view["created_at"] = created_at
    seed_event = hashlib.sha256((seed + item).encode()).hexdigest()[:32]
    ident_value = hashlib.sha256((ident + item).encode()).hexdigest()[:32]
    return {"view": view, "item": item, "seed_event": seed_event, "id": ident_value}


def catalog_for(entries):
    return {"item_filter": None, "coverage_incomplete": False,
            "incomplete": [], "active": entries, "stale": []}


def ci_wait(**extra):
    wait = {"kind": "ci", "publication_id": PUB, "branch": BRANCH,
            "sha": SHA, "checks": ["build"]}
    wait.update(extra)
    return wait


def status_for(wait, states=("success",)):
    rows = [{"check": name, "state": state, "sha": wait["sha"]}
            for name, state in zip(wait["checks"], states)]
    return {"publication": {"publication_id": wait["publication_id"],
                            "branch": wait["branch"], "published_sha": wait["sha"],
                            "code_digest": CODE_DIGEST},
            "branch": wait["branch"], "sha": wait["sha"],
            "complete": True, "truncated": False, "scan_stopped": False,
            "cursor": None, "checks": rows}


def lookup_for(mapping, calls):
    def lookup(publication_id):
        calls.append(publication_id)
        return mapping.get(publication_id)
    return lookup


def queue_spy_factory(calls):
    def spy(request, **kwargs):
        calls.append(request)
        raise AssertionError("no queue observation before validation")
    return spy


class CursorValidationTests(unittest.TestCase):
    def test_malformed_cursors_raise_before_observation(self):
        # Valid waiter that would observe on success; proves cursor check runs first.
        wait = ci_wait()
        mapping = {PUB: status_for(wait)}
        # Positive control: valid empty cursor observes exactly once.
        calls, qcalls = [], []
        result = project_ready(
            catalog_for([entry_for(WAITER, wait=wait)]),
            role=WORKER, capacity_limit=10, cursor=None,
            queue_query=queue_spy_factory(qcalls),
            ci_status_lookup=lookup_for(mapping, calls), ci_budget=1)
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(calls, [PUB])
        self.assertEqual(qcalls, [])
        # Table-driven malformed token shapes; signed offsets are covered below.
        bad_cursors = [
            "wr2|open|00|%s" % WAITER,
            "wr2|open|01|%s" % WAITER,
            "wr2|open||%s" % WAITER,
            "wr2|open| 0|%s" % WAITER,
            "wr2|open|0.0|%s" % WAITER,
            "wr2|open|%s|%s" % ("9" * 19, WAITER),  # exceeds 18-digit bound
            "wr1|open|0|%s" % WAITER,
            "wr2|bogus|0|%s" % WAITER,
            "wr2|open|0|bad-id",
            "wr2|open|0",
            "wr2|open|0|%s|extra" % WAITER,
            "",
            "x" * 68,
            123,
            {"cursor": 1},
        ]
        for bad in bad_cursors:
            with self.subTest(cursor=bad):
                calls, qcalls = [], []
                with self.assertRaises(ConversionError):
                    project_ready(
                        catalog_for([entry_for(WAITER, wait=wait),
                                     entry_for(OPEN_ID, status="open",
                                               holder=None, wait=None,
                                               seed="o", ident="o")]),
                        role=WORKER, capacity_limit=10, cursor=bad,
                        queue_query=queue_spy_factory(qcalls),
                        ci_status_lookup=lookup_for(mapping, calls), ci_budget=1)
                self.assertEqual(calls, [])
                self.assertEqual(qcalls, [])

    def test_valid_cursor_forms_accepted(self):
        entries = [entry_for(OPEN_ID, status="open", holder=None, seed="o", ident="o")]
        for cursor in (None, "wr2|open|-|%s" % OPEN_ID,
                       "wr2|open|0|%s" % OPEN_ID,
                       "wr2|open|123|%s" % OPEN_ID,
                       "wr2|open|%s|%s" % ("9" * 18, OPEN_ID)):
            with self.subTest(cursor=cursor):
                result = project_ready(catalog_for(entries), role=WORKER,
                                       capacity_limit=10, cursor=cursor)
                self.assertTrue(result["coverage_complete"])

        # A valid offset at datetime.min can produce an instant one microsecond
        # before year 1; its signed cursor must resume the second page.
        edge_rows = [
            entry_for(WAITER, status="open", holder=None,
                      created_at="0001-01-01T00:00:00+00:00:00.000001",
                      seed="e", ident="e"),
            entry_for(OPEN_ID, status="open", holder=None,
                      created_at="0001-01-01T00:00:00+00:00",
                      seed="o", ident="o"),
        ]
        first = project_ready(catalog_for(edge_rows), role=WORKER,
                              capacity_limit=10, limit=1)
        self.assertEqual(first["next_cursor"], "wr2|open|-1|" + WAITER)
        second = project_ready(catalog_for(edge_rows), role=WORKER,
                               capacity_limit=10, limit=1,
                               cursor=first["next_cursor"])
        self.assertEqual([item["id"] for item in second["items"]], [OPEN_ID])


class CatalogValidationTests(unittest.TestCase):
    def test_filtered_and_incomplete_catalogs_raise_before_observation(self):
        wait = ci_wait()
        mapping = {PUB: status_for(wait)}
        valid_entries = [entry_for(WAITER, wait=wait),
                         entry_for(OPEN_ID, status="open", holder=None,
                                   wait=None, seed="o", ident="o")]
        cases = [
            ("item_filter_dict", {**catalog_for(valid_entries), "item_filter": {"item": WAITER}}),
            ("item_filter_str", {**catalog_for(valid_entries), "item_filter": "filtered"}),
            ("item_filter_empty_dict", {**catalog_for(valid_entries), "item_filter": {}}),
            ("missing_item_filter", {k: v for k, v in catalog_for(valid_entries).items()
                                     if k != "item_filter"}),
            ("coverage_incomplete", {**catalog_for(valid_entries), "coverage_incomplete": True}),
            ("coverage_flag_missing", {k: v for k, v in catalog_for(valid_entries).items()
                                        if k != "coverage_incomplete"}),
            ("incomplete_nonempty", {**catalog_for(valid_entries), "incomplete": ["x"]}),
            ("incomplete_missing", {k: v for k, v in catalog_for(valid_entries).items()
                                     if k != "incomplete"}),
            ("incomplete_not_list", {**catalog_for(valid_entries), "incomplete": None}),
            ("active_not_list", {**catalog_for(valid_entries), "active": None}),
            ("stale_not_list", {**catalog_for(valid_entries), "stale": None}),
            ("not_a_dict", []),
        ]
        for label, catalog in cases:
            with self.subTest(label=label):
                calls, qcalls = [], []
                with self.assertRaises(ConversionError):
                    project_ready(
                        catalog, role=WORKER, capacity_limit=10,
                        queue_query=queue_spy_factory(qcalls),
                        ci_status_lookup=lookup_for(mapping, calls), ci_budget=1)
                self.assertEqual(calls, [])
                self.assertEqual(qcalls, [])


if __name__ == "__main__":
    unittest.main()
