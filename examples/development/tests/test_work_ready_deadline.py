"""Preparation-only deadline wait slice in work_ready never touches the queue."""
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
OTHER = "role:other"
WAITER = "wi_" + "f" * 32
SECOND = "wi_" + "0" * 32
OPEN_ID = "wi_" + "a" * 32
DUE_AT = "2025-01-01T00:00:00+00:00"
BEFORE = "2024-12-31T23:59:59+00:00"
AFTER = "2025-01-01T00:00:01+00:00"
SMOKE = "b" * 32


def deadline_wait(at=DUE_AT, **extra):
    wait = {"kind": "deadline", "at": at}
    wait.update(extra)
    return wait


def entry_for(item, *, status="blocked", holder=WORKER, wait=None, seed="a", ident="b", title="Example"):
    view = {"item": item, "status": status, "rev": 2, "title": title, "holder": holder}
    if wait is not None:
        view["wait"] = wait
    seed_event = hashlib.sha256((seed + item).encode()).hexdigest()[:32]
    ident_value = hashlib.sha256((ident + item).encode()).hexdigest()[:32]
    return {"view": view, "item": item, "seed_event": seed_event, "id": ident_value}


def catalog_for(entries):
    return {
        "item_filter": None,
        "coverage_incomplete": False,
        "incomplete": [],
        "active": entries,
        "stale": [],
    }


def ready(entries, **kwargs):
    params = {"role": WORKER, "capacity_limit": 10}
    params.update(kwargs)
    return project_ready(catalog_for(entries), **params)


class DueTests(unittest.TestCase):
    def test_due_at_equal_now_is_included_preserving_status_and_wait(self):
        wait = deadline_wait()
        result = ready([entry_for(WAITER, wait=wait)], current_time=DUE_AT)
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 0)
        self.assertEqual(result["total"], 1)
        self.assertEqual(len(result["items"]), 1)
        item = result["items"][0]
        self.assertEqual(item["id"], WAITER)
        self.assertEqual(item["status"], "blocked")
        self.assertEqual(item["wait"], wait)
        self.assertFalse(result["source_coverage_proved"])
        self.assertFalse(result["runtime_parity"])

    def test_due_after_now_is_included_for_held_doing(self):
        wait = deadline_wait()
        result = ready(
            [entry_for(WAITER, status="doing", holder=WORKER, wait=wait)],
            current_time=AFTER,
        )
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["total"], 1)
        self.assertEqual(result["items"][0]["status"], "doing")
        self.assertEqual(result["items"][0]["wait"], wait)

    def test_due_with_valid_smoke_refs_is_included(self):
        wait = deadline_wait(**{"smoke_refs": [SMOKE]})
        result = ready([entry_for(WAITER, wait=wait)], current_time=AFTER)
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["total"], 1)
        self.assertEqual(result["items"][0]["wait"], wait)

    def test_due_needs_no_queue_query_or_budget(self):
        wait = deadline_wait()
        def failing_query(request, **kwargs):
            raise AssertionError("deadline slice must not query")
        result = project_ready(
            catalog_for([entry_for(WAITER, wait=wait)]),
            role=WORKER, capacity_limit=10, current_time=AFTER,
            queue_query=failing_query, replay_budget=0, outside_fact_budget=0,
        )
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["total"], 1)

    def test_different_offset_same_instant_is_due(self):
        # 01:00 at +01:00 equals DUE_AT in UTC.
        wait = deadline_wait(at="2025-01-01T01:00:00+01:00")
        # Stored form must equal its validated form; this offset form is already normalized.
        result = ready([entry_for(WAITER, wait=wait)], current_time=DUE_AT)
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["total"], 1)


class PendingTests(unittest.TestCase):
    def test_future_deadline_is_pending_without_coverage_loss(self):
        wait = deadline_wait()
        result = ready([entry_for(WAITER, wait=wait)], current_time=BEFORE)
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 0)
        self.assertEqual(result["total"], 0)
        self.assertEqual(result["items"], [])

    def test_pending_preserves_no_wait_results(self):
        wait = deadline_wait()
        open_entry = entry_for(OPEN_ID, status="open", holder=WORKER, wait=None, seed="o", ident="o")
        result = ready(
            [entry_for(WAITER, wait=wait, seed="w", ident="w"), open_entry],
            current_time=BEFORE,
        )
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 0)
        self.assertEqual(result["total"], 1)
        self.assertEqual(result["items"][0]["id"], OPEN_ID)


class UnknownTests(unittest.TestCase):
    def test_missing_current_time_is_unsupported_not_pending(self):
        wait = deadline_wait()
        result = ready([entry_for(WAITER, wait=wait)])
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)
        self.assertEqual(result["items"], [])

    def test_malformed_current_time_is_unsupported(self):
        wait = deadline_wait()
        for bad in ("not-a-time", "2025-01-01T00:00:00", "", 123, "2025-13-01T00:00:00+00:00"):
            with self.subTest(bad=bad):
                result = ready([entry_for(WAITER, wait=wait)], current_time=bad)
                self.assertFalse(result["coverage_complete"])
                self.assertEqual(result["unsupported_count"], 1)
                self.assertEqual(result["items"], [])

    def test_naive_current_time_never_matches(self):
        wait = deadline_wait()
        result = ready([entry_for(WAITER, wait=wait)], current_time="2025-01-02T00:00:00")
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)

    def test_missing_current_time_preserves_no_wait_results(self):
        wait = deadline_wait()
        open_entry = entry_for(OPEN_ID, status="open", holder=WORKER, wait=None, seed="o", ident="o")
        result = ready([entry_for(WAITER, wait=wait, seed="w", ident="w"), open_entry])
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)
        self.assertEqual(result["total"], 1)
        self.assertEqual(result["items"][0]["id"], OPEN_ID)

    def test_malformed_wait_is_unsupported(self):
        for bad in (
            {"kind": "deadline"},
            {"kind": "deadline", "at": "not-a-time"},
            {"kind": "deadline", "at": "2025-01-01T00:00:00"},
            {"kind": "deadline", "at": DUE_AT, "extra": 1},
            {"kind": "deadline", "at": "2025-01-01T00:00:00.123456+00:00"},
        ):
            with self.subTest(bad=bad):
                result = ready([entry_for(WAITER, wait=dict(bad))], current_time=AFTER)
                self.assertFalse(result["coverage_complete"])
                self.assertEqual(result["unsupported_count"], 1)
                self.assertEqual(result["items"], [])

    def test_invalid_smoke_refs_is_unsupported(self):
        wait = deadline_wait(**{"smoke_refs": ["bad"]})
        result = ready([entry_for(WAITER, wait=wait)], current_time=AFTER)
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)
        self.assertEqual(result["items"], [])

    def test_invisible_deadline_needs_no_current_time(self):
        wait = deadline_wait()
        result = ready([entry_for(WAITER, holder=OTHER, wait=wait)])
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["total"], 0)
        self.assertEqual(result["unsupported_count"], 0)

    def test_other_wait_kinds_stay_unsupported(self):
        wait = {"kind": "bogus", "at": DUE_AT}
        # Blocked items require a validated wait shape, but an unknown kind
        # with a valid shape still never becomes due.
        result = ready([entry_for(WAITER, wait=wait)], current_time=AFTER)
        self.assertEqual(result["items"], [])
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)



class BudgetInteractionTests(unittest.TestCase):
    def test_unheld_blocked_with_no_holder_is_visible_and_due(self):
        wait = deadline_wait()
        result = ready(
            [entry_for(WAITER, holder=None, wait=wait, seed="n", ident="n")],
            current_time=AFTER,
        )
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["total"], 1)
        self.assertEqual(result["items"][0]["wait"], wait)

    def test_object_wait_still_requires_replay_budget_alongside_deadline(self):
        # An object waiter alongside a due deadline still needs its own budget/query/schema.
        object_wait = {"kind": "object_resolved", "subject": {"type": "work_item", "id": "wi_" + "1" * 32}}
        entries = [
            entry_for(WAITER, wait=deadline_wait(), seed="d", ident="d"),
            entry_for(SECOND, wait=object_wait, seed="o", ident="o"),
        ]
        with self.assertRaises(ConversionError):
            ready(entries, current_time=AFTER)

    def test_deadline_never_calls_wall_clock(self):
        import work_ready as wr
        import inspect
        source = inspect.getsource(wr.project_ready) + inspect.getsource(wr)
        self.assertNotIn("time.time", source)
        self.assertNotIn("datetime.now", source)
        self.assertNotIn("os.environ", source)
        self.assertNotIn("os.getenv", source)


if __name__ == "__main__":
    unittest.main()
