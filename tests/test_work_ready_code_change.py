"""Focused tests for the preparation-only exact code_change ready slice."""
import unittest

from test_work_ready_object import (
    ReadyQueueCase, SEARCHER, TARGET_A, VIEW_TIMESTAMP, WORKER, work_ready,
)

BASELINE = "a" * 64
CHANGED = "b" * 64
SNAPSHOT_ID = "c" * 64
OTHER_SNAPSHOT = "d" * 64
WAITER_A = "wi_" + "0" * 32
WAITER_B = "wi_" + "1" * 32


def code_wait(digest):
    return {"kind": "code_change", "digest": digest}


def blocked_view(item_id, wait, *, holder=WORKER):
    return {"item": item_id, "title": "Example", "status": "blocked",
            "rev": 2, "holder": holder, "wait": wait,
            "created_at": VIEW_TIMESTAMP}


def doing_view(item_id, wait, *, holder=WORKER):
    return {"item": item_id, "title": "Example", "status": "doing",
            "rev": 2, "holder": holder, "wait": wait,
            "created_at": VIEW_TIMESTAMP}


class CodeChangeSliceTests(ReadyQueueCase):
    def test_equal_digest_is_pending_without_coverage_loss(self):
        calls = []

        def lookup(key):
            calls.append(key)
            return {"id": SNAPSHOT_ID, "code_digest": BASELINE}

        page = work_ready.project_ready(
            self.catalog([blocked_view(WAITER_A, code_wait(BASELINE))]),
            role=WORKER, capacity_limit=10,
            snapshot_lookup=lookup, current_snapshot_id=SNAPSHOT_ID)
        self.assertEqual(page["items"], [])
        self.assertEqual(page["total"], 0)
        self.assertTrue(page["coverage_complete"])
        self.assertEqual(page["unsupported_count"], 0)
        self.assertFalse(page["source_coverage_proved"])
        self.assertFalse(page["runtime_parity"])
        self.assertEqual(calls, [SNAPSHOT_ID])

    def test_changed_digest_is_due_preserving_status_and_wait(self):
        wait = code_wait(BASELINE)

        def lookup(key):
            self.assertEqual(key, SNAPSHOT_ID)
            return {"id": SNAPSHOT_ID, "code_digest": CHANGED}

        page = work_ready.project_ready(
            self.catalog([blocked_view(WAITER_A, wait)]),
            role=WORKER, capacity_limit=10,
            snapshot_lookup=lookup, current_snapshot_id=SNAPSHOT_ID)
        self.assertEqual([row["id"] for row in page["items"]], [WAITER_A])
        self.assertEqual(page["items"][0]["status"], "blocked")
        self.assertEqual(page["items"][0]["holder"], WORKER)
        self.assertEqual(page["items"][0]["wait"], wait)
        self.assertEqual(page["total"], 1)
        self.assertTrue(page["coverage_complete"])
        self.assertEqual(page["unsupported_count"], 0)

    def test_held_doing_changed_is_due_preserving_doing(self):
        wait = code_wait(BASELINE)
        page = work_ready.project_ready(
            self.catalog([doing_view(WAITER_A, wait)]),
            role=WORKER, capacity_limit=10,
            snapshot_lookup=lambda key: {"id": SNAPSHOT_ID,
                                         "code_digest": CHANGED},
            current_snapshot_id=SNAPSHOT_ID)
        self.assertEqual([row["id"] for row in page["items"]], [WAITER_A])
        self.assertEqual(page["items"][0]["status"], "doing")
        self.assertEqual(page["items"][0]["wait"], wait)
        self.assertTrue(page["coverage_complete"])

    def test_pure_code_change_needs_no_replay_budget_or_queue(self):
        page = work_ready.project_ready(
            self.catalog([blocked_view(WAITER_A, code_wait(BASELINE))]),
            role=WORKER, capacity_limit=10,
            snapshot_lookup=lambda key: {"id": SNAPSHOT_ID,
                                         "code_digest": CHANGED},
            current_snapshot_id=SNAPSHOT_ID)
        self.assertEqual([row["id"] for row in page["items"]], [WAITER_A])
        self.assertTrue(page["coverage_complete"])

    def test_malformed_stored_code_change_wait_is_unsupported(self):
        malformed = {**code_wait(BASELINE), "unexpected": True}
        for current_digest in (BASELINE, CHANGED):
            with self.subTest(current_digest=current_digest):
                calls = []
                def lookup(key):
                    calls.append(key)
                    return {"id": key, "code_digest": current_digest}

                page = work_ready.project_ready(
                    self.catalog([blocked_view(WAITER_A, malformed)]),
                    role=WORKER, capacity_limit=10,
                    snapshot_lookup=lookup, current_snapshot_id=SNAPSHOT_ID)
                self.assertEqual(page["items"], [])
                self.assertFalse(page["coverage_complete"])
                self.assertEqual(page["unsupported_count"], 1)
                self.assertEqual(calls, [])

    def test_valid_stored_code_change_smoke_refs_are_preserved(self):
        wait = {**code_wait(BASELINE), "smoke_refs": ["f" * 32]}
        page = work_ready.project_ready(
            self.catalog([blocked_view(WAITER_A, wait)]),
            role=WORKER, capacity_limit=10,
            snapshot_lookup=lambda key: {"id": key, "code_digest": CHANGED},
            current_snapshot_id=SNAPSHOT_ID)
        self.assertEqual(page["items"][0]["wait"], wait)
        self.assertTrue(page["coverage_complete"])

    def test_exact_snapshot_id_binding_is_required(self):
        page = work_ready.project_ready(
            self.catalog([blocked_view(WAITER_A, code_wait(BASELINE))]),
            role=WORKER, capacity_limit=10,
            snapshot_lookup=lambda key: {"id": OTHER_SNAPSHOT,
                                         "code_digest": CHANGED},
            current_snapshot_id=SNAPSHOT_ID)
        self.assertEqual(page["items"], [])
        self.assertFalse(page["coverage_complete"])
        self.assertEqual(page["unsupported_count"], 1)

    def test_unavailable_malformed_mismatched_lookups_are_unsupported(self):
        cases = {
            "none": lambda key: None,
            "non_dict": lambda key: "not-a-dict",
            "missing_id": lambda key: {"code_digest": CHANGED},
            "missing_digest": lambda key: {"id": SNAPSHOT_ID},
            "bad_digest": lambda key: {"id": SNAPSHOT_ID, "code_digest": "zzz"},
            "short_digest": lambda key: {"id": SNAPSHOT_ID, "code_digest": "b" * 63},
            "uppercase_digest": lambda key: {"id": SNAPSHOT_ID,
                                              "code_digest": "B" * 64},
        }
        def unavailable(key):
            raise RuntimeError("unavailable")

        cases["raising"] = unavailable
        for name, lookup in cases.items():
            with self.subTest(name=name):
                page = work_ready.project_ready(
                    self.catalog([blocked_view(WAITER_A, code_wait(BASELINE))]),
                    role=WORKER, capacity_limit=10,
                    snapshot_lookup=lookup, current_snapshot_id=SNAPSHOT_ID)
                self.assertEqual(page["items"], [], msg=name)
                self.assertFalse(page["coverage_complete"], msg=name)
                self.assertEqual(page["unsupported_count"], 1, msg=name)

    def test_malformed_baseline_digest_is_unsupported_without_lookup(self):
        waits = ({"kind": "code_change"},
                 {"kind": "code_change", "digest": None},
                 {"kind": "code_change", "digest": "zzz"},
                 {"kind": "code_change", "digest": "a" * 63},
                 {"kind": "code_change", "digest": "A" * 64},
                 {"kind": "code_change", "digest": 42})
        for wait in waits:
            with self.subTest(wait=wait):
                calls = []
                page = work_ready.project_ready(
                    self.catalog([blocked_view(WAITER_A, wait)]),
                    role=WORKER, capacity_limit=10,
                    snapshot_lookup=lambda key: calls.append(key),
                    current_snapshot_id=SNAPSHOT_ID)
                self.assertEqual(page["items"], [])
                self.assertFalse(page["coverage_complete"])
                self.assertEqual(page["unsupported_count"], 1)
                self.assertEqual(calls, [])

    def test_missing_or_invalid_snapshot_id_is_unsupported_without_lookup(self):
        for snapshot_id in (None, "", "not-hex", "c" * 63, "C" * 64, 42, ["c" * 64]):
            with self.subTest(snapshot_id=snapshot_id):
                calls = []
                page = work_ready.project_ready(
                    self.catalog([blocked_view(WAITER_A, code_wait(BASELINE))]),
                    role=WORKER, capacity_limit=10,
                    snapshot_lookup=lambda key: calls.append(key),
                    current_snapshot_id=snapshot_id)
                self.assertEqual(page["items"], [])
                self.assertFalse(page["coverage_complete"])
                self.assertEqual(page["unsupported_count"], 1)
                self.assertEqual(calls, [])

    def test_missing_snapshot_lookup_is_unsupported(self):
        page = work_ready.project_ready(
            self.catalog([blocked_view(WAITER_A, code_wait(BASELINE))]),
            role=WORKER, capacity_limit=10,
            current_snapshot_id=SNAPSHOT_ID)
        self.assertEqual(page["items"], [])
        self.assertFalse(page["coverage_complete"])
        self.assertEqual(page["unsupported_count"], 1)

    def test_no_lookup_for_invisible_or_irrelevant_candidates(self):
        calls = []

        def lookup(key):
            calls.append(key)
            return {"id": key, "code_digest": CHANGED}

        page = work_ready.project_ready(
            self.catalog([blocked_view(WAITER_A, code_wait(BASELINE))]),
            role=SEARCHER, capacity_limit=10,
            snapshot_lookup=lookup, current_snapshot_id=SNAPSHOT_ID)
        self.assertEqual(page["items"], [])
        self.assertTrue(page["coverage_complete"])
        self.assertEqual(page["unsupported_count"], 0)

        deadline = {"item": WAITER_A, "title": "Example", "status": "blocked",
                    "created_at": VIEW_TIMESTAMP,
                    "rev": 2, "holder": WORKER,
                    "wait": {"kind": "deadline", "at": "2999-01-01T00:00:00+00:00"}}
        page = work_ready.project_ready(
            self.catalog([{"item": WAITER_B, "title": "Example", "status": "open",
                           "created_at": VIEW_TIMESTAMP,
                           "rev": 1, "holder": None}, deadline]),
            role=WORKER, capacity_limit=10, snapshot_lookup=lookup,
            current_snapshot_id=SNAPSHOT_ID)
        self.assertEqual([row["id"] for row in page["items"]], [WAITER_B])
        self.assertFalse(page["coverage_complete"])
        self.assertEqual(page["unsupported_count"], 1)
        self.assertEqual(calls, [])

    def test_mixed_code_change_and_unsupported_without_object_budget(self):
        calls = []

        def lookup(key):
            calls.append(key)
            return {"id": key, "code_digest": CHANGED}

        deadline = {"item": TARGET_A, "title": "Example", "status": "blocked",
                    "created_at": VIEW_TIMESTAMP,
                    "rev": 2, "holder": WORKER,
                    "wait": {"kind": "deadline", "at": "2999-01-01T00:00:00+00:00"}}
        views = [blocked_view(WAITER_A, code_wait(BASELINE)),
                 {"item": WAITER_B, "title": "Example", "status": "open",
                  "created_at": VIEW_TIMESTAMP,
                  "rev": 1, "holder": None}, deadline]
        page = work_ready.project_ready(
            self.catalog(views), role=WORKER, capacity_limit=10,
            snapshot_lookup=lookup, current_snapshot_id=SNAPSHOT_ID)
        self.assertEqual({row["id"] for row in page["items"]}, {WAITER_A, WAITER_B})
        self.assertFalse(page["coverage_complete"])
        self.assertEqual(page["unsupported_count"], 1)
        self.assertEqual(page["total"], 2)
        self.assertEqual(calls, [SNAPSHOT_ID])

    def test_code_change_does_not_spend_object_replay_budget(self):
        object_waiter = "wi_" + "2" * 32
        self.waiting(object_waiter, {"kind": "object_resolved",
                                    "subject": {"type": "work_item", "id": TARGET_A}})
        self.close(TARGET_A, "dropped")
        object_view = self.view_for_catalog(object_waiter)
        code_view = blocked_view(WAITER_A, code_wait(BASELINE))
        page = self.ready(
            self.catalog([object_view, code_view]), replay_budget=1,
            snapshot_lookup=lambda key: {"id": key, "code_digest": CHANGED},
            current_snapshot_id=SNAPSHOT_ID)
        self.assertEqual({row["id"] for row in page["items"]},
                         {object_waiter, WAITER_A})
        self.assertTrue(page["coverage_complete"])
        self.assertEqual(page["unsupported_count"], 0)

    def test_snapshot_lookup_is_reused_for_multiple_candidates(self):
        calls = []

        def lookup(key):
            calls.append(key)
            return {"id": SNAPSHOT_ID, "code_digest": CHANGED}

        page = work_ready.project_ready(
            self.catalog([blocked_view(WAITER_A, code_wait(BASELINE)),
                          blocked_view(WAITER_B, code_wait("e" * 64))]),
            role=WORKER, capacity_limit=10,
            snapshot_lookup=lookup, current_snapshot_id=SNAPSHOT_ID)
        self.assertEqual({row["id"] for row in page["items"]},
                         {WAITER_A, WAITER_B})
        self.assertTrue(page["coverage_complete"])
        self.assertEqual(calls, [SNAPSHOT_ID])


if __name__ == "__main__":
    unittest.main()
