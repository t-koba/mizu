"""Preparation-only code_change slice in work_ready never touches the queue."""
import hashlib
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

DEVELOPMENT = Path(__file__).resolve().parents[1]
with patch.object(sys, "path", [str(DEVELOPMENT), *sys.path]):
    from work_ready import project_ready

WORKER = "role:worker"
OTHER = "role:other"
WAITER = "wi_" + "f" * 32
SECOND = "wi_" + "0" * 32
OPEN_ID = "wi_" + "a" * 32
CURRENT_ID = "c" * 64
OTHER_ID = "d" * 64
DIGEST_OLD = "b" * 64
DIGEST_NEW = "a" * 64


def code_change_wait(digest=DIGEST_OLD, **extra):
    wait = {"kind": "code_change", "digest": digest}
    wait.update(extra)
    return wait


def entry_for(item, *, status="blocked", holder=WORKER, wait=None, seed="a", ident="b", title="Example",
              created_at="2026-01-01T00:00:00+00:00"):
    view = {"item": item, "status": status, "rev": 2, "title": title, "holder": holder,
            "created_at": created_at}
    if wait is not None:
        view["wait"] = wait
    seed_event = hashlib.sha256((seed + item).encode()).hexdigest()[:32]
    ident_value = hashlib.sha256((ident + item).encode()).hexdigest()[:32]
    return {"view": view, "item": item, "seed_event": seed_event, "id": ident_value}


def catalog_for(entries):
    return {"item_filter": None, "coverage_incomplete": False, "incomplete": [],
            "active": entries, "stale": []}


def ready(entries, lookup=None, current=CURRENT_ID, **kwargs):
    params = {"role": WORKER, "capacity_limit": 10}
    if lookup is not None:
        params["snapshot_lookup"] = lookup
    params["current_snapshot_id"] = current
    params.update(kwargs)
    return project_ready(catalog_for(entries), **params)


def lookup_for(mapping, calls=None):
    def lookup(snapshot_id):
        if calls is not None:
            calls.append(snapshot_id)
        value = mapping.get(snapshot_id)
        if isinstance(value, Exception):
            raise value
        return value
    return lookup


def binding(snapshot_id=CURRENT_ID, digest=DIGEST_NEW, **extra):
    record = {"id": snapshot_id, "code_digest": digest}
    record.update(extra)
    return record


class DueTests(unittest.TestCase):
    def test_changed_digest_blocked_is_included_preserving_status_and_wait(self):
        wait = code_change_wait(digest=DIGEST_OLD)
        lookup = lookup_for({CURRENT_ID: binding(digest=DIGEST_NEW)})
        result = ready([entry_for(WAITER, wait=wait)], lookup)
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

    def test_changed_digest_for_held_doing_is_included(self):
        wait = code_change_wait(digest=DIGEST_OLD)
        lookup = lookup_for({CURRENT_ID: binding(digest=DIGEST_NEW)})
        result = ready([entry_for(WAITER, status="doing", holder=WORKER, wait=wait)], lookup)
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["total"], 1)
        self.assertEqual(result["items"][0]["status"], "doing")
        self.assertEqual(result["items"][0]["wait"], wait)

    def test_due_needs_no_queue_query_or_replay_budget(self):
        wait = code_change_wait(digest=DIGEST_OLD)
        lookup = lookup_for({CURRENT_ID: binding(digest=DIGEST_NEW)})
        def failing_query(request, **kwargs):
            raise AssertionError("code_change slice must not query")
        result = project_ready(
            catalog_for([entry_for(WAITER, wait=wait)]),
            role=WORKER, capacity_limit=10, current_snapshot_id=CURRENT_ID,
            snapshot_lookup=lookup, queue_query=failing_query,
            replay_budget=0, outside_fact_budget=0,
        )
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["total"], 1)

    def test_multiple_waiters_share_single_lookup(self):
        first = code_change_wait(digest=DIGEST_OLD)
        second = code_change_wait(digest=DIGEST_OLD)
        calls = []
        lookup = lookup_for({CURRENT_ID: binding(digest=DIGEST_NEW)}, calls)
        result = ready(
            [entry_for(WAITER, wait=first, seed="w", ident="w"),
             entry_for(SECOND, wait=second, seed="s", ident="s")],
            lookup,
        )
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["total"], 2)
        self.assertEqual(calls, [CURRENT_ID])


class PendingTests(unittest.TestCase):
    def test_equal_digest_is_pending_without_coverage_loss(self):
        wait = code_change_wait(digest=DIGEST_NEW)
        lookup = lookup_for({CURRENT_ID: binding(digest=DIGEST_NEW)})
        result = ready([entry_for(WAITER, wait=wait)], lookup)
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 0)
        self.assertEqual(result["total"], 0)
        self.assertEqual(result["items"], [])

    def test_pending_blocked_wait_remains_blocked_for_sole_writer(self):
        wait = code_change_wait(digest=DIGEST_NEW)
        lookup = lookup_for({CURRENT_ID: binding(digest=DIGEST_NEW)})
        result = ready([entry_for(WAITER, wait=wait)], lookup,
                       writer_roles=frozenset({"worker"}))

        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["wait_outcomes"], {
            "scope": "role_visible_supplied_catalog_waiters",
            "due": 0, "pending": 1, "unsupported": 0,
        })
        self.assertEqual(result["total"], 1)
        self.assertEqual(result["items"][0]["status"], "blocked")
        self.assertEqual(result["items"][0]["holder"], WORKER)
        self.assertEqual(result["items"][0]["wait"], wait)
        self.assertFalse(result["runtime_parity"])
        self.assertFalse(result["source_coverage_proved"])

    def test_equal_digest_for_held_doing_is_pending(self):
        wait = code_change_wait(digest=DIGEST_NEW)
        lookup = lookup_for({CURRENT_ID: binding(digest=DIGEST_NEW)})
        result = ready([entry_for(WAITER, status="doing", holder=WORKER, wait=wait)],
                       lookup, writer_roles=frozenset({"worker"}))
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 0)
        self.assertEqual(result["total"], 0)

    def test_pending_preserves_no_wait_results(self):
        wait = code_change_wait(digest=DIGEST_NEW)
        lookup = lookup_for({CURRENT_ID: binding(digest=DIGEST_NEW)})
        open_entry = entry_for(OPEN_ID, status="open", holder=WORKER, wait=None, seed="o", ident="o")
        result = ready([entry_for(WAITER, wait=wait, seed="w", ident="w"), open_entry], lookup)
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 0)
        self.assertEqual(result["total"], 1)
        self.assertEqual(result["items"][0]["id"], OPEN_ID)


class UnknownTests(unittest.TestCase):
    def test_missing_current_snapshot_id_is_unsupported(self):
        wait = code_change_wait(digest=DIGEST_OLD)
        lookup = lookup_for({CURRENT_ID: binding(digest=DIGEST_NEW)})
        for current in (None,):
            with self.subTest(current=current):
                result = ready([entry_for(WAITER, wait=wait)], lookup, current=current)
                self.assertFalse(result["coverage_complete"])
                self.assertEqual(result["unsupported_count"], 1)
                self.assertEqual(result["items"], [])

    def test_malformed_current_snapshot_id_is_unsupported(self):
        wait = code_change_wait(digest=DIGEST_OLD)
        calls = []
        lookup = lookup_for({CURRENT_ID: binding(digest=DIGEST_NEW)}, calls)
        for bad in ("", "bad", "G" * 64, "c" * 63, "c" * 65, 123, b"c" * 64):
            with self.subTest(bad=bad):
                calls.clear()
                result = ready([entry_for(WAITER, wait=wait)], lookup, current=bad)
                self.assertFalse(result["coverage_complete"])
                self.assertEqual(result["unsupported_count"], 1)
                self.assertEqual(result["items"], [])
        self.assertEqual(calls, [])

    def test_malformed_baseline_is_unsupported_without_lookup(self):
        calls = []
        lookup = lookup_for({CURRENT_ID: binding(digest=DIGEST_NEW)}, calls)
        bad_waits = [
            {"kind": "code_change"},
            {"kind": "code_change", "digest": "bad"},
            {"kind": "code_change", "digest": "G" * 64},
            {"kind": "code_change", "digest": "b" * 63},
            {"kind": "code_change", "digest": 123},
            {"kind": "code_change", "digest": DIGEST_OLD, "extra": 1},
        ]
        for bad in bad_waits:
            with self.subTest(bad=bad):
                calls.clear()
                result = ready([entry_for(WAITER, wait=dict(bad))], lookup)
                self.assertFalse(result["coverage_complete"])
                self.assertEqual(result["unsupported_count"], 1)
                self.assertEqual(result["items"], [])
        self.assertEqual(calls, [])

    def test_missing_snapshot_lookup_is_unsupported(self):
        wait = code_change_wait(digest=DIGEST_OLD)
        result = ready([entry_for(WAITER, wait=wait)], None)
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)
        self.assertEqual(result["items"], [])

    def test_lookup_exception_is_unsupported(self):
        wait = code_change_wait(digest=DIGEST_OLD)
        lookup = lookup_for({CURRENT_ID: RuntimeError("unavailable")})
        result = ready([entry_for(WAITER, wait=wait)], lookup)
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)
        self.assertEqual(result["items"], [])

    def test_absent_binding_is_unsupported(self):
        wait = code_change_wait(digest=DIGEST_OLD)
        result = ready([entry_for(WAITER, wait=wait)], lookup_for({}))
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)
        self.assertEqual(result["items"], [])

    def test_mismatched_binding_id_is_unsupported(self):
        wait = code_change_wait(digest=DIGEST_OLD)
        lookup = lookup_for({CURRENT_ID: binding(snapshot_id=OTHER_ID, digest=DIGEST_NEW)})
        result = ready([entry_for(WAITER, wait=wait)], lookup)
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)
        self.assertEqual(result["items"], [])

    def test_invalid_binding_digest_is_unsupported(self):
        wait = code_change_wait(digest=DIGEST_OLD)
        bad_bindings = [
            {"id": CURRENT_ID},
            {"id": CURRENT_ID, "code_digest": "bad"},
            {"id": CURRENT_ID, "code_digest": "G" * 64},
            {"id": CURRENT_ID, "code_digest": 123},
            {"id": CURRENT_ID, "code_digest": None},
            None,
            "unexpected",
        ]
        for bad in bad_bindings:
            with self.subTest(bad=bad):
                result = ready([entry_for(WAITER, wait=wait)], lookup_for({CURRENT_ID: bad}))
                self.assertFalse(result["coverage_complete"])
                self.assertEqual(result["unsupported_count"], 1)
                self.assertEqual(result["items"], [])

    def test_invisible_other_role_never_invokes_lookup(self):
        wait = code_change_wait(digest=DIGEST_OLD)
        calls = []
        lookup = lookup_for({CURRENT_ID: binding(digest=DIGEST_NEW)}, calls)
        result = ready([entry_for(WAITER, holder=OTHER, wait=wait)], lookup,
                       writer_roles=frozenset({"worker"}))
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 0)
        self.assertEqual(result["total"], 0)
        self.assertEqual(result["items"], [])
        self.assertEqual(calls, [])

    def test_invisible_needs_no_lookup_or_snapshot(self):
        wait = code_change_wait(digest=DIGEST_OLD)
        result = project_ready(
            catalog_for([entry_for(WAITER, holder=OTHER, wait=wait)]),
            role=WORKER, capacity_limit=10,
        )
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 0)
        self.assertEqual(result["total"], 0)

    def test_unsupported_preserves_no_wait_results(self):
        wait = code_change_wait(digest=DIGEST_OLD)
        open_entry = entry_for(OPEN_ID, status="open", holder=WORKER, wait=None, seed="o", ident="o")
        result = ready([entry_for(WAITER, wait=wait, seed="w", ident="w"), open_entry], None)
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)
        self.assertEqual(result["total"], 1)
        self.assertEqual(result["items"][0]["id"], OPEN_ID)


if __name__ == "__main__":
    unittest.main()
