"""Blocked-work diagnostics are bounded observations, never ledger mutations."""
import json
from unittest.mock import patch

from mizu_development import open_pages
from support import Fixture
from support import corrupt_history_record, history_message_path, history_record
from mizu.runtime import prompt_for


class BlockedWorkStatusTests(Fixture):
    def block(self, key):
        store = self.project.work_items
        item = store.create(idempotency_key=key, title=key, actor="worker")["record"]["work_item"]
        return store.transition(item["id"], expected_rev=1, status="blocked", actor="worker")

    def view(self):
        return open_pages.blocked_liveness(self.project.work_items)

    def test_absence_is_actionable_without_implicit_transition(self):
        store = self.project.work_items
        blocked = self.block("absent")
        path = history_message_path(self.project, blocked["id"], 2)
        before = path.read_bytes()
        row = self.view()["items"][0]
        self.assertEqual((row["state"], row["reason"]), ("absent", "no_wait"))
        self.assertEqual(open_pages.page_ready(store, role_name="worker")["total"], 1)
        self.assertEqual(open_pages.page_ready(store, role_name="reviewer")["total"], 0)
        ready = json.loads(prompt_for(self.context()))["ready_work"]["items"][0]
        self.assertFalse(ready["wait_satisfied"])
        self.assertEqual(ready["wait_liveness"]["state"], "absent")
        self.assertEqual(path.read_bytes(), before)
        self.assertEqual(store.get(blocked["id"]), blocked)
        store.transition(blocked["id"], expected_rev=2, status="open", actor="worker")
        self.assertEqual(store.get(blocked["id"])["rev"], 3)  # Chain replay survives.

    def test_queue_source_falls_back_or_fails_closed(self):
        self.block("fallback")
        store = self.project.work_items
        native = open_pages.blocked_liveness(store)
        queues = {name: value for name, value in store.queues.items() if name != "work"}
        with patch.object(store, "queues", queues):
            fallback = open_pages.queue_blocked_liveness(store)
        self.assertEqual(fallback["diagnostic"], "queue_undeclared")
        self.assertEqual(fallback["items"], native["items"])
        self.assertEqual(fallback["counts"], native["counts"])
        self.assertEqual(fallback["total"], native["total"])

        self.project.kernel_queues.append(
            "work", {"item": "wi_" + "a" * 32, "title": "Broken",
                     "kind": "item", "rev": 2, "status": "open"},
            "role:worker")
        view = open_pages.queue_blocked_liveness(store)
        self.assertEqual(view["diagnostic"], "unreadable")
        self.assertEqual(view["items"], [])
        self.assertIsNone(view["total"])
        self.assertFalse(view["coverage_complete"])

    def test_queue_source_reports_busy_as_unreadable(self):
        from mizu.errors import Busy
        from mizu_development import work_view
        store = self.project.work_items
        with patch.object(work_view, "read_global_messages",
                          side_effect=Busy("pending queue intent")):
            view = open_pages.queue_blocked_liveness(store)
        self.assertEqual(view["diagnostic"], "unreadable")
        self.assertIsNone(view["total"])

    def test_replay_budget_covers_the_queue_head(self):
        from mizu.kernel.queues import QueueStore
        from mizu_development import work_view
        seen = []

        def capture(queue_query, pages):
            seen.append(pages)
            return []

        with patch.object(QueueStore, "_head", return_value=2000), \
                patch.object(work_view, "read_global_messages", side_effect=capture):
            view = open_pages.queue_blocked_liveness(self.project.work_items)
        self.assertIsNone(view["diagnostic"])
        self.assertTrue(seen)
        self.assertGreaterEqual(seen[0] * work_view.PAGE_LIMIT, 2000)

    def test_incomplete_ledger_invalidates_whole_projection_without_repair(self):
        blocked = self.block("broken-chain")
        record = history_record(self.project, blocked["id"], 2)
        record["rev"] = 4
        corrupt_history_record(self.project, blocked["id"], 2, record=record)
        view = self.view()
        self.assertEqual(view["diagnostic"], "unreadable")
        self.assertIsNone(view["total"])
        self.assertIsNone(view["truncated"])
        self.assertFalse(view["coverage_complete"])
        self.assertEqual(history_record(self.project, blocked["id"], 2), record)
