"""Stage-3 evidence: the advisory changes feed is not the store change scan.

Both feeds coalesce current items, but they are different facts: the store's
`work_changes.page` carries the full record from the history replay,
while the queue-backed `changes_page` carries a validated projection and
explicit advisory coverage labels. This pins the mapping so a
consumer never treats the queue page as parity or as an acknowledgement.
"""
import sys
import tomllib
import unittest
from pathlib import Path
from unittest.mock import patch

import support  # noqa: F401  (puts src on the path)
from support import DevelopmentWorkFixture, retired_store
from mizu.kernel.queue_query import query_queue
from mizu_development import work_changes
from mizu_development.work_queue_store import QueueWorkStore

ROOT = Path(__file__).resolve().parents[1]
SCHEMA = tomllib.loads(
    (ROOT / "examples" / "development" / "queues.toml").read_text(encoding="utf-8")
)["queues"]["work"]["schema"]
with patch.object(sys, "path", [str(ROOT / "examples" / "development"), *sys.path]):
    from mizu_development import work_replay, work_view
    from mizu_development import work_writer


class ChangesFieldParityTests(DevelopmentWorkFixture):
    def test_changes_pages_share_facts_but_not_representation(self):
        store = self.project.work_items
        alpha = store.create(actor="worker", idempotency_key="alpha", title="Alpha")["record"]["work_item"]
        beta = store.create(actor="worker", idempotency_key="beta", title="Beta")["record"]["work_item"]
        store.transition(alpha["id"], expected_rev=1, status="doing", actor="worker")
        store_page = work_changes.page(QueueWorkStore(self.project), limit=64)
        self.assertEqual(set(store_page), {"items", "cursor", "next_cursor", "has_more"})

        seeds = {}
        for key, title in (("alpha", "Alpha"), ("beta", "Beta")):
            seeds[key] = work_writer.append_seed(
                self.project.kernel_queues, SCHEMA, actor="worker",
                idempotency_key=key, title=title)
        # Advance one queue item to doing so the advisory page covers both
        # open and doing currents without any store replay.
        queue_alpha = next(
            view for view in work_replay.project(
                work_replay.read_global_messages(
                    lambda query: query_queue(
                        self.project.kernel_queues, query["queue"], "operator",
                        query=query["query"], cursor=query.get("cursor")),
                    pages=1),
                SCHEMA)
            if view["title"] == "Alpha")
        work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=queue_alpha,
            previous_event_id=seeds["alpha"]["message"]["id"], expected_rev=1,
            status="doing", actor="worker")

        def changes(**kwargs):
            return work_view.changes_page(
                lambda query: query_queue(self.project.kernel_queues, query["queue"],
                                          "operator", query=query["query"],
                                          cursor=query.get("cursor")),
                SCHEMA, snapshot_lookup=lambda key: self.project.snapshots.binding(key),
                message_lookup=lambda key: self.project.kernel_queues.message(
                    key, "operator", no_recovery=True), **kwargs)

        queue_page = changes(limit=64)
        self.assertEqual(queue_page["coverage"], "bounded_window_page_only")
        self.assertIs(queue_page["source_coverage_proved"], False)
        self.assertIs(queue_page["advisory"], True)
        self.assertIs(queue_page["pre_cutover"], True)
        self.assertIs(queue_page["store_authoritative"], True)
        self.assertIs(queue_page["window_complete"], True)
        self.assertEqual(queue_page["limit"], 64)
        for key in ("after", "fence", "high_water", "generation", "view_at"):
            self.assertIn(key, queue_page)
        self.assertNotIn("source_coverage_proved", store_page)

        rows = {row["item"]["id"]: row for row in store_page["items"]}
        entries = {entry["item"]: entry for entry in queue_page["items"]}
        self.assertEqual(set(rows), {alpha["id"], beta["id"]})
        self.assertEqual(set(entries), set(rows))
        # Independent seeds with the same actor/key share an identity.
        for row in rows.values():
            self.assertEqual(set(row), {"item", "doing_since", "blocked_since"})
            self.assertIn(row["item"]["title"], {"Alpha", "Beta"})
        by_title = {entry["current"]["title"]: entry for entry in entries.values()}
        self.assertEqual(set(by_title), {"Alpha", "Beta"})
        for entry in entries.values():
            self.assertEqual(set(entry), {"item", "current", "latest_seq"})
            current = entry["current"]
            self.assertNotIn("id", current)
            for field in ("title", "status", "rev"):
                self.assertEqual(current[field], rows[entry["item"]]["item"][field])
            self.assertIn("created_at", current)
            self.assertIsInstance(entry["latest_seq"], int)
            self.assertIn(current["kind"], {"item", "transition"})
            self.assertNotIn("transition", current)
            self.assertIn("updated_at", current)

        doing_current = by_title["Alpha"]["current"]
        self.assertEqual(doing_current["status"], "doing")
        self.assertEqual(doing_current["kind"], "transition")
        open_current = by_title["Beta"]["current"]
        self.assertEqual(open_current["status"], "open")
        self.assertNotIn("holder", open_current)
        self.assertNotIn("delivery", open_current)

        with retired_store(self.project):
            retired_page = changes(limit=64)
        self.assertEqual(retired_page["items"], queue_page["items"])
        for key in ("coverage", "source_coverage_proved", "advisory", "pre_cutover",
                    "store_authoritative", "window_complete", "limit", "after",
                    "fence", "high_water", "generation", "has_more"):
            self.assertEqual(retired_page[key], queue_page[key])

        first = changes(limit=1)
        self.assertIsNotNone(first["next_cursor"])
        continuation = changes(cursor=first["next_cursor"], limit=1)
        with retired_store(self.project):
            retired_continuation = changes(cursor=first["next_cursor"], limit=1)
        self.assertEqual(retired_continuation["items"], continuation["items"])
        for key in ("coverage", "source_coverage_proved", "advisory", "pre_cutover",
                    "store_authoritative", "window_complete", "limit", "after",
                    "fence", "high_water", "generation", "has_more"):
            self.assertEqual(retired_continuation[key], continuation[key])


if __name__ == "__main__":
    unittest.main()
