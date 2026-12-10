"""Stage-3 evidence: the advisory changes feed is not the store change scan.

Both feeds coalesce current items, but they are different facts: the store's
`page_changes_readonly` carries the full record plus live-index timestamps,
while the queue-backed `changes_page` carries a validated projection, the
chain seal, and explicit advisory coverage labels. This pins the mapping so a
consumer never treats the queue page as parity or as an acknowledgement.
"""
import json
import sys
import tomllib
import unittest
from pathlib import Path

import support  # noqa: F401  (puts src on the path)
from support import DevelopmentWorkFixture, retired_store
from mizu.kernel.queue_query import query_queue

ROOT = Path(__file__).resolve().parents[1]
SCHEMA = tomllib.loads(
    (ROOT / "examples" / "development" / "queues.toml").read_text(encoding="utf-8")
)["queues"]["work"]["schema"]
sys.path.insert(0, str(ROOT / "examples" / "development"))
import convert_work
import work_view


class ChangesFieldParityTests(DevelopmentWorkFixture):
    def test_changes_pages_share_facts_but_not_representation(self):
        store = self.project.work_items
        alpha = store.create(actor="worker", idempotency_key="alpha", title="Alpha")["record"]["work_item"]
        beta = store.create(actor="worker", idempotency_key="beta", title="Beta")["record"]["work_item"]
        store.transition(alpha["id"], expected_rev=1, status="doing", actor="worker")
        store_page = store.page_changes_readonly(limit=64)
        self.assertEqual(set(store_page), {"items", "cursor", "next_cursor", "has_more"})

        for item in (alpha, beta):
            _, messages = convert_work.chain_plan(self.project.root, item["id"], SCHEMA)
            for message in messages:
                self.project.kernel_queues.append(
                    "work", message["body"], "host", refs=message.get("refs", []),
                    id=message["id"])
        queue_page = work_view.changes_page(
            lambda query: query_queue(self.project.kernel_queues, query["queue"], "operator",
                                      query=query["query"], cursor=query.get("cursor")),
            SCHEMA, limit=64,
            snapshot_lookup=lambda key: self.project.snapshots.binding(key),
            message_lookup=lambda key: self.project.kernel_queues.message(
                key, "operator", no_recovery=True))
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
        for item_id, row in rows.items():
            entry = entries[item_id]
            self.assertEqual(set(row), {"item", "doing_since", "blocked_since"})
            self.assertEqual(set(entry), {"item", "current", "latest_seq", "seal_event"})
            current = entry["current"]
            self.assertEqual(current["item"], item_id)
            self.assertNotIn("id", current)
            for field in ("title", "status", "rev", "created_at"):
                self.assertEqual(current[field], row["item"][field])
            self.assertIsInstance(entry["latest_seq"], int)
            self.assertRegex(entry["seal_event"], r"^[0-9a-f]{32}$")
            self.assertIn(current["kind"], {"item", "transition"})

        doing = rows[alpha["id"]]
        doing_current = entries[alpha["id"]]["current"]
        self.assertIsNotNone(doing["doing_since"])
        self.assertEqual(doing["item"]["holder"], "worker")
        self.assertEqual(doing_current["holder"], "role:worker")
        self.assertEqual(doing_current["kind"], "transition")
        self.assertNotIn("transition", doing_current)
        self.assertIn("transition", doing["item"])
        self.assertEqual(json.loads(doing_current["delivery"]), doing["item"]["delivery"])
        self.assertEqual(doing_current["delivery_schema"], doing["item"]["delivery_schema"])
        self.assertNotIn("scope", doing_current)
        self.assertNotIn("wait", doing_current)
        self.assertNotIn("updated_at", doing_current)
        for field in ("scope", "wait", "updated_at"):
            self.assertIn(field, doing["item"])

        open_row = rows[beta["id"]]
        self.assertIsNone(open_row["doing_since"])
        self.assertNotIn("holder", entries[beta["id"]]["current"])
        self.assertNotIn("delivery", entries[beta["id"]]["current"])

        with retired_store(self.project):
            retired_page = work_view.changes_page(
                lambda query: query_queue(self.project.kernel_queues, query["queue"],
                                          "operator", query=query["query"],
                                          cursor=query.get("cursor")),
                SCHEMA, limit=64,
                snapshot_lookup=lambda key: self.project.snapshots.binding(key),
                message_lookup=lambda key: self.project.kernel_queues.message(
                    key, "operator", no_recovery=True))
        self.assertEqual(retired_page["items"], queue_page["items"])
        for key in ("coverage", "source_coverage_proved", "advisory", "pre_cutover",
                    "store_authoritative", "window_complete", "limit", "after",
                    "fence", "high_water", "generation", "has_more"):
            self.assertEqual(retired_page[key], queue_page[key])

        def changes(**kwargs):
            return work_view.changes_page(
                lambda query: query_queue(self.project.kernel_queues, query["queue"],
                                          "operator", query=query["query"],
                                          cursor=query.get("cursor")),
                SCHEMA, snapshot_lookup=lambda key: self.project.snapshots.binding(key),
                message_lookup=lambda key: self.project.kernel_queues.message(
                    key, "operator", no_recovery=True), **kwargs)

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
