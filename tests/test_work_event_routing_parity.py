"""Stage-3 evidence: terminal subscriptions route in the store, not the queue.

The store's `event_delivery` summary filters terminal events by each role's
`work_item_events` and `work_item_sources`. The declared `work` queue is
readable by every `role:*` principal, so queue delivery can credit a role that
does not subscribe to that terminal status. A queue-backed receipt therefore
has to carry its role routing explicitly; delivery alone cannot prove it.
"""
import dataclasses
import sys
import tomllib
import unittest
from pathlib import Path

import support  # noqa: F401  (puts src on the path)
from support import DevelopmentWorkFixture, bind_delivery
from mizu import work_item_events
from mizu.project import Project

ROOT = Path(__file__).resolve().parents[1]
SCHEMA = tomllib.loads(
    (ROOT / "examples" / "development" / "queues.toml").read_text(encoding="utf-8")
)["queues"]["work"]["schema"]
sys.path.insert(0, str(ROOT / "examples" / "development"))
import convert_work


class EventRoutingParityTests(DevelopmentWorkFixture):
    def setUp(self):
        super().setUp()
        roles = dict(self.config.roles)
        roles["worker"] = dataclasses.replace(
            roles["worker"], work_item_events=("done",), work_item_sources="own")
        roles["reviewer"] = dataclasses.replace(
            roles["reviewer"], work_item_events=("done",), work_item_sources="any")
        roles["reporter"] = dataclasses.replace(
            roles["reporter"], work_item_events=("dropped",), work_item_sources="any")
        self.config = dataclasses.replace(self.config, roles=roles)
        self.project = Project(self.config, self.project.name)
        self.store = self.project.work_items
        self.queues = self.project.kernel_queues

    def snapshot(self):
        captured = self.project.snapshots.capture_files(self.project.workspace)
        verification = {"passed": True, "code_digest": captured["code_digest"], "run": "run-1"}
        snapshot = self.project.snapshots.create(
            captured, goal="Goal", state="State", run="run-1", outcome="done",
            summary="Snapshot", verification=verification)
        self.project.snapshots.publish(snapshot)
        return snapshot

    def rows(self):
        summary = work_item_events.progress(self.store, self.config.roles, limit=10)
        return {row["role"]: row for row in summary["roles"]}

    def test_subscription_routing_is_not_queue_readability(self):
        snapshot = self.snapshot()
        done_seed = self.store.create(actor="worker", idempotency_key="routing-done",
                                      title="Done route")["record"]["work_item"]
        bind_delivery(self.project, done_seed["id"], snapshot["id"])
        done = self.store.transition(done_seed["id"], expected_rev=3, status="done",
                                     actor="worker", reason="Done", snapshot_id=snapshot["id"])
        drop_seed = self.store.create(actor="worker", idempotency_key="routing-drop",
                                      title="Drop route")["record"]["work_item"]
        dropped = self.store.transition(drop_seed["id"], expected_rev=1, status="dropped",
                                       actor="worker", reason="No longer needed")
        done_event = f"work_item:{done_seed['id']}:{done['rev']}"
        drop_event = f"work_item:{drop_seed['id']}:{dropped['rev']}"

        rows = self.rows()
        self.assertEqual(set(rows), {"worker", "reviewer", "reporter"})
        self.assertEqual(rows["worker"]["subscribed"], ["done"])
        self.assertEqual(rows["worker"]["sources"], "own")
        self.assertEqual(rows["worker"]["pending_event_ids"], [done_event])
        self.assertEqual(rows["reviewer"]["sources"], "any")
        self.assertEqual(rows["reviewer"]["pending_event_ids"], [done_event])
        self.assertEqual(rows["reporter"]["subscribed"], ["dropped"])
        self.assertEqual(rows["reporter"]["pending_event_ids"], [drop_event])
        self.assertEqual(rows["reporter"]["pending"], 1)

        page = work_item_events.closed_page(self.store, self.config.roles, limit=10)
        done_row = next(row for row in page["items"] if row["id"] == done_seed["id"])
        self.assertEqual(done_row["event_acknowledgements"],
                         {"reviewer": False, "worker": False})
        self.assertNotIn("reporter", done_row["event_acknowledgements"])

        _, messages = convert_work.chain_plan(self.project.root, done_seed["id"], SCHEMA)
        for message in messages:
            self.queues.append("work", message["body"], "host",
                               refs=message.get("refs", []), id=message["id"])
        terminal = next(message for message in messages
                        if message["body"].get("kind") == "transition"
                        and message["body"].get("rev") == done["rev"]
                        and message["body"].get("status") == "done")
        delivered = self.queues.message(terminal["id"], "role:reporter", unit="routing-probe")
        self.assertTrue(self.queues.delivered("work", delivered["seq"], "role:reporter"))
        # Queue read access is broader than the terminal subscription.
        rows = self.rows()
        self.assertEqual(rows["reporter"]["pending_event_ids"], [drop_event])
        self.assertEqual(rows["reporter"]["pending"], 1)

        pending = work_item_events.pending(self.store, "worker", ("done",), sources="own")
        work_item_events.acknowledge(self.store, "worker", pending["events"])
        rows = self.rows()
        self.assertEqual((rows["worker"]["pending"], rows["worker"]["acknowledged"]), (0, 1))
        self.assertEqual((rows["reviewer"]["pending"], rows["reviewer"]["acknowledged"]), (1, 0))
        self.assertEqual((rows["reporter"]["pending"], rows["reporter"]["acknowledged"]), (1, 0))
        self.assertTrue(self.queues.delivered("work", delivered["seq"], "role:reporter"))


if __name__ == "__main__":
    unittest.main()
