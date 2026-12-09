"""Stage-3 evidence: queue delivery is not a terminal-event acknowledgement.

The store's closed-row ``event_acknowledgements`` map is an exact post-success
receipt. Reading the converted ``work`` message records queue delivery only.
This test pins that difference on the same terminal event so a queue-backed
delivery projection is never presented as an acknowledgement.
"""
import dataclasses
import sys
import tomllib
import unittest
from pathlib import Path
from unittest.mock import patch

import support  # noqa: F401
from support import DevelopmentWorkFixture, bind_delivery
from mizu import work_item_events
from mizu.project import Project

ROOT = Path(__file__).resolve().parents[1]
SCHEMA = tomllib.loads(
    (ROOT / "examples" / "development" / "queues.toml").read_text(encoding="utf-8")
)["queues"]["work"]["schema"]

with patch.object(sys, "path", [str(ROOT / "examples" / "development"), *sys.path]):
    import convert_work


class EventDeliveryParityTests(DevelopmentWorkFixture):
    def setUp(self):
        super().setUp()
        roles = dict(self.config.roles)
        roles["worker"] = dataclasses.replace(
            roles["worker"], work_item_events=("done",), work_item_sources="own")
        roles["reviewer"] = dataclasses.replace(
            roles["reviewer"], work_item_events=("done",), work_item_sources="any")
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

    def acknowledgements(self, item_id):
        page = work_item_events.closed_page(self.store, self.config.roles, limit=10)
        row = next(row for row in page["items"] if row["id"] == item_id)
        return row["event_acknowledgements"]

    def test_queue_delivery_is_not_a_terminal_acknowledgement(self):
        snapshot = self.snapshot()
        seed = self.store.create(actor="worker", idempotency_key="event-delivery",
                                 title="Event delivery")["record"]["work_item"]
        bind_delivery(self.project, seed["id"], snapshot["id"])
        done = self.store.transition(seed["id"], expected_rev=3, status="done",
                                     actor="worker", reason="Done", snapshot_id=snapshot["id"])
        self.assertEqual(self.acknowledgements(seed["id"]),
                         {"reviewer": False, "worker": False})

        _, messages = convert_work.chain_plan(self.project.root, seed["id"], SCHEMA)
        for message in messages:
            self.queues.append("work", message["body"], "host",
                               refs=message.get("refs", []), id=message["id"])
        terminal = next(message for message in messages
                        if message["body"].get("kind") == "transition"
                        and message["body"].get("rev") == done["rev"]
                        and message["body"].get("status") == "done")
        delivered = self.queues.message(terminal["id"], "role:worker", unit="terminal-event")
        self.assertTrue(self.queues.delivered("work", delivered["seq"], "role:worker"))
        # Reading the event records delivery, not the store's post-success receipt.
        self.assertEqual(self.acknowledgements(seed["id"]),
                         {"reviewer": False, "worker": False})

        pending = work_item_events.pending(self.store, "worker", ("done",), sources="own")
        self.assertEqual([event["id"] for event in pending["events"]], [seed["id"]])
        work_item_events.acknowledge(self.store, "worker", [pending["events"][0]])
        self.assertEqual(self.acknowledgements(seed["id"]),
                         {"reviewer": False, "worker": True})
        self.assertTrue(self.queues.delivered("work", delivered["seq"], "role:worker"))


if __name__ == "__main__":
    unittest.main()
