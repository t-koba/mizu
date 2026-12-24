"""Terminal work through queue wake, unit opening and finish settlement."""
import json
from dataclasses import replace
from unittest.mock import patch

from support import Fixture, HOLDER_ATTESTATION, ScriptDriver
from test_work_notices import queues_for
from mizu import queue_facts
from mizu_development import closed_pages, lifecycle, work_notices
from mizu.config import load
from mizu.errors import ConfigError, Denied
from mizu.fs import write_json
from mizu.project import Project
from mizu.runtime import Engine


class TerminalNoticeQueueTests(Fixture):
    def setUp(self):
        super().setUp()
        creator = {"type": "string", "required": True, "values": ["reviewer"]}
        base = self.config.completion_evidence
        self.config = replace(self.config, queues=queues_for(extra={"creator": creator}),
                              completion_evidence=replace(base, default=HOLDER_ATTESTATION))
        self.restart()

    def restart(self):
        self.project = Project(self.config, self.project.name)
        self.items = self.project.work_items
        self.queues = self.project.kernel_queues

    def create(self, creator="reviewer"):
        return self.items.create(idempotency_key=creator, title="Review", actor=creator)["record"]["work_item"]["id"]

    def drop(self, creator="reviewer"):
        return self.items.transition(self.create(creator), expected_rev=1, status="dropped",
                                     actor="worker", reason="bye")

    def dispatch(self, item, *, ack=False):
        self.assertTrue(queue_facts.due(self.project, "worker"))
        rows = []

        def act(ctx, prompt, *_):
            opening = json.loads(prompt)
            self.assertNotIn("work_item_events", opening)
            [row] = next(q["messages"] for q in opening["queues"] if q["queue"] == "nq")
            rows.append(row)
            if ack:
                ctx.handle("finish", {"outcome": "wait", "next_step": "Continue the work", "summary": "Reviewed closure",
                                      "state": "Await more reviews", "ack_events": [row["ack_handle"]]})

        result = Engine(self.config, driver=ScriptDriver(act)).run(self.project, "worker", event_trigger=True)
        self.assertEqual(result["status"], "completed", result)
        [row] = rows
        self.assertEqual(row["id"], work_notices.message_id("nq", item["id"], item["rev"]))
        detail = json.loads(row["body"]["detail"])
        self.assertEqual((detail["source"], detail["type"], detail["creator"]),
                         ("work_item", item["status"], "reviewer"))
        return row

    def assert_quiet(self):
        self.assertFalse(queue_facts.due(self.project, "worker"))
        self.assertNotIn("nq", [q["queue"] for q in queue_facts.opening(self.project, "worker")])

    def test_omission_reopens_until_finish_ack_survives_restart(self):
        item = self.drop()
        first = self.dispatch(item)
        self.assertEqual(self.queues.read("nack", "host", cursor=0)["messages"], [])
        self.restart()
        token = self.dispatch(item, ack=True)["ack_token"]
        self.assertEqual(token, first["ack_token"])
        self.restart()
        self.assert_quiet()
        [receipt] = self.queues.read("nack", "host", cursor=0)["messages"]
        self.assertEqual((receipt["id"], receipt["body"]["source_id"]), (token[:32], first["id"]))
        self.assertEqual(self.queues.message(first["id"], "host")["body"], first["body"])
        self.assertEqual(closed_pages.page_readonly(self.items, limit=10)["items"][0]["id"], item["id"])

    def test_creator_routes_independently_of_grants(self):
        with self.assertRaises(ConfigError):
            queues_for(bad={"read": ["host"]})
        self.drop("worker")
        self.assert_quiet()
        item = self.drop()
        self.assertFalse(queue_facts.due(self.project, "reviewer"))
        self.assertEqual(queue_facts.opening(self.project, "reviewer"), [])
        row = self.dispatch(item)
        with self.assertRaises(Denied):
            self.queues.message(row["id"], "role:reviewer")
        with self.assertRaises(Denied):
            self.queues.append("nq", row["body"], actor="role:worker")
        with self.assertRaises(Denied):
            self.queues.remove(row["id"], actor="role:worker")

    def test_supersession_then_reopen_with_unacknowledged_notices(self):
        dropped = self.drop()
        self.dispatch(dropped)
        key = dropped["id"]
        done = self.items.transition(key, expected_rev=2, status="done", actor="worker",
                                     reason="fix", evidence={"statement": "verified"})
        self.dispatch(done)
        self.items.append_successor(key, expected_rev=3,
            build=lambda current: lifecycle.reopen(current, "worker", "challenge"))
        self.assert_quiet()
        self.assertEqual(closed_pages.page_readonly(self.items, limit=10)["total"], 0)

    @patch("mizu_development.work_history.MAX_REVISIONS", 2)
    @patch("mizu_development.work_queue_store.MAX_REVISIONS", 2)
    def test_retirement_wakes_at_exhausted_revision(self):
        key = self.create()
        self.items.transition(key, expected_rev=1, status="doing", actor="worker")
        self.items.transition(key, expected_rev=2, status="dropped", actor="worker", reason="bye")
        self.dispatch(self.items.current(key), ack=True)
        self.assert_quiet()

    def test_stale_configuration_rejected(self):
        self.file.write_text(self.file.read_text().replace("[limits]", "[limits]\nwork_item_events_limit = 10", 1))
        with self.assertRaises(ConfigError):
            load(self.file)

    def test_stale_intent_rejected(self):
        key = self.drop()["id"]
        intent = {"id": key, "before": "0" * 64, "after": "0" * 64, "plan": "0" * 64}
        write_json(self.items.root / work_notices.INTENT_NAME, intent)
        with self.assertRaisesRegex(Denied, "disagrees with committed history"):
            work_notices.recover(self.items)
