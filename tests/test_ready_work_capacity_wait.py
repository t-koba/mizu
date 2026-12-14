"""Ready work is what a role can act on now: live waits."""
from support import external_wait, Fixture

from mizu.errors import Denied
from mizu_development.open_pages import _has_ready_work, ready_work_projection
from mizu_development import open_pages


class ReadyWorkCapacityWaitTests(Fixture):
    def setUp(self):
        super().setUp()
        self.store = self.project.work_items

    def item(self, key):
        return self.store.create(idempotency_key=key, title=key,
                                 actor="worker")["record"]["work_item"]["id"]

    def change(self, item_id, status, **kwargs):
        return self.store.transition(item_id, expected_rev=self.store.get(item_id)["rev"],
                                     status=status, actor=kwargs.pop("actor", "worker"), **kwargs)

    def publish_code(self, text, run):
        (self.project.workspace / "app.py").write_bytes(text)
        captured = self.project.snapshots.capture_files(self.project.workspace)
        snapshot = self.project.snapshots.create(
            captured, goal="Goal", state="State", run=run, outcome="done",
            summary="Delivery", verification={"passed": True,
                                              "code_digest": captured["code_digest"],
                                              "run": run})
        self.project.snapshots.publish(snapshot)
        return snapshot

    def test_open_work_is_not_gated_by_held_doing(self):
        held, waiting_open = self.item("held"), self.item("waiting-open")
        self.change(held, "doing")
        page = open_pages.page_ready(self.store, role_name="worker")
        self.assertEqual([row["id"] for row in page["items"]], [held, waiting_open])
        self.assertEqual(page["total"], 2)
        self.assertEqual(page["held_pending_waits"], 0)
        self.assertEqual(page["items"][0]["status"], "doing")
        self.assertEqual(open_pages.page_ready(self.store)["total"], 2)
        self.assertEqual([row["id"] for row in open_pages.page_ready(self.store)["items"]],
                         [held, waiting_open])
        self.assertEqual([row["id"] for row in
                          open_pages.page_ready(self.store, role_name="reviewer")["items"]],
                         [waiting_open])
        signature = page["signature"]
        self.change(held, "dropped", reason="No longer needed")
        released = open_pages.page_ready(self.store, role_name="worker")
        self.assertEqual([row["id"] for row in released["items"]], [waiting_open])
        self.assertEqual(released["total"], 1)
        self.assertEqual(released["held_pending_waits"], 0)
        self.assertNotEqual(released["signature"], signature)
        self.assertTrue(_has_ready_work(self.project, self.config.roles["worker"]))

    def test_doing_delivery_wait_becomes_ready_only_after_a_new_snapshot(self):
        item_id = self.item("bound-waiter")
        self.change(item_id, "doing")
        baseline = self.project.snapshots.get()
        waiting = self.change(item_id, "doing", snapshot_id=baseline["id"],
                              wait={"kind": "code_change"})
        self.assertEqual(waiting["status"], "doing")
        self.assertEqual(waiting["delivery"]["snapshot_id"], baseline["id"])
        self.assertEqual(waiting["wait"]["digest"], baseline["code_digest"])
        self.assertIsNone(waiting.get("blocked_since"))

        pending = open_pages.page_ready(self.store, role_name="worker")
        self.assertEqual(pending["total"], 0)
        self.assertEqual(pending["held_pending_waits"], 1)

        changed = self.publish_code(b"VALUE = 3\n", "new-code")
        self.assertNotEqual(changed["code_digest"], baseline["code_digest"])
        due = open_pages.page_ready(self.store, role_name="worker")
        self.assertEqual([row["id"] for row in due["items"]], [item_id])
        self.assertEqual(due["total"], 1)
        self.assertEqual(due["held_pending_waits"], 0)
        row = due["items"][0]
        self.assertEqual(row["wait"], waiting["wait"])
        self.assertEqual(row["wait_liveness"]["state"], "due")
        self.assertNotEqual(due["signature"], pending["signature"])
        recorded = self.store.get(item_id)
        self.assertEqual(recorded["status"], "doing")
        self.assertEqual(recorded["delivery"], waiting["delivery"])

    def test_doing_waits_register_without_leaving_doing(self):
        dependent = self.item("dependent")
        self.change(dependent, "doing")
        recorded = self.change(dependent, "doing", wait=external_wait(self.project))
        self.assertEqual((recorded["status"], recorded["wait"]["kind"]), ("doing", "object_resolved"))
        self.assertIsNone(recorded.get("blocked_since"))

        code = self.item("code-waiter")
        self.change(code, "doing")
        recorded = self.change(code, "doing", wait={"kind": "code_change"})
        self.assertEqual((recorded["status"], recorded["wait"]["kind"]), ("doing", "code_change"))

        pending = open_pages.page_ready(self.store, role_name="worker")
        self.assertEqual(pending["total"], 0)
        self.assertEqual(pending["held_pending_waits"], 2)
        self.assertFalse(_has_ready_work(self.project, self.config.roles["worker"]))

    def test_ready_projection_passes_through_validated_held_pending_fact(self):
        held = self.item("projection-held")
        self.change(held, "doing")
        page = open_pages.page_ready(self.store, role_name="worker")
        ready = ready_work_projection(page)
        self.assertEqual(ready["held_pending_waits"], page["held_pending_waits"])
        self.assertIs(type(ready["held_pending_waits"]), int)
        with self.assertRaisesRegex(Denied, "Invalid ready-work held_pending_waits"):
            ready_work_projection({**page, "held_pending_waits": "0"})
        with self.assertRaisesRegex(Denied, "Invalid ready-work held_pending_waits"):
            ready_work_projection({**page, "held_pending_waits": -1})
