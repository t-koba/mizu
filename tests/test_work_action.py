"""The work_action driver produces creation records for the host write point."""
import dataclasses

from support import DevelopmentWorkFixture
from mizu.errors import Denied
from mizu.project import Project
from mizu_development import creation


class WorkActionCreate(DevelopmentWorkFixture):
    def setUp(self):
        super().setUp()
        self.install_work_action()
        self.open_work_driver()

    def work_messages(self):
        root = self.project.root / "queues" / "work" / "messages"
        return sorted(path.relative_to(root).as_posix()
                      for path in root.rglob("*.json")) if root.exists() else []

    def request(self, key="driver-create", title="Driver created", **optional):
        return {"action": "create", "item": creation.create_id("worker", key),
                "idempotency_key": key, "title": title, **optional}

    def test_create_produces_the_record_without_appending(self):
        before = self.work_messages()
        request = self.request(source_refs=["a" * 32 + ":" + "b" * 64])
        response = self.call(**request)
        self.assertEqual(self.work_messages(), before)
        self.assertEqual((response["item"], response["rev"], response["status"]),
                         (request["item"], 1, "open"))
        record = response["record"]
        self.assertEqual((record["kind"], record["actor"], record["idempotency_key"]),
                         ("direct", "worker", request["idempotency_key"]))
        self.assertEqual(record["work_item"]["id"], request["item"])
        accepted = self.project.work_items.create(
            idempotency_key=request["idempotency_key"], title=request["title"],
            actor="worker", source_refs=request["source_refs"], base=record)
        self.assertTrue(accepted["created"])
        self.assertEqual(accepted["record"], record)

    def test_create_refuses_a_mismatched_item(self):
        request = self.request()
        request["item"] = creation.create_id("worker", "other")
        with self.assertRaises(Denied):
            self.call(**request)

    def test_host_creation_through_the_configured_driver(self):
        self.config = dataclasses.replace(self.config, work_writer="work_action")
        self.project = Project(self.config, self.project.name)
        self.ctx = self.context()
        source = ["c" * 32 + ":" + "d" * 64]
        result = self.ctx.handle("work_items_create", {
            "idempotency_key": "end-to-end", "title": "End to end",
            "origin": "insight:1", "scope": "Scope", "source_refs": source})
        self.assertTrue(result["created"])
        self.assertEqual(result["record"]["work_item"]["title"], "End to end")
        self.assertEqual(result["record"]["work_item"]["source_refs"], source)
