"""The work_action driver produces work records for the host write point."""
import dataclasses

from support import DevelopmentWorkFixture
from mizu.errors import Denied
from mizu.project import Project
from mizu_development import creation


class WorkActionDriver(DevelopmentWorkFixture):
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

    def seed(self, key):
        return self.project.work_items.create(
            actor="worker", idempotency_key=key,
            title="Driver transition")["record"]["work_item"]

    def test_transition_produces_the_successor_of_an_existing_item(self):
        from mizu_development import lifecycle
        item = self.seed("driver-transition")
        doing = self.project.work_items.transition(
            item["id"], expected_rev=item["rev"], status="doing", actor="worker")
        before = self.work_messages()
        response = self.call(action="transition", item=doing["id"],
                             expected_rev=doing["rev"], previous=doing, status="blocked")
        self.assertEqual(self.work_messages(), before)
        self.assertEqual((response["item"], response["rev"], response["status"]),
                         (doing["id"], doing["rev"] + 1, "blocked"))
        self.assert_plan(response["record"],
                         lifecycle.manual_plan(doing, status="blocked", actor="worker",
                                               reason=None))
        accepted = self.project.work_items.append_successor(
            doing["id"], expected_rev=doing["rev"], build=lambda head: response["record"])
        self.assertEqual(accepted["status"], "blocked")
        self.assertEqual(self.project.work_items.current(doing["id"]), accepted)
        released = self.call(action="transition", item=accepted["id"],
                             expected_rev=accepted["rev"], previous=accepted,
                             status="open", reason="Release")
        self.assert_plan(released["record"],
                         lifecycle.manual_plan(accepted, status="open", actor="worker",
                                               reason="Release"))
        reopened = self.project.work_items.append_successor(
            accepted["id"], expected_rev=accepted["rev"], build=lambda head: released["record"])
        self.assertEqual((reopened["status"], reopened["holder"]), ("open", None))

    def assert_plan(self, record, expected):
        # The driver runs in its own process, so a clock stamp may fall on the
        # other side of a second boundary; every other field must match exactly.
        stamped = ("updated_at", "blocked_since")

        def normal(entry):
            return {key: "<stamped>" if key in stamped and value else value
                    for key, value in entry.items()}

        self.assertEqual(normal(record), normal(expected))

    def test_reopen_produces_the_successor_of_a_completed_item(self):
        from support import HOLDER_ATTESTATION
        from mizu_development import lifecycle
        base = self.config.completion_evidence
        self.config = dataclasses.replace(
            self.config, completion_evidence=dataclasses.replace(base, default=HOLDER_ATTESTATION))
        self.project = Project(self.config, self.project.name)
        self.ctx = self.context()
        item = self.seed("driver-reopen")
        doing = self.project.work_items.transition(
            item["id"], expected_rev=item["rev"], status="doing", actor="worker")
        done = self.project.work_items.transition(
            doing["id"], expected_rev=doing["rev"], status="done", actor="worker",
            evidence={"statement": "Checked the requested result"})
        before = self.work_messages()
        response = self.call(action="reopen", item=done["id"], expected_rev=done["rev"],
                             previous=done, reason="Challenge the result")
        self.assertEqual(self.work_messages(), before)
        self.assertEqual((response["item"], response["rev"], response["status"]),
                         (done["id"], done["rev"] + 1, "open"))
        self.assertEqual(response["record"],
                         lifecycle.reopen(done, "worker", "Challenge the result"))
        accepted = self.project.work_items.append_successor(
            done["id"], expected_rev=done["rev"], build=lambda head: response["record"])
        self.assertEqual((accepted["status"], accepted["reopen"]["challenged_rev"]),
                         ("open", done["rev"]))
