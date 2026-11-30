"""Model-facing queue tools: grants, actor binding, validation and dispatch."""
import dataclasses
import unittest
from unittest.mock import patch

import support  # noqa: F401
from support import Fixture
from mizu.errors import Denied
from mizu.fs import read_json
from mizu.kernel import parse_queues
from mizu.project import Project
from mizu.protocol import DEFINITIONS, operation_allowed, tool_definitions, validate
from mizu.runtime import OBSERVATIONAL_OPS

QUEUES = {
    "notes": {
        "write": ["role:worker", "operator"],
        "read": ["role:worker", "role:searcher"],
        "remove": ["role:worker"],
        "wake": ["role:worker"],
        "schema": {"title": {"type": "string", "max": 80, "required": True}},
    },
    "sealed": {
        "write": ["operator"],
        "read": ["role:searcher"],
    },
}


class QueueTools(Fixture):
    def setUp(self):
        super().setUp()
        roles = {}
        for name, role in self.config.roles.items():
            capabilities = tuple(role.capabilities)
            if name in ("worker", "searcher"):
                capabilities += ("queues",)
            roles[name] = dataclasses.replace(role, capabilities=capabilities)
        self.config = dataclasses.replace(self.config, roles=roles,
                                          queues=parse_queues(QUEUES))
        self.project = Project(self.config, self.project.name)

    def granted(self, name="worker"):
        return self.context(name)

    def delivery_unit(self, queue, seq, actor="role:worker"):
        path = (self.project.root / "queues" / queue / "delivery" / f"{seq:020d}"
                / (actor.replace(":", "_") + ".json"))
        return read_json(path)["unit"]

    def test_end_to_end_actor_binding_and_bounded_pages(self):
        ctx = self.granted()
        first = ctx.handle("queue_write", {"queue": "notes", "body": {"title": "one"}})
        self.assertEqual(first["author"], "role:worker")
        self.assertEqual(first["seq"], 1)
        retry = ctx.handle("queue_write", {"queue": "notes", "body": {"title": "one"},
                                           "id": first["id"]})
        self.assertEqual(retry, first)
        with self.assertRaisesRegex(Denied, "different content"):
            ctx.handle("queue_write", {"queue": "notes", "body": {"title": "two"},
                                       "id": first["id"]})
        store = self.project.kernel_queues
        # The worker's own append is credited to it, so an operator's message
        # is what a read actually delivers.
        second = store.append("notes", {"title": "two"}, "operator")
        third = store.append("notes", {"title": "three"}, "operator")
        fourth = store.append("notes", {"title": "four"}, "operator")
        page = ctx.handle("queue_read", {"queue": "notes", "limit": 1})
        self.assertEqual([item["id"] for item in page["messages"]], [second["id"]])
        self.assertTrue(page["more"])
        self.assertTrue(store.delivered("notes", second["seq"], "role:worker"))
        self.assertEqual(self.delivery_unit("notes", second["seq"]), ctx.run_dir.name)
        rest = ctx.handle("queue_read", {"queue": "notes", "cursor": page["next"], "limit": 1})
        self.assertEqual([item["id"] for item in rest["messages"]], [third["id"]])
        self.assertTrue(store.delivered("notes", third["seq"], "role:worker"))
        self.assertEqual(self.delivery_unit("notes", third["seq"]), ctx.run_dir.name)
        self.assertEqual(ctx.handle("message_read", {"id": fourth["id"]}), fourth)
        self.assertTrue(store.delivered("notes", fourth["seq"], "role:worker"))
        self.assertEqual(self.delivery_unit("notes", fourth["seq"]), ctx.run_dir.name)
        self.assertEqual(ctx.handle("queue_read", {"queue": "notes"})["messages"], [])
        self.assertEqual(ctx.handle("message_read", {"id": first["id"]}), first)
        with self.assertRaises(Denied):
            ctx.handle("message_read", {"id": "0" * 32})

    def test_refs_and_directions(self):
        ctx = self.granted()
        target = ctx.handle("queue_write", {"queue": "notes", "body": {"title": "target"}})
        reply = ctx.handle("queue_write", {"queue": "notes", "body": {"title": "reply"},
                                           "refs": [target["id"]]})
        self.assertEqual([m["id"] for m in ctx.handle(
            "message_refs", {"id": reply["id"], "direction": "from"})["messages"]],
            [target["id"]])
        self.assertEqual([m["id"] for m in ctx.handle(
            "message_refs", {"id": target["id"], "direction": "to"})["messages"]],
            [reply["id"]])

    def test_message_refs_withholds_pending_body_and_credits_due(self):
        ctx = self.granted()
        pending = ctx.handle("queue_write", {
            "queue": "notes", "body": {"title": "pending"},
            "deliver_at": "2099-01-01T00:00:00+00:00"})
        reply = ctx.handle("queue_write", {
            "queue": "notes", "body": {"title": "reply"}, "refs": [pending["id"]]})
        store = self.project.kernel_queues
        # An append credits its author; clear that fact so the listing below
        # is the first actual handoff of the due reply body.
        store._remove_delivery("notes", reply["seq"])
        rows = ctx.handle("message_refs", {"id": reply["id"], "direction": "from"})["messages"]
        self.assertEqual([m["id"] for m in rows], [pending["id"]])
        self.assertNotIn("body", rows[0])
        self.assertFalse(store.delivered("notes", pending["seq"], "role:worker"))
        rows = ctx.handle("message_refs", {"id": pending["id"], "direction": "to"})["messages"]
        self.assertEqual(rows, [reply])
        self.assertTrue(store.delivered("notes", reply["seq"], "role:worker"))
        self.assertEqual(self.delivery_unit("notes", reply["seq"]), ctx.run_dir.name)

    def test_capability_and_queue_grants(self):
        denied = self.context("consult")
        with self.assertRaisesRegex(Denied, "no capability"):
            denied.handle("queue_write", {"queue": "notes", "body": {"title": "x"}})
        with self.assertRaisesRegex(Denied, "may not write"):
            self.granted("searcher").handle("queue_write",
                                          {"queue": "notes", "body": {"title": "x"}})
        with self.assertRaisesRegex(Denied, "may not read"):
            self.granted().handle("queue_read", {"queue": "sealed"})
        with self.assertRaisesRegex(Denied, "Undeclared queue"):
            self.granted().handle("queue_read", {"queue": "missing"})

    def test_no_actor_argument_and_bounds(self):
        ctx = self.granted()
        with self.assertRaisesRegex(Denied, "Invalid fields"):
            ctx.handle("queue_write", {"queue": "notes", "body": {"title": "x"},
                                       "actor": "role:reader"})
        with self.assertRaisesRegex(Denied, "Invalid fields"):
            ctx.handle("queue_read", {"queue": "notes", "role": "reader"})
        with self.assertRaisesRegex(Denied, "Out-of-range integer"):
            ctx.handle("queue_read", {"queue": "notes", "limit": 0})
        with self.assertRaisesRegex(Denied, "Unsupported value"):
            ctx.handle("message_refs", {"id": "0" * 32, "direction": "sideways"})

    def test_remove_delete_and_minimal_removed_view(self):
        ctx = self.granted()
        message = ctx.handle("queue_write", {"queue": "notes", "body": {"title": "gone"}})
        store = self.project.kernel_queues
        store._remove_delivery("notes", message["seq"])
        self.assertFalse(store.delivered("notes", message["seq"], "role:worker"))
        removed = ctx.handle("queue_remove", {"id": message["id"]})
        self.assertEqual(removed["id"], message["id"])
        self.assertEqual(removed["seq"], message["seq"])
        self.assertEqual(removed["queue"], "notes")
        self.assertEqual(removed["removed"]["by"], "role:worker")
        self.assertTrue(removed["removed"]["at"])
        self.assertNotIn("body", removed)
        view = ctx.handle("message_read", {"id": message["id"]})
        self.assertEqual(view, removed)
        self.assertNotIn("body", view)
        refs = ctx.handle("message_refs", {"id": message["id"], "direction": "from"})
        self.assertNotIn(refs["messages"], [message])

        # A second removal through the model-facing tool yields the same shape
        # (only who/when and the id differ), with no separate I/O path.
        second = store.append("notes", {"title": "second"}, "operator")
        removal = ctx.handle("queue_remove", {"id": second["id"]})
        self.assertEqual(set(removal), set(removed))
        self.assertEqual(removal["removed"]["by"], "role:worker")
        self.assertEqual(ctx.handle("message_read", {"id": second["id"]}), removal)
        self.assertEqual(ctx.handle("queue_read", {"queue": "notes"})["messages"], [])
        with self.assertRaisesRegex(Denied, "removed and cannot be reused"):
            ctx.handle("queue_write", {"queue": "notes", "body": {"title": "again"},
                                       "id": message["id"]})

    def test_remove_requires_capability_before_kernel_io(self):
        message = self.project.kernel_queues.append("notes", {"title": "kept"}, "operator")
        denied = self.context("consult")
        with patch.object(self.project.kernel_queues, "remove") as remove:
            with self.assertRaisesRegex(Denied, "no capability"):
                denied.handle("queue_remove", {"id": message["id"]})
            remove.assert_not_called()

    def test_remove_requires_declared_authority(self):
        message = self.project.kernel_queues.append("sealed", {}, "operator")
        with self.assertRaisesRegex(Denied, "may not remove sealed"):
            self.granted().handle("queue_remove", {"id": message["id"]})

    def test_remove_definition_and_mutation_classification(self):
        self.assertIn("queue_remove", DEFINITIONS)
        description = DEFINITIONS["queue_remove"][0]
        self.assertIn("remove_wake", description)
        self.assertIn("already received the message is woken", description)
        self.assertIn("readers that did not receive it get no wake", description)
        self.assertTrue(operation_allowed("queue_remove", {"queues"}))
        self.assertFalse(operation_allowed("queue_remove", set()))
        self.assertIn("mizu_queue_remove",
                      {tool["name"] for tool in tool_definitions(("queues",))})
        self.assertNotIn("queue_remove", OBSERVATIONAL_OPS)
        schema = DEFINITIONS["queue_remove"][1]
        validate({"id": "a" * 32}, schema)
        with self.assertRaisesRegex(Denied, "missing"):
            validate({}, schema)
        for bad in ("a" * 31, "z" * 32, "A" * 32, {"id": 1}):
            with self.subTest(id=bad), self.assertRaises(Denied):
                validate(bad, schema)

    def test_definitions_grants_and_observational_classification(self):
        for name in ("queue_write", "queue_read", "message_read", "message_refs"):
            self.assertIn(name, DEFINITIONS)
            self.assertTrue(operation_allowed(name, {"queues"}))
            self.assertFalse(operation_allowed(name, set()))
        self.assertNotIn("queue_ack", DEFINITIONS)
        self.assertFalse(operation_allowed("queue_ack", {"queues"}))
        self.assertTrue({"queue_read", "message_read", "message_refs"} <= OBSERVATIONAL_OPS)
        self.assertNotIn("queue_write", OBSERVATIONAL_OPS)
        definitions = {tool["operation"] for tool in tool_definitions(("queues",))}
        self.assertTrue({"queue_write", "queue_read", "message_read",
                         "message_refs"} <= definitions)
        self.assertNotIn("queue_ack", definitions)


if __name__ == "__main__":
    unittest.main()
