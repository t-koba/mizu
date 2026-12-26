"""Queue replies wake their authors; work readiness neither consumes nor resolves."""
import datetime as dt
from dataclasses import replace
from unittest.mock import patch

from support import Fixture
from mizu import queue_facts
from mizu_development import work_order
from mizu.errors import Denied
from mizu.fs import canonical, digest, lock, now
from mizu.kernel.queues import INTEGER_LIMIT, MAX_REFS
from mizu.project import Project
from mizu.protocol import validate
from mizu_development import open_pages, wait_resolutions, waits, work_review
from mizu_development.work_protocol import WORK_ITEM_WAIT_SCHEMA


class QueueReplyTests(Fixture):
    def setUp(self):
        super().setUp()
        self.store = self.project.work_items
        self.q = self.project.kernel_queues
        self.q.queues = self.store.queues = self.project.work_items.queues = dict(self.store.queues)
        self.target = self.q.append_generic("questions", {"question": "hello"}, "role:worker")
        self.request = {"kind": "queue_reply", "queue": "questions",
                        "message_id": self.target["id"], "responder": "operator"}
        self.item = self.store.create(actor="worker", idempotency_key="ask", title="Ask",
                                      scope="Get an answer")["record"]["work_item"]
        self.later = (dt.datetime.fromisoformat(now()) + dt.timedelta(days=1)).isoformat()

    def block(self, status="blocked", **changes):
        self.item = self.store.transition(self.item["id"], expected_rev=self.item["rev"],
                                          status=status, actor="worker", reason="Ask",
                                          wait=dict(self.request, **changes))

    def reply(self, actor="operator", **options):
        options.setdefault("refs", [self.target["id"]])
        return self.q.append_generic("questions", {"answer": "reply text"}, actor, **options)

    def state(self, **changes):
        wait = self.item["wait"].copy()
        wait["reply_target_v1"] = dict(wait["reply_target_v1"], **changes)
        return waits.liveness(self.store, wait, None, item=dict(self.item, wait=wait))["state"]

    def test_holder_grants_and_public_queue(self):
        role = self.store.roles["worker"]
        for change in (dict(capabilities=set(role.capabilities) - {"queues"}),
                       dict(capabilities=set(role.capabilities) - {"work_items_transition"}),
                       dict(event_wakes=()), dict(context_exclude=("queues",))):
            with self.subTest(change=change), patch.dict(self.store.roles, worker=replace(role, **change)):
                with self.assertRaisesRegex(Denied, "prompt"):
                    self.block()
        with self.assertRaisesRegex(Denied, "holder equal"):
            waits.register(self.store, self.request, item_id=self.item["id"], actor="searcher",
                           holder="worker", status="blocked")
        with self.assertRaisesRegex(Denied, "blocked only"):
            self.block(status="doing")
        for change in (dict(queue="missing"), dict(queue="proposals"), dict(responder="role:*"),
                       dict(responder="role:worker"), dict(responder="host"), dict(reply_target_v1={})):
            with self.subTest(change=change), self.assertRaises(Denied):
                self.block(**change)
        queue = self.store.queues["questions"]
        for change in (dict(write=("role:*",)), dict(read=("role:*",))):
            with patch.dict(self.store.queues, questions=replace(queue, **change)):
                with self.assertRaisesRegex(Denied, "responder"):
                    self.block()

    def test_live_due_holder_target_only(self):
        for mid in ("0" * 32, self.reply()["id"], self.reply("role:worker", deliver_at=self.later)["id"]):
            with self.subTest(mid=mid), self.assertRaises(Denied):
                self.block(message_id=mid)
        self.reply("role:worker", refs=[], replaces=self.target["id"])
        with self.assertRaisesRegex(Denied, "live"):
            self.block()

    def test_direct_same_queue_due_reply_only(self):
        holder = replace(self.store.roles["worker"], workspace="read",
                         capabilities=("queues", "work_items_transition"))
        with patch.dict(self.store.roles, worker=holder):
            self.block()
            other = self.reply("role:searcher")
            self.reply(refs=[other["id"]])
            self.q.append("notices", {"body": "outside"}, "operator", refs=[self.target["id"]])
            self.reply(deliver_at=self.later)
            self.assertEqual(self.state(), "pending")
            with patch("mizu_development.queue_reply_waits.now", return_value=self.later):
                self.assertEqual(self.state(), "due")

    def test_wake_restart_readonly_and_manual_transition(self):
        ctx = self.context()
        args = {"id": self.item["id"], "expected_rev": self.item["rev"], "status": "blocked",
                "wait": dict(self.request, responder="role:searcher")}
        with patch.object(ctx, "role", replace(ctx.role, context_exclude=("queues",))):
            with self.assertRaisesRegex(Denied, "prompt"):
                ctx.handle("work_items_transition", args)
        queues = dict(ctx.config.queues)
        del queues["questions"]
        with patch.object(ctx, "config", replace(ctx.config, queues=queues)), self.assertRaisesRegex(Denied, "declaration"):
            ctx.handle("work_items_transition", args)
        self.item = ctx.handle("work_items_transition", args)

        def plan():
            generation = work_review.fresh_generation(self.project, ctx.role)
            return work_order.write_plan(self.project, actor="worker", run=ctx.run_dir.name,
                                         items=[self.item["id"]], rationale="Review reply",
                                         expected_rev=0, expected_generation=generation,
                                         opening_generation=generation)

        with self.assertRaisesRegex(Denied, "not actionable"):
            plan()
        self.assertFalse(queue_facts.due(self.project, "worker"))
        reply = self.reply("role:searcher")
        self.assertTrue(queue_facts.due(self.project, "worker"))
        self.store = Project(self.config, "sample").work_items
        self.assertIsNone(wait_resolutions.observe(self.store, self.item))
        self.assertEqual(open_pages.page_ready(self.store, role_name="searcher")["total"], 0)
        page = open_pages.page_ready(self.store, role_name="worker")
        self.assertEqual(page["items"][0]["wait_liveness"]["state"], "due")
        self.assertNotIn(b"reply text", canonical(page))
        self.assertEqual(plan()["items"], [self.item["id"]])
        base = self.project.root / "queues"

        def files():
            return {p: p.stat().st_mtime_ns for p in base.rglob("*")}

        before = files()
        self.assertTrue(open_pages.blocked_liveness(self.store)["coverage_complete"])
        self.assertEqual(files(), before)
        self.assertFalse(self.q.delivered("questions", reply["seq"], "role:worker"))
        self.assertEqual(self.store.get(self.item["id"])["status"], "blocked")
        self.store.transition(self.item["id"], expected_rev=self.item["rev"], actor="worker",
                              status="doing", reason="Review reply")

    def test_removed_replaced_and_reused(self):
        queue = replace(self.store.queues["questions"], remove=("operator",))
        with patch.dict(self.store.queues, questions=queue):
            self.block()
            reply = self.reply()
            self.assertEqual(self.state(), "due")
            self.assertEqual(self.state(seq=self.target["seq"] + 1), "impossible")
            self.assertEqual(self.state(digest="0" * 64), "impossible")
            self.q.remove(reply["id"], "operator")
            self.assertEqual(self.state(), "pending")
            reply = self.reply()
            self.reply(refs=[], replaces=reply["id"])
            self.assertEqual(self.state(), "pending")
            self.reply("role:worker", refs=[], replaces=self.target["id"])
            self.assertEqual(self.state(), "impossible")

    def test_unknown_on_contention_incomplete_data_or_private_queue(self):
        self.block()
        self.reply()
        with lock(self.project.root / "locks/queues.lock"):
            self.assertEqual(self.state(), "unknown")
        history = self.q._history("questions")
        with patch.object(type(self.q), "_history", return_value=(self.target["seq"], history[1])):
            self.assertEqual(self.state(), "unknown")
        private = replace(self.store.queues["questions"], read=("role:worker", "operator"))
        with patch.dict(self.store.queues, questions=private):
            self.assertEqual(self.state(), "unknown")
            self.assertEqual(waits.stored(None, self.item["wait"]), self.item["wait"])
        intent = self.project.root / "queues/intent.json"
        intent.write_bytes(b"{}")
        self.assertEqual(self.state(), "unknown")
        self.assertEqual(intent.read_bytes(), b"{}")
        intent.unlink()
        refs = self.project.root / "queues/refs" / self.target["id"] / "to.json"
        refs.write_bytes(canonical([{}] * (MAX_REFS + 1)))
        self.assertEqual(self.state(), "unknown")

    def test_history_store_serves_the_same_wait_liveness(self):
        from mizu_development.work_queue_store import QueueWorkStore
        self.block()
        self.reply()
        history = QueueWorkStore(self.project)
        current = history.get(self.item["id"])
        self.assertEqual(current["wait"], self.store.get(self.item["id"])["wait"])
        for store in (self.store, history):
            with self.subTest(store=type(store).__name__):
                self.assertEqual(
                    waits.liveness(store, current["wait"], None, item=current)["state"], "due")

    def test_protocol_binding_and_unbound_history_refused(self):
        validate(self.request, WORK_ITEM_WAIT_SCHEMA)
        for change in (dict(reply_target_v1={}), dict(queue="q" * 64), dict(message_id="0" * 33),
                       dict(responder="role:*"), dict(responder="role:" + "a" * 64)):
            with self.subTest(change=change), self.assertRaises(Denied):
                validate(dict(self.request, **change), WORK_ITEM_WAIT_SCHEMA)
        self.block()
        bound = self.item["wait"]
        self.assertEqual(bound["reply_target_v1"]["digest"], digest(canonical(self.target)))
        for change in (dict(seq=True), dict(seq=INTEGER_LIMIT + 1), dict(digest="x")):
            with self.subTest(change=change), self.assertRaises(Denied):
                waits.stored(None, dict(bound, reply_target_v1=dict(bound["reply_target_v1"], **change)))
        self.reply()
        self.assertFalse(waits.evaluated(self.request))
        with self.assertRaises(Denied):
            waits.stored(None, self.request)
        self.assertEqual(waits.liveness(self.store, self.request, None, item=self.item)["state"], "unknown")
