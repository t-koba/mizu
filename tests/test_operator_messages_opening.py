"""Unit-opening projection of current operator-authored queue messages."""
import dataclasses
import json
from unittest.mock import patch

import support  # noqa: F401
from support import Fixture, ScriptDriver
from mizu import queue_facts, unit_prompts
from mizu.errors import Busy, Denied, LimitExceeded
from mizu.kernel import parse_queues
from mizu.kernel.queue_query import query_queue
from mizu.project import Project
from mizu.engine_config import effective, rotate_session, save_session, session_record
from mizu.runtime import Engine, session_prompt


QUEUES = {
    "notes": {
        "write": ["role:*", "operator", "host"],
        "read": ["role:worker", "operator"],
        "wake": ["role:worker"],
        "remove": ["operator"],
        "schema": {"title": {"type": "string", "max": 80, "required": True}},
    },
    "answers": {"write": ["operator"], "read": ["role:*", "operator"]},
}


class OperatorMessagesFixture(Fixture):
    def setUp(self):
        super().setUp()
        self.config = dataclasses.replace(self.config, queues=parse_queues(QUEUES))
        self.project = Project(self.config, self.project.name)
        # Worker/searcher/reporter already hold the queues capability in the
        # default tree; consult does not.
        assert "queues" in self.config.roles["worker"].capabilities
        assert "queues" not in self.config.roles["consult"].capabilities


class OperatorMessagesTests(OperatorMessagesFixture):
    def write(self, queue, title, actor="operator", **options):
        body = {"title": title} if queue == "notes" else {"body": title}
        return self.project.kernel_queues.append(queue, body, actor, **options)

    def ids(self, rows, queue):
        for row in rows:
            if row.get("queue") == queue and "error" not in row:
                return [m["id"] for m in row["messages"]]
        return []

    def test_busy_reply_lookup_is_reported_as_unavailable(self):
        source = self.write("notes", "operator statement")
        context = self.context("worker")
        context.queues = queue_facts.opening(self.project, "worker")
        with patch.object(queue_facts, "latest_replies", side_effect=Busy("queue is busy")):
            prompt = json.loads(unit_prompts.prompt_for(context))
        shown = next(message for row in prompt["queues"] for message in row.get("messages", [])
                     if message["id"] == source["id"])
        self.assertEqual(shown["handling"]["latest_reply"], {"unavailable": True})

    def test_opening_reports_latest_reply_and_exact_origin_work(self):
        queues = {
            **QUEUES,
            "responses": {"write": ["role:*"], "read": ["role:*"]},
        }
        queues["notes"] = {**QUEUES["notes"], "read": ["role:*", "operator"]}
        from mizu_development.work_history import _HISTORY_DECL
        declared = dict(parse_queues(queues))
        declared["work_history"] = _HISTORY_DECL
        self.config = dataclasses.replace(self.config, queues=declared)
        self.project = Project(self.config, self.project.name)

        source = self.write("notes", "operator statement")
        first_reply = self.write("notes", "first response", actor="role:worker",
                                 refs=[source["id"]])
        latest_reply = self.write("responses", "follow-up", actor="role:worker",
                                  refs=[source["id"]])
        # A later reply by another role does not replace this role's latest.
        other_reply = self.write("responses", "other role", actor="role:searcher",
                                 refs=[source["id"]])
        store = self.project.kernel_queues
        delivered_before = store.delivered("responses", latest_reply["seq"], "role:worker")
        self.assertEqual(store.latest_referrers([source["id"]], "role:worker")[source["id"]],
                         {"id": latest_reply["id"], "queue": "responses",
                          "seq": latest_reply["seq"]})
        self.assertEqual(store.delivered("responses", latest_reply["seq"], "role:worker"),
                         delivered_before)

        open_item = self.project.work_items.create(
            idempotency_key="message-open", title="Handle operator statement",
            origin=source["id"], actor="worker")["record"]["work_item"]
        closed_source = self.write("notes", "completed statement")
        empty_source = self.write("notes", "nothing done yet")
        closed_item = self.project.work_items.create(
            idempotency_key="message-closed", title="Completed response",
            origin=closed_source["id"], actor="worker")["record"]["work_item"]
        self.project.work_items.transition(
            closed_item["id"], expected_rev=1, status="dropped", reason="Already handled",
            actor="worker")
        self.project.work_items.create(
            idempotency_key="message-near-match", title="Unrelated origin",
            origin=closed_source["id"] + "x", actor="worker")

        context = self.context("worker")
        context.queues = queue_facts.opening(self.project, "worker")
        prompt = json.loads(unit_prompts.prompt_for(context))
        queued_source = next(
            message for row in prompt["queues"] for message in row.get("messages", [])
            if message["id"] == source["id"])
        self.assertEqual(queued_source["handling"], {
            "latest_reply": latest_reply["id"],
            "work_item": {"id": open_item["id"], "status": "open"},
            "work_items": 1,
        })
        embedded_source = next(
            reference for row in prompt["queues"] for message in row.get("messages", [])
            if message["id"] == other_reply["id"] for reference in message.get("refers", [])
            if reference["id"] == source["id"])
        self.assertEqual(embedded_source["handling"], queued_source["handling"])
        queued_closed = next(
            message for row in prompt["queues"] for message in row.get("messages", [])
            if message["id"] == closed_source["id"])
        self.assertEqual(queued_closed["handling"], {
            "latest_reply": None,
            "work_item": {"id": closed_item["id"], "status": "dropped"},
            "work_items": 1,
        })
        queued_empty = next(
            message for row in prompt["queues"] for message in row.get("messages", [])
            if message["id"] == empty_source["id"])
        self.assertEqual(queued_empty["handling"], {
            "latest_reply": None, "work_item": None, "work_items": 0,
        })

        # A later active transition updates the query-specific view while it
        # catches up, preserving exact counts and latest-item ordering.
        second_item = self.project.work_items.create(
            idempotency_key="message-second-open", title="Also handle operator statement",
            origin=source["id"], actor="worker")["record"]["work_item"]
        updated_item = self.project.work_items.transition(
            open_item["id"], expected_rev=1, status="doing", actor="worker")
        latest_item = max((second_item, updated_item),
                          key=lambda item: (item["updated_at"], -int(item["id"][3:], 16)))
        from mizu_development import work_current_view
        self.assertEqual(work_current_view.origin_facts(
            self.project.work_items, [source["id"]], role_name="worker")[source["id"]],
            {"total": 2, "latest": {"id": latest_item["id"], "status": latest_item["status"]}})

        # Once the source body is delivered, its supplemental operator preview
        # carries the same handling facts without consuming another delivery.
        store.record_delivery("notes", source["seq"], "role:worker", "prior", handed=True)
        preview_context = self.context("worker")
        preview_context.queues = queue_facts.opening(self.project, "worker")
        preview = json.loads(unit_prompts.prompt_for(preview_context))
        operator_source = next(
            message for row in preview["operator_messages"] for message in row["messages"]
            if message["id"] == source["id"])
        self.assertEqual(operator_source["handling"]["latest_reply"], latest_reply["id"])
        self.assertEqual(operator_source["handling"]["work_item"],
                         {"id": latest_item["id"], "status": latest_item["status"]})
        self.assertEqual(operator_source["handling"]["work_items"], 2)
        self.assertEqual(store.delivered("responses", latest_reply["seq"], "role:worker"),
                         delivered_before)
        self.assertNotEqual(first_reply["id"], latest_reply["id"])

        restricted = self.context("worker")
        restricted.role = dataclasses.replace(
            restricted.role,
            capabilities=tuple(cap for cap in restricted.role.capabilities
                               if cap != "work_items_read"))
        restricted.queues = queue_facts.opening(self.project, "worker")
        restricted_prompt = json.loads(unit_prompts.prompt_for(restricted))
        hidden = next(message for row in restricted_prompt["operator_messages"]
                      for message in row["messages"] if message["id"] == source["id"])
        self.assertEqual(hidden["handling"]["work_item"], {"unavailable": True})
        self.assertIsNone(hidden["handling"]["work_items"])

    def test_delivered_operator_message_remains_visible(self):
        first = self.write("notes", "hello")
        worker = "role:worker"
        store = self.project.kernel_queues
        # First opening shows it as pending too.
        pending = queue_facts.opening(self.project, "worker")
        self.assertTrue(any(m["id"] == first["id"] for r in pending for m in r.get("messages", [])))
        # Deliver via recording (simulates a prior unit handoff).
        store.record_delivery("notes", first["seq"], worker, "unit-a", handed=True)
        self.assertTrue(store.delivered("notes", first["seq"], worker))
        # Pending opening is now empty, but operator projection still shows it.
        self.assertEqual(queue_facts.opening(self.project, "worker"), [])
        rows = queue_facts.operator_messages(self.project, "worker")
        self.assertEqual(self.ids(rows, "notes"), [first["id"]])
        per_queue = next(r for r in rows if r["queue"] == "notes")
        entry = next(m for m in per_queue["messages"])
        self.assertEqual((per_queue["queue"], per_queue["author"], entry["seq"]),
                         ("notes", "operator", first["seq"]))
        self.assertIn("hello", entry["body_preview"])
        self.assertIn("preview_truncated", entry)
        # A complete page needs only stable ID + message_read; continuations
        # are included only when another bounded page remains.
        per_queue = next(r for r in rows if r["queue"] == "notes")
        self.assertNotIn("query", per_queue)
        self.assertNotIn("next", per_queue)
        self.assertEqual(store.message(first["id"], worker)["body"], {"title": "hello"})

    def test_replaced_and_removed_stop_appearing(self):
        first = self.write("notes", "v1")
        second = self.write("notes", "v2", replaces=first["id"])
        rows = queue_facts.operator_messages(self.project, "worker")
        self.assertEqual(self.ids(rows, "notes"), [second["id"]])
        self.assertNotIn(first["id"], self.ids(rows, "notes"))
        self.project.kernel_queues.remove(second["id"], "operator")
        rows = queue_facts.operator_messages(self.project, "worker")
        self.assertEqual(self.ids(rows, "notes"), [])

    def test_withdrawal_during_preview_does_not_reappear(self):
        first = self.write("notes", "hello")
        store = self.project.kernel_queues
        real_peek = store.peek_ref

        def remove_before_peek(message_id, actor, *, max_bytes, now=None):
            store.remove(message_id, "operator")
            return real_peek(message_id, actor, max_bytes=max_bytes, now=now)

        with patch.object(store, "peek_ref", side_effect=remove_before_peek):
            rows = queue_facts.operator_messages(self.project, "worker")
        self.assertNotIn(first["id"], [m["id"] for row in rows for m in row["messages"]])
        self.assertEqual(rows, [])

    def test_replacement_during_preview_does_not_reappear(self):
        first = self.write("notes", "v1")
        store = self.project.kernel_queues
        real_peek = store.peek_ref
        replacement = {}

        def replace_before_peek(message_id, actor, *, max_bytes, now=None):
            if not replacement:
                replacement.update(self.write("notes", "v2", replaces=message_id))
            return real_peek(message_id, actor, max_bytes=max_bytes, now=now)

        with patch.object(store, "peek_ref", side_effect=replace_before_peek):
            rows = queue_facts.operator_messages(self.project, "worker")
        ids = [m["id"] for row in rows for m in row["messages"]]
        self.assertNotIn(first["id"], ids)
        self.assertNotIn(replacement["id"], ids)  # It arrived after the metadata page.
        rows = queue_facts.operator_messages(self.project, "worker")
        self.assertIn(replacement["id"], [m["id"] for row in rows for m in row["messages"]])

    def test_role_without_read_sees_no_message_data(self):
        self.write("notes", "secret")
        self.write("answers", "public")
        # consult has no queues capability at all.
        self.assertEqual(queue_facts.operator_messages(self.project, "consult"), [])
        ctx = self.context("consult")
        prompt = json.loads(unit_prompts.prompt_for(ctx))
        self.assertNotIn("operator_messages", prompt)
        self.assertNotIn("queues", prompt)
        # searcher can read answers but not notes.
        rows = queue_facts.operator_messages(self.project, "searcher")
        queues = [r["queue"] for r in rows]
        self.assertIn("answers", queues)
        self.assertNotIn("notes", queues)
        for row in rows:
            self.assertNotEqual(row.get("queue"), "notes")


    def test_settled_openings_reuse_only_intact_history(self):
        self.config = dataclasses.replace(self.config, limits=dataclasses.replace(
            self.config.limits, no_progress_recovery_after=10))
        self.project = Project(self.config, self.project.name)

        class Driver(ScriptDriver):
            identity = None

            def opening_history(self, context, directory):
                return self.identity

            def execute(self, context, prompt, *, profile=None):
                result = super().execute(context, prompt, profile=profile)
                self.identity = f"{len(self.calls):064x}"
                return {**result, "opening_identity": self.identity}

        def finish(ctx, *_):
            profile = ctx.role.profile
            path, _ = session_record(ctx, profile, effective(self.config, ctx.role, profile))
            save_session(path, 'one', {})
            ctx.handle('finish', {'outcome': 'wait', 'wait_seconds': 1,
                                  'next_step': 'Continue the work',
                                  'summary': 'Read the opening', 'state': 'Ready'})

        driver = Driver(finish)
        engine = Engine(self.config, driver=driver)

        def opening():
            result = engine.run(self.project, 'worker')
            self.assertEqual(result['status'], 'completed')
            return json.loads(driver.calls[-1][1])

        def delivered(title, **kwargs):
            row = self.write('notes', title, **kwargs)
            self.project.kernel_queues.record_delivery('notes', row['seq'], 'role:worker', 'before', handed=True)
            return row['id']

        first = delivered('v1')
        keep = delivered('keep')
        self.assertEqual(self.ids(opening()['operator_messages'], 'notes'), [keep, first])
        second = opening()
        self.assertNotIn('operator_messages', second)
        self.assertNotIn('unit_tool_surface', second)
        projection = json.loads((driver.calls[-1][0].run_dir / 'prompt_projection.json').read_text())
        sizes = projection['section_bytes']['operator_messages']
        self.assertEqual(sizes['repeated_bytes'], sizes['bytes'])
        self.assertEqual(sizes['sent_bytes'], 0)
        new = delivered('v2', replaces=first)
        changed = opening()
        self.assertEqual(self.ids(changed['operator_messages'], 'notes'), [new])
        self.assertIn(first, json.dumps(changed['changed_rows_only']))
        self.project.kernel_queues.remove(new, 'operator')
        data = opening()
        self.assertIn(new, json.dumps(data["changed_rows_only"]))
        driver.identity = None  # compaction or interrupted submission
        self.assertEqual(self.ids(opening()['operator_messages'], 'notes'), [keep])
        pending = self.write('notes', 'pending')
        first_view = opening()
        self.assertIn(pending['id'], self.ids(first_view['queues'], 'notes'))
        self.assertNotIn('pending', json.dumps(first_view.get('operator_messages', [])))
        reply = self.write('notes', 'answered', actor='role:worker', refs=[pending['id']])
        changed_handling = opening()
        preview = next(message for row in changed_handling['operator_messages']
                       for message in row['messages'] if message['id'] == pending['id'])
        self.assertEqual(preview['handling']['latest_reply'], reply['id'])

    def test_operator_provenance_survives_repeated_reopen_and_rotation(self):
        message = self.write("notes", "Operator statement: preserve the public API.")
        store = self.project.kernel_queues
        store.record_delivery("notes", message["seq"], "role:worker", "unit-before", handed=True)
        role_decision = "Role decision: defer refactoring until the compatibility test exists."

        def finish(ctx, *_):
            ctx.handle("finish", {"outcome": "wait", "wait_seconds": 1,
                                   "next_step": "Continue the work", "summary": "A temporary role decision",
                                   "state": role_decision})

        Engine(self.config, driver=ScriptDriver(finish)).run(self.project, "worker")
        ctx = self.context("worker")
        settings = effective(self.config, ctx.role, ctx.role.profile)
        path, _ = session_record(ctx, ctx.role.profile, settings)
        save_session(path, "test-session", {"tokens": 0})

        # Reopening the same transcript repeatedly keeps operator source
        # metadata separate from the role's own historical decision. Actual
        # compaction (repeated summary handoffs and the fallback summarizer) is
        # exercised end to end in tests/durable-compaction.test.mjs.
        for _ in range(5):
            opening_context = self.context("worker")
            prompt_text, _, *_ = session_prompt(opening_context, opening_context.role,
                                                 opening_context.run_dir)
            prompt = json.loads(prompt_text)
            self.assertEqual(prompt["previous_state"]["state"], role_decision)
            rows = [row for row in prompt["operator_messages"] if row["queue"] == "notes"]
            entry = next(m for row in rows for m in row["messages"] if m["id"] == message["id"])
            self.assertEqual((rows[0]["author"], entry["seq"], entry["id"]),
                             ("operator", message["seq"], message["id"]))
            self.assertIn("preserve the public API", entry["body_preview"])
            self.assertNotIn(role_decision, json.dumps(rows))
            self.assertEqual(store.message(message["id"], "role:worker")["body"],
                             {"title": "Operator statement: preserve the public API."})

        # Rotation starts a fresh provider transcript but still projects the
        # current operator message independently of transcript history.
        rotate_session(path, self.context("worker").run_dir, "test compaction rotation")
        fresh_context = self.context("worker")
        prompt_text, mode, *_ = session_prompt(fresh_context, fresh_context.role,
                                                fresh_context.run_dir)
        fresh = json.loads(prompt_text)
        self.assertEqual(mode, "full")
        self.assertIsNone(fresh["previous_state"])
        self.assertIn(message["id"], [m["id"] for row in fresh["operator_messages"]
                                     for m in row["messages"]])

        # A current withdrawal removes the record from the next projection;
        # neither the rotated transcript nor a stale summary can revive it.
        store.remove(message["id"], "operator")
        next_context = self.context("worker")
        prompt_text, _, *_ = session_prompt(next_context, next_context.role, next_context.run_dir)
        next_prompt = json.loads(prompt_text)
        self.assertNotIn(message["id"], [m["id"] for row in next_prompt["operator_messages"]
                                         for m in row["messages"]])
        self.assertNotIn("preserve the public API", json.dumps(next_prompt["operator_messages"]))

    def test_projection_does_not_alter_delivery_facts(self):
        first = self.write("notes", "hello")
        worker = "role:worker"
        store = self.project.kernel_queues
        self.assertFalse(store.delivered("notes", first["seq"], worker))
        rows = queue_facts.operator_messages(self.project, "worker")
        self.assertEqual(self.ids(rows, "notes"), [first["id"]])
        # Non-consuming: no delivery fact was created.
        self.assertFalse(store.delivered("notes", first["seq"], worker))
        # And handing these rows to the pending-handoff settlement credits nothing.
        self.assertFalse(queue_facts.deliver_opening(self.project, "worker", [], "unit-x"))
        self.assertFalse(store.delivered("notes", first["seq"], worker))
        # Explicitly passing operator rows (which use body_preview, never body)
        # must also credit nothing.
        as_pending_shape = [{"queue": r["queue"], "messages": r["messages"]} for r in rows]
        self.assertFalse(queue_facts.deliver_opening(self.project, "worker", as_pending_shape, "unit-x"))
        self.assertFalse(store.delivered("notes", first["seq"], worker))

    def test_prompt_carries_delivered_operator_messages_without_delivery_credit(self):
        first = self.write("notes", "hello")
        store = self.project.kernel_queues
        store.record_delivery("notes", first["seq"], "role:worker", "unit-a", handed=True)
        ctx = self.context("worker")
        ctx.queues = queue_facts.opening(self.project, "worker")
        self.assertEqual(ctx.queues, [])
        prompt = json.loads(unit_prompts.prompt_for(ctx))
        per_queue = next(r for r in prompt["operator_messages"] if r["queue"] == "notes")
        self.assertEqual([m["id"] for m in per_queue["messages"]], [first["id"]])
        self.assertEqual(per_queue["author"], "operator")
        for message in per_queue["messages"]:
            self.assertNotIn("body", message)
            self.assertIn("body_preview", message)
        self.assertTrue(store.delivered("notes", first["seq"], "role:worker"))
        ctx2 = self.context("worker")
        ctx2.queues = queue_facts.opening(self.project, "worker")
        delta = json.loads(unit_prompts.prompt_delta_for(ctx2))
        self.assertIn(first["id"], [m["id"] for row in delta["operator_messages"]
                                   for m in row["messages"]])
        self.assertTrue(store.delivered("notes", first["seq"], "role:worker"))

    def test_bodyless_reply_reference_keeps_operator_preview(self):
        statement = self.write("notes", "Original operator statement.")
        store = self.project.kernel_queues
        store.record_delivery("notes", statement["seq"], "role:worker", "unit-source",
                              handed=True)
        self.write("answers", "Operator reply.", refs=[statement["id"]])

        ctx = self.context("worker")
        ctx.queues = queue_facts.opening(self.project, "worker")
        reply = next(m for row in ctx.queues if row.get("queue") == "answers"
                     for m in row.get("messages", []))
        self.assertEqual(reply["refers"], [{"id": statement["id"],
                                            "body_omitted": "previously_delivered"}])
        prompt = json.loads(unit_prompts.prompt_for(ctx))
        preview = next(m for row in prompt["operator_messages"]
                       if row["queue"] == "notes" for m in row["messages"]
                       if m["id"] == statement["id"])
        self.assertEqual(preview["body_preview"],
                         '{"title": "Original operator statement."}')
        self.assertTrue(store.delivered("notes", statement["seq"], "role:worker"))

    def test_pagination_reaches_every_entry(self):
        for i in range(5):
            self.write("notes", f"m{i}")
        # Force a small per-queue bound.
        limits = dataclasses.replace(self.config.limits, queue_opening_messages=2)
        self.project.config = dataclasses.replace(self.config, limits=limits)
        rows = queue_facts.operator_messages(self.project, "worker")
        per_queue = next(r for r in rows if r["queue"] == "notes")
        self.assertEqual(len(per_queue["messages"]), 2)
        self.assertTrue(per_queue["pending"])
        self.assertIsNotNone(per_queue["next"])
        seen = [m["id"] for m in per_queue["messages"]]
        cursor = per_queue["next"]
        query = per_queue["query"]
        store = self.project.kernel_queues
        while cursor is not None:
            page = query_queue(store, "notes", "role:worker", query=dict(query), cursor=cursor)
            for row in page["rows"]:
                # Same filter shape guarantees only live operator rows.
                if row.get("author") == "operator":
                    if row["id"] not in seen:
                        seen.append(row["id"])
            cursor = page["next"]
            if not page["pending"]:
                break
        self.assertEqual(len(seen), 5)

    def test_large_operator_body_stays_bounded_and_reachable(self):
        big = "x" * 300000
        made = self.project.kernel_queues.append("answers", {"body": big}, "operator")
        store = self.project.kernel_queues
        worker = "role:worker"
        self.assertFalse(store.delivered("answers", made["seq"], worker))
        rows = queue_facts.operator_messages(self.project, "worker")
        per_queue = next(r for r in rows if r["queue"] == "answers")
        ids = [m["id"] for m in per_queue["messages"]]
        self.assertIn(made["id"], ids)
        entry = next(m for m in per_queue["messages"] if m["id"] == made["id"])
        # Stable provenance, never the whole body.
        self.assertEqual((per_queue["queue"], per_queue["author"], entry["seq"]),
                         ("answers", "operator", made["seq"]))
        self.assertNotIn("body", entry)
        dumped = json.dumps(rows, ensure_ascii=False)
        self.assertNotIn(big, dumped)
        self.assertNotIn(big[:10000], dumped)
        # Either a truncated preview or an explicit budget stub, both with exact ID.
        if "body_preview" in entry:
            self.assertLessEqual(len(entry["body_preview"].encode("utf-8")), 2048)
            self.assertNotIn(big, entry["body_preview"])
        else:
            self.assertEqual(entry.get("body_omitted"), "budget")
        # No delivery fact was created by the projection.
        self.assertFalse(store.delivered("answers", made["seq"], worker))
        as_pending = [{"queue": r["queue"], "messages": r["messages"]} for r in rows]
        self.assertFalse(queue_facts.deliver_opening(self.project, "worker", as_pending, "unit-big"))
        self.assertFalse(store.delivered("answers", made["seq"], worker))
        # The original remains reachable through the existing read path.
        full = store.message(made["id"], worker)
        self.assertEqual(full["body"], {"body": big})
        self.assertEqual(full["id"], made["id"])
        # Full and delta prompts carry the ID in operator_messages without the whole
        # body there and without crash. The pending queues view may still carry
        # the due body; operator previews never do.
        ctx = self.context("worker")
        ctx.queues = queue_facts.opening(self.project, "worker")
        prompt = json.loads(unit_prompts.prompt_for(ctx))
        # The pending queue section already carries this ID and source; the
        # supplemental view avoids duplicating it before delivery.
        self.assertIn(made["id"], [m["id"] for row in prompt["queues"]
                                   for m in row["messages"]])
        self.assertNotIn(made["id"], [m["id"] for row in prompt["operator_messages"]
                                      for m in row["messages"]])
        self.assertNotIn(big, json.dumps(prompt["operator_messages"], ensure_ascii=False))
        ctx2 = self.context("worker")
        ctx2.queues = queue_facts.opening(self.project, "worker")
        delta = json.loads(unit_prompts.prompt_delta_for(ctx2))
        self.assertNotIn(made["id"], [m["id"] for row in delta["operator_messages"]
                                      for m in row["messages"]])
        # Once delivered, the pending view is empty yet the operator ID stays
        # visible without the whole body anywhere in the prompt.
        store.record_delivery("answers", made["seq"], worker, "unit-big", handed=True)
        ctx3 = self.context("worker")
        ctx3.queues = queue_facts.opening(self.project, "worker")
        prompt3 = json.loads(unit_prompts.prompt_for(ctx3))
        self.assertEqual(ctx3.queues, [])
        self.assertIn(made["id"], [m["id"] for row in prompt3["operator_messages"]
                                   for m in row["messages"]])
        self.assertNotIn(big, json.dumps(prompt3, ensure_ascii=False))

    def test_delayed_operator_message_withheld_without_delivery(self):
        future = "2099-01-01T00:00:00+00:00"
        made = self.project.kernel_queues.append("answers", {"body": "future"}, "operator",
                                                 deliver_at=future)
        store = self.project.kernel_queues
        rows = queue_facts.operator_messages(self.project, "worker")
        per_queue = next(r for r in rows if r["queue"] == "answers")
        entry = next(m for m in per_queue["messages"] if m["id"] == made["id"])
        self.assertEqual(entry.get("body_omitted"), "not_yet_due")
        self.assertNotIn("body", entry)
        self.assertNotIn("body_preview", entry)
        self.assertEqual(entry["id"], made["id"])
        self.assertFalse(store.delivered("answers", made["seq"], "role:worker"))
        # Withheld bodies are not readable yet and earn no delivery.
        with self.assertRaises(Denied):
            store.message(made["id"], "role:worker")

    def test_section_excluded_skips_queue_reads(self):
        self.write("notes", "hello")
        role = self.config.roles["worker"]
        excluded = dataclasses.replace(role, context_exclude=("queues",))
        config = dataclasses.replace(self.config, roles={**self.config.roles, "worker": excluded})
        self.config = config
        self.project.config = config
        with patch("mizu.kernel.queue_query.query_queue",
                   side_effect=AssertionError("operator query must be skipped")) as queried:
            rows = queue_facts.operator_messages(self.project, "worker")
            self.assertEqual(rows, [])
            self.assertFalse(queried.called)
        with patch.object(self.project.kernel_queues, "peek_ref",
                          side_effect=AssertionError("peek must be skipped")):
            rows = queue_facts.operator_messages(self.project, "worker")
            self.assertEqual(rows, [])
        ctx = self.context("worker")
        prompt = json.loads(unit_prompts.prompt_for(ctx))
        self.assertNotIn("operator_messages", prompt)
        self.assertNotIn("queues", prompt)

    def test_limit_exceeded_becomes_bounded_error_stub(self):
        self.write("notes", "hello")
        with patch("mizu.kernel.queue_query.query_queue",
                   side_effect=LimitExceeded("Query byte bound cannot hold one row")):
            rows = queue_facts.operator_messages(self.project, "worker")
        per_queue = next(r for r in rows if r["queue"] == "notes")
        self.assertEqual(per_queue["messages"], [])
        self.assertIn("error", per_queue)
        self.assertIn("Query byte bound", per_queue["error"])
        self.assertIsNone(per_queue["next"])
        self.assertFalse(per_queue["pending"])

    def test_malformed_preview_becomes_unreadable_stub(self):
        first = self.write("notes", "hello")
        store = self.project.kernel_queues
        real_peek = store.peek_ref

        def bad_peek(message_id, actor, *, max_bytes, now=None):
            info = real_peek(message_id, actor, max_bytes=max_bytes)
            if info.get("record") is not None and info.get("due") is True:
                bad = dict(info["record"])
                bad["body"] = {"title": "\ud800"}
                return {"record": bad, "record_bytes": info["record_bytes"],
                        "size_refused": False, "due": True}
            return info

        with patch.object(store, "peek_ref", side_effect=bad_peek):
            rows = queue_facts.operator_messages(self.project, "worker")
        entry = next(m for r in rows if r["queue"] == "notes" for m in r["messages"]
                     if m["id"] == first["id"])
        self.assertEqual(entry.get("body_omitted"), "unreadable")
        self.assertNotIn("body", entry)
        self.assertNotIn("body_preview", entry)
        self.assertEqual(entry["id"], first["id"])
        # The opening still builds without crash.
        store.record_delivery("notes", first["seq"], "role:worker", "unit-m", handed=True)
        with patch.object(store, "peek_ref", side_effect=bad_peek):
            ctx = self.context("worker")
            ctx.queues = queue_facts.opening(self.project, "worker")
            prompt = json.loads(unit_prompts.prompt_for(ctx))
        per_prompt = next(r for r in prompt["operator_messages"] if r["queue"] == "notes")
        stub = next(m for m in per_prompt["messages"] if m["id"] == first["id"])
        self.assertEqual(stub.get("body_omitted"), "unreadable")

    def test_metadata_query_shape_and_pagination(self):
        for i in range(5):
            self.write("notes", f"m{i}")
        limits = dataclasses.replace(self.config.limits, queue_opening_messages=2)
        self.project.config = dataclasses.replace(self.config, limits=limits)
        rows = queue_facts.operator_messages(self.project, "worker")
        per_queue = next(r for r in rows if r["queue"] == "notes")
        # Metadata-only: no body is selected, so one large body cannot trip the byte bound.
        self.assertNotIn("message", per_queue["query"].get("select", []))
        self.assertEqual(per_queue["query"]["select"], ["id", "seq", "queue", "author"])
        self.assertEqual(len(per_queue["messages"]), 2)
        self.assertTrue(per_queue["pending"])
        self.assertIsNotNone(per_queue["next"])
        for message in per_queue["messages"]:
            self.assertNotIn("body", message)
        seen = [m["id"] for m in per_queue["messages"]]
        cursor = per_queue["next"]
        query = per_queue["query"]
        store = self.project.kernel_queues
        while cursor is not None:
            page = query_queue(store, "notes", "role:worker", query=dict(query), cursor=cursor)
            for row in page["rows"]:
                if row.get("author") == "operator" and row["id"] not in seen:
                    seen.append(row["id"])
            cursor = page["next"]
            if not page["pending"]:
                break
        self.assertEqual(len(seen), 5)
        self.assertIn("count", per_queue)
        self.assertIn("more", per_queue)

    def test_pending_messages_are_not_duplicated_and_all_remain_reachable(self):
        for i in range(5):
            self.write("notes", f"pending-{i}")
        ctx = self.context("worker")
        ctx.queues = queue_facts.opening(self.project, "worker")
        pending_ids = {m["id"] for row in ctx.queues for m in row.get("messages", [])}
        prompt = json.loads(unit_prompts.prompt_for(ctx))
        operator_rows = [r for r in prompt["operator_messages"] if r["queue"] == "notes"]
        operator_ids = {m["id"] for row in operator_rows for m in row["messages"]}
        self.assertTrue(pending_ids)
        self.assertFalse(pending_ids & operator_ids)
        row = next(r for r in operator_rows if r.get("next") is not None)
        seen = pending_ids | operator_ids
        cursor = row["next"]
        while cursor is not None:
            page = query_queue(self.project.kernel_queues, "notes", "role:worker",
                               query=dict(row["query"]), cursor=cursor)
            seen.update(m["id"] for m in page["rows"] if m.get("author") == "operator")
            cursor = page["next"]
            if not page["pending"]:
                break
        self.assertEqual(len(seen), 5)

    def test_zero_preview_count_keeps_exact_query_reachable(self):
        made = self.write("answers", "one")
        limits = dataclasses.replace(self.config.limits, queue_opening_messages=0)
        self.project.config = dataclasses.replace(self.config, limits=limits)
        rows = queue_facts.operator_messages(self.project, "worker")
        entry = next(r for r in rows if r["queue"] == "answers")
        self.assertEqual(entry["messages"], [])
        self.assertIsNone(entry["next"])
        self.assertTrue(entry["more"])
        page = query_queue(self.project.kernel_queues, "answers", "role:worker",
                           query=dict(entry["query"]))
        self.assertIn(made["id"], [row["id"] for row in page["rows"]])

    def test_budgets_keep_exact_id_stubs(self):
        self.write("answers", "one")
        self.write("answers", "two")
        self.write("answers", "three")
        limits = dataclasses.replace(self.config.limits, queue_opening_messages=2,
                                     queue_opening_ref_bytes=0)
        self.project.config = dataclasses.replace(self.config, limits=limits)
        rows = queue_facts.operator_messages(self.project, "worker")
        per_queue = next(r for r in rows if r["queue"] == "answers")
        self.assertEqual(len(per_queue["messages"]), 2)
        for message in per_queue["messages"]:
            self.assertNotIn("body", message)
            self.assertNotIn("body_preview", message)
            self.assertEqual(message.get("body_omitted"), "budget")
            self.assertIn("id", message)
        # Zero-budget previews still page with the same continuation.
        self.assertIn("query", per_queue)
        self.assertIn("next", per_queue)

    def test_driver_trim_order_preserves_newest_operator_previews(self):
        made = [self.write("notes", f"message-{index}") for index in range(3)]
        rows = queue_facts.operator_messages(self.project, "worker")
        per_queue = next(row for row in rows if row["queue"] == "notes")
        # Metadata query pages are newest-first; prompt-budget omission runs
        # oldest-first so the newest operator statements remain visible.
        slots = queue_facts.operator_preview_slots(rows)
        self.assertEqual([slot["id"] for slot in slots],
                         [made[0]["id"], made[1]["id"], made[2]["id"]])
        self.assertEqual([message["id"] for message in per_queue["messages"]],
                         [made[2]["id"], made[1]["id"], made[0]["id"]])

    def test_prompt_trims_operator_previews_before_queue_bodies(self):
        first = self.write("notes", "hello")
        rows = queue_facts.operator_messages(self.project, "worker")
        per_queue = next(r for r in rows if r["queue"] == "notes")
        self.assertIn("body_preview", per_queue["messages"][0])
        slots = queue_facts.operator_preview_slots(rows)
        self.assertEqual([s["id"] for s in slots], [first["id"]])
        message = dict(per_queue["messages"][0])
        self.assertTrue(queue_facts.omit_operator_preview_for_prompt_budget(message))
        self.assertNotIn("body_preview", message)
        self.assertEqual(message.get("body_omitted"), "prompt_budget")
        self.assertEqual(message["id"], first["id"])
