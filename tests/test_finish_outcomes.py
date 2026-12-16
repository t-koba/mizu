import json
from dataclasses import replace

from mizu.config import load
from mizu.errors import ConfigError, Denied
from mizu.protocol import (DEFINITIONS, _writer_continuation_contract,
                           finish_definition, tool_definitions)
from mizu.unit_prompts import prompt_delta_for, prompt_for
from support import Fixture, ScriptDriver
from mizu.runtime import Engine

DONE_WAKE_FACT = (
    "done closes this objective: a continuation, changed goal, operator wake, "
    "observer ready-work change, check result or receipt-pinned wait, or pending queue "
    "message can still admit another unit; otherwise it ignores ordinary routed "
    "events, general checks, wait deadlines and progress.")


class FinishOutcomeTests(Fixture):
    def configure(self, value):
        header = "[roles.consult]\n"
        self.file.write_text(self.file.read_text().replace(
            header, header + "finish_outcomes = " + json.dumps(value) + "\n", 1))
        self.config = self.project.config = load(self.file)
        return self.config.roles["consult"]

    def opening(self):
        ctx = self.context("consult")
        full = json.loads(prompt_for(ctx))["unit"]
        self.assertEqual(json.loads(prompt_delta_for(ctx))["unit"], full)
        return full

    def test_default_role_preserves_finish_definition(self):
        role = self.config.roles["consult"]
        self.assertEqual(role.finish_outcomes, ("continue", "wait", "blocked", "done"))
        [finish] = [t for t in tool_definitions(("finish",), role=role) if t["operation"] == "finish"]
        self.assertEqual((finish["description"], finish["inputSchema"]),
                         finish_definition(role.finish_outcomes, review_verdict=False, role=role))
        self.assertNotIn("review_verdict", finish["inputSchema"]["properties"])
        fields = finish["inputSchema"]["properties"]
        self.assertEqual(fields["outcome"]["enum"], ["continue", "wait", "blocked", "done"])
        self.assertIn("wait_for_check", fields)
        self.assertIn("wait_seconds", fields)
        self.assertIn("check job", fields["wait_for_check"]["description"])
        self.assertIn("requires check_job", fields["wait_for_check"]["description"])
        self.assertIn("schedules no wake deadline for a read-only unit",
                      fields["wait_seconds"]["description"])
        self.assertNotIn("Sets a wake deadline", fields["wait_seconds"]["description"])
        self.assertNotIn(str(self.config.limits.default_wait_seconds),
                         fields["wait_seconds"]["description"])
        self.assertEqual(fields["next_step"],
                         {"type": "string", "minLength": 1, "maxLength": 4096,
                          "description": "Recorded in this unit's snapshot; applies no handoff here."})
        self.assertNotIn("next_step", finish["inputSchema"]["required"])
        contract = _writer_continuation_contract(role.finish_outcomes, self.config, role)
        self.assertIn("\n\n" + contract + "\n\n", finish["description"])
        for advice in ("Use outcome=wait with wait_seconds=N", "Use outcome=wait with wait_for_check=<id>",
                       "For a writable role, outcome=done requires successful verification."):
            self.assertNotIn(advice, finish["description"])

    def test_check_wait_fact_and_schema_follow_the_capability(self):
        role = self.config.roles["consult"]
        checker = replace(role, capabilities=(*role.capabilities, "check_job"))
        [finish] = [t for t in tool_definitions(("finish",), role=checker, config=self.config) if t["operation"] == "finish"]
        self.assertIn("wait_for_check selects a check job owned by this unit.",
                      finish["description"])
        fields = finish["inputSchema"]["properties"]
        self.assertIn("requires check_job", fields["wait_for_check"]["description"])

    def test_writable_done_states_the_verification_fact(self):
        role = self.config.roles["worker"]
        [finish] = [t for t in tool_definitions(("finish",), role=role, config=self.config) if t["operation"] == "finish"]
        self.assertIn("Writable units accept done only after configured verification passes.",
                      finish["description"])
        self.assertIn("Ready work and progress are observed facts recorded at finish, "
                      "not kernel verdicts; no finish is refused for them, but "
                      "integrity failures still are.", finish["description"])
        self.assertNotIn("Ready work can block parking", finish["description"])

    def test_role_opening_is_optional_bounded_literal_text(self):
        original = self.file.read_text()
        header = "[roles.consult]\n"

        def configured(value):
            self.file.write_text(original.replace(
                header, header + "unit_opening = " + json.dumps(value) + "\n", 1))
            return load(self.file)

        for value in ("Résumé {role}", "界" * 1024, ""):
            self.config = self.project.config = configured(value)
            self.assertEqual(self.opening(), value)
            self.assertEqual(self.config.roles["worker"].unit_opening, "")
        for value in (False, "x" * 1025, "a\nb"):
            with self.assertRaisesRegex(ConfigError, r"roles\.consult\.unit_opening"):
                configured(value)

    def test_no_finish_grant_has_no_finish_instruction(self):
        ctx = self.context("consult")
        ctx.role = replace(ctx.role, capabilities=("files",))
        for prompt in (prompt_for(ctx), prompt_delta_for(ctx)):
            self.assertEqual(json.loads(prompt)["unit"], "")
            self.assertNotIn("mizu_finish", prompt)

    def test_default_descriptions_state_effects_not_refusals(self):
        role = self.config.roles["consult"]
        reader, _ = finish_definition(role.finish_outcomes, role=role, config=self.config)
        description, _ = DEFINITIONS["finish"]
        self.assertIn("no wake deadline for a read-only unit", reader)
        self.assertIn("wait_seconds sets a wake deadline", description)
        self.assertIn("next_step is recorded but applies no handoff here.", reader)
        self.assertIn("next_step carries the continuation handoff.", description)
        for text in (reader, description):
            self.assertIn("Ready work and progress are observed facts recorded at finish", text)
            self.assertNotIn("Ready work can block parking:", text)
            self.assertEqual(text.count("Finish effects:"), 1)
            for outcome in ("continue", "wait", "blocked", "done"):
                self.assertIn(f"{outcome}=[", text)
            self.assertNotIn("wait_for_check selects", text)
            for purpose in ("Use outcome=", "ordinary finish", "naming a new proposed follow-up",
                            "to pause until a wake", "to report what prevents", "to mark the work complete"):
                self.assertNotIn(purpose, text)
            for refusal in ("A malformed writer continue is refused", "next_step alone does not admit",
                            "the host requires a parent snapshot", "role-matching validated progress record",
                            "accepted only with a validated next_step", "Unknown or truncated evidence refuses finish",
                            "Ready work alone does not create a timed re-admission"):
                self.assertNotIn(refusal, text)

    def test_subset_removes_unavailable_outcomes_and_wait_fields(self):
        role = self.configure(["blocked", "continue"])
        self.assertEqual(role.finish_outcomes, ("blocked", "continue"))
        [finish] = [t for t in tool_definitions(("finish",), role=role) if t["operation"] == "finish"]
        fields = finish["inputSchema"]["properties"]
        self.assertEqual(fields["outcome"]["enum"], ["blocked", "continue"])
        self.assertNotIn("wait_for_check", fields)
        self.assertNotIn("wait_seconds", fields)
        description = finish["description"]
        self.assertNotRegex(description, r"wait=\[|wait_for_check|wait_seconds")
        self.assertIn("blocked=[no_progress]", description)
        self.assertNotIn("done=[", description)
        self.assertNotIn("parks this unit", description)

    def test_no_parking_outcomes_have_no_parking_description(self):
        for outcomes in (("continue", "done"), ("done",)):
            with self.subTest(outcomes=outcomes):
                description, _ = finish_definition(outcomes)
                self.assertNotIn("waiting=[", description)
                self.assertNotIn("Waiting outcomes park", description)
                self.assertNotIn("parks this unit", description)

    def test_done_only_description_has_no_parking_or_continuation(self):
        role = self.configure(["done"])
        text, _ = finish_definition(role.finish_outcomes, role=role, config=self.config)
        self.assertIn("done=[terminal]", text)
        self.assertIn(DONE_WAKE_FACT, text)
        self.assertNotIn("done is terminal; only an operator can reopen.", text)
        self.assertNotIn("Writable units accept done only after configured verification passes.", text)
        self.assertNotRegex(text, r"waiting=\[|Waiting outcomes park|continuation=\[|next_step")

    def test_blocked_only_description_omits_continuation(self):
        description, _ = finish_definition(("blocked",))
        self.assertIn("blocked=[no_progress]", description)
        self.assertNotIn("continuation=[", description)
        self.assertNotIn("next_step", description)

    def test_invalid_outcomes_fail_configuration(self):
        original = self.file.read_text()
        for value in ([], ["wait", "wait"], ["a" * 64], ["Bad Name!"], [""], "done", [4]):
            with self.subTest(value=value):
                self.file.write_text(original)
                with self.assertRaisesRegex(ConfigError, r"roles\.consult\.finish_outcomes"):
                    self.configure(value)

    def test_broker_refuses_omitted_wait_and_done_before_sealing(self):
        self.configure(["blocked"])
        ctx = self.context("consult")
        for outcome in ("wait", "done"):
            with self.subTest(outcome=outcome):
                with self.assertRaises(Denied):
                    ctx.handle("finish", {"outcome": outcome, "summary": "Work complete"})
                self.assertIsNone(ctx.finished)
                self.assertFalse((ctx.run_dir / "finish-intent.json").exists())
        self.assertEqual(ctx.handle("finish", {"outcome": "blocked", "summary": "Work complete"}),
                         {"sealed": True})

    def test_custom_vocabulary_selects_effects_without_name_checks(self):
        """Genuine noncoding vocabulary: fetch_next/parked/shipped, not aliases."""
        import re
        original = self.file.read_text()
        text = original.replace("[roles.consult]\n",
            "[roles.consult]\nfinish_outcomes = [\"fetch_next\", \"parked\", \"shipped\"]\n", 1)
        text, count = re.subn(r"(?m)^#?\s*progress_outcomes\s*=.*$",
            'progress_outcomes = ["fetch_next"]', text, count=1)
        self.assertTrue(count)
        text += "\n[limits.outcome_effects]\n" + (
            'continuation = ["fetch_next"]\n'
            'terminal = ["shipped"]\n'
            'waiting = ["parked"]\n'
            'no_progress = ["fetch_next", "parked"]\n'
            'idle = ["fetch_next"]\n')
        text = text.replace("[roles.worker]\n",
            '[roles.worker]\nfinish_outcomes = ["fetch_next", "parked", "shipped"]\n', 1)
        self.file.write_text(text)
        self.config = self.project.config = load(self.file)
        role = self.config.roles["consult"]
        self.assertEqual(role.finish_outcomes, ("fetch_next", "parked", "shipped"))
        from mizu.config import outcome_effects
        effects = outcome_effects(self.config, role)
        self.assertEqual(effects.continuation, ("fetch_next",))
        self.assertEqual(effects.waiting, ("parked",))
        self.assertEqual(effects.terminal, ("shipped",))
        [finish] = [item for item in tool_definitions(("finish",), role=role, config=self.config)
                    if item["operation"] == "finish"]
        fields = finish["inputSchema"]["properties"]
        self.assertEqual(fields["outcome"]["enum"], ["fetch_next", "parked", "shipped"])
        self.assertIn("wait_for_check", fields)
        self.assertIn("wait_seconds", fields)
        description = finish["description"]
        self.assertIn("fetch_next=[progress, no_progress, continuation, idle]", description)
        self.assertIn("parked=[no_progress]", description)
        self.assertIn("shipped=[terminal]", description)
        self.assertIn("shipped closes this objective", description)
        self.assertNotIn("Writable units accept shipped", description)
        writer = self.config.roles["worker"]
        wdescription, _ = finish_definition(writer.finish_outcomes, role=writer, config=self.config)
        self.assertIn("fetch_next=[progress, no_progress, continuation, idle]", wdescription)
        self.assertIn("parked=[no_progress, waiting]", wdescription)
        self.assertIn("next_step carries the continuation handoff", wdescription)
        self.assertIn("Writable units accept shipped only after configured verification passes.", wdescription)
        self.assertIn("Waiting outcomes park", wdescription)
        # Writer verification gate follows terminal effects, not the name done.
        ctx = self.context("worker")
        ctx.verification = {"passed": False}
        with self.assertRaisesRegex(Denied, "Completion requires passing"):
            ctx.handle("finish", {"outcome": "shipped", "summary": "Custom terminal", "state": "s"})
        self.file.write_text(original)

    def test_role_can_reassign_defaults_and_seal_inert_outcome(self):
        self.file.write_text(self.file.read_text().replace('[roles.worker]\n', '[roles.worker]\n'
            'finish_outcomes = ["done", "bounded", "other"]\n'
            'outcome_effects = {terminal = ["bounded"], continuation = ["done"], no_progress = []}\n'
            'progress_outcomes = ["done"]\n'))
        self.config = self.project.config = load(self.file)
        ctx = self.context("worker")
        args = {"outcome": "other", "summary": "saved", "state": "updated"}
        with self.assertRaises(Denied):
            ctx.handle("finish", {**args, "outcome": "done"})
        ctx.bound_hit = "tools"
        with self.assertRaisesRegex(Denied, "Completion requires passing"):
            ctx._op_finish(args)
        ctx.bound_hit = None
        self.assertEqual(ctx.handle("finish", args), {"sealed": True})

    def test_engine_rechecks_role_terminal_at_final_capture(self):
        role = replace(self.config.roles["worker"], finish_outcomes=("shipped",),
                       outcome_effects={"terminal": ("shipped",)})
        config = self.project.config = replace(self.config, roles={**self.config.roles, "worker": role})
        before = self.project.snapshots.get()

        def work(ctx, *_):
            ctx.verification = {"passed": True, "code_digest": before["code_digest"]}
            ctx.handle("finish", {"outcome": "shipped", "summary": "verified", "state": "saved"})
            (ctx.workspace / "app.py").write_text("changed after seal")

        with self.assertRaisesRegex(Denied, "Code changed after verification"):
            Engine(config, driver=ScriptDriver(work)).run(self.project, "worker")
        self.assertEqual(self.project.snapshots.get()["id"], before["id"])

class BareWaitHandoffTests(Fixture):
    """Stage 4: a writer wait naming no check or instant parks for a wake, with no deadline."""

    def test_bare_wait_parks_for_a_wake_without_a_deadline(self):
        from mizu.runtime import should_run
        ctx = self.context("worker")
        result = ctx.handle("finish", {"outcome": "wait", "summary": "Waiting for an event",
                                       "state": "Now: observed."})
        self.assertEqual(result, {"sealed": True})
        self.assertEqual(ctx.finished["outcome"], "wait")
        self.assertEqual(ctx.finished["wait_seconds"], 0)
        self.assertTrue(ctx.finished["finish_effects"]["waiting"])
        self.assertNotIn("wait_for_check", ctx.finished)

        def work(inner, *_):
            inner.handle("finish", {"outcome": "wait", "summary": "Waiting for an event",
                                    "state": "Now: observed."})
        engine_result = Engine(self.config, driver=ScriptDriver(work)).run(self.project, "worker")
        self.assertEqual(engine_result["status"], "completed")
        snapshot = self.project.snapshots.get()
        self.assertEqual(snapshot["outcome"], "wait")
        self.assertIsNone(snapshot["wake_at"])
        self.assertFalse(should_run(self.project, snapshot, role_name="worker"))

    def test_timed_wait_parks_until_deadline(self):
        from mizu.runtime import should_run
        def work(ctx, *_):
            ctx.handle("finish", {"outcome": "wait", "summary": "External condition pending",
                                  "state": "Resume when due", "wait_seconds": 420})
        engine_result = Engine(self.config, driver=ScriptDriver(work)).run(self.project, "worker")
        self.assertEqual(engine_result["status"], "completed")
        snapshot = self.project.snapshots.get()
        self.assertEqual(snapshot["outcome"], "wait")
        self.assertIsNotNone(snapshot["wake_at"])
        self.assertGreater(snapshot["wake_at"], 0)
        self.assertEqual(engine_result["finish"]["wait_seconds"], 420)
        self.assertFalse(should_run(self.project, snapshot, role_name="worker"))

    def test_check_wait_parks_on_the_named_check(self):
        import dataclasses
        from unittest.mock import patch
        from mizu import check_jobs
        roles = {k: dataclasses.replace(v, capabilities=(*v.capabilities, "check_job"))
                 for k, v in self.config.roles.items()}
        self.config = dataclasses.replace(self.config, roles=roles)
        self.project.config = self.config
        ctx = self.context()
        _, job = ctx, check_jobs.submit(ctx)
        def work(inner, *_):
            inner.handle("finish", {"outcome": "wait", "summary": "Waiting for frozen check",
                                    "state": "Independent work complete",
                                    "wait_for_check": job["id"]})
        engine_result = Engine(self.config, driver=ScriptDriver(work)).run(self.project, "worker")
        self.assertEqual(engine_result["status"], "waiting")
        self.assertEqual(engine_result["waiting_for_check"]["id"], job["id"])
        self.assertEqual(engine_result["finish"]["outcome"], "wait")
        self.assertTrue(check_jobs.waiting(self.project, "worker"))

class BareWaitHeldItemsTests(Fixture):
    """A writer bare wait must not silently park while its own doing/open work stays actionable."""

    def doing(self, key="held-doing"):
        item = self.project.work_items.create(
            idempotency_key=key, title=f"Held {key}", actor="worker")["record"]["work_item"]
        return self.project.work_items.transition(
            item["id"], expected_rev=item["rev"], status="doing", actor="worker")

    def blocked_wait(self, key="blocked-wait"):
        item = self.project.work_items.create(
            idempotency_key=key, title=f"Blocked {key}", actor="worker")["record"]["work_item"]
        return self.project.work_items.transition(
            item["id"], expected_rev=item["rev"], status="blocked", actor="worker",
            wait={"kind": "code_change"})

    def held_open(self, key="held-open"):
        store = self.project.work_items
        seed = store.create(idempotency_key=key, title="Held open", actor="worker")["record"]["work_item"]
        store.transition(seed["id"], expected_rev=seed["rev"], status="blocked",
                         actor="worker", wait={"kind": "code_change"})
        (self.project.workspace / "change.txt").write_text("changed")
        snapshots = self.project.snapshots
        snapshot = snapshots.create(snapshots.capture_files(self.project.workspace),
                                    goal="Goal", state="State", run=None,
                                    outcome="wait", summary="change")
        snapshots.publish(snapshot)
        self.project.prepare_queues("worker")
        opened = store.get(seed["id"])
        self.assertEqual((opened["status"], opened["holder"]), ("open", "worker"))
        return opened

    def bare(self, ctx=None):
        ctx = ctx or self.context("worker")
        return ctx.handle("finish", {"outcome": "wait", "summary": "Waiting for an event",
                                    "state": "Now: observed."})

    def test_bare_wait_refused_with_held_doing_item(self):
        import dataclasses
        roles = {k: dataclasses.replace(v, ready_work_bare_wait="refuse")
                 for k, v in self.config.roles.items()}
        self.config = dataclasses.replace(self.config, roles=roles)
        self.project.config = self.config
        held = self.doing()
        ctx = self.context("worker")
        with self.assertRaisesRegex(Denied, "ready_work_bare_wait=refuse with 1 held and 0 unheld"):
            ctx.handle("finish", {"outcome": "wait", "summary": "Waiting for an event",
                                  "state": "Now: observed."})
        # The message names the policy, the counts, the held item and the way out.
        try:
            ctx.handle("finish", {"outcome": "wait", "summary": "Waiting for an event",
                                  "state": "Now: observed."})
        except Denied as exc:
            message = str(exc)
        self.assertIn("ready_work_bare_wait", message)
        self.assertIn(held["id"], message)
        self.assertIn("continue", message)
        self.assertIn("blocked", message)
        self.assertIn("done/dropped", message)
        self.assertIn("allow", message)
        self.assertIsNone(ctx.finished)
        self.assertFalse((ctx.run_dir / "finish-intent.json").exists())

    def test_bare_wait_refused_with_held_open_item(self):
        import dataclasses
        roles = {k: dataclasses.replace(v, ready_work_bare_wait="refuse")
                 for k, v in self.config.roles.items()}
        self.config = dataclasses.replace(self.config, roles=roles)
        self.project.config = self.config
        held = self.held_open()
        ctx = self.context("worker")
        with self.assertRaisesRegex(Denied, "ready_work_bare_wait=refuse with 1 held and 0 unheld"):
            ctx.handle("finish", {"outcome": "wait", "summary": "Waiting for an event",
                                  "state": "Now: observed."})
        try:
            ctx.handle("finish", {"outcome": "wait", "summary": "Waiting for an event",
                                  "state": "Now: observed."})
        except Denied as exc:
            message = str(exc)
        self.assertIn(held["id"], message)
        self.assertIn("ready_work_bare_wait", message)
        self.assertIn("allow", message)
        self.assertIsNone(ctx.finished)

    def test_bare_wait_allowed_when_item_blocked_on_wait(self):
        # Blocked rows are excluded from the held doing/open refusal, even with a
        # pending wait (same exclusion covers blocked CI waits).
        self.blocked_wait()
        result = self.bare()
        self.assertEqual(result, {"sealed": True})

    def test_bare_wait_allowed_with_no_items(self):
        self.assertEqual(self.bare(), {"sealed": True})

    def test_timed_wait_allowed_with_held_item(self):
        self.doing()
        ctx = self.context("worker")
        result = ctx.handle("finish", {"outcome": "wait", "summary": "External condition pending",
                                      "state": "Resume when due", "wait_seconds": 60})
        self.assertEqual(result, {"sealed": True})
        self.assertEqual(ctx.finished["wait_seconds"], 60)

    def test_check_wait_allowed_with_held_item(self):
        import dataclasses
        from mizu import check_jobs
        roles = {k: dataclasses.replace(v, capabilities=(*v.capabilities, "check_job"))
                 for k, v in self.config.roles.items()}
        self.config = dataclasses.replace(self.config, roles=roles)
        self.project.config = self.config
        self.doing(key="held-for-check")
        ctx = self.context()
        _, job = ctx, check_jobs.submit(ctx)
        inner = self.context("worker")
        result = inner.handle("finish", {"outcome": "wait", "summary": "Waiting for frozen check",
                                        "state": "Independent work complete",
                                        "wait_for_check": job["id"]})
        self.assertEqual(result, {"sealed": True})

    def test_continue_allowed_with_held_item(self):
        self.doing()
        ctx = self.context("worker")
        result = ctx.handle("finish", {"outcome": "continue", "summary": "Keep working",
                                      "state": "Now: observed.", "next_step": "Inspect held work"})
        self.assertEqual(result, {"sealed": True})

    def test_bare_wait_refused_with_unheld_open_item(self):
        import dataclasses
        roles = {k: dataclasses.replace(v, ready_work_bare_wait="refuse")
                 for k, v in self.config.roles.items()}
        self.config = dataclasses.replace(self.config, roles=roles)
        self.project.config = self.config
        seed = self.project.work_items.create(
            idempotency_key="unheld-open", title="Unheld open", actor="worker")["record"]["work_item"]
        ctx = self.context("worker")
        with self.assertRaisesRegex(Denied, "ready_work_bare_wait=refuse with 0 held and 1 unheld"):
            ctx.handle("finish", {"outcome": "wait", "summary": "Waiting for an event",
                                  "state": "Now: observed."})
        try:
            ctx.handle("finish", {"outcome": "wait", "summary": "Waiting for an event",
                                  "state": "Now: observed."})
        except Denied as exc:
            message = str(exc)
        self.assertIn(seed["id"], message)
        self.assertIn("ready_work_bare_wait", message)
        self.assertIn("continue", message)
        self.assertIn("allow", message)
        self.assertIsNone(ctx.finished)

    def test_bare_wait_allowed_with_allow_policy_despite_held_and_unheld(self):
        import dataclasses
        roles = {k: dataclasses.replace(v, ready_work_bare_wait="allow")
                 if k == "worker" else v for k, v in self.config.roles.items()}
        self.config = dataclasses.replace(self.config, roles=roles)
        self.project.config = self.config
        self.doing(key="allow-held")
        self.project.work_items.create(
            idempotency_key="allow-unheld", title="Allow unheld", actor="worker")
        ctx = self.context("worker")
        self.assertEqual(ctx.role.ready_work_bare_wait, "allow")
        result = ctx.handle("finish", {"outcome": "wait", "summary": "Waiting for an event",
                                       "state": "Now: observed."})
        self.assertEqual(result, {"sealed": True})

    def test_reader_bare_wait_unaffected_by_ready_work(self):
        self.doing(key="reader-held")
        self.project.work_items.create(
            idempotency_key="reader-unheld", title="Reader unheld", actor="worker")
        ctx = self.context("consult")
        result = ctx.handle("finish", {"outcome": "wait", "summary": "Waiting for an event",
                                       "state": ""})
        self.assertEqual(result, {"sealed": True})

    def test_bare_wait_allowed_when_store_unreadable(self):
        # The writer seal path tolerates unreadable work state elsewhere
        # (finish.record_ready_inventory keeps unknown readiness), so an index
        # failure stays fail-open here and is observed as unknown readiness.
        from unittest.mock import patch
        self.doing()
        ctx = self.context("worker")
        with patch.object(ctx.project.work_items, "current_items", side_effect=OSError("index unreadable")):
            result = ctx.handle("finish", {"outcome": "wait", "summary": "Waiting for an event",
                                          "state": "Now: observed."})
        self.assertEqual(result, {"sealed": True})

    def test_bare_wait_allowed_without_transition_grant_despite_held_and_unheld(self):
        # Review 1263: refusal covers only work actionable under the role's
        # grants. The exact predicate shared with open_pages._ready_page is
        # "work_items_transition" in role.capabilities; without it a writable
        # role with only work_items_read (like the example maintainer) cannot
        # block/defer/claim, so a bare wait always parks under refuse policy.
        import dataclasses
        roles = {}
        for k, v in self.config.roles.items():
            caps = tuple(c for c in v.capabilities if c != "work_items_transition")
            roles[k] = dataclasses.replace(v, ready_work_bare_wait="refuse", capabilities=caps)
        self.config = dataclasses.replace(self.config, roles=roles)
        self.project.config = self.config
        self.doing(key="no-grant-held")
        self.project.work_items.create(
            idempotency_key="no-grant-unheld", title="No-grant unheld",
            actor="worker")
        ctx = self.context("worker")
        self.assertIn("work_items_read", ctx.role.capabilities)
        self.assertNotIn("work_items_transition", ctx.role.capabilities)
        self.assertEqual(ctx.role.workspace, "write")
        result = ctx.handle("finish", {"outcome": "wait", "summary": "Waiting for an event",
                                      "state": "Now: observed."})
        self.assertEqual(result, {"sealed": True})

    def doing_with_pending_code_wait(self, key="pending-doing"):
        store = self.project.work_items
        seed = store.create(idempotency_key=key, title=f"Pending {key}",
                            actor="worker")["record"]["work_item"]
        store.transition(seed["id"], expected_rev=seed["rev"], status="doing", actor="worker")
        return store.transition(seed["id"], expected_rev=2, status="doing", actor="worker",
                                wait={"kind": "code_change"})

    def test_bare_wait_allowed_with_held_doing_pending_wait(self):
        # Review 1264: held doing with a pending wait is not canonical-ready
        # (ReadySelection.project excludes pending/unknown/receipt_bound), so
        # it never refuses. The stored code_change baseline equals the current
        # snapshot digest, hence pending.
        import dataclasses
        roles = {k: dataclasses.replace(v, ready_work_bare_wait="refuse")
                 for k, v in self.config.roles.items()}
        self.config = dataclasses.replace(self.config, roles=roles)
        self.project.config = self.config
        pending = self.doing_with_pending_code_wait()
        from mizu_development import open_pages
        self.assertEqual(open_pages.page_ready(
            self.project.work_items, role_name="worker")["items"], [])
        ctx = self.context("worker")
        result = ctx.handle("finish", {"outcome": "wait", "summary": "Waiting for an event",
                                      "state": "Now: observed."})
        self.assertEqual(result, {"sealed": True})

    def test_bare_wait_refused_with_held_doing_due_wait(self):
        # A held doing wait that is due (baseline differs from the current
        # snapshot) is canonical-ready and refuses, like a doing item with no
        # wait. Only actionable-ready counts appear in the message.
        import dataclasses
        roles = {k: dataclasses.replace(v, ready_work_bare_wait="refuse")
                 for k, v in self.config.roles.items()}
        self.config = dataclasses.replace(self.config, roles=roles)
        self.project.config = self.config
        pending = self.doing_with_pending_code_wait(key="due-doing")
        (self.project.workspace / "due-change.txt").write_text("due")
        snapshots = self.project.snapshots
        captured = snapshots.capture_files(self.project.workspace)
        new = snapshots.create(captured, goal="Goal", state="State", run=None,
                               outcome="wait", summary="due change")
        snapshots.publish(new)
        from mizu_development import open_pages, waits
        current = self.project.work_items.get(pending["id"])
        self.assertEqual(current["status"], "doing")
        self.assertEqual(waits.liveness(
            self.project.work_items, current["wait"],
            waits.current_snapshot_once(self.project.work_items),
            item=current)["state"], "due")
        self.assertEqual([row["id"] for row in open_pages.page_ready(
            self.project.work_items, role_name="worker")["items"]], [pending["id"]])
        ctx = self.context("worker")
        with self.assertRaisesRegex(Denied, "ready_work_bare_wait=refuse with 1 held and 0 unheld"):
            ctx.handle("finish", {"outcome": "wait", "summary": "Waiting for an event",
                                  "state": "Now: observed."})
        try:
            ctx.handle("finish", {"outcome": "wait", "summary": "Waiting for an event",
                                  "state": "Now: observed."})
        except Denied as exc:
            message = str(exc)
        self.assertIn(pending["id"], message)

    def test_bare_wait_allowed_with_held_doing_unknown_wait(self):
        # Per canonical readiness, an unknown wait (here an unreadable
        # snapshot baseline) is not ready and parks.
        import dataclasses
        from unittest.mock import patch
        roles = {k: dataclasses.replace(v, ready_work_bare_wait="refuse")
                 for k, v in self.config.roles.items()}
        self.config = dataclasses.replace(self.config, roles=roles)
        self.project.config = self.config
        pending = self.doing_with_pending_code_wait(key="unknown-doing")
        from mizu_development import open_pages, waits
        current = self.project.work_items.get(pending["id"])
        ctx = self.context("worker")
        with patch.object(self.project.work_items.snapshots, "get",
                           side_effect=OSError("snapshot unavailable")):
            self.assertEqual(waits.liveness(
                self.project.work_items, current["wait"],
                waits.current_snapshot_once(self.project.work_items),
                item=current)["state"], "unknown")
            self.assertEqual(open_pages.page_ready(
                self.project.work_items, role_name="worker")["items"], [])
            result = ctx.handle("finish", {"outcome": "wait", "summary": "Waiting for an event",
                                          "state": "Now: observed."})
        self.assertEqual(result, {"sealed": True})

    def test_bare_wait_allowed_with_held_doing_pending_ci_wait(self):
        # A held doing CI wait without terminal evidence is pending (the same
        # wait without an item is receipt_bound); both states are
        # non-ready under ReadySelection._eligible, so the bare wait parks.
        import dataclasses
        roles = {k: dataclasses.replace(v, ready_work_bare_wait="refuse")
                 for k, v in self.config.roles.items()}
        self.config = dataclasses.replace(
            self.config, roles=roles,
            vcs={**self.config.vcs, "poll_enabled": True, "command": ["configured-adapter"]})
        self.project.config = self.config
        self.project.work_items.vcs.update(
            {"poll_enabled": True, "command": ["configured-adapter"]})
        from mizu.distribution import public_source_identity
        from mizu.publication import Publication
        publication = Publication(self.project.root, "a" * 40, "c" * 64, "published", "push",
                                  projection=public_source_identity({}))
        intent, _ = publication.prepare("approval", "run")
        publication.mark_dispatch()
        publication.complete(intent, "b" * 40)
        wait = {"kind": "ci", "publication_id": publication.id, "checks": ["unit"]}
        store = self.project.work_items
        seed = store.create(idempotency_key="ci-pending-doing", title="CI pending",
                            actor="worker")["record"]["work_item"]
        waiter = store.transition(seed["id"], expected_rev=seed["rev"], status="doing",
                                  actor="worker", wait=wait)
        from mizu_development import open_pages, waits
        current = store.get(waiter["id"])
        self.assertEqual(waits.liveness(
            store, current["wait"], waits.current_snapshot_once(store),
            item=current)["state"], "pending")
        self.assertEqual(waits.liveness(
            store, current["wait"], waits.current_snapshot_once(store),
            item=None)["state"], "receipt_bound")
        self.assertEqual(open_pages.page_ready(store, role_name="worker")["items"], [])
        ctx = self.context("worker")
        result = ctx.handle("finish", {"outcome": "wait", "summary": "Waiting for an event",
                                      "state": "Now: observed."})
        self.assertEqual(result, {"sealed": True})

    def test_bare_wait_counts_only_actionable_ready(self):
        # Message counts cover only canonical-ready items: a pending held doing
        # waiter is excluded while a ready unheld open item still refuses.
        import dataclasses
        roles = {k: dataclasses.replace(v, ready_work_bare_wait="refuse")
                 for k, v in self.config.roles.items()}
        self.config = dataclasses.replace(self.config, roles=roles)
        self.project.config = self.config
        pending = self.doing_with_pending_code_wait(key="count-pending")
        unheld = self.project.work_items.create(
            idempotency_key="count-unheld", title="Count unheld",
            actor="worker")["record"]["work_item"]
        ctx = self.context("worker")
        with self.assertRaisesRegex(Denied, "ready_work_bare_wait=refuse with 0 held and 1 unheld"):
            ctx.handle("finish", {"outcome": "wait", "summary": "Waiting for an event",
                                  "state": "Now: observed."})
        try:
            ctx.handle("finish", {"outcome": "wait", "summary": "Waiting for an event",
                                  "state": "Now: observed."})
        except Denied as exc:
            message = str(exc)
        self.assertIn(unheld["id"], message)
        self.assertNotIn(pending["id"], message)
