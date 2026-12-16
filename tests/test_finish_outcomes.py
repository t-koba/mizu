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
    """A writer bare wait must not silently park while its own actionable work stays ready."""

    def _configure(self, policy="refuse", grant=True):
        import dataclasses
        roles = {}
        for name, role in self.config.roles.items():
            caps = (role.capabilities if grant else
                    tuple(c for c in role.capabilities if c != "work_items_transition"))
            roles[name] = dataclasses.replace(
                role, ready_work_bare_wait=policy, capabilities=caps)
        self.config = dataclasses.replace(self.config, roles=roles)
        self.project.config = self.config

    def _doing(self, key="held"):
        item = self.project.work_items.create(
            idempotency_key=key, title=key, actor="worker")["record"]["work_item"]
        return self.project.work_items.transition(
            item["id"], expected_rev=item["rev"], status="doing", actor="worker")

    def _pending_doing(self, key="pending"):
        store = self.project.work_items
        seed = store.create(
            idempotency_key=key, title=key, actor="worker")["record"]["work_item"]
        store.transition(seed["id"], expected_rev=seed["rev"], status="doing", actor="worker")
        return store.transition(
            seed["id"], expected_rev=2, status="doing", actor="worker",
            wait={"kind": "code_change"})

    def _ci_receipt(self):
        import dataclasses
        from mizu.config import load
        from mizu.publication import Publication
        from mizu.distribution import public_source_identity
        saved = {name: (role.ready_work_bare_wait, role.capabilities)
                 for name, role in self.config.roles.items()}
        raw = self.file.read_text().replace("poll_enabled = false", "poll_enabled = true", 1)
        raw = raw.replace("command = []", 'command = ["adapter"]', 1)
        self.file.write_text(raw)
        self.config = load(self.file)
        roles = {}
        for name, role in self.config.roles.items():
            if name in saved:
                policy, caps = saved[name]
                roles[name] = dataclasses.replace(role, ready_work_bare_wait=policy, capabilities=caps)
            else:
                roles[name] = role
        self.config = dataclasses.replace(self.config, roles=roles)
        self.project.config = self.config
        self.project.work_items.vcs = self.config.vcs
        publication = Publication(self.project.root, "a" * 40, "c" * 64, "published", "push",
                                  projection=public_source_identity({}))
        intent, _ = publication.prepare("approval", "run")
        publication.mark_dispatch()
        return publication.complete(intent, "b" * 40)

    def _seed(self, kind):
        store = self.project.work_items
        if kind == "held":
            self._doing("held")
        elif kind == "unheld":
            store.create(idempotency_key="unheld", title="Unheld", actor="worker")
        elif kind == "pending":
            self._pending_doing("pending")
        elif kind == "blocked":
            item = store.create(
                idempotency_key="blocked", title="Blocked", actor="worker")["record"]["work_item"]
            store.transition(
                item["id"], expected_rev=item["rev"], status="blocked",
                actor="worker", wait={"kind": "code_change"})
        elif kind == "blocked_shared":
            item = store.create(
                idempotency_key="blocked", title="Blocked", actor="worker")["record"]["work_item"]
            store.transition(
                item["id"], expected_rev=item["rev"], status="blocked",
                actor="worker", wait={"kind": "code_change"})
        elif kind == "blocked_ci":
            receipt = self._ci_receipt()
            item = store.create(
                idempotency_key="blocked-ci", title="Blocked CI", actor="worker")["record"]["work_item"]
            store.transition(
                item["id"], expected_rev=item["rev"], status="blocked",
                actor="worker", wait={"kind": "ci", "publication_id": receipt["publication_id"],
                                      "checks": ["unit"]})
        elif kind == "held_unheld":
            self._doing("held")
            store.create(idempotency_key="unheld", title="Unheld", actor="worker")
        elif kind == "pending_unheld":
            self._pending_doing("pending")
            store.create(idempotency_key="unheld", title="Unheld", actor="worker")
        elif kind == "none":
            pass
        else:
            raise AssertionError(f"unknown seed {kind!r}")

    def _bare(self, ctx):
        return ctx.handle("finish", {"outcome": "wait", "summary": "Waiting for an event",
                                     "state": "Now: observed."})

    def test_bare_wait_matrix(self):
        from unittest.mock import patch
        cases = [
            ("refuse", True, "held", (1, 0)),
            ("refuse", True, "unheld", (0, 1)),
            ("refuse", True, "held_unheld", (1, 1)),
            ("refuse", True, "pending_unheld", (0, 1)),
            ("refuse", True, "pending", None),
            ("refuse", True, "blocked", (1, 0)),
            ("refuse", True, "blocked_shared", None),
            ("refuse", True, "blocked_ci", None),
            ("refuse", True, "none", None),
            ("allow", True, "held_unheld", None),
            ("refuse", False, "held_unheld", None),
        ]
        for policy, grant, seed, expected in cases:
            with self.subTest(policy=policy, grant=grant, seed=seed):
                self.setUp()
                self._configure(policy, grant)
                self._seed(seed)
                ctx = self.context("worker")
                if seed == "blocked_shared":
                    writers = frozenset({"worker", "other-writer"})
                    with patch.object(ctx.project.work_items, "writer_roles_lookup",
                                       return_value=writers):
                        if expected is None:
                            self.assertEqual(self._bare(ctx), {"sealed": True})
                        else:
                            held, unheld = expected
                            with self.assertRaisesRegex(
                                    Denied,
                                    f"ready_work_bare_wait=refuse with {held} held and {unheld} unheld"):
                                self._bare(ctx)
                else:
                    if expected is None:
                        self.assertEqual(self._bare(ctx), {"sealed": True})
                    else:
                        held, unheld = expected
                        with self.assertRaisesRegex(
                                Denied,
                                f"ready_work_bare_wait=refuse with {held} held and {unheld} unheld"):
                            self._bare(ctx)

    def test_non_bare_parks_with_ready_held(self):
        import dataclasses
        roles = {k: dataclasses.replace(v, capabilities=(*v.capabilities, "check_job"))
                 for k, v in self.config.roles.items()}
        self.config = dataclasses.replace(self.config, roles=roles)
        self.project.config = self.config
        self._doing("held")
        from mizu import check_jobs
        job = check_jobs.submit(self.context())
        finishes = [
            {"outcome": "wait", "summary": "Timed", "state": "Due", "wait_seconds": 60},
            {"outcome": "wait", "summary": "Frozen", "state": "Independent",
             "wait_for_check": job["id"]},
            {"outcome": "continue", "summary": "Keep working",
             "state": "Now: observed.", "next_step": "Inspect held work"},
        ]
        for args in finishes:
            with self.subTest(finish=args["outcome"], extra=sorted(set(args) - {"outcome", "summary", "state"})):
                self.assertEqual(self.context("worker").handle("finish", args), {"sealed": True})

    def test_reader_and_unreadable_park(self):
        self._doing("reader-held")
        self.project.work_items.create(
            idempotency_key="reader-unheld", title="Reader unheld", actor="worker")
        self.assertEqual(self.context("consult").handle(
            "finish", {"outcome": "wait", "summary": "Waiting for an event", "state": ""}),
            {"sealed": True})
        self.setUp()
        self._doing("held")
        from unittest.mock import patch
        ctx = self.context("worker")
        with patch.object(ctx.project.work_items, "current_items",
                           side_effect=OSError("index unreadable")):
            self.assertEqual(self._bare(ctx), {"sealed": True})


class BareWaitExternalInflightTests(Fixture):
    """Bare waits need a wake route or retained terminal evidence for published CI."""

    def _configure(self, policy="refuse", grant=True):
        import dataclasses
        roles = {}
        for name, role in self.config.roles.items():
            caps = (role.capabilities if grant else
                    tuple(c for c in role.capabilities if c != "work_items_transition"))
            roles[name] = dataclasses.replace(
                role, ready_work_bare_wait=policy, capabilities=caps)
        self.config = dataclasses.replace(self.config, roles=roles)
        self.project.config = self.config

    def _bare(self, ctx):
        return ctx.handle("finish", {"outcome": "wait", "summary": "Waiting for an event",
                                     "state": "Now: observed."})

    def _select_branch(self):
        import dataclasses
        vcs = {**self.config.vcs, "ci_branch": "published", "poll_enabled": True,
               "command": ["adapter"]}
        self.config = dataclasses.replace(self.config, vcs=vcs)
        self.project.config = self.config
        self.project.work_items.vcs = vcs

    def _publish(self, *, sha="a" * 40, source="e" * 40, code_digest=None):
        from mizu.distribution import public_source_identity
        from mizu.publication import Publication
        snap = self.project.snapshots.get()
        publication = Publication(self.project.root, source,
                                  code_digest or snap["code_digest"], "published", "push",
                                  projection=public_source_identity({}))
        intent, _ = publication.prepare("approval", "run")
        publication.mark_dispatch()
        if code_digest in (None, snap["code_digest"]):
            return publication.complete(
                intent, sha, snapshot_id=snap["id"], snapshots=self.project.snapshots)
        return publication.complete(intent, sha)

    def _covered_item(self, key, publication_id, sha, checks):
        item = self.project.work_items.create(
            idempotency_key=key, title=key, actor="worker")["record"]["work_item"]
        return item, {"id": item["id"], "rev": item["rev"], "kind": "ci",
                      "publication_id": publication_id, "branch": "published", "sha": sha,
                      "checks": checks}

    def _dispatch_unresolved(self, publication_id, sha, *, workflow="ci", covered=None):
        from mizu.ci_requests import CiRequests, request_id
        from support import ci_binding
        store = CiRequests(self.project.root, self.config.ci_requests)
        identity = request_id(publication_id, sha, [workflow])
        marker = {**ci_binding(identity, publication_id),
                  "sha": sha, "workflows": [workflow],
                  "dispatched_at": "2026-10-20T00:00:00+00:00", "attempt": 1,
                  "covered": covered or []}
        store.mark_dispatch(identity, marker)
        return identity

    def _dispatch_with_run_binding(self, publication_id, sha, *, workflow="ci", run_id="r1", covered=None):
        from mizu.ci_requests import CiRequests
        from support import ci_binding
        identity = self._dispatch_unresolved(
            publication_id, sha, workflow=workflow, covered=covered)
        store = CiRequests(self.project.root, self.config.ci_requests)
        store.record_outcome(identity, {
            **ci_binding(identity, publication_id), "sha": sha,
            "workflows": [workflow], "requested_at": "2026-10-20T00:01:00+00:00",
            "attempt": 1, "covered": covered or [],
            "runs": [{"workflow": workflow, "run_id": run_id, "head_sha": sha,
                      "url": "https://ci.invalid/1"}],
            "possibly_duplicate_spend": False})
        return identity

    def _dispatch_batch_with_runs(self, publication_id, sha, covered, runs):
        from mizu.ci_requests import CiRequests, member_id, request_id
        from support import ci_binding
        workflows = sorted(runs)
        batch = request_id(publication_id, sha, workflows)
        markers = []
        for workflow in workflows:
            singleton = request_id(publication_id, sha, [workflow])
            identity = member_id(singleton, batch)
            markers.append({**ci_binding(identity, publication_id), "sha": sha,
                            "workflows": [workflow],
                            "dispatched_at": "2026-10-20T00:00:00+00:00",
                            "attempt": 1, "covered": covered, "batch_id": batch,
                            "batch_workflows": workflows})
        store = CiRequests(self.project.root, self.config.ci_requests)
        store.mark_workflows(markers)
        for marker in markers:
            workflow = marker["workflows"][0]
            outcome = {key: value for key, value in marker.items() if key != "dispatched_at"}
            outcome.update(requested_at="2026-10-20T00:01:00+00:00", attempt=1,
                           runs=[{"workflow": workflow, "run_id": runs[workflow],
                                  "head_sha": sha,
                                  "url": f"https://ci.invalid/{workflow}"}],
                           possibly_duplicate_spend=False)
            store.record_outcome(marker["request_id"], outcome)
        return batch

    def _dispatch_not_dispatched(self, publication_id, sha):
        from mizu.ci_requests import CiRequests
        from support import ci_binding
        identity = self._dispatch_unresolved(publication_id, sha)
        store = CiRequests(self.project.root, self.config.ci_requests)
        store.record_outcome(identity, {
            **ci_binding(identity, publication_id), "sha": sha,
            "workflows": ["ci"], "requested_at": "2026-10-20T00:01:00+00:00",
            "attempt": 1, "covered": [], "outcome": "not_dispatched",
            "reason_code": "pre_dispatch_refusal", "runs": [],
            "possibly_duplicate_spend": False})
        return identity

    def _hold_ci(self, publication_id, key="held-ci", *, request_id=None, item=None, checks=None):
        store = self.project.work_items
        item = item or store.create(
            idempotency_key=key, title=key, actor="worker")["record"]["work_item"]
        wait = {"kind": "ci", "publication_id": publication_id, "checks": checks or ["unit"]}
        if request_id is not None:
            wait["request_id"] = request_id
        return store.transition(
            item["id"], expected_rev=item["rev"], status="blocked", actor="worker", wait=wait)

    def _write_terminal_result(self, item, publication_id, request_id, run_id, check,
                               request_runs=None, request_coverage=None, *, write=True):
        from mizu import ci_waits
        from mizu.fs import canonical, digest, mkdir, now, write_json
        wait = item["wait"]
        rows = ci_waits.terminal(wait, {"checks": [
            {"check": check, "sha": wait["sha"], "state": "success", "run": run_id}]})
        self.assertIsNotNone(rows)
        record = {"kind": "ci", "trust": "external-untrusted", "work_item": item["id"],
                  "rev": item["rev"], "holder": item["holder"],
                  "publication_id": publication_id, "branch": wait["branch"], "sha": wait["sha"],
                  "wait_digest": digest(canonical(wait)), "checks": rows,
                  "conclusion": "success", "observed_at": now(),
                  "request_id": request_id,
                  "request_runs": request_runs or [
                      {"run_id": run_id, "status": "completed", "conclusion": "success"}],
                  "request_coverage": request_coverage or [{
                      "work_item": item["id"], "rev": item["rev"],
                      "checks": [{key: row[key] for key in ("check", "sha", "state", "run")}
                                 for row in rows]}]}
        if write:
            path = ci_waits._path(self.project.work_items, item)
            mkdir(path.parent)
            write_json(path, record, exclusive=True)
        return record

    def _hold_publication_ci(self, key="held-pubci"):
        store = self.project.work_items
        snap = self.project.snapshots.get()
        snapshot_id = snap["id"]
        item = store.create(
            idempotency_key=key, title=key, actor="worker")["record"]["work_item"]
        return store.transition(
            item["id"], expected_rev=item["rev"], status="blocked", actor="worker",
            wait={"kind": "publication_ci", "snapshot_id": snapshot_id,
                  "checks": ["unit"]})

    def test_approved_queued_matrix(self):
        from unittest.mock import patch
        from mizu import reviews
        cases = [
            # A publication_ci wait reports receipt but does not wake its holder.
            # (policy, held_kind, expect_denied)
            ("refuse", None, True),
            ("refuse", "publication_ci", True),
            ("allow", None, False),
        ]
        for policy, held, denied in cases:
            with self.subTest(policy=policy, held=held):
                self.setUp()
                self._configure(policy, True)
                self._select_branch()
                ctx = self.context("worker")
                if held == "publication_ci":
                    self._hold_publication_ci()
                with patch.object(reviews, "publication_state",
                                  return_value={"cause": "approved_queued"}):
                    if denied:
                        with self.assertRaisesRegex(Denied, "approved_queued.*publication_ci.*does not wake on receipt"):
                            self._bare(ctx)
                    else:
                        self.assertEqual(self._bare(ctx), {"sealed": True})

    def test_approved_queued_timed_and_reader_park(self):
        from unittest.mock import patch
        from mizu import reviews
        self._configure("refuse", True)
        self._select_branch()
        with patch.object(reviews, "publication_state",
                          return_value={"cause": "approved_queued"}):
            timed = self.context("worker").handle(
                "finish", {"outcome": "wait", "summary": "Timed", "state": "Due", "wait_seconds": 60})
            self.assertEqual(timed, {"sealed": True})
            self.assertEqual(self.context("consult").handle(
                "finish", {"outcome": "wait", "summary": "Waiting", "state": ""}), {"sealed": True})

    def test_published_ci_request_matrix(self):
        cases = [
            # (policy, held_kind, request_state, expect_denied)
            ("refuse", None, "unresolved", True),
            ("refuse", None, "run_bound", True),
            ("refuse", None, "not_dispatched", False),
            ("refuse", "ci", "unresolved", True),
            ("refuse", "ci", "run_bound", True),
            ("refuse", "ci_other", "unresolved", True),
            ("allow", None, "unresolved", False),
        ]
        for policy, held, request_state, denied in cases:
            with self.subTest(policy=policy, held=held, request_state=request_state):
                self.setUp()
                self._configure(policy, True)
                self._select_branch()
                receipt = self._publish()
                covered = None
                item = None
                if held == "ci":
                    item, covered = self._covered_item(
                        "covered-" + request_state, receipt["publication_id"],
                        receipt["published_sha"], ["unit"])
                dispatch = {
                    "unresolved": self._dispatch_unresolved,
                    "run_bound": self._dispatch_with_run_binding,
                    "not_dispatched": self._dispatch_not_dispatched,
                }[request_state]
                if request_state == "not_dispatched":
                    request = dispatch(receipt["publication_id"], receipt["published_sha"])
                else:
                    request = dispatch(receipt["publication_id"], receipt["published_sha"],
                                       covered=[covered] if covered else [])
                if held == "ci":
                    self._hold_ci(receipt["publication_id"], request_id=request,
                                  item=item, checks=["unit"])
                elif held == "ci_other":
                    other = self._publish(sha="b" * 40, source="f" * 40, code_digest="d" * 64)
                    self._hold_ci(other["publication_id"])
                ctx = self.context("worker")
                if denied:
                    with self.assertRaisesRegex(Denied, "published.*CI.*terminal evidence"):
                        self._bare(ctx)
                else:
                    self.assertEqual(self._bare(ctx), {"sealed": True})

    def test_one_request_terminal_result_does_not_settle_another_batch(self):
        from mizu import held_fact_events
        from mizu.ci_requests import CiRequests
        from mizu.ci_waits import terminal_request_batch

        self._configure("refuse", True)
        self._select_branch()
        receipt = self._publish()
        pub, sha = receipt["publication_id"], receipt["published_sha"]
        item_a, cover_a = self._covered_item("covered-a", pub, sha, ["unit-a"])
        item_b, cover_b = self._covered_item("covered-b", pub, sha, ["unit-b"])
        request_a = self._dispatch_with_run_binding(
            pub, sha, workflow="workflow-a", run_id="run-a", covered=[cover_a])
        request_b = self._dispatch_with_run_binding(
            pub, sha, workflow="workflow-b", run_id="run-b", covered=[cover_b])
        waiter_a = self._hold_ci(pub, request_id=request_a, item=item_a, checks=["unit-a"])
        # The second publication/check waiter is deliberately not bound to its
        # dispatch batch. Its matching check name is not proof of a wake route.
        self._hold_ci(pub, item=item_b, checks=["unit-b"])
        self._write_terminal_result(waiter_a, pub, request_a, "run-a", "unit-a")
        self.project.work_items.transition(
            waiter_a["id"], expected_rev=waiter_a["rev"], status="dropped", actor="worker",
            reason="The first request result was already handled")
        batches = CiRequests(self.project.root, self.config.ci_requests).exact_batches(pub, sha)
        self.assertTrue(terminal_request_batch(
            self.project.work_items,
            next(batch for batch in batches if batch["request_id"] == request_a), "worker"))
        self.assertFalse(terminal_request_batch(
            self.project.work_items,
            next(batch for batch in batches if batch["request_id"] == request_b), "worker"))
        snapshot = self.project.snapshots.get()
        detail = held_fact_events.fact_detail(
            "ci_succeeded", snapshot["id"], "f" * 64, publication_id=pub)
        held_fact_events.emit_snapshot_fact(
            self.project, snapshot, "ci_succeeded", detail, "f" * 64, publication_id=pub)
        with self.assertRaisesRegex(Denied, "published.*CI.*terminal evidence"):
            self._bare(self.context("worker"))

    def test_partial_dispatch_has_no_bare_wait_route_until_coverage_is_terminal(self):
        from mizu.ci_requests import CiRequests, member_id, request_id
        from support import ci_binding

        self._configure("refuse", True)
        self._select_branch()
        receipt = self._publish()
        pub, sha = receipt["publication_id"], receipt["published_sha"]
        item, covered = self._covered_item("partial-covered", pub, sha, ["unit-a"])
        workflows = ["workflow-a", "workflow-b"]
        batch_id = request_id(pub, sha, workflows)
        markers = []
        for workflow in workflows:
            identity = member_id(request_id(pub, sha, [workflow]), batch_id)
            markers.append({**ci_binding(identity, pub), "sha": sha,
                            "workflows": [workflow],
                            "dispatched_at": "2026-10-20T00:00:00+00:00",
                            "attempt": 1, "covered": [covered], "batch_id": batch_id,
                            "batch_workflows": workflows})
        ledger = CiRequests(self.project.root, self.config.ci_requests)
        ledger.mark_workflows(markers)
        for marker in markers:
            workflow = marker["workflows"][0]
            outcome = {key: value for key, value in marker.items() if key != "dispatched_at"}
            if workflow == "workflow-a":
                outcome.update(runs=[{"workflow": workflow, "run_id": "run-a",
                                      "head_sha": sha, "url": "https://ci.invalid/a"}])
            else:
                outcome.update(outcome="not_dispatched", reason_code="pre_dispatch_refusal", runs=[])
            outcome.update(requested_at="2026-10-20T00:01:00+00:00", attempt=1,
                           possibly_duplicate_spend=False)
            ledger.record_outcome(marker["request_id"], outcome)
        waiter = self._hold_ci(pub, request_id=batch_id, item=item, checks=["unit-a"])
        batch, = ledger.exact_batches(pub, sha)
        self.assertEqual(batch["state"], "partial")
        with self.assertRaisesRegex(Denied, "published.*CI.*terminal evidence"):
            self._bare(self.context("worker"))
        from mizu import ci_waits
        from mizu.ci_waits import terminal_request_batch
        rows, summaries, request_coverage = ci_waits._request_terminal_rows(
            self.project.work_items, waiter, waiter["wait"],
            [{"check": "unit-a", "sha": sha, "state": "success", "run": "run-a"}],
            {"run-a": {"run_id": "run-a", "sha": sha, "status": "completed",
                       "conclusion": "success"}}, [batch])
        self.assertIsNotNone(rows)
        self._write_terminal_result(waiter, pub, batch_id, "run-a", "unit-a",
                                    summaries, request_coverage)
        self.assertTrue(terminal_request_batch(self.project.work_items, batch, "worker"))
        self.project.work_items.transition(
            waiter["id"], expected_rev=waiter["rev"], status="dropped", actor="worker",
            reason="The complete request result was handled")
        self.assertEqual(self._bare(self.context("worker")), {"sealed": True})

    def test_reused_run_identity_cannot_prove_a_published_request_batch(self):
        from mizu.ci_requests import CiRequests

        self._configure("refuse", True)
        self._select_branch()
        receipt = self._publish()
        self._dispatch_batch_with_runs(
            receipt["publication_id"], receipt["published_sha"], [],
            {"workflow-a": "same-run", "workflow-b": "same-run"})
        requests = CiRequests(self.project.root, self.config.ci_requests)
        self.assertIsNone(requests.exact_batches(
            receipt["publication_id"], receipt["published_sha"]))
        with self.assertRaisesRegex(Denied, "published CI has unknown"):
            self._bare(self.context("worker"))

    def test_terminal_batch_uses_complete_poll_summary_after_waiter_closure(self):
        from mizu import ci_waits
        from mizu.ci_requests import CiRequests
        from mizu.ci_waits import terminal_request_batch

        self._configure("refuse", True)
        self._select_branch()
        receipt = self._publish()
        pub, sha = receipt["publication_id"], receipt["published_sha"]
        item_a, cover_a = self._covered_item("covered-a", pub, sha, ["unit-a"])
        item_b, cover_b = self._covered_item("covered-b", pub, sha, ["unit-b"])
        request = self._dispatch_batch_with_runs(
            pub, sha, [cover_a, cover_b], {"workflow-a": "run-a", "workflow-b": "run-b"})
        waiter_a = self._hold_ci(pub, request_id=request, item=item_a, checks=["unit-a"])
        waiter_b = self._hold_ci(pub, request_id=request, item=item_b, checks=["unit-b"])
        batches = CiRequests(self.project.root, self.config.ci_requests).exact_batches(pub, sha)
        batch = next(row for row in batches if row["request_id"] == request)
        status_rows = [
            {"check": "unit-a", "sha": sha, "state": "success", "run": "run-a"},
            {"check": "unit-b", "sha": sha, "state": "success", "run": "run-b"},
        ]
        rows, summary, request_coverage = ci_waits._request_terminal_rows(
            self.project.work_items, waiter_a, waiter_a["wait"], status_rows,
            {r["run_id"]: dict(r, sha=sha, status="completed", conclusion="success")
             for r in batch["runs"]}, batches)
        self.assertEqual([row["check"] for row in rows], ["unit-a"])
        partial = self._write_terminal_result(
            waiter_a, pub, request, "run-a", "unit-a", summary,
            request_coverage=request_coverage[:1], write=False)
        with self.assertRaisesRegex(Denied, "every request waiter"):
            ci_waits._validate_request_evidence(
                self.project.work_items, waiter_a, waiter_a["wait"], partial)
        inferred = [{"run_id": row["run_id"], "conclusion": "success"} for row in summary]
        with self.assertRaisesRegex(Denied, "every request run"):
            ci_waits._validate_request_evidence(
                self.project.work_items, waiter_a, waiter_a["wait"],
                dict(partial, request_runs=inferred, request_coverage=request_coverage))
        self._write_terminal_result(waiter_a, pub, request, "run-a", "unit-a", summary,
                                    request_coverage=request_coverage)
        self.project.work_items.transition(
            waiter_a["id"], expected_rev=waiter_a["rev"], status="dropped", actor="worker",
            reason="The complete request result was handled")
        self.project.work_items.transition(
            waiter_b["id"], expected_rev=waiter_b["rev"], status="dropped", actor="worker",
            reason="The complete request result was handled before this waiter was delivered")
        self.assertTrue(terminal_request_batch(self.project.work_items, batch, "worker"))
        self.assertEqual(self._bare(self.context("worker")), {"sealed": True})

    def test_published_no_dispatch_and_unknown_state_refuses(self):
        from unittest.mock import patch
        from mizu.ci_requests import CiRequests
        # No request dispatched: proven absence parks.
        self._configure("refuse", True)
        self._select_branch()
        self._publish()
        self.assertEqual(self._bare(self.context("worker")), {"sealed": True})
        # An exact CI query that cannot establish completion is not proof that no run remains.
        self.setUp()
        self._configure("refuse", True)
        self._select_branch()
        for label, failure in (
                ("unknown", {"return_value": None}),
                ("unreadable", {"side_effect": OSError("CI request index unreadable")})):
            with self.subTest(request_state=label):
                self.setUp()
                self._configure("refuse", True)
                self._select_branch()
                receipt = self._publish()
                self._dispatch_unresolved(receipt["publication_id"], receipt["published_sha"])
                with patch.object(CiRequests, "exact_batches", **failure):
                    with self.assertRaisesRegex(Denied, "published.*CI"):
                        self._bare(self.context("worker"))
        # An unreadable work-item index cannot prove a matching wake route.
        self.setUp()
        self._configure("refuse", True)
        self._select_branch()
        receipt = self._publish()
        self._dispatch_unresolved(receipt["publication_id"], receipt["published_sha"])
        ctx = self.context("worker")
        with patch.object(ctx.project.work_items, "current_items",
                           side_effect=OSError("index unreadable")):
            with self.assertRaisesRegex(Denied, "published.*CI"):
                self._bare(ctx)
