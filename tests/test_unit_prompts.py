"""Unit prompt projections live in mizu.unit_prompts; runtime re-exports them."""
import json
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from mizu_development import open_pages
from support import Fixture


MOVED = ("_prompt_clock", "_prompt_research_state",
         "_prompt_tool_surface", "_prompt_run_identity",
         "_prompt_capture_limit",
         "prompt_for", "prompt_delta_for", "session_prompt")
STAYS_IN_RUNTIME = ("_reject_constant", "should_run")


class UnitPromptSeamTests(Fixture):
    def test_runtime_reexports_are_the_same_objects(self):
        import mizu.runtime as runtime
        import mizu.unit_prompts as unit_prompts
        for name in MOVED:
            self.assertIs(getattr(runtime, name), getattr(unit_prompts, name),
                          name)

    def test_canonical_home_is_unit_prompts(self):
        import mizu.unit_prompts as unit_prompts
        for name in MOVED:
            value = getattr(unit_prompts, name)
            if callable(value):
                self.assertEqual(value.__module__, "mizu.unit_prompts", name)

    def test_scheduling_stays_in_runtime(self):
        import mizu.runtime as runtime
        for name in STAYS_IN_RUNTIME:
            self.assertTrue(hasattr(runtime, name), name)
            self.assertNotEqual(getattr(runtime, name).__module__, "mizu.unit_prompts", name)

    def test_optional_deployment_message_projection(self):
        import mizu.unit_prompts as unit_prompts
        queues = [{"queue": "notes"}]
        operator_messages = [{"queue": "operator"}]
        context = SimpleNamespace(config=SimpleNamespace(deployment=object()))
        unchanged = unit_prompts._project_message_opening(context, queues, operator_messages)
        self.assertIs(unchanged[0], queues)
        self.assertIs(unchanged[1], operator_messages)

        calls = []

        def project(current, queue_rows, operator_rows):
            calls.append((current, queue_rows, operator_rows))
            return queue_rows + [{"queue": "projected"}], operator_rows

        context.config.deployment = SimpleNamespace(message_opening_projection=project)
        projected = unit_prompts._project_message_opening(context, queues, operator_messages)
        self.assertEqual(projected, (queues + [{"queue": "projected"}], operator_messages))
        self.assertEqual(calls, [(context, queues, operator_messages)])

    def test_both_import_paths_build_the_same_full_and_delta(self):
        import mizu.runtime as runtime
        import mizu.unit_prompts as unit_prompts
        for role in ("worker", "reporter", "consult"):
            ctx = self.context(role)
            clock = unit_prompts._prompt_clock(ctx)
            with patch.object(unit_prompts, "_prompt_clock", return_value=clock):
                self.assertEqual(runtime.prompt_for(ctx), unit_prompts.prompt_for(ctx))
            ctx = self.context(role)
            clock = unit_prompts._prompt_clock(ctx)
            with patch.object(unit_prompts, "_prompt_clock", return_value=clock):
                self.assertEqual(runtime.prompt_delta_for(ctx),
                                 unit_prompts.prompt_delta_for(ctx))

    def test_full_and_delta_expose_the_exact_dispatch_admission(self):
        from mizu.unit_prompts import prompt_for, prompt_delta_for
        ctx = self.context("worker")
        for admission in ("schedule", "decision", "work_item", "operator_record",
                          "wait", "ci", "operator", "ready_work", "change",
                          "next_task", "continuation"):
            with self.subTest(admission=admission):
                ctx.admission = admission
                self.assertEqual(json.loads(prompt_for(ctx))["admission"], admission)
                self.assertEqual(json.loads(prompt_delta_for(ctx))["admission"], admission)

    def test_delta_clock_boundary_changes_only_the_clock_projection(self):
        import mizu.unit_prompts as unit_prompts
        ctx = self.context("worker")
        first_clock = {"now": "2026-10-25T05:00:00+00:00",
                       "timezone": str(ctx.config.timezone)}
        second_clock = {"now": "2026-10-25T05:00:01+00:00",
                        "timezone": str(ctx.config.timezone)}
        with patch.object(unit_prompts, "_prompt_clock",
                          side_effect=[first_clock, second_clock]):
            first = json.loads(unit_prompts.prompt_delta_for(ctx))
            second = json.loads(unit_prompts.prompt_delta_for(ctx))
        self.assertEqual(first.pop("now"), first_clock["now"])
        self.assertEqual(second.pop("now"), second_clock["now"])
        self.assertEqual(first, second)

    def test_opening_records_one_ready_page_for_full_and_delta(self):
        from mizu.unit_prompts import prompt_for, prompt_delta_for
        from mizu_development.work_queue_store import QueueWorkStore
        ctx = self.context("worker")
        store = QueueWorkStore(self.project)
        page = open_pages.page_ready(store, limit=ctx.config.limits.work_items_prompt, role_name=ctx.role.name)
        self.assertFalse(hasattr(ctx, "ready_work_signature"))
        with patch.object(open_pages, "opening_pages", wraps=open_pages.opening_pages) as scan:
            ready = json.loads(prompt_for(ctx))["ready_work"]
            self.assertEqual(ctx.ready_work_signature, page["signature"])
            self.assertEqual(json.loads(prompt_delta_for(ctx))["ready_work"], ready)
            self.assertEqual(ctx.ready_work_signature, page["signature"])
            scan.assert_called_once()
        self.assertEqual(ready["total"], page["total"])
        self.assertEqual(list(ready), ["items", "total", "overflow_count", "truncated",
                                      "coverage_complete", "unknown_blocked",
                                      "held_pending_waits"])

    def test_writer_without_configured_work_grants_skips_inventory_capture(self):
        import dataclasses
        from mizu.unit_prompts import prompt_for
        from mizu_development.driver_config import WORK_CAPABILITIES
        self.project.work_items.create(idempotency_key="unseen", title="Unseen", actor="worker")
        worker = self.config.roles["worker"]
        stripped = dataclasses.replace(worker, capabilities=tuple(
            c for c in worker.capabilities if c not in WORK_CAPABILITIES))
        self.config = dataclasses.replace(self.config, roles={**self.config.roles, "worker": stripped})
        self.project.config = self.config
        ctx = self.context("worker")
        with patch.object(open_pages, "opening_pages", wraps=open_pages.opening_pages) as scan:
            payload = json.loads(prompt_for(ctx))
        scan.assert_not_called()
        self.assertIsNone(ctx.ready_work_signature)
        for section in ("open_work_items", "ready_work", "work_order"):
            self.assertNotIn(section, payload)

    def test_full_delta_compaction_preserves_metadata_and_reduces_utf8_bytes(self):
        import copy
        import dataclasses
        from mizu import check_jobs, unit_prompts
        from mizu_development import work_review
        ctx = self.context("worker")
        ctx.role = dataclasses.replace(ctx.role, capabilities=tuple(set(ctx.role.capabilities)
                                                                   | {"check_job", "work_items_read"}))
        opening = copy.deepcopy(work_review.capture_opening(ctx))
        # Bounded synthetic pages, not provider/cache or scheduler measurements.
        opening["open_work_items"] = {
            "items": [{"id": "wi_" + f"{n:032x}", "title": "Scope", "status": "blocked", "rev": 3,
                       "wait": {"kind": "code_change", "digest": "a" * 64},
                       **{key: "界" * 256 for key in
                          ("description_preview", "scope_preview", "reason_preview")},
                       "description_truncated": True} for n in range(6)],
            "total": 9, "truncated": True, "overflow_count": 3, "coverage_complete": False}
        checks = {"check_jobs": [{"id": f"{n:032x}", "status": "completed", "passed": False,
                                  "kind": "experiment", "command_count": 2,
                                  "command_preview": ["界" * 100] * 2, "error": "界" * 256}
                                 for n in range(6)],
                  "shared_checks": [{"id": "f" * 32, "command_preview": ["echo shared"],
                                     "requires_input_check": True}],
                  "check_continuation": None,
                  "check_discovery": {"coverage_complete": False, "summaries_omitted": 2}}
        originals = copy.deepcopy((opening, checks))
        self.prompt_size_comparison = {}
        with patch.object(work_review, "capture_opening", return_value=opening), \
                patch.object(check_jobs, "prompt_projection", return_value=checks), \
                patch.object(unit_prompts, "_prompt_clock", return_value={"now": "fixed"}):
            for mode, build in (("full", lambda: unit_prompts.prompt_for(ctx)),
                                ("delta", lambda: unit_prompts.prompt_delta_for(ctx))):
                ctx.config = dataclasses.replace(ctx.config, limits=dataclasses.replace(
                    ctx.config.limits, session_delta_details="full"))
                before = build()
                self.assertFalse(any(ctx.prompt_row_fingerprints.values()))
                ctx.config = dataclasses.replace(ctx.config, limits=dataclasses.replace(
                    ctx.config.limits, session_delta_details="elide"))
                after = build()
                self.assertNotIn("shared_checks", ctx.prompt_row_fingerprints)
                baseline, compact = json.loads(before), json.loads(after)
                for group, tool, arguments in (
                        ("open_work_items", "mizu_work_items_read", {}),
                        ("check_jobs", "mizu_check_job", {"action": "result"})):
                    rows = compact[group]["items"] if group == "open_work_items" else compact[group]
                    source = baseline[group]["items"] if group == "open_work_items" else baseline[group]
                    keys = ({"description_preview", "scope_preview", "reason_preview"}
                            if group == "open_work_items" else {"command_preview", "error"})
                    for row, original in zip(rows, source, strict=True):
                        self.assertEqual(row["details_reference"], {
                            "tool": tool, "arguments": {**arguments, "id": row["id"]}})
                        self.assertEqual({k: v for k, v in row.items() if k != "details_reference"},
                                         {k: v for k, v in original.items() if k not in keys})
                    if group == "open_work_items":
                        self.assertEqual({**compact[group], "items": source}, baseline[group])
                    compact[group] = baseline[group]
                self.assertEqual(compact, baseline)  # All other opening facts are unchanged.
                sizes = {"before": len(before.encode("utf-8")), "after": len(after.encode("utf-8"))}
                self.prompt_size_comparison[mode] = sizes
                self.assertLess(sizes["after"], sizes["before"])
        self.assertEqual((opening, checks), originals)


class ExternalCheckWakePromptTests(Fixture):
    def setUp(self):
        super().setUp()
        import dataclasses
        from mizu_development.ci_observation import wake_ci_facts
        from mizu_development.ci_polling import poll_ci
        from mizu.fs import write_json
        self.config = dataclasses.replace(self.config, vcs={**self.config.vcs,
            "command": ["true"], "ci_branch": "main",
            "ci_wake_extra_branches": ("release",)})
        self.project.config = self.config
        self.facts = [{"subject": subject, "revision": "a" * 40, "outcome": "failure",
                       "non_passing_checks": 1, "may_be_incomplete": False}
                      for subject in ("main", "release")]
        state = {}
        event = poll_ci(self.config, self.project, state, now=1000, interval=15,
                        branches=["main", "release", "off-wake"],
                        reader=lambda *args: {"checks": [
                            {"sha": "a" * 40, "check": "unit", "state": "failure"}]})
        self.assertTrue(event["ok"])
        write_json(self.project.root / "vcs-poll.json", state)
        self.state = state
        self.assertEqual(wake_ci_facts(self.project, self.config), self.facts)
        from mizu_development.ci_wake import publish_ci_wake_observation
        event = publish_ci_wake_observation(
            self.project, self.config, self.project.snapshots.current_id())
        self.assertIsInstance(event, dict)

    def frozen_context(self, capabilities, *, include_ci=False):
        import dataclasses
        from mizu import prompt_sections
        ctx = self.context("worker")
        ctx.role = dataclasses.replace(ctx.role, capabilities=capabilities,
            context_include=("ci",) if include_ci else (),
            context_exclude=tuple(name for name in prompt_sections.sections(
                                      self.project.config.deployment)
                                  if name != "ci" or not include_ci))
        from mizu import queue_facts
        ctx.queues = queue_facts.opening(self.project, "worker")
        return ctx

    def builders(self):
        from mizu.unit_prompts import prompt_for, prompt_delta_for
        return ((prompt_for, ()), (prompt_delta_for, ()))

    def objects(self, value):
        if isinstance(value, dict):
            yield value
            for nested in value.values():
                yield from self.objects(nested)
        elif isinstance(value, list):
            for nested in value:
                yield from self.objects(nested)

    def test_capability_matrix_keeps_fixed_facts_and_only_one_vcs_details_route(self):
        fixed = {"unit", "unit_tool_surface", "goal_digest", "admission", "continuation_step",
                 "published_snapshot", "recent_snapshots", "snapshot_delta", "workspace", "workspace_mode",
                 "failure_events", "wait_events", "wait_delivery", "capture_limit", "review_authority",
                 "publication_state", "ci_branch", "external_check_wake", "ci_head_state", "publish_gap",
                 "run", "now", "timezone"}
        for caps in (("vcs_read",), ("check_job",), (), ("vcs_read", "check_job")):
            rendered = []
            for builder, args in self.builders():
                with self.subTest(capabilities=caps, builder=builder.__name__):
                    ctx = self.frozen_context(caps)
                    payload = json.loads(builder(ctx, *args))
                    self.assertLessEqual(payload.keys(), fixed)
                    route = ({"tool": "mizu_vcs_read", "operations": ["status", "log"]}
                             if "vcs_read" in caps else None)
                    expected = {"facts": self.facts, "details": route}
                    self.assertEqual(payload["external_check_wake"], expected)
                    routes = [obj for obj in self.objects(payload) if obj.get("tool") == "mizu_vcs_read"]
                    self.assertEqual(routes, [route] if route else [])
                    self.assertNotIn("mizu_check_job", json.dumps(payload["external_check_wake"]))
                    rendered.append(payload["external_check_wake"])
            self.assertEqual(*rendered)

    def test_local_readers_keep_wake_facts_without_a_remote_route(self):
        from dataclasses import replace
        from mizu.unit_prompts import prompt_for
        for workspace, command in (("none", ["true"]), ("read", [])):
            ctx = self.frozen_context(("vcs_read",))
            ctx.role = replace(ctx.role, workspace=workspace)
            with patch.dict(ctx.config.vcs, command=command):
                wake = json.loads(prompt_for(ctx))["external_check_wake"]
            self.assertEqual(wake, {"facts": self.facts, "details": None})

    def test_requested_run_conclusions_are_validated_and_bounded(self):
        from mizu.unit_prompts import session_prompt
        ctx = self.frozen_context(("vcs_read",))
        row = {"request_id": "a" * 64, "publication_id": "b" * 64, "sha": "c" * 40,
               "workflow": "ci", "conclusion": "success", "branch": "main", "moved": 2}
        with patch("mizu_development.ci_conclusions.deliverable",
                   return_value=[row, {**row, "conclusion": "cancelled"}]) as pending:
            ctx.ephemeral = True
            prompt, *session = session_prompt(ctx, ctx.role, ctx.run_dir)
            self.assertEqual(session, ["full", "", None, None])
            child = json.loads(prompt)
            self.assertNotIn("conclusions", child["external_check_wake"])
            pending.assert_not_called()
            ctx.ephemeral = False
            payload = json.loads(session_prompt(ctx, ctx.role, ctx.run_dir)[0])
            self.assertEqual(payload["external_check_wake"]["conclusions"], [row])

    def test_off_wake_subject_is_only_in_explicit_ci_summary(self):
        for caps in ((), ("vcs_read",)):
            for builder, args in self.builders():
                for include in (False, True):
                    with self.subTest(capabilities=caps, builder=builder.__name__, include=include):
                        ctx = self.frozen_context(caps, include_ci=include)
                        payload = json.loads(builder(ctx, *args))
                        self.assertEqual(payload["external_check_wake"]["facts"], self.facts)
                        if include:
                            self.assertEqual(payload.pop("ci_summary"), [
                                self.facts[0], dict(self.facts[0], subject="off-wake"), self.facts[1]])
                        else:
                            self.assertNotIn("ci_summary", payload)
                        self.assertNotIn("off-wake", json.dumps(payload))

    def test_only_host_events_from_the_configured_queue_project_ci_facts(self):
        from mizu.unit_prompts import prompt_for
        ctx = self.frozen_context(("vcs_read",))
        queue_name = self.config.vcs["ci_wake_queue"]
        row = next(row for row in ctx.queues if row.get("queue") == queue_name)

        row["queue"] = "another_queue"
        self.assertEqual(json.loads(prompt_for(ctx))["external_check_wake"]["facts"], [])
        row["queue"] = queue_name
        message = row["messages"][0]
        message["author"] = "role:worker"
        self.assertEqual(json.loads(prompt_for(ctx))["external_check_wake"]["facts"], [])

    def test_cache_race_with_event_fails_closed(self):
        from mizu.fs import write_json
        replacement = {"failures": {
            "main": [{"sha": "b" * 40, "check": "different"}]}}
        for builder, args in self.builders():
            with self.subTest(builder=builder.__name__):
                write_json(self.project.root / "vcs-poll.json", self.state)
                ctx = self.frozen_context(("vcs_read",), include_ci=True)
                from mizu.host_drivers import observe

                def advance_poll(*args):
                    write_json(self.project.root / "vcs-poll.json", replacement)
                    return observe(*args)

                with patch("mizu.host_drivers.observe", side_effect=advance_poll):
                    before = json.loads(builder(ctx, *args))
                self.assertEqual(before["external_check_wake"]["facts"], self.facts)
                after = json.loads(builder(ctx, *args))
                self.assertEqual(after["external_check_wake"]["facts"], [])
                self.assertNotEqual(after["ci_summary"], before["ci_summary"])
                self.assertEqual(after["ci_summary"], [{
                    "subject": "main", "revision": "b" * 40, "outcome": "failure",
                    "non_passing_checks": 1, "may_be_incomplete": True}])


if __name__ == "__main__":
    unittest.main()
