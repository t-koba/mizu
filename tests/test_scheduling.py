"""Focused scheduler-policy migration slice: pure evaluator plus runtime parity."""
import dataclasses
import unittest
from unittest.mock import Mock, patch
from contextlib import contextmanager

from support import Fixture, ScriptDriver
from mizu.config import outcome_effects
from mizu.runtime import Engine, should_run
from mizu.scheduling import (
    DaemonFacts,
    DispatchFacts,
    evaluate,
    evaluate_daemon,
    evaluate_dispatch,
)


def _daemon(**overrides):
    base = {
        "armed": True, "paused": False, "draining": False,
        "goal_changed": False, "operator_woke": False,
        "consumer_wake": "", "ci_wait_due": False, "terminal": False, "progress_eligible": True,
        "messages_due": False, "routed_events_due": False, "ci_due": False,
        "wait_expired": False, "progress_admits": True,
    }
    base.update(overrides)
    return DaemonFacts(**base)


def _dispatch(**overrides):
    base = {
        "event_trigger": False, "on_change": False, "code_unchanged": False,
        "has_code_event": False,
        "has_message": False,
        "has_wait": False, "has_ci": False, "explicit_wake": False,
        "operator_woke": False,
        "progress_self_admits": False,
    }
    base.update(overrides)
    return DispatchFacts(**base)


class HeldFactTests(unittest.TestCase):
    def test_dispatch_held_fact_is_an_event_and_labels_itself(self):
        self.assertEqual(evaluate_dispatch(_dispatch()).admission, "schedule")
        gated = evaluate_dispatch(_dispatch(event_trigger=True, has_held_fact=True))
        self.assertTrue(gated.admitted)
        self.assertEqual(gated.admission, "held_fact")
        self.assertEqual(evaluate_dispatch(_dispatch(
            event_trigger=True, code_unchanged=True, has_held_fact=True)).admission,
            "held_fact")

    def test_daemon_held_fact_reuses_the_routed_event_step(self):
        self.assertEqual(evaluate_daemon(_daemon(has_held_fact=True)).reason, "events")
        self.assertTrue(evaluate_daemon(_daemon(has_held_fact=True)).ready)
        self.assertEqual(evaluate_daemon(_daemon(has_held_fact=True,
                                                  routed_events_due=None)).needed,
                         "routed_events_due")


class DaemonEvaluatorTests(unittest.TestCase):
    def test_inputs_are_immutable(self):
        facts = _daemon()
        with self.assertRaises(dataclasses.FrozenInstanceError):
            facts.armed = False  # type: ignore[misc]

    def test_evaluator_requests_only_next_fact(self):
        facts = DaemonFacts(armed=True, paused=False, draining=False)
        decision = evaluate_daemon(facts)
        self.assertEqual((decision.ready, decision.needed), (None, "goal_changed"))
        facts = dataclasses.replace(facts, goal_changed=False)
        decision = evaluate_daemon(facts)
        self.assertEqual((decision.ready, decision.needed), (None, "operator_woke"))
        facts = dataclasses.replace(facts, operator_woke=False)
        decision = evaluate_daemon(facts)
        self.assertEqual((decision.ready, decision.needed), (None, "consumer_wake"))
        facts = dataclasses.replace(facts, consumer_wake="")
        decision = evaluate_daemon(facts)
        self.assertEqual((decision.ready, decision.needed), (None, "ci_wait_due"))
        facts = dataclasses.replace(facts, ci_wait_due=False)
        decision = evaluate_daemon(facts)
        self.assertEqual((decision.ready, decision.needed), (None, "terminal"))
        # Queue wake is already collected; it short-circuits outcome collection.
        queued = dataclasses.replace(facts, messages_due=True)
        self.assertEqual((evaluate_daemon(queued).ready,
                          evaluate_daemon(queued).reason), (True, "queue"))
        facts = dataclasses.replace(facts, messages_due=False)
        facts = dataclasses.replace(facts, terminal=True)
        decision = evaluate_daemon(facts)
        self.assertEqual((decision.ready, decision.reason, decision.needed),
                         (False, "done", None))
        # Non-done readiness collects each signal only after its predecessors.
        facts = dataclasses.replace(facts, terminal=False, progress_eligible=True)
        for name in ("routed_events_due", "ci_due", "wait_expired"):
            decision = evaluate_daemon(facts)
            self.assertEqual((decision.ready, decision.needed), (None, name))
            facts = dataclasses.replace(facts, **{name: False})
        self.assertEqual(evaluate_daemon(facts).needed, "progress_admits")

    def test_progress_gate_comes_from_facts(self):
        self.assertEqual(evaluate_daemon(_daemon()).reason, "progress")
        decision = evaluate_daemon(_daemon(progress_eligible=False))
        self.assertEqual((decision.ready, decision.reason), (False, "outcome"))

    def test_consumer_wake_precedes_outcomes_but_not_control_or_explicit_wakes(self):
        for terminal in (True, False):
            facts = _daemon(consumer_wake="ready_work", terminal=terminal, progress_admits=False)
            self.assertEqual(evaluate(facts).reason, "ready_work")
            self.assertTrue(evaluate(facts).ready)
            for gates in ({"armed": False}, {"paused": True}, {"draining": True}):
                self.assertFalse(evaluate(dataclasses.replace(facts, **gates)).ready)
            self.assertEqual(evaluate(dataclasses.replace(facts, goal_changed=True)).reason, "goal")
            self.assertEqual(evaluate(dataclasses.replace(facts, operator_woke=True)).reason, "operator")


class DispatchEvaluatorTests(unittest.TestCase):
    def test_writer_next_bypasses_unchanged_but_is_not_an_event(self):
        facts = _dispatch(on_change=True, code_unchanged=True, has_next_task=True)
        self.assertEqual(evaluate_dispatch(facts).admission, "next_task")
        event = dataclasses.replace(facts, event_trigger=True)
        self.assertEqual(evaluate_dispatch(event).skipped, "no-event")
        self.assertEqual(evaluate_dispatch(dataclasses.replace(event, has_wait=True)).admission, "wait")
        code_event = dataclasses.replace(event, code_unchanged=False, has_code_event=True)
        self.assertEqual(evaluate_dispatch(code_event).admission, "change")

    def test_queue_event_preempts_but_does_not_cancel_pending_next_task(self):
        facts = dataclasses.replace(
            _dispatch(on_change=True, code_unchanged=True, has_next_task=True),
            event_trigger=True, has_message=True)
        decision = evaluate_dispatch(facts)
        self.assertEqual(decision.admission, "queue")
        self.assertTrue(facts.has_next_task)

    def test_inputs_are_immutable(self):
        facts = _dispatch()
        with self.assertRaises(dataclasses.FrozenInstanceError):
            facts.event_trigger = True  # type: ignore[misc]

    def test_event_trigger_needs_substantive_event(self):
        # Snapshot-wide wakes/progress alone do not admit an event trigger.
        decision = evaluate(_dispatch(event_trigger=True, explicit_wake=True,
                                      progress_self_admits=True))
        self.assertEqual((decision.admitted, decision.skipped), (False, "no-event"))
        for flag in ("has_message", "consumer_wake", "has_wait", "has_ci"):
            with self.subTest(flag=flag):
                value = "ready_work" if flag == "consumer_wake" else True
                decision = evaluate(_dispatch(event_trigger=True, **{flag: value}))
                self.assertTrue(decision.admitted)
                self.assertIsNone(decision.skipped)

    def test_label_precedence(self):
        cases = [
            ("queue-first", {"has_message": True, "consumer_wake": "ready_work", "has_wait": True, "has_ci": True}, "queue"),
            ("ready-work", {"consumer_wake": "ready_work", "has_wait": True, "has_ci": True}, "ready_work"),
            ("wait", {"has_wait": True, "has_ci": True}, "wait"),
            ("ci", {"has_ci": True}, "ci"),
        ]
        for name, flags, label in cases:
            with self.subTest(name=name):
                # Unchanged-code dispatch and event-trigger dispatch share precedence.
                for context in ({"code_unchanged": True, "on_change": True},
                                {"event_trigger": True}):
                    decision = evaluate(_dispatch(**{**flags, **context}))
                    self.assertEqual(decision.admission, label, (name, context))

    def test_normalized_wake_and_progress_admit_unchanged(self):
        for wake in ({"explicit_wake": True}, {"progress_self_admits": True}):
            with self.subTest(wake=wake):
                decision = evaluate(_dispatch(on_change=True, code_unchanged=True, **wake))
                self.assertEqual((decision.admitted, decision.admission), (True, "change"))
        operator = evaluate(_dispatch(event_trigger=True, code_unchanged=True,
                                     operator_woke=True, explicit_wake=True))
        self.assertEqual((operator.admitted, operator.admission), (True, "operator"))
        # Generic publisher-only wakes are not event subscriptions.
        self.assertEqual(evaluate(_dispatch(event_trigger=True, explicit_wake=True)).skipped,
                         "no-event")

    def test_role_eligible_consumer_wake_admits(self):
        for event_trigger in (False, True):
            facts = _dispatch(consumer_wake="ready_work", code_unchanged=True, on_change=True,
                              event_trigger=event_trigger)
            result = evaluate(facts)
            self.assertEqual((result.admitted, result.admission), (True, "ready_work"))
        self.assertEqual(evaluate(_dispatch(consumer_wake="ready_work",
                         event_trigger=True)).admission, "ready_work")

    def test_event_trigger_treats_unobserved_code_change_as_event(self):
        # Unscheduled on_change with unobserved code admits the probe with change.
        decision = evaluate(_dispatch(event_trigger=True, on_change=True,
                                      code_unchanged=False, has_code_event=True))
        self.assertEqual((decision.admitted, decision.skipped, decision.admission),
                         (True, None, "change"))
        # A more-specific subscribed event keeps its own label.
        for flag, label in (("has_message", "queue"),
                            ("has_wait", "wait"), ("has_ci", "ci")):
            with self.subTest(flag=flag):
                decision = evaluate(_dispatch(event_trigger=True, on_change=True,
                                              code_unchanged=False, has_code_event=True,
                                              **{flag: True}))
                self.assertEqual((decision.admitted, decision.admission), (True, label))
        # Observed code with no subscribed input still probes cheaply.
        decision = evaluate(_dispatch(event_trigger=True, on_change=True,
                                      code_unchanged=True, has_code_event=False))
        self.assertEqual((decision.admitted, decision.skipped), (False, "no-event"))
        # Roles without on_change never treat code as an event.
        decision = evaluate(_dispatch(event_trigger=True, on_change=False,
                                      code_unchanged=False, has_code_event=False))
        self.assertEqual((decision.admitted, decision.skipped), (False, "no-event"))
        # Scheduled on_change keeps timer discovery: --event stays no-event.
        decision = evaluate(_dispatch(event_trigger=True, on_change=True,
                                      code_unchanged=False, has_code_event=False))
        self.assertEqual((decision.admitted, decision.skipped), (False, "no-event"))

    def test_change_vs_schedule(self):
        # Changed code dispatches for either workspace mode.
        self.assertEqual(evaluate(_dispatch(
            on_change=True, code_unchanged=False)).admission, "change")
        self.assertEqual(evaluate(_dispatch(
            on_change=False, code_unchanged=False)).admission, "schedule")
        # Changed code with timer events keeps the change label; event triggers use events.
        decision = evaluate(_dispatch(on_change=True, code_unchanged=False,
                                      has_message=True))
        self.assertEqual(decision.admission, "change")
        decision = evaluate(_dispatch(on_change=True, code_unchanged=False,
                                      event_trigger=True, has_message=True))
        self.assertEqual(decision.admission, "queue")
        self.assertEqual(evaluate_dispatch(_dispatch()), evaluate(_dispatch()))


class SchedulingParityTests(Fixture):
    @contextmanager
    def resolution_scan(self, *, failure=None):
        store = self.project.work_items
        current = store.current_items
        scan = Mock(wraps=current, side_effect=failure)

        def select(**filters):
            if filters.get("statuses") == ("blocked",):
                return scan(**filters)
            return current(**filters)

        with patch.object(store, "current_items", select):
            yield scan

    def resolved_dependency(self):
        store = self.project.work_items
        target, waiter = [store.create(actor="worker", idempotency_key=key,
            title=key)["record"]["work_item"]["id"] for key in ("target", "waiter")]
        store.transition(waiter, actor="worker", expected_rev=1, status="blocked",
                         wait={"kind": "object_resolved",
                               "subject": {"type": "work_item", "id": target}})
        store.transition(target, actor="worker", expected_rev=1, status="dropped", reason="Ended")
        return waiter

    def test_done_produces_notice_before_queue_probe_only_with_route(self):
        from mizu.project import Project
        waiter = self.resolved_dependency()
        parked = dict(self.project.snapshots.get(), outcome="done",
                      finish_effects=outcome_effects(self.config).pin("done"),
                      wake_generation=self.project.control()["wake_generation"])
        saved = (self.config, self.project)
        try:
            queues = dict(self.config.queues)
            queues.pop("worker_resolutions", None)
            queues.pop("resolution_acks", None)
            self.config = dataclasses.replace(self.config, queues=queues)
            self.project = Project(self.config, self.project.name)
            self.assertFalse(should_run(self.project, parked, role_name="worker"))
            self.assertEqual(self.project.work_items.get(waiter)["status"], "blocked")
        finally:
            self.config, self.project = saved
        self.assertTrue(should_run(self.project, parked, role_name="worker"))
        self.assertEqual(self.project.work_items.get(waiter)["status"], "open")
        from mizu.errors import Denied
        with self.resolution_scan(failure=Denied("unavailable")) as scan:
            self.assertTrue(should_run(self.project, parked, role_name="worker"))
            scan.assert_called_once()

    def test_queue_subscription_follows_writable_settings_refresh(self):
        from mizu.errors import ConfigError
        from mizu.project import Project
        project = self.project
        waiter = self.resolved_dependency()
        parked = dict(project.snapshots.get(), outcome="done",
                      finish_effects=outcome_effects(self.config).pin("done"),
                      wake_generation=project.control()["wake_generation"])
        path = project.root / "project.toml"
        original = path.read_text()
        readonly = Project(self.config, project.name, read_only=True)
        self.assertFalse(should_run(readonly, parked, role_name="worker"))
        with self.resolution_scan() as scan:
            path.write_text('work_item_wait_resolution = "manual"\n' + original)
            project.refresh_settings()
            self.assertFalse(should_run(project, parked, role_name="worker"))
            path.write_text(original)
            project.refresh_settings()
            queues = dict(self.config.queues)
            del queues["worker_resolutions"]
            restricted = dataclasses.replace(self.config, queues=queues)
            self.assertFalse(should_run(project, parked, role_name="worker", config=restricted))
            path.write_text('work_item_wait_resolution = "invalid"\n' + original)
            with self.assertRaises(ConfigError):
                project.refresh_settings()
            self.assertFalse(should_run(project, parked, role_name="worker"))
            self.assertFalse(project._queue_preparers)
            scan.assert_not_called()
        self.assertEqual(project.work_items.get(waiter)["status"], "blocked")
        path.write_text('work_item_wait_resolution = "reopen"\n' + original)
        project.refresh_settings()
        self.assertTrue(should_run(project, parked, role_name="worker"))
        self.assertEqual(project.work_items.get(waiter)["status"], "open")

    def test_missing_queue_grant_allows_order_read_and_direct_resume(self):
        waiter = self.resolved_dependency()
        role = self.config.roles["worker"]
        self.config.roles["worker"] = dataclasses.replace(
            role, capabilities=tuple(c for c in role.capabilities if c != "queues"))
        driver = ScriptDriver()
        Engine(self.config, driver=driver).run(self.project, "worker")
        self.assertIn(waiter, driver.calls[0][1])
        store = self.project.work_items
        current = store.get(waiter)
        self.assertEqual(current["status"], "blocked")
        resumed = store.transition(waiter, actor="worker", expected_rev=current["rev"], status="doing")
        self.assertEqual(resumed["status"], "doing")

    def test_event_dispatch_produces_once_before_opening(self):
        waiter = self.resolved_dependency()
        driver = ScriptDriver()
        with self.resolution_scan() as scan:
            Engine(self.config, driver=driver).run(self.project, "worker", event_trigger=True)
        scan.assert_called_once()
        context, prompt, _ = driver.calls[0]
        self.assertEqual(context.admission, "queue")
        self.assertIn("worker_resolutions", prompt)
        self.assertIn(waiter, prompt)


    def test_locked_dispatch_reuses_bounded_order_scan_for_prompt(self):
        self.resolved_dependency()
        store = self.project.work_items
        with patch.object(store, "_page_open_impl", wraps=store._page_open_impl) as scan:
            Engine(self.config, driver=ScriptDriver()).run(self.project, "worker")
        order = [call.kwargs for call in scan.call_args_list if call.kwargs.get("order_fingerprint")]
        self.assertEqual(len(order), 1)
        self.assertEqual(order[0]["limit"], self.config.limits.work_items_prompt)

    def test_event_trigger_no_event_creates_no_run(self):
        Engine(self.config, driver=ScriptDriver()).run(self.project, "searcher")
        before = {path.name for path in (self.project.root / "runs").iterdir()} if (
            self.project.root / "runs").exists() else set()
        result = Engine(self.config, driver=ScriptDriver()).run(
            self.project, "searcher", event_trigger=True)
        self.assertEqual(result["skipped"], "no-event")
        after = {path.name for path in (self.project.root / "runs").iterdir()} if (
            self.project.root / "runs").exists() else set()
        self.assertEqual(before, after)

    def test_change_and_schedule_labels(self):
        from mizu.fs import read_json
        Engine(self.config, driver=ScriptDriver()).run(self.project, "reviewer")
        Engine(self.config, driver=ScriptDriver()).run(self.project, "searcher")
        admissions = {}
        for run_dir in (self.project.root / "runs").iterdir():
            started = run_dir / "started.json"
            if started.exists():
                record = read_json(started)
                admissions[record["role"]] = record["admission"]
        self.assertEqual(admissions.get("reviewer"), "change")
        self.assertEqual(admissions.get("searcher"), "schedule")

    def test_role_effects_control_writer_dispatch_and_wakes(self):
        role = dataclasses.replace(self.config.roles["worker"], progress_outcomes=(),
            finish_outcomes=("resume", "later", "closed", "done"),
            outcome_effects={"continuation": ("resume",), "terminal": ("closed",), "waiting": ("later",)})
        config = self.project.config = dataclasses.replace(self.config, roles={**self.config.roles, "worker": role})

        def publish(outcome, **extra):
            def seal(ctx, *_):
                if outcome == "closed":
                    ctx.verification = {"passed": True, "code_digest": ctx.snapshot["code_digest"]}
                ctx.handle("finish", {"outcome": outcome, "summary": "pending", "state": "saved", **extra})
            Engine(config, driver=ScriptDriver(seal)).run(self.project, "worker")
            return self.project.snapshots.get()

        snap = publish("later", wait_seconds=60)
        deadline = snap["wake_at"]
        with patch("mizu.engine_dispatch.time.time", return_value=deadline):
            state = Engine(self.config)._dispatch_state(self.project, "worker", self.config.roles["worker"],
                                                        event_trigger=False)
            self.assertTrue(state["prior_wait_expired"])
        handoff = publish("resume", next_step="collect")
        live = publish("done")
        closed = publish("closed")
        # The original deployment treats done as terminal, not closed; it
        # has none of the new handoff/deadline labels.
        self.project.config = self.config
        self.assertFalse(should_run(self.project, snap, deadline - 1, "worker"))
        self.assertTrue(should_run(self.project, snap, deadline, "worker"))
        self.assertTrue(should_run(self.project, handoff, role_name="worker"))
        with patch("mizu.role_admission._role_events_due", return_value=True):
            self.assertTrue(should_run(self.project, live, role_name="worker"))
            self.assertFalse(should_run(self.project, closed, role_name="worker"))
            missing = {k: v for k, v in closed.items() if k != "finish_effects"}
            self.assertFalse(should_run(self.project, missing, role_name="worker"))
            for invalid in (None, live["finish_effects"], dict(closed["finish_effects"], terminal=1),
                            dict(closed["finish_effects"], terminal=False, extra=True)):
                self.assertFalse(should_run(self.project, dict(closed, finish_effects=invalid), role_name="worker"))
