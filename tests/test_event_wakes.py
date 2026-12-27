"""roles.<name>.event_wakes gates which wake kinds admit a standalone --event dispatch."""
import contextlib
import dataclasses
import datetime as dt
from pathlib import Path
from unittest.mock import patch

from support import Fixture, ScriptDriver
from mizu.config import DEFAULT_EVENT_WAKE_KINDS, EVENT_WAKE_KINDS, load
from mizu.errors import ConfigError
from mizu.project import Project
from mizu.queue_facts import next_delivery_at
from mizu.runtime import Engine
from mizu.services import event_watches, render


class EventWakesConfigTests(Fixture):
    def test_default_keeps_existing_kinds_and_failure_wake_is_opt_in(self):
        self.assertEqual(self.config.roles["worker"].event_wakes, DEFAULT_EVENT_WAKE_KINDS)
        self.assertNotIn("unit_failure", self.config.roles["worker"].event_wakes)

    def test_validation(self):
        original = self.file.read_text()
        for value, ok in (('[]', True), ('["wait", "queue"]', True), ('["wait", "ci"]', False), ('["bogus"]', False),
                          ('["wait", "wait"]', False), ('"wait"', False), ('[1]', False)):
            with self.subTest(value=value):
                self.file.write_text(original.replace("[roles.worker]",
                                                      f"[roles.worker]\nevent_wakes = {value}"))
                if ok:
                    expected = tuple(eval(value))
                    self.assertEqual(load(self.file).roles["worker"].event_wakes, expected)
                else:
                    with self.assertRaises(ConfigError):
                        load(self.file)

    def test_empty_list_omits_event_units_only_for_that_role(self):
        exe = Path("/usr/bin/mizu")
        roles = {**self.config.roles}
        self.config = dataclasses.replace(self.config, roles=roles)
        before = render(self.config, self.project, exe, system="linux")
        self.assertTrue(any(k.endswith("-event.service") for k in before))
        names = [n for n in self.project.roles if n in event_watches(self.config, self.project)]
        roles = {**self.config.roles}
        target = names[0]
        roles[target] = dataclasses.replace(roles[target], event_wakes=())
        config = dataclasses.replace(self.config, roles=roles)
        after = render(config, self.project, exe, system="linux")
        self.assertNotIn(target, event_watches(config, self.project))
        gone = set(before) - set(after)
        self.assertTrue(gone)
        self.assertTrue(all("-event." in unit for unit in gone))
        self.assertEqual(set(after) - set(before), set())
        self.assertEqual(len(event_watches(config, self.project)), len(names) - 1)


class WakeRuleServiceTests(Fixture):
    def test_wait_hints_follow_subscriptions_and_grants(self):
        for name, interval, workspace, grant, events, expected in (
                ("worker", 0, "write", "work_items_transition", ("wait",), set()),
                ("reporter", 0, "read", "work_items_transition", ("wait",), {"waits"}),
                ("reporter", 600, "read", "work_items_transition", ("wait",), {"waits"}),
                ("reporter", 600, "write", "check_job", ("wait",), {"check-jobs"}),
                ("reporter", 600, "write", "work_items_transition", ("queue",), set())):
            with self.subTest(interval=interval, grant=grant, events=events):
                role = dataclasses.replace(self.config.roles[name], daemon=False, workspace=workspace,
                    capabilities=(grant,), event_wakes=events, interval_seconds=interval, calendar=())
                config = dataclasses.replace(self.config, roles={**self.config.roles, role.name: role})
                paths = event_watches(config, self.project).get(role.name, ())
                self.assertEqual({Path(path).name for path in paths} & {"waits", "check-jobs"}, expected)

    def test_rule_only_role_gets_a_timer_and_queue_change_path(self):
        import dataclasses
        from mizu.wake_rules import WakeRule
        exe = Path("/usr/bin/mizu")
        role = dataclasses.replace(self.config.roles["worker"], event_wakes=(), daemon=False,
                                   wake_rules=(WakeRule(queue="proposals", pending=10),))
        config = dataclasses.replace(self.config,
                                     roles={**self.config.roles, "worker": role}, timezone="local")
        self.project.config = config
        queue_path = str(self.project.root / "queues" / "proposals")
        watches = event_watches(config, self.project)
        self.assertIn("worker", watches)
        self.assertIn(queue_path, watches["worker"])
        linux = render(config, self.project, exe, system="linux")
        timer = next(value for key, value in linux.items()
                     if key.endswith("worker-event.timer"))
        self.assertIn("OnUnitInactiveSec=60s", timer)
        self.assertTrue(any(key.endswith("worker-event.path") for key in linux))
        mac = render(config, self.project, exe, system="macos")
        event_plist = next(value for key, value in mac.items()
                           if key.endswith("worker-event.plist"))
        self.assertIn("StartInterval</key><integer>60</integer>", event_plist)
        self.assertIn(queue_path, event_plist)
        windows = render(config, self.project, exe, system="windows")
        self.assertTrue(any(key.endswith("worker-event.xml") for key in windows))

    def test_batched_events_keep_their_cadence_and_rule_queues_get_a_fast_path(self):
        from mizu.wake_rules import WakeRule
        exe = Path("/usr/bin/mizu")
        role = dataclasses.replace(
            self.config.roles["worker"], daemon=False, interval_seconds=0, calendar=(),
            event_batch_seconds=28800, event_poll_seconds=60,
            wake_rules=(WakeRule(queue="proposals", pending=10),))
        config = dataclasses.replace(self.config,
                                     roles={**self.config.roles, "worker": role}, timezone="local")
        self.project.config = config
        queue_path = str(self.project.root / "queues" / "proposals")
        linux = render(config, self.project, exe, system="linux")
        batch_timer = next(value for key, value in linux.items()
                           if key.endswith("worker-event.timer"))
        rule_timer = next(value for key, value in linux.items()
                          if key.endswith("worker-wake-rule-event.timer"))
        rule_path = next(value for key, value in linux.items()
                         if key.endswith("worker-wake-rule-event.path"))
        self.assertIn("OnUnitInactiveSec=28800s", batch_timer)
        self.assertIn("OnUnitInactiveSec=60s", rule_timer)
        self.assertIn(queue_path, rule_path)
        self.assertNotIn("worker-event.path", "\n".join(linux))
        rule_service = next(value for key, value in linux.items()
                            if key.endswith("worker-wake-rule-event.service"))
        batch_service = next(value for key, value in linux.items()
                             if key.endswith("worker-event.service"))
        self.assertIn("--wake-rule-only", rule_service)
        self.assertNotIn("--wake-rule-only", batch_service)

        mac = render(config, self.project, exe, system="macos")
        batch_agent = next(value for key, value in mac.items() if key.endswith("worker-event.plist"))
        rule_agent = next(value for key, value in mac.items()
                          if key.endswith("worker-wake-rule-event.plist"))
        self.assertIn("StartInterval</key><integer>28800</integer>", batch_agent)
        self.assertNotIn("WatchPaths", batch_agent)
        self.assertIn("StartInterval</key><integer>60</integer>", rule_agent)
        self.assertIn(queue_path, rule_agent)
        self.assertIn("--wake-rule-only", rule_agent)

        windows = render(config, self.project, exe, system="windows")
        batch_task = next(value for key, value in windows.items()
                          if key.endswith("worker-event.xml"))
        rule_task = next(value for key, value in windows.items()
                         if key.endswith("worker-wake-rule-event.xml"))
        self.assertIn("PT28800S", batch_task)
        self.assertIn("PT60S", rule_task)
        self.assertIn("--wake-rule-only", rule_task)


class EventWakesGateTests(Fixture):
    def _role(self, name, **changes):
        self.config.roles[name] = dataclasses.replace(self.config.roles[name], **changes)

    def _kinds(self):
        """kind -> (role, context patches that make that wake pending)."""
        def p(target, value):
            return patch(target, **({"return_value": value} if not callable(value) else {"side_effect": value}))
        return {
            "wait": ("worker", [p("mizu.runtime.check_jobs.wake_ready", True)]),
            "operator": ("reviewer", [p("mizu_development.finish.WakeBase.operator_woke", True)]),
            "queue": ("worker", [p("mizu.engine_dispatch.queue_facts.due", True)]),
            "unit_failure": ("worker", [patch("mizu.engine_dispatch.failure_events.delivery",
                                                 return_value={"events": [{"x": 1}]})]),
            "ready_work": ("reviewer", [patch("mizu_development.consumers.ReadySet.changed",
                                               return_value=True)]),
        }

    def _state(self, role_name, **kw):
        engine = Engine(self.config, driver=ScriptDriver())
        return engine._dispatch_state(self.project, role_name, self.config.roles[role_name],
                                      event_trigger=True, **kw)

    def _worker_event_only(self):
        self._role("worker", daemon=False, interval_seconds=0, calendar="", on_change=False)

    def test_writer_ready_set_change_does_not_wake_but_queue_message_does(self):
        self._role("worker", on_change=True, event_wakes=())
        engine = Engine(self.config, driver=ScriptDriver())
        engine.run(self.project, "worker")
        self._role("worker", event_wakes=("ready_work",))
        # Even an explicit ready_work subscription cannot admit a writer from
        # the derived ready-set change alone.
        self.assertEqual(engine.run(self.project, "worker", event_trigger=True)["skipped"], "no-event")

        # A subscribed queue message remains an authorized wake (generic queues
        # replaced the dedicated terminal work-item event).
        from mizu.kernel import parse_queues
        queues = dict(self.config.queues or {})
        queues["wake-src"] = parse_queues({"wake-src": {"write": ["host"], "read": ["role:worker"],
                                                        "wake": ["role:worker"]}})["wake-src"]
        self.config = dataclasses.replace(self.config, roles={**self.config.roles,
            "worker": dataclasses.replace(self.config.roles["worker"], event_wakes=("queue",))},
            queues=queues)
        self.project = __import__("mizu.project", fromlist=["Project"]).Project(self.config, self.project.name)
        self.project.kernel_queues.append("wake-src", {"text": "wake"}, "host")
        def finish_wait(ctx, *_):
            ctx.handle("finish", {"outcome": "wait", "summary": "Handled the queue event",
                                  "state": "Now: waiting for another event",
                                  "ack_events": [], "next_step": "Continue the work"})
        engine = Engine(self.config, driver=ScriptDriver(finish_wait))
        self.assertEqual(engine.run(self.project, "worker", event_trigger=True)["status"], "completed")
        ctx = engine.driver.calls[-1][0]
        from mizu.fs import read_json
        self.assertEqual(read_json(ctx.run_dir / "started.json")["admission"], "queue")
        self.assertEqual(engine.run(self.project, "worker", event_trigger=True)["skipped"], "no-event")

    def test_each_kind_is_gated_individually(self):
        self._worker_event_only()
        self.project.set_control(wake_generation="")
        for kind, (role, patches) in self._kinds().items():
            for allowed, expect_skip in (((), True), ((kind,), False),
                                         (tuple(k for k in EVENT_WAKE_KINDS if k != kind), True),
                                         (EVENT_WAKE_KINDS, False)):
                with self.subTest(kind=kind, allowed=allowed):
                    self._role(role, event_wakes=allowed)
                    with contextlib.ExitStack() as stack:
                        for item in patches:
                            stack.enter_context(item)
                        state = self._state(role)
                    self.assertEqual("skip" in state, expect_skip)
                    if expect_skip:
                        self.assertEqual(state["skip"]["skipped"], "no-event")
                    else:
                        self.assertEqual(state["_dispatch"].admission,
                                         {"operator_record": "operator_record"}.get(kind, kind))

    def test_continuation_is_not_a_standalone_wake(self):
        self._worker_event_only()
        self._role("worker", event_wakes=())
        self.assertNotIn("skip", self._state("worker", continuation=True))

    def test_code_change_is_gated(self):
        self._role("consult", on_change=True, event_wakes=())
        driver = ScriptDriver()
        engine = Engine(self.config, driver=driver)
        engine.run(self.project, "consult")
        (self.project.workspace / "app.py").write_bytes(b"VALUE = 3\n")
        captured = self.project.snapshots.capture_files(self.project.workspace)
        changed = self.project.snapshots.create(
            captured, goal=self.project.goal, state="Changed.", run=None, outcome="wait", summary="c")
        self.project.snapshots.publish(changed)
        with patch.object(engine, "_admit", side_effect=AssertionError("must not queue")):
            self.assertEqual(engine.run(self.project, "consult", event_trigger=True)["skipped"],
                             "no-event")
        self._role("consult", event_wakes=("code",))
        result = engine.run(self.project, "consult", event_trigger=True)
        self.assertNotIn("skipped", result)
        self.assertEqual(len(driver.calls), 2)

    def test_wake_rules_do_not_disable_unscheduled_on_change(self):
        from mizu.wake_rules import WakeRule
        self._role("consult", on_change=True, event_wakes=("code", "queue"),
                   wake_rules=(WakeRule(queue="proposals", pending=10),))
        driver = ScriptDriver()
        engine = Engine(self.config, driver=driver)
        engine.run(self.project, "consult")
        (self.project.workspace / "app.py").write_bytes(b"VALUE = 3\n")
        captured = self.project.snapshots.capture_files(self.project.workspace)
        changed = self.project.snapshots.create(
            captured, goal=self.project.goal, state="Changed.", run=None, outcome="wait", summary="c")
        self.project.snapshots.publish(changed)
        with patch("mizu.engine_dispatch._wake_rule_due", return_value=False):
            result = engine.run(self.project, "consult", event_trigger=True)
        self.assertNotIn("skipped", result)
        self.assertEqual(len(driver.calls), 2)

    def test_code_event_rule_uses_the_published_pointer(self):
        from mizu.wake_rules import WakeRule
        self._role("consult", on_change=False, event_wakes=("code",),
                   wake_rules=(WakeRule(event="code"),))
        driver = ScriptDriver()
        engine = Engine(self.config, driver=driver)
        engine.run(self.project, "consult")
        (self.project.workspace / "app.py").write_bytes(b"VALUE = 3\n")
        captured = self.project.snapshots.capture_files(self.project.workspace)
        changed = self.project.snapshots.create(
            captured, goal=self.project.goal, state="Changed.", run=None, outcome="wait", summary="c")
        self.project.snapshots.publish(changed)
        from datetime import datetime
        from mizu.role_admission import should_run
        from mizu.fs import read_json
        cursor = read_json(self.project.root / "observed" / "consult.json")
        now = datetime.fromisoformat(cursor["finished_at"]).timestamp()
        self._role("consult", wake_rules=(WakeRule(event="code", in_seconds=900),))
        self.assertEqual(engine.run(self.project, "consult", event_trigger=True)["skipped"], "no-event")
        deadlines = []
        self.assertFalse(should_run(self.project, changed, current_time=now, role_name="consult",
                                    deadlines=deadlines))
        # The code rule can wake this observer before its explicit wait expires.
        self.assertCountEqual(deadlines, [now + 900, cursor["wake_at"]])
        self.assertTrue(should_run(self.project, changed, current_time=now + 900, role_name="consult"))
        self._role("consult", wake_rules=(WakeRule(event="code"),))
        result = engine.run(self.project, "consult", event_trigger=True)
        self.assertNotIn("skipped", result)
        self.assertEqual(len(driver.calls), 2)
        self.assertEqual(engine.run(self.project, "consult", event_trigger=True)["skipped"], "no-event")

    def test_rule_only_event_dispatch_ignores_non_rule_events(self):
        from mizu.wake_rules import WakeRule
        self._worker_event_only()
        self._role("worker", event_wakes=("queue",),
                   wake_rules=(WakeRule(queue="proposals", pending=10),))
        engine = Engine(self.config, driver=ScriptDriver())
        with patch("mizu.engine_dispatch.queue_facts.due", return_value=True), \
                patch("mizu.engine_dispatch._wake_rule_due", return_value=False):
            state = engine.run(self.project, "worker", event_trigger=True, event_rule_only=True)
        self.assertEqual(state["skipped"], "no-event")
        with patch("mizu.engine_dispatch.queue_facts.due", return_value=True), \
                patch("mizu.engine_dispatch._wake_rule_due", return_value=True):
            state = self._state("worker", event_rule_only=True)
        self.assertEqual(state["_dispatch"].admission, "wake_rule")

    def test_default_role_still_admits_on_every_kind(self):
        self._worker_event_only()
        self.project.set_control(wake_generation="")
        with patch("mizu.runtime.check_jobs.wake_ready", return_value=True):
            self.assertNotIn("skip", self._state("worker"))


class QueueDeliveryFactsTests(Fixture):
    def test_quiet_fifo_barrier_arms_admission_for_a_reply(self):
        from mizu.role_admission import should_run

        Engine(self.config, driver=ScriptDriver()).run(self.project, "worker")
        snapshot = self.project.snapshots.get()
        store = self.project.kernel_queues
        at = dt.datetime.now(dt.timezone.utc) + dt.timedelta(minutes=2)
        body = {"question": "q", "default": "d"}
        thread = store.append("questions", body, "role:worker")
        store.append("questions", body, "role:searcher", deliver_at=at.isoformat())
        store.append("questions", body, "operator", refs=[thread["id"]])
        deadlines = []
        self.assertFalse(should_run(self.project, snapshot, "worker", deadlines=deadlines))
        self.assertIn(at.timestamp(), deadlines)
        with patch("mizu.kernel.queues.clock", return_value=at.isoformat()):
            self.assertTrue(should_run(self.project, snapshot, "worker", current_time=at.timestamp()))

    def test_next_delivery_at_is_earliest_waking_deadline_only(self):
        # Questions wake the maintainer here; notices, answers and the
        # maintainer's own proposals do not.
        queues = dict(self.config.queues)
        queues["questions"] = dataclasses.replace(
            queues["questions"], wake=("role:maintainer",))
        self.config = dataclasses.replace(self.config, queues=queues)
        self.project = Project(self.config, self.project.name)
        store = self.project.kernel_queues
        base = dt.datetime.now(dt.timezone.utc) + dt.timedelta(hours=1)
        now = dt.datetime.now(dt.timezone.utc).isoformat()
        def at(seconds):
            return (base + dt.timedelta(seconds=seconds)).isoformat()
        self.assertIsNone(next_delivery_at(self.project, "maintainer"))
        store.append("proposals", {"title": "t", "body": "b"}, "operator", now=now,
                     deliver_at=at(120))
        expected = base + dt.timedelta(seconds=60)
        store.append("questions", {"question": "q", "default": "d"}, "role:worker", now=now,
                     deliver_at=at(60))
        # An even earlier deadline on a non-waking queue must be ignored.
        store.append("notices", {"body": "n"}, "operator", now=now, deliver_at=at(30))
        self.assertEqual(next_delivery_at(self.project, "maintainer"), expected.timestamp())
