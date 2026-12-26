"""Wake-rule mechanism (stage 4 slice A): evaluation and validation."""
import shutil
import tempfile
import unittest
from pathlib import Path

import support
from mizu import config as config_module
from mizu.errors import ConfigError
from mizu.wake_rules import WakeFacts, WakeRule, next_delay, parse_wake_rules

KINDS = ("queue", "wait", "ci", "operator")


def facts(pending=None, oldest=None, events=(), since=None):
    return WakeFacts(pending or {}, oldest or {}, frozenset(events), since)


class EvaluateTests(unittest.TestCase):
    def test_no_rules_never_wake(self):
        self.assertEqual(next_delay((), facts(pending={"q": 99}, events=("queue",), since=10**9)), None)

    def test_pending_threshold_is_the_motivating_case(self):
        rules = (WakeRule(queue="insights", pending=10),)
        self.assertEqual(next_delay(rules, facts(pending={"insights": 9})), None)
        self.assertEqual(next_delay(rules, facts(pending={"insights": 10})), 0)
        self.assertEqual(next_delay(rules, facts(pending={"insights": 182})), 0)
        self.assertEqual(next_delay(rules, facts(pending={"other": 50})), None)

    def test_oldest_age_condition(self):
        rules = (WakeRule(queue="q", oldest_seconds=3600),)
        self.assertEqual(next_delay(rules, facts(oldest={"q": 3599})), 1)
        self.assertEqual(next_delay(rules, facts(oldest={"q": 3600})), 0)
        self.assertEqual(next_delay(rules, facts()), None)

    def test_conditions_inside_one_rule_are_conjunctive(self):
        rules = (WakeRule(queue="q", pending=3, oldest_seconds=60),)
        self.assertEqual(next_delay(rules, facts(pending={"q": 3}, oldest={"q": 59})), 1)
        self.assertEqual(next_delay(rules, facts(pending={"q": 2}, oldest={"q": 600})), None)
        self.assertEqual(next_delay(rules, facts(pending={"q": 3}, oldest={"q": 60})), 0)

    def test_in_seconds_first_wake_establishes_the_baseline(self):
        # A never-woken role satisfies in_seconds at once: the first wake
        # starts the clock the interval then measures from.
        rules = (WakeRule(in_seconds=900),)
        self.assertEqual(next_delay(rules, facts(since=None)), 0)
        self.assertEqual(next_delay(rules, facts(since=899)), 1)
        self.assertEqual(next_delay(rules, facts(since=900)), 0)

    def test_event_condition(self):
        rules = (WakeRule(event="unit_failure"),)
        self.assertEqual(next_delay(rules, facts(events=("queue",))), None)
        self.assertEqual(next_delay(rules, facts(events=("unit_failure",))), 0)

    def test_rules_are_alternatives(self):
        rules = (WakeRule(queue="q", pending=5), WakeRule(in_seconds=60))
        self.assertEqual(next_delay(rules, facts(since=60)), 0)
        self.assertEqual(next_delay(rules, facts(pending={"q": 5})), 0)
        self.assertEqual(next_delay(rules, facts(pending={"q": 4}, since=59)), 1)


class ParseTests(unittest.TestCase):
    def parse(self, value):
        return parse_wake_rules(value, "worker", event_kinds=KINDS)

    def test_absent_is_empty(self):
        self.assertEqual(self.parse(None), ())

    def test_valid_rules(self):
        rules = self.parse([{"queue": "insights", "pending": 10},
                            {"in_seconds": 900},
                            {"event": "queue"}])
        self.assertEqual(rules[0], WakeRule(queue="insights", pending=10))
        self.assertEqual(rules[1], WakeRule(in_seconds=900))
        self.assertEqual(rules[2], WakeRule(event="queue"))

    def test_refusals(self):
        bad = [
            "not-a-list",
            [{"queue": "q", "pending": 1, "bogus": 2}],          # unknown key
            [{"pending": 1}],                                     # pending needs queue
            [{"oldest_seconds": 5}],                              # oldest needs queue
            [{"queue": "q"}],                                     # no condition
            [{}],                                                 # no condition
            [{"event": "nope"}],                                  # unknown kind
            [{"queue": "q", "pending": True}],                    # bool is not int
            [{"queue": "q", "pending": 0}],                       # below bound
            [{"queue": "q", "pending": 1_000_001}],               # above bound
            [{"in_seconds": 0}],                                  # below bound
            [{"queue": "bad name!", "pending": 1}],               # bad queue shape
            [{"queue": "q", "event": "queue"}],                 # queue isn't a condition
            [{"queue": "q", "in_seconds": 1}],                  # queue isn't a condition
            [{"event": "unit_failure"}],                         # not effective for this role
            [{"queue": "q", "pending": 1}, {"queue": "q", "pending": 1}],  # duplicate
            [{"in_seconds": 1}] * 17,                             # overbound count
            ["not-a-table"],
        ]
        for value in bad:
            with self.subTest(value=value):
                with self.assertRaises(ConfigError):
                    self.parse(value)


class SchedulingBranchTests(unittest.TestCase):
    def test_wake_rule_due_branch_and_collection_request(self):
        from mizu.scheduling import DaemonFacts, evaluate_daemon
        base = dict(armed=True, paused=False, draining=False, goal_changed=False,
                    operator_woke=False, consumer_wake="", wait_due=False,
                    messages_due=False)
        common = {**base, "terminal": False, "routed_events_due": False,
                  "wait_expired": False}
        decision = evaluate_daemon(DaemonFacts(**common, wake_rule_due=None))
        self.assertIsNone(decision.ready)
        self.assertEqual(decision.needed, "wake_rule_due")
        decision = evaluate_daemon(DaemonFacts(**common, wake_rule_due=True))
        self.assertTrue(decision.ready)
        self.assertEqual(decision.reason, "wake_rule")
        # Default (no collection) preserves the pre-rule order exactly.
        decision = evaluate_daemon(DaemonFacts(**base, terminal=False))
        self.assertEqual(decision.needed, "routed_events_due")


class LoadTests(support.Fixture):
    def extend_config(self, text):
        return text + '\n[[roles.worker.wake_rules]]\nqueue = "proposals"\npending = 10\n'

    def test_role_carries_parsed_rules(self):
        rules = self.config.roles["worker"].wake_rules
        self.assertEqual(rules, (WakeRule(queue="proposals", pending=10),))
        self.assertEqual(next_delay(rules, facts(pending={"proposals": 10})), 0)
        self.assertEqual(self.config.roles["searcher"].wake_rules, ())


class CollectorTests(support.Fixture):
    """The daemon collector reads the same queue truth the evaluator sees."""

    def extend_config(self, text):
        return text + '\n[[roles.worker.wake_rules]]\nqueue = "proposals"\npending = 3\n'

    def test_delayed_delivery_rechecks_a_rule_without_direct_queue_wake(self):
        import dataclasses
        import datetime as dt
        from unittest.mock import patch
        from mizu.role_admission import should_run
        from mizu.queue_facts import next_delivery_at
        from mizu.runtime import Engine

        self.config.roles["worker"] = dataclasses.replace(
            self.config.roles["worker"], wake_rules=(WakeRule(queue="questions", pending=2),))
        Engine(self.config, driver=support.ScriptDriver()).run(self.project, "worker")
        snapshot = self.project.snapshots.get()
        store = self.project.kernel_queues
        due = dt.datetime.now(dt.timezone.utc) + dt.timedelta(minutes=5)
        for delivery in (None, due.isoformat()):
            store.append("questions", {"question": "q", "default": "d"}, "role:searcher", deliver_at=delivery)
        self.assertIsNone(next_delivery_at(self.project, "worker"))
        deadlines = []
        self.assertFalse(should_run(self.project, snapshot, "worker", deadlines=deadlines))
        self.assertEqual(min(deadlines), due.timestamp())
        with patch("mizu.kernel.queues.clock", return_value=due.isoformat()):
            self.assertTrue(should_run(self.project, snapshot, "worker", current_time=due.timestamp()))

    def test_event_trigger_admits_when_a_rule_threshold_is_met(self):
        import dataclasses
        from mizu.runtime import Engine
        from mizu.wake_rules import WakeRule
        role = dataclasses.replace(self.config.roles["worker"], event_wakes=(),
                                   wake_rules=(WakeRule(queue="proposals", pending=1),))
        self.config = dataclasses.replace(self.config,
                                          roles={**self.config.roles, "worker": role})
        self.project.kernel_queues.append(
            "proposals", {"title": "threshold", "body": "b"}, "role:searcher")
        state = Engine(self.config)._dispatch_state(
            self.project, "worker", role, event_trigger=True, prepare=False)
        self.assertIsNone(state.get("skip"))
        self.assertEqual(state["_dispatch"].admission, "wake_rule")

    def test_event_facts_reach_a_conjunctive_rule(self):
        import dataclasses
        import time
        from unittest.mock import patch
        from mizu.role_admission import _role_event_kinds_due, _wake_rule_due
        from mizu_development.finish import WakeBase
        from mizu.wake_rules import WakeRule
        role = dataclasses.replace(self.config.roles["worker"],
                                   event_wakes=("unit_failure",),
                                   wake_rules=(WakeRule(queue="proposals", pending=3,
                                                        event="unit_failure"),))
        self.config = dataclasses.replace(self.config,
                                          roles={**self.config.roles, "worker": role})
        self.project.config = self.config
        for index in range(3):
            self.project.kernel_queues.append(
                "proposals", {"title": f"event-{index}", "body": "b"}, "role:searcher")
        with patch("mizu.role_admission.check_jobs.wake_ready", return_value=False), \
                patch("mizu_development.work_wait_results.shared_events", return_value=False), \
                patch("mizu.role_admission.failure_events.pending", return_value={"events": True}):
            kinds = _role_event_kinds_due(self.project, "worker")
        self.assertIn("unit_failure", kinds)
        self.assertFalse(_wake_rule_due(WakeBase(self.project, role), time.time(), event_kinds=()))
        self.assertTrue(_wake_rule_due(WakeBase(self.project, role), time.time(), event_kinds=kinds))


class DeadlineTests(support.Fixture):
    def test_interval_rule_has_an_exact_deadline(self):
        import dataclasses
        from mizu.fs import write_json
        from mizu.role_admission import wake_rule_deadline
        from mizu.wake_rules import WakeRule
        role = dataclasses.replace(self.config.roles["worker"],
                                   wake_rules=(WakeRule(in_seconds=900),))
        self.config = dataclasses.replace(self.config,
                                          roles={**self.config.roles, "worker": role})
        self.project.config = self.config
        from mizu.runtime import Engine
        self.project.set_control(wake_generation="first")
        Engine(self.config, driver=support.ScriptDriver()).run(self.project, "worker")
        write_json(self.project.root / "observed" / "worker.json",
                   {"schema": 1, "finished_at": "2026-01-01T00:00:00+00:00"})
        now = 1767226500.0  # 2026-01-01T00:15:00+00:00
        self.assertIsNone(wake_rule_deadline(self.project, "worker", now))
        write_json(self.project.root / "observed" / "worker.json",
                   {"schema": 1, "finished_at": "2026-01-01T00:10:00+00:00"})
        self.assertEqual(wake_rule_deadline(self.project, "worker", now), now + 600)

        # A writer consumes operator generations in the publication, not
        # its local interval cursor. Only a new generation arms this rule.
        self.config.roles["worker"] = dataclasses.replace(
            role, wake_rules=(WakeRule(event="operator", in_seconds=900),))
        self.assertIsNone(wake_rule_deadline(self.project, "worker", now))
        self.project.set_control(wake_generation="second")
        self.assertEqual(wake_rule_deadline(self.project, "worker", now), now + 600)


class LoadRefusalTests(unittest.TestCase):
    def _load_with(self, extra):
        temporary = tempfile.TemporaryDirectory(prefix="mizu-wake-")
        self.addCleanup(temporary.cleanup)
        root = Path(temporary.name)
        tree = root / "config"
        shutil.copytree(support.default_config_tree(), tree)
        file = tree / "config.toml"
        file.write_text(file.read_text() + extra)
        return config_module.load(file)

    def test_undeclared_queue_refused_at_load(self):
        with self.assertRaises(ConfigError) as caught:
            self._load_with('\n[[roles.worker.wake_rules]]\nqueue = "nope"\npending = 1\n')
        self.assertIn("undeclared queue", str(caught.exception))

    def test_invalid_rule_refused_at_load(self):
        with self.assertRaises(ConfigError):
            self._load_with('\n[[roles.worker.wake_rules]]\npending = 1\n')

    def test_queue_rule_refuses_queues_the_role_cannot_read(self):
        temporary = tempfile.TemporaryDirectory(prefix="mizu-wake-")
        self.addCleanup(temporary.cleanup)
        tree = Path(temporary.name) / "config"
        shutil.copytree(support.default_config_tree(), tree)
        file = tree / "config.toml"
        text = file.read_text()
        old = 'read = ["role:worker", "role:maintainer", "operator"]'
        self.assertIn(old, text)
        text = text.replace(old, 'read = ["operator", "role:maintainer"]', 1)
        text = text.replace('wake = ["role:worker"]', 'wake = ["role:maintainer"]', 1)
        text += '\n[[roles.worker.wake_rules]]\nqueue = "proposals"\npending = 1\n'
        file.write_text(text)
        with self.assertRaises(ConfigError) as caught:
            config_module.load(file)
        self.assertIn("requires read access", str(caught.exception))

    def test_event_not_in_effective_event_wakes_refused_at_load(self):
        temporary = tempfile.TemporaryDirectory(prefix="mizu-wake-")
        self.addCleanup(temporary.cleanup)
        tree = Path(temporary.name) / "config"
        shutil.copytree(support.default_config_tree(), tree)
        file = tree / "config.toml"
        text = file.read_text().replace("[roles.worker]\n",
                                       "[roles.worker]\nevent_wakes = []\n")
        text += '\n[[roles.worker.wake_rules]]\nevent = "unit_failure"\n'
        file.write_text(text)
        with self.assertRaises(ConfigError) as caught:
            config_module.load(file)
        self.assertIn("supported wake kind", str(caught.exception))


if __name__ == "__main__":
    unittest.main()
