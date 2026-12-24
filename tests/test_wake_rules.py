"""Wake-rule mechanism (stage 4 slice A): evaluation and validation."""
import shutil
import tempfile
import unittest
from pathlib import Path

import support
from mizu import config as config_module
from mizu.errors import ConfigError
from mizu.wake_rules import WakeFacts, WakeRule, evaluate, parse_wake_rules

KINDS = ("queue", "wait", "ci", "operator", "unit_failure")


def facts(pending=None, oldest=None, events=(), since=None):
    return WakeFacts(pending or {}, oldest or {}, frozenset(events), since)


class EvaluateTests(unittest.TestCase):
    def test_no_rules_never_wake(self):
        self.assertFalse(evaluate((), facts(pending={"q": 99}, events=("queue",), since=10**9)))

    def test_pending_threshold_is_the_motivating_case(self):
        rules = (WakeRule(queue="insights", pending=10),)
        self.assertFalse(evaluate(rules, facts(pending={"insights": 9})))
        self.assertTrue(evaluate(rules, facts(pending={"insights": 10})))
        self.assertTrue(evaluate(rules, facts(pending={"insights": 182})))
        self.assertFalse(evaluate(rules, facts(pending={"other": 50})))

    def test_oldest_age_condition(self):
        rules = (WakeRule(queue="q", oldest_seconds=3600),)
        self.assertFalse(evaluate(rules, facts(oldest={"q": 3599})))
        self.assertTrue(evaluate(rules, facts(oldest={"q": 3600})))
        self.assertFalse(evaluate(rules, facts()))

    def test_conditions_inside_one_rule_are_conjunctive(self):
        rules = (WakeRule(queue="q", pending=3, oldest_seconds=60),)
        self.assertFalse(evaluate(rules, facts(pending={"q": 3}, oldest={"q": 59})))
        self.assertFalse(evaluate(rules, facts(pending={"q": 2}, oldest={"q": 600})))
        self.assertTrue(evaluate(rules, facts(pending={"q": 3}, oldest={"q": 60})))

    def test_in_seconds_fails_closed_when_never_woken(self):
        rules = (WakeRule(in_seconds=900),)
        self.assertFalse(evaluate(rules, facts(since=None)))
        self.assertFalse(evaluate(rules, facts(since=899)))
        self.assertTrue(evaluate(rules, facts(since=900)))

    def test_event_condition(self):
        rules = (WakeRule(event="unit_failure"),)
        self.assertFalse(evaluate(rules, facts(events=("queue",))))
        self.assertTrue(evaluate(rules, facts(events=("unit_failure",))))

    def test_rules_are_alternatives(self):
        rules = (WakeRule(queue="q", pending=5), WakeRule(in_seconds=60))
        self.assertTrue(evaluate(rules, facts(since=60)))
        self.assertTrue(evaluate(rules, facts(pending={"q": 5})))
        self.assertFalse(evaluate(rules, facts(pending={"q": 4}, since=59)))


class ParseTests(unittest.TestCase):
    def parse(self, value):
        return parse_wake_rules(value, "worker", event_kinds=KINDS)

    def test_absent_is_empty(self):
        self.assertEqual(self.parse(None), ())

    def test_valid_rules(self):
        rules = self.parse([{"queue": "insights", "pending": 10},
                            {"in_seconds": 900},
                            {"event": "unit_failure"}])
        self.assertEqual(rules[0], WakeRule(queue="insights", pending=10))
        self.assertEqual(rules[1], WakeRule(in_seconds=900))
        self.assertEqual(rules[2], WakeRule(event="unit_failure"))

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
            [{"queue": "q", "pending": 1}, {"queue": "q", "pending": 1}],  # duplicate
            [{"in_seconds": 1}] * 17,                             # overbound count
            ["not-a-table"],
        ]
        for value in bad:
            with self.subTest(value=value):
                with self.assertRaises(ConfigError):
                    self.parse(value)


class LoadTests(support.Fixture):
    def extend_config(self, text):
        return text + '\n[[roles.worker.wake_rules]]\nqueue = "proposals"\npending = 10\n'

    def test_role_carries_parsed_rules(self):
        rules = self.config.roles["worker"].wake_rules
        self.assertEqual(rules, (WakeRule(queue="proposals", pending=10),))
        self.assertTrue(evaluate(rules, facts(pending={"proposals": 10})))
        self.assertEqual(self.config.roles["searcher"].wake_rules, ())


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


if __name__ == "__main__":
    unittest.main()
