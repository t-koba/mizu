"""Failure pauses are decided by the kernel-neutral fact evaluator.

The caller declares one opaque rule from validated configuration, lets
``reaction_rules.select`` match the observed failure count against its
threshold and interprets the selected action only at this boundary.
"""
import dataclasses
import inspect
import re
from unittest import mock

import support  # noqa: F401 -- puts src on sys.path for the standalone unittest run

from mizu import reaction_rules
from mizu.config import failure_reaction
from mizu.errors import Cancelled, ProtocolError
from mizu.run_health import (FAILURE_COUNT_FACT, MAX_ERROR_TEXT,
                             MAX_REACTION_PAUSE_SECONDS, _failure_reaction_rule,
                             apply_failure_reaction)
from mizu.scoped_pause import END_TIME, is_paused, read_pauses


class FailurePausePolicyTests(support.Fixture):

    def configured(self, **limits):
        return dataclasses.replace(
            self.config,
            limits=dataclasses.replace(self.config.limits, **limits))

    def reaction(self, **limits):
        return failure_reaction(self.configured(**limits))

    def test_rule_declares_threshold_and_opaque_action(self):
        reaction = self.reaction(failure_pause_scope="role", max_failures=2,
                                 failure_pause_end_role="reviewer")
        self.assertEqual(_failure_reaction_rule(reaction),
                         {"name": "failure_pause", "fact": FAILURE_COUNT_FACT,
                          "at_least": 2,
                          "action": {"kind": "pause", "scope": "role",
                                     "seconds": 300, "retry_seconds": 0,
                                     "end_role": "reviewer", "after": 2}})

    def test_evaluator_receives_the_declared_rule(self):
        reaction = self.reaction(failure_pause_scope="role", max_failures=2)
        with mock.patch.object(reaction_rules, "select",
                               wraps=reaction_rules.select) as select:
            apply_failure_reaction(self.project, "worker", ProtocolError("boom"),
                                   reaction, failures=2)
        select.assert_called_once_with(
            {FAILURE_COUNT_FACT: 2}, [_failure_reaction_rule(reaction)])

    def test_role_pause_at_threshold_and_not_below(self):
        reaction = self.reaction(failure_pause_scope="role", max_failures=2)
        exc = ProtocolError("boom")
        self.assertIsNone(apply_failure_reaction(
            self.project, "worker", exc, reaction, failures=1))
        self.assertEqual(read_pauses(self.project), [])
        record = apply_failure_reaction(
            self.project, "worker", exc, reaction, failures=2)
        self.assertEqual(record["name"], "failure-worker")
        self.assertEqual(record["scope"], {"kind": "role", "role": "worker"})
        self.assertEqual(record["cause"],
                         {"kind": "failure_reaction", "error_class": "ProtocolError",
                          "after": 2})
        self.assertTrue(is_paused(self.project, "worker"))
        self.assertFalse(is_paused(self.project, "reviewer"))
        self.assertFalse(self.project.control()["paused"])

    def test_at_least_is_the_only_threshold(self):
        exc = ProtocolError("boom")
        self.assertIsNone(apply_failure_reaction(
            self.project, "worker", exc,
            self.reaction(failure_pause_scope="role", max_failures=3), failures=2))
        record = apply_failure_reaction(
            self.project, "worker", exc,
            self.reaction(failure_pause_scope="role", max_failures=3), failures=3)
        self.assertEqual(record["cause"]["after"], 3)
        self.assertIsNone(apply_failure_reaction(
            self.project, "worker", exc,
            self.reaction(failure_pause_scope="role", max_failures=1073741824),
            failures=3))
        self.assertEqual(len(read_pauses(self.project)), 1)

    def test_malformed_configuration_fails_closed(self):
        valid = self.reaction(failure_pause_scope="role", max_failures=1)
        malformed = [
            None, [], "role", {},
            {**valid, "scope": "none"}, {**valid, "scope": "other"},
            {**valid, "after": 0}, {**valid, "after": True},
            {**valid, "after": "1"}, {**valid, "after": 1 << 63},
            {**valid, "seconds": 0}, {**valid, "seconds": MAX_REACTION_PAUSE_SECONDS + 1},
            {**valid, "seconds": True},
            {**valid, "retry_seconds": -1},
            {**valid, "retry_seconds": MAX_REACTION_PAUSE_SECONDS + 1},
            {**valid, "retry_seconds": True}, {**valid, "retry_seconds": "60"},
            {**valid, "end_role": None}, {**valid, "end_role": "../escape"},
            {**valid, "end_role": "Reviewer"}, {**valid, "end_role": "a.b"},
        ]
        exc = ProtocolError("boom")
        for reaction in malformed:
            with self.subTest(reaction=reaction):
                self.assertIsNone(_failure_reaction_rule(reaction))
                self.assertIsNone(apply_failure_reaction(
                    self.project, "worker", exc, reaction, failures=1))
        self.assertEqual(read_pauses(self.project), [])

    def test_malformed_selected_descriptor_fails_closed(self):
        valid = _failure_reaction_rule(
            self.reaction(failure_pause_scope="role", max_failures=1))["action"]
        malformed = [
            None, [], {}, {**valid, "kind": "other"},
            {**valid, "scope": "none"}, {**valid, "seconds": 0},
            {**valid, "seconds": True}, {**valid, "end_role": None},
            {**valid, "end_role": "../escape"},
            {**valid, "after": "1"},
            {key: value for key, value in valid.items() if key != "after"},
        ]
        reaction = self.reaction(failure_pause_scope="role", max_failures=1)
        for action in malformed:
            with self.subTest(action=action), mock.patch.object(
                    reaction_rules, "select", return_value=[action]):
                self.assertIsNone(apply_failure_reaction(
                    self.project, "worker", ProtocolError("boom"), reaction,
                    failures=1))
        self.assertEqual(read_pauses(self.project), [])

    def test_cancelled_bad_time_and_oversized_cause_fail_closed(self):
        reaction = self.reaction(failure_pause_scope="role", max_failures=1,
                                 failure_pause_end_role="worker")
        exc = ProtocolError("boom")
        self.assertIsNone(apply_failure_reaction(
            self.project, "worker", Cancelled("cancelled"), reaction, failures=1))
        self.assertIsNone(apply_failure_reaction(
            self.project, "worker", exc, reaction, failures=1, at="not a time"))
        self.assertIsNotNone(apply_failure_reaction(
            self.project, "worker", exc, reaction, failures=1,
            recorded_cause="x" * (MAX_ERROR_TEXT + 1)))
        record = read_pauses(self.project)[0]
        self.assertNotIn("capture_limit", record["cause"])
        # A gated role cannot emit the success fact that would release itself.
        self.assertEqual(record["ends"]["kind"], END_TIME)

    def test_retry_spacing_comes_from_the_selected_descriptor(self):
        base = _failure_reaction_rule(self.reaction(
            failure_pause_scope="role", max_failures=1,
            failure_pause_end_role="worker"))["action"]
        reaction = self.reaction(failure_pause_scope="role", max_failures=1,
                                 failure_pause_end_role="worker")
        for retry, expected in ((90, "2026-01-01T00:01:30+00:00"),
                                (0, None), (-1, None), (True, None),
                                (MAX_REACTION_PAUSE_SECONDS + 1, None)):
            with self.subTest(retry=retry), mock.patch.object(
                    reaction_rules, "select",
                    return_value=[{**base, "retry_seconds": retry}]):
                self.assertIsNotNone(apply_failure_reaction(
                    self.project, "worker", ProtocolError("boom"), reaction,
                    failures=1, at="2026-01-01T00:00:00Z"))
                record = read_pauses(self.project)[0]
                self.assertEqual(record.get("admit_after"), expected)

    def test_threshold_comparison_is_not_in_the_caller(self):
        source = inspect.getsource(apply_failure_reaction)
        rule_source = inspect.getsource(_failure_reaction_rule)
        self.assertIsNone(re.search(r"failures\s*(?:<|>=)\s*after", source))
        self.assertIsNone(re.search(r"failures\s*(?:<|>=)\s*after", rule_source))
        self.assertIsNone(re.search(r"failures\s*(?:<|>|<=|>=|==)", source))
        self.assertIn("reaction_rules.select", source)
        self.assertIn('action.get("retry_seconds")', source)
        self.assertIn("admit_after=admit_after", source)
        self.assertIn('"retry_seconds": retry', rule_source)
        self.assertIn('failure_pause_retry_seconds', inspect.getsource(failure_reaction))
