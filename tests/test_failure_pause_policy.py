"""Failure pauses select the first matching declared pause from observed facts."""
from support import Fixture, pause_rules
from mizu.errors import ProtocolError
from mizu.run_health import FAILURE_COUNT_FACT, apply_failure_reaction
from mizu.scoped_pause import END_ANY, read_pauses


class FailurePausePolicyTests(Fixture):

    def test_selects_first_matching_pause_and_ignores_other_actions(self):
        rules = (
            {"name": "rotate", "fact": FAILURE_COUNT_FACT, "at_least": 1,
             "action": {"kind": "rotate"}},
            *pause_rules(after=2, scope="role", seconds=60, end_role="reviewer"),
            {"name": "project", "fact": FAILURE_COUNT_FACT, "at_least": 2,
             "action": {"kind": "pause", "scope": "project", "seconds": 300}},
        )
        exc = ProtocolError("boom")
        self.assertIsNone(apply_failure_reaction(
            self.project, "worker", exc, rules,
            facts={FAILURE_COUNT_FACT: 1}))
        # At the threshold both pause rules match; the first declared wins.
        record = apply_failure_reaction(
            self.project, "worker", exc, rules,
            facts={FAILURE_COUNT_FACT: 2})
        self.assertEqual(record["name"], "failure-worker")
        self.assertEqual(record["scope"], {"kind": "role", "role": "worker"})
        self.assertEqual(record["cause"]["after"], 2)
        self.assertEqual(record["ends"]["kind"], END_ANY)
        self.assertEqual([p["name"] for p in read_pauses(self.project)],
                         ["failure-worker"])

    def test_invalid_rules_and_actions_fail_closed(self):
        good = pause_rules(after=1, scope="role")[0]
        action = good["action"]
        malformed = (
            None, [], {}, "not-a-rule",
            {key: value for key, value in good.items() if key != "action"},
            {**good, "at_least": 0}, {**good, "at_least": True},
            {**good, "at_least": "1"}, {**good, "at_least": (1 << 30) + 1},
            {**good, "action": None}, {**good, "action": []}, {**good, "action": {}},
            {**good, "action": {**action, "kind": "other"}},
            {**good, "action": {**action, "scope": "none"}},
            {**good, "action": {**action, "scope": "other"}},
            {**good, "action": {**action, "seconds": 0}},
            {**good, "action": {**action, "seconds": 86401}},
            {**good, "action": {**action, "seconds": True}},
            {**good, "action": {**action, "end_role": None}},
            {**good, "action": {**action, "end_role": "../escape"}},
            {**good, "action": {**action, "end_role": "Reviewer"}},
            {**good, "action": {key: value for key, value in action.items()
                                if key != "scope"}},
            {**good, "action": {key: value for key, value in action.items()
                                if key != "seconds"}},
        )
        for rule in malformed:
            with self.subTest(rule=rule):
                self.assertIsNone(apply_failure_reaction(
                    self.project, "worker", ProtocolError("boom"), (rule,),
                    facts={FAILURE_COUNT_FACT: 1}))
        self.assertEqual(read_pauses(self.project), [])
