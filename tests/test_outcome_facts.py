"""Focused tests for recorded outcome counts exposed as bounded named facts.

The producer only names and bounds counts; a kernel-neutral selector reads
declared rules. These tests keep that seam honest without putting a policy in
either side.
"""
import copy
import unittest

import support  # noqa: F401 -- puts src on sys.path for the standalone unittest run

from mizu import reaction_rules
from mizu.run_health import (
    FAILURE_COUNT_FACT, MAX_OBSERVED_COUNT, MISSING_FINISH_COUNT_FACT,
    outcome_facts,
)


class OutcomeFactsTests(unittest.TestCase):

    def test_valid_counts_are_returned_exactly(self):
        health = {FAILURE_COUNT_FACT: 3, MISSING_FINISH_COUNT_FACT: 2,
                  "last_run": "run-1"}
        self.assertEqual(outcome_facts(health),
                         {FAILURE_COUNT_FACT: 3, MISSING_FINISH_COUNT_FACT: 2})

    def test_zero_and_ceiling_are_included(self):
        self.assertEqual(outcome_facts({FAILURE_COUNT_FACT: 0,
                                        MISSING_FINISH_COUNT_FACT: MAX_OBSERVED_COUNT}),
                         {FAILURE_COUNT_FACT: 0,
                          MISSING_FINISH_COUNT_FACT: MAX_OBSERVED_COUNT})

    def test_fact_names_fit_the_selector(self):
        self.assertLessEqual(len(FAILURE_COUNT_FACT),
                             reaction_rules.MAX_FACT_NAME_CHARS)
        self.assertLessEqual(len(MISSING_FINISH_COUNT_FACT),
                             reaction_rules.MAX_FACT_NAME_CHARS)

    def test_wrong_type_health_yields_empty_dict(self):
        for health in (None, [], (), "text", 7, True, object()):
            with self.subTest(health=type(health).__name__):
                self.assertEqual(outcome_facts(health), {})

    def test_boolean_values_are_rejected(self):
        self.assertEqual(outcome_facts({FAILURE_COUNT_FACT: True,
                                        MISSING_FINISH_COUNT_FACT: False}), {})
        self.assertEqual(outcome_facts({MISSING_FINISH_COUNT_FACT: True}), {})

    def test_malformed_negative_and_oversized_values_are_omitted(self):
        malformed = (-1, MAX_OBSERVED_COUNT + 1, 1.0, "2", None, object(), (1,))
        for value in malformed:
            with self.subTest(value=type(value).__name__):
                self.assertEqual(
                    outcome_facts({FAILURE_COUNT_FACT: value,
                                   MISSING_FINISH_COUNT_FACT: 2}),
                    {MISSING_FINISH_COUNT_FACT: 2})
                self.assertEqual(
                    outcome_facts({FAILURE_COUNT_FACT: 2,
                                   MISSING_FINISH_COUNT_FACT: value}),
                    {FAILURE_COUNT_FACT: 2})

    def test_absent_keys_are_omitted(self):
        self.assertEqual(outcome_facts({}), {})
        self.assertEqual(outcome_facts({FAILURE_COUNT_FACT: 1}),
                         {FAILURE_COUNT_FACT: 1})

    def test_input_is_not_mutated(self):
        health = {FAILURE_COUNT_FACT: 3, MISSING_FINISH_COUNT_FACT: 2}
        before = copy.deepcopy(health)
        facts = outcome_facts(health)
        facts[FAILURE_COUNT_FACT] = 99
        self.assertEqual(health, before)
        self.assertEqual(facts, {FAILURE_COUNT_FACT: 99,
                                 MISSING_FINISH_COUNT_FACT: 2})

    def test_result_is_a_plain_dict_of_str_to_int(self):
        facts = outcome_facts({FAILURE_COUNT_FACT: 3,
                               MISSING_FINISH_COUNT_FACT: 2})
        self.assertIs(type(facts), dict)
        for name, value in facts.items():
            self.assertIs(type(name), str)
            self.assertIs(type(value), int)

    def test_hostile_mapping_never_raises(self):
        class Unreadable(dict):
            def get(self, key, default=None):
                raise RuntimeError("unreadable")

        class PartlyUnreadable(dict):
            def get(self, key, default=None):
                if key == MISSING_FINISH_COUNT_FACT:
                    raise RuntimeError("unreadable")
                return super().get(key, default)

        self.assertEqual(outcome_facts(Unreadable()), {})
        self.assertEqual(outcome_facts(PartlyUnreadable(
            {FAILURE_COUNT_FACT: 4, MISSING_FINISH_COUNT_FACT: 5})),
            {FAILURE_COUNT_FACT: 4})

    def test_declared_rule_selects_through_the_seam(self):
        rule = {"name": "probe", "fact": FAILURE_COUNT_FACT, "at_least": 3,
                "action": {"kind": "probe"}}
        self.assertEqual(
            reaction_rules.select(outcome_facts({FAILURE_COUNT_FACT: 3}), [rule]),
            [{"kind": "probe"}])
        for health in ({FAILURE_COUNT_FACT: 2},
                       {FAILURE_COUNT_FACT: "3"}, {}):
            with self.subTest(health=health):
                self.assertEqual(reaction_rules.select(outcome_facts(health),
                                                       [rule]), [])

    def test_second_fact_reaches_the_selector_too(self):
        rule = {"name": "rotate", "fact": MISSING_FINISH_COUNT_FACT,
                "at_least": 2, "action": {"kind": "probe"}}
        self.assertEqual(
            reaction_rules.select(
                outcome_facts({MISSING_FINISH_COUNT_FACT: 2}), [rule]),
            [{"kind": "probe"}])
        self.assertEqual(
            reaction_rules.select(
                outcome_facts({MISSING_FINISH_COUNT_FACT: 1}), [rule]), [])


if __name__ == "__main__":
    unittest.main()
