"""Focused tests for the bounded, kernel-neutral fact-to-action selector."""
import copy
import json
import unittest
from collections.abc import Mapping, Sequence
from pathlib import Path

import support  # noqa: F401 -- puts src on sys.path for the standalone unittest run

from mizu.reaction_rules import (
    MAX_ACTION_BYTES, MAX_ACTIONS, MAX_AT_LEAST, MAX_FACT_NAME_CHARS,
    MAX_FACT_VALUE, MAX_FACTS, MAX_RULES, MAX_RULE_NAME_CHARS, MAX_TOTAL_BYTES,
    select,
)

ROOT = Path(__file__).resolve().parents[1]
MODULE = ROOT / "src" / "mizu" / "reaction_rules.py"


_MISSING = object()


def declared(name, fact, at_least, action=_MISSING):
    return {"name": name, "fact": fact, "at_least": at_least,
            "action": {"tag": name} if action is _MISSING else action}


def encoded(action):
    return json.dumps(action, ensure_ascii=False, sort_keys=True,
                      separators=(",", ":"), allow_nan=False).encode("utf-8")


class ReactionRulesTests(unittest.TestCase):
    def test_threshold_is_inclusive_and_below_is_excluded(self):
        facts = {"a": 2, "b": 1}
        rules = [declared("at", "a", 2), declared("above", "a", 3),
                 declared("equal", "b", 1), declared("under", "b", 2)]
        self.assertEqual(select(facts, rules), [{"tag": "at"}, {"tag": "equal"}])

    def test_actions_follow_declared_order_not_fact_order(self):
        facts = {"c": 1, "b": 1, "a": 1}
        rules = [declared("first", "a", 1), declared("second", "b", 1),
                 declared("third", "c", 1)]
        self.assertEqual(select(facts, rules),
                         [{"tag": "first"}, {"tag": "second"}, {"tag": "third"}])

    def test_duplicate_names_keep_first_matching_action(self):
        rules = [declared("dup", "a", 1, {"tag": "first"}),
                 declared("dup", "a", 1, {"tag": "second"}),
                 declared("other", "a", 1, {"tag": "other"})]
        self.assertEqual(select({"a": 1}, rules),
                         [{"tag": "first"}, {"tag": "other"}])

    def test_non_matching_declaration_does_not_reserve_a_name(self):
        rules = [declared("dup", "a", 9, {"tag": "skipped"}),
                 declared("dup", "a", 1, {"tag": "selected"})]
        self.assertEqual(select({"a": 1}, rules), [{"tag": "selected"}])

    def test_absent_fact_defaults_to_zero(self):
        rules = [declared("zero", "absent", 0), declared("positive", "absent", 1)]
        self.assertEqual(select({}, rules), [{"tag": "zero"}])

    def test_malformed_rules_are_skipped(self):
        valid = declared("valid", "a", 1)
        broken = [None, 7, "text", []]
        broken.extend({key: value for key, value in valid.items() if key != name}
                      for name in ("name", "fact", "at_least", "action"))
        broken.extend([
            declared(7, "a", 1), declared("n", b"a", 1), declared("n", "a", "1"),
            declared("n", "a", True), declared("n", "a", -1),
            declared("n", "a", MAX_AT_LEAST + 1),
            declared("x" * (MAX_RULE_NAME_CHARS + 1), "a", 1),
            declared("n", "x" * (MAX_FACT_NAME_CHARS + 1), 1),
            declared("n", "a", 1, []), declared("n", "a", 1, None),
            declared("n", "a", 1, "text"),
            declared("n", "a", 1, {"bad": float("nan")}),
            declared("n", "a", 1, {"bad": float("inf")}),
            declared("n", "a", 1, {"k": "x" * MAX_ACTION_BYTES}),
            dict(valid, extra=True),
        ])
        cyclic = {}
        cyclic["self"] = cyclic
        broken.append(declared("n", "a", 1, cyclic))
        self.assertEqual(select({"a": 1}, broken + [valid]), [{"tag": "valid"}])

    def test_malformed_or_oversized_facts_are_absent(self):
        names = ["negative", "oversized", "text", "float", "boolean", "empty_name",
                 "long_name", "object_value"]
        facts = {
            "negative": -1, "oversized": MAX_FACT_VALUE + 1, "text": "2",
            "float": 2.0, "boolean": True, "": 1,
            "x" * (MAX_FACT_NAME_CHARS + 1): 1, "object_value": object(),
            7: 1, "zero": 0, "good": MAX_FACT_VALUE,
        }
        rules = ([declared(name, name, 1) for name in names]
                 + [declared("seven", 7, 0), declared("zero", "zero", 0),
                    declared("good", "good", MAX_FACT_VALUE)])
        self.assertEqual(select(facts, rules),
                         [{"tag": "zero"}, {"tag": "good"}])

    def test_fact_count_bound_is_refused(self):
        facts = {f"f{i}": 1 for i in range(MAX_FACTS + 1)}
        self.assertEqual(select(facts, [declared("n", "f0", 1)]), [])

    def test_rule_count_bound_is_refused(self):
        rules = [declared(f"n{i}", "a", 1) for i in range(MAX_RULES + 1)]
        self.assertEqual(select({"a": 1}, rules), [])

    def test_action_count_bound_keeps_earliest_actions(self):
        rules = [declared(f"n{i}", "a", 1) for i in range(MAX_ACTIONS + 1)]
        result = select({"a": 1}, rules)
        self.assertEqual(result, [{"tag": f"n{i}"} for i in range(MAX_ACTIONS)])

    def test_action_byte_bound_uses_canonical_serialization(self):
        padding = "x" * (MAX_ACTION_BYTES - len(encoded({"k": ""})))
        at_bound = {"k": padding}
        self.assertEqual(len(encoded(at_bound)), MAX_ACTION_BYTES)
        rules = [
            declared("over", "a", 1, {"k": padding + "x"}),
            declared("exact", "a", 1, at_bound),
            declared("nan", "a", 1, {"k": float("nan")}),
        ]
        self.assertEqual(select({"a": 1}, rules), [at_bound])

    def test_total_byte_bound_truncates(self):
        size = 8000
        padding = "x" * (size - len(encoded({"k": ""})))
        action = {"k": padding}
        rules = [declared(f"n{i}", "a", 1, action) for i in range(9)]
        result = select({"a": 1}, rules)
        self.assertEqual(len(result), MAX_TOTAL_BYTES // size)
        self.assertEqual(result, [action] * (MAX_TOTAL_BYTES // size))

    def test_hostile_containers_never_raise(self):
        class BrokenMapping(Mapping):
            def __getitem__(self, key):
                raise RuntimeError("unreadable")

            def __iter__(self):
                raise RuntimeError("unreadable")

            def __len__(self):
                return 1

        class BrokenSequence(Sequence):
            def __getitem__(self, index):
                raise RuntimeError("unreadable")

            def __len__(self):
                return 1

        for facts, rules in (
            (None, None), (None, []), ({}, None), ([], []), ("text", "text"),
            (7, 7), ({}, {}), ({}, "text"), (BrokenMapping(), []),
            ({}, BrokenSequence()), ({"a": object()}, [declared("n", "a", 1)]),
            ({"a": 1}, [declared(object(), "a", 1)]),
        ):
            with self.subTest(facts=type(facts).__name__, rules=type(rules).__name__):
                self.assertEqual(select(facts, rules), [])

    def test_inputs_are_unchanged_and_returned_actions_are_copies(self):
        facts = {"a": 1}
        action = {"outer": {"inner": [1]}}
        rule = declared("n", "a", 1, action)
        before = (copy.deepcopy(facts), copy.deepcopy(rule))
        selected = select(facts, [rule])
        self.assertEqual(selected, [action])
        self.assertIsNot(selected[0], action)
        self.assertIsNot(selected[0]["outer"], action["outer"])
        selected[0]["outer"]["inner"].append(2)
        self.assertEqual((facts, rule), before)
        self.assertEqual(action, {"outer": {"inner": [1]}})

    def test_source_uses_only_generic_names(self):
        source = MODULE.read_text(encoding="utf-8").lower()
        for literal in ("failure", "success", "missing_finish", "pause", "rotate",
                        "role", "worker", "reviewer", "publisher", "workflow",
                        "project", "branch", "kernel"):
            with self.subTest(literal=literal):
                self.assertNotIn(literal, source)


if __name__ == "__main__":
    unittest.main()
