"""Session rotation uses declared policy, observed facts and a ready-work guard."""
import inspect
import re
from pathlib import Path
from unittest import mock

import support  # noqa: F401 -- puts src on sys.path for the standalone unittest run

from mizu import reaction_rules, snapshot, unit_prompts
from mizu.config import load
from mizu.engine_config import effective, save_session, session_generation, session_record
from mizu.errors import ConfigError
from mizu.fs import write_json
from mizu.run_health import (FAILURE_COUNT_FACT, FINISH_ONLY_COUNT_FACT,
                             MISSING_FINISH_COUNT_FACT, outcome_facts)
from mizu.unit_prompts import session_prompt


MIZU = Path(__file__).resolve().parents[1] / "src" / "mizu"
HEALTH = Path("health") / "worker.json"

# A direct streak-vs-threshold comparison in any kernel module would defeat
# the seam this policy test protects.
COMPARISON = re.compile(
    r"(?:streak|consecutive_missing_finish)\s*>=\s*(?:threshold|after|\w+)")


def save_worker_session(fixture):
    """Persist a resumable session for the fixture's worker role."""
    ctx = fixture.context("worker")
    settings = effective(fixture.config, ctx.role, ctx.role.profile)
    path, _ = session_record(ctx, ctx.role.profile, settings)
    save_session(path, "test-session", {"tokens": 0})
    return path


class MissingFinishRotationPolicyTests(support.Fixture):

    def setUp(self):
        super().setUp()
        self.raw = self.file.read_text()
        self.without_rules, count = re.subn(
            r"(?ms)^reaction_rules = \[\n.*?^\]\n", "", self.raw)
        self.assertEqual(count, 1)

    def configured(self, expression=None):
        self.file.write_text(self.without_rules if expression is None else
                             f"reaction_rules = {expression}\n{self.without_rules}")
        return load(self.file)

    def declaration(self, threshold="2", *, name="custom", fact=MISSING_FINISH_COUNT_FACT,
                    action='{ kind = "rotate" }'):
        return (f'{{ name = "{name}", fact = "{fact}", '
                f'at_least = {threshold}, action = {action} }}')

    def prompt(self, *, config=None, health, ready=True):
        """Run session_prompt over a saved session with one optional health fact."""
        if config is not None:
            self.config = config
            self.project.config = config
        if ready:
            self.project.work_items.create(
                idempotency_key="rotation-policy", title="Rotate the session", actor="worker")
        path = save_worker_session(self)
        write_json(self.project.root / HEALTH, health)
        ctx = self.context("worker")
        return path, session_prompt(ctx, ctx.role, ctx.run_dir)

    def test_no_direct_streak_threshold_comparison_in_kernel(self):
        for module in (snapshot, unit_prompts):
            source = inspect.getsource(module)
            with self.subTest(module=module.__name__):
                self.assertIsNone(re.search(r"\bstreak\s*>=", source))
                self.assertIsNone(re.search(r"consecutive_missing_finish\s*>=", source))
        self.assertFalse(hasattr(snapshot, "missing_finish_recovery_due"))
        source = inspect.getsource(unit_prompts)
        self.assertIn("reaction_rules.select", source)
        self.assertIn("outcome_facts", source)
        for path in sorted(MIZU.glob("*.py")):
            with self.subTest(source=path.name):
                self.assertIsNone(COMPARISON.search(path.read_text()))

    def test_default_uses_declared_rule_and_outcome_facts(self):
        config = self.configured()
        rule = {"name": "missing_finish_rotation", "fact": MISSING_FINISH_COUNT_FACT,
                "at_least": 2, "action": {"kind": "rotate"}}
        finish_only = {"name": "finish_only_rotation", "fact": FINISH_ONLY_COUNT_FACT,
                       "at_least": 2, "action": {"kind": "rotate"}}
        self.assertEqual(config.reaction_rules, (rule, finish_only))
        self.assertEqual(self.config.reaction_rules, config.reaction_rules)
        _, below = self.prompt(config=config, health={MISSING_FINISH_COUNT_FACT: 1})
        self.assertIsNone(below[3])
        health = {MISSING_FINISH_COUNT_FACT: 2}
        with mock.patch.object(reaction_rules, "select", wraps=reaction_rules.select) as select:
            path, due = self.prompt(config=config, health=health)
        select.assert_called_once_with(outcome_facts(health), (rule,))
        self.assertTrue(due[3]["rotated"])
        self.assertEqual(due[3]["reason"], "missing-finish units 2 >=2")
        self.assertFalse(path.exists())
        self.assertEqual(session_generation(path.parent), 1)

    def test_finish_only_fact_rotates_the_session(self):
        config = self.configured()
        _, below = self.prompt(config=config, health={FINISH_ONLY_COUNT_FACT: 1})
        self.assertIsNone(below[3])
        path, due = self.prompt(config=config, health={FINISH_ONLY_COUNT_FACT: 2})
        self.assertTrue(due[3]["rotated"])
        self.assertEqual(due[3]["reason"], "finish-only units 2 >=2")
        self.assertFalse(path.exists())
        self.assertEqual(session_generation(path.parent), 1)

    def test_custom_threshold_keeps_reason_from_first_matching_rotation_rule(self):
        config = self.configured(f"[{self.declaration('3')}]")
        _, below = self.prompt(config=config, health={MISSING_FINISH_COUNT_FACT: 2})
        self.assertIsNone(below[3])

        rules = ", ".join((self.declaration("5", name="unrelated", fact=FAILURE_COUNT_FACT),
                           self.declaration("1", name="foreign", action='{ kind = "pause", scope = "role", seconds = 60 }'),
                           self.declaration("4", name="not_due"), self.declaration("3"),
                           self.declaration("2", name="also_due")))
        config = self.configured(f"[{rules}]")
        health = {FAILURE_COUNT_FACT: 4, MISSING_FINISH_COUNT_FACT: 3}
        _, due = self.prompt(config=config, health=health)
        self.assertEqual(due[3]["reason"], "missing-finish units 3 >=3")

    def test_empty_array_disables_rotation(self):
        config = self.configured("[]")
        self.assertEqual(config.reaction_rules, ())
        path, result = self.prompt(config=config, health={MISSING_FINISH_COUNT_FACT: 10})
        self.assertIsNone(result[3])
        self.assertTrue(path.exists())
        self.assertEqual(session_generation(path.parent), 0)

    def test_malformed_or_oversized_config_is_rejected(self):
        good = self.declaration()
        long_fact = "f" * (reaction_rules.MAX_FACT_NAME_CHARS + 1)
        large_action = '{ payload = "' + 'x' * reaction_rules.MAX_ACTION_BYTES + '" }'
        invalid = (
            "true", "[42]", '[{ name = "incomplete" }]', f"[{good}, {good}]",
            *[f"[{self.declaration(value)}]" for value in
              ("-1", "true", '"2"', "2.0", str(reaction_rules.MAX_AT_LEAST + 1))],
            f"[{self.declaration(name='')}]",
            f"[{self.declaration(fact=long_fact)}]",
            f"[{self.declaration(action='[]')}]",
            f"[{self.declaration(action=large_action)}]",
            "[" + ",".join([good] * (reaction_rules.MAX_RULES + 1)) + "]",
        )
        for index, expression in enumerate(invalid):
            with self.subTest(index=index), self.assertRaisesRegex(ConfigError, "reaction_rules"):
                self.configured(expression)
        for boundary in (0, reaction_rules.MAX_AT_LEAST):
            with self.subTest(boundary=boundary):
                config = self.configured(f"[{self.declaration(str(boundary))}]")
                self.assertEqual(config.reaction_rules[0]["at_least"], boundary)

    def test_obsolete_scalar_is_not_accepted(self):
        self.file.write_text(self.raw.replace(
            "\n[limits]\n", "\n[limits]\nmissing_finish_recovery_after = 2\n"))
        with self.assertRaisesRegex(ConfigError, "missing_finish_recovery_after"):
            load(self.file)

    def test_still_requires_ready_work(self):
        config = self.configured()
        path, result = self.prompt(
            config=config, health={MISSING_FINISH_COUNT_FACT: 2}, ready=False)
        self.assertIsNone(result[3])
        self.assertTrue(path.exists())
        self.assertEqual(session_generation(path.parent), 0)

    def test_malformed_or_foreign_selected_action_fails_closed(self):
        health = {MISSING_FINISH_COUNT_FACT: 2}
        for action in (None, [], {}, "rotate", {"kind": "pause"},
                       {"kind": None}, {"kind": 1}, {"action": "rotate"}):
            with self.subTest(action=action), mock.patch.object(
                    reaction_rules, "select", return_value=[action]):
                _, result = self.prompt(health=health)
                self.assertIsNone(result[3])


if __name__ == "__main__":
    import unittest
    unittest.main()
