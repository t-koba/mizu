"""Missing-finish session rotation is decided by the kernel-neutral evaluator.

The caller declares one opaque rule from the validated config threshold, lets
``reaction_rules.select`` match the observed missing-finish fact against it and
interprets the selected action only at this boundary. No kernel source compares
a streak with a threshold to rotate a session.
"""
import dataclasses
import inspect
import re
from pathlib import Path
from unittest import mock

import support  # noqa: F401 -- puts src on sys.path for the standalone unittest run

from mizu import reaction_rules, snapshot, unit_prompts
from mizu.engine_config import effective, save_session, session_generation, session_record
from mizu.fs import write_json
from mizu.run_health import MISSING_FINISH_COUNT_FACT, outcome_facts
from mizu.snapshot import missing_finish_streak
from mizu.unit_prompts import _missing_finish_rotation_rule, session_prompt


MIZU = Path(__file__).resolve().parents[1] / "src" / "mizu"
HEALTH = Path("health") / "worker.json"

# A direct streak-vs-threshold comparison in any kernel module would defeat
# the seam this policy test protects.
COMPARISON = re.compile(
    r"(?:streak|consecutive_missing_finish)\s*>=\s*(?:threshold|after|\w+)")


def seed_open_work(project):
    """Create ready work so the rotation's admission-independent guard passes."""
    return project.work_items.create(
        idempotency_key="rotation-policy", title="Rotate the session",
        actor="worker")["record"]["work_item"]["id"]


def save_worker_session(fixture):
    """Persist a resumable session for the fixture's worker role."""
    ctx = fixture.context("worker")
    settings = effective(fixture.config, ctx.role, ctx.role.profile)
    path, _ = session_record(ctx, ctx.role.profile, settings)
    save_session(path, "test-session", {"tokens": 0})
    return path


class MissingFinishRotationPolicyTests(support.Fixture):

    def configured(self, **limits):
        return dataclasses.replace(
            self.config,
            limits=dataclasses.replace(self.config.limits, **limits))

    def prompt(self, *, config=None, health=None, ready=True):
        """Run session_prompt over a saved session with one optional health fact."""
        if config is not None:
            self.config = config
            self.project.config = config
        if ready:
            seed_open_work(self.project)
        path = save_worker_session(self)
        if health is not None:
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

    def test_rule_declares_fact_threshold_and_action(self):
        config = self.configured(missing_finish_recovery_after=3)
        self.assertEqual(_missing_finish_rotation_rule(config),
                         {"name": "missing_finish_rotation",
                          "fact": MISSING_FINISH_COUNT_FACT, "at_least": 3,
                          "action": {"kind": "rotate"}})
        ceiling = _missing_finish_rotation_rule(
            self.configured(missing_finish_recovery_after=reaction_rules.MAX_AT_LEAST))
        self.assertEqual(ceiling["at_least"], reaction_rules.MAX_AT_LEAST)

    def test_evaluator_receives_declared_rule_and_outcome_facts(self):
        config = self.configured(missing_finish_recovery_after=2)
        health = {MISSING_FINISH_COUNT_FACT: 2}
        with mock.patch.object(reaction_rules, "select",
                               wraps=reaction_rules.select) as select:
            _, result = self.prompt(config=config, health=health)
        select.assert_called_once_with(
            outcome_facts(health), [_missing_finish_rotation_rule(config)])
        self.assertIsNotNone(result[3])

    def test_at_threshold_rotates_and_below_does_not_with_preserved_reason(self):
        config = self.configured(missing_finish_recovery_after=2)
        _, below = self.prompt(config=config,
                               health={MISSING_FINISH_COUNT_FACT: 1})
        self.assertIsNone(below[3])
        path, due = self.prompt(config=config,
                                health={MISSING_FINISH_COUNT_FACT: 2})
        self.assertIsNotNone(due[3])
        self.assertTrue(due[3]["rotated"])
        self.assertEqual(due[3]["reason"], "missing-finish units 2 >=2")
        self.assertFalse(path.exists())
        self.assertEqual(session_generation(path.parent), 1)

    def test_custom_threshold_keeps_the_reason_string_exact(self):
        config = self.configured(missing_finish_recovery_after=3)
        _, below = self.prompt(config=config,
                               health={MISSING_FINISH_COUNT_FACT: 2})
        self.assertIsNone(below[3])
        _, due = self.prompt(config=config,
                             health={MISSING_FINISH_COUNT_FACT: 3})
        self.assertEqual(due[3]["reason"], "missing-finish units 3 >=3")

    def test_malformed_threshold_has_no_rule_and_never_rotates(self):
        for value in (0, -1, True, False, "2", 1.5, None, 1 << 63, [], {}, object()):
            with self.subTest(value=repr(value)):
                self.assertIsNone(_missing_finish_rotation_rule(
                    self.configured(missing_finish_recovery_after=value)))
        for config in (None, [], object()):
            with self.subTest(config=type(config).__name__):
                self.assertIsNone(_missing_finish_rotation_rule(config))

        class Hostile:
            @property
            def limits(self):
                raise RuntimeError("unreadable")

        self.assertIsNone(_missing_finish_rotation_rule(Hostile()))
        for value in (0, -1, True, "2", 1 << 63):
            with self.subTest(rotation=value):
                config = self.configured(missing_finish_recovery_after=value)
                _, result = self.prompt(
                    config=config, health={MISSING_FINISH_COUNT_FACT: 1})
                self.assertIsNone(result[3])

    def test_malformed_or_foreign_selected_action_fails_closed(self):
        config = self.configured(missing_finish_recovery_after=1)
        health = {MISSING_FINISH_COUNT_FACT: 1}
        for action in (None, [], {}, "rotate", {"kind": "pause"},
                       {"kind": None}, {"kind": 1}, {"action": "rotate"}):
            with self.subTest(action=action), mock.patch.object(
                    reaction_rules, "select", return_value=[action]):
                _, result = self.prompt(config=config, health=health)
                self.assertIsNone(result[3])

    def test_still_requires_ready_work(self):
        config = self.configured(missing_finish_recovery_after=1)
        _, result = self.prompt(config=config, ready=False,
                                health={MISSING_FINISH_COUNT_FACT: 2})
        self.assertIsNone(result[3])
        self.assertEqual(
            missing_finish_streak({MISSING_FINISH_COUNT_FACT: 2}), 2)


if __name__ == "__main__":
    import unittest
    unittest.main()
