"""Daemon VCS polling is opt-in, per-project, and time-bounded. Offline only."""
import dataclasses
import unittest

from support import Fixture, with_vcs_wait_driver
from mizu_development import vcs
from mizu.config import load
from mizu.errors import Busy, ConfigError
from mizu.fs import lock
from mizu_development.ci_polling import (MAX_CI_BRANCHES, ci_poll_max_branches,
                                         poll_ci)
from mizu_development.ci_waits import (MAX_CI_WAIT_TARGETS,
                                       ci_wait_max_targets)
from mizu_development.vcs_poll_policy import (capped_vcs_settings, vcs_poll_enabled,
                                  vcs_poll_interval, vcs_poll_proposals_enabled)


def replace_vcs_settings(text, updates):
    """Edit settings only within the top-level [vcs] TOML table."""
    start = text.index("[vcs]") + len("[vcs]")
    end = text.find("\n[", start)
    if end < 0:
        end = len(text)
    section = text[start:end]
    lines = section.splitlines(keepends=True)
    for name, value in updates.items():
        prefix = f"{name} = "
        for index, line in enumerate(lines):
            if line.startswith(prefix):
                newline = "\n" if line.endswith("\n") else ""
                lines[index] = f"{prefix}{value}{newline}"
                break
        else:
            raise AssertionError(f"missing [vcs] setting: {name}")
    return text[:start] + "".join(lines) + text[end:]


class PollBoundsTests(Fixture):
    def test_disabled_by_default(self):
        self.assertFalse(vcs_poll_enabled(self.config))
        self.assertEqual(self.config.vcs["observation_queue"], "")
        self.assertEqual(self.config.vcs["approval_queue"], "")
        self.assertFalse(vcs_poll_proposals_enabled(self.config))
        self.assertEqual(vcs_poll_interval(self.config), 300.0)

    def test_opt_in_requires_command_and_flag(self):
        cfg = with_vcs_wait_driver(self.config, updates={
            "command": ["true"], "poll_enabled": True, "poll_interval_seconds": 60})
        self.assertTrue(vcs_poll_enabled(cfg))
        self.assertEqual(vcs_poll_interval(cfg), 60.0)
        # Proposal polling is the queue-backed half of VCS polling: an
        # adapter alone does not enable it without an observation queue.
        self.assertFalse(vcs_poll_proposals_enabled(cfg))
        observing = dataclasses.replace(cfg, vcs={**cfg.vcs,
            "observation_queue": "proposals"})
        # A queue alone does not opt into proposal polling.
        self.assertFalse(vcs_poll_proposals_enabled(observing))
        opted = dataclasses.replace(observing, vcs={**observing.vcs,
            "poll_proposals_enabled": True})
        self.assertTrue(vcs_poll_proposals_enabled(opted))
        off = dataclasses.replace(self.config, vcs={**self.config.vcs,
            "command": ["true"], "poll_enabled": False})
        self.assertFalse(vcs_poll_enabled(off))

    def test_proposal_flag_is_a_validated_default_false_boolean(self):
        original = replace_vcs_settings(self.file.read_text(), {
            "command": '["test-adapter"]', "poll_enabled": "true",
            "wait_driver": '"vcs_wait"', "observation_queue": '"notices"'})
        original += '\n[drivers.vcs_wait]\ncommand = ["test-adapter"]\ntimeout_seconds = 15\n'
        self.assertIs(self.config.vcs["poll_proposals_enabled"], False)
        for value, expected in (("true", True), ("false", False)):
            with self.subTest(value=value):
                self.file.write_text(replace_vcs_settings(
                    original, {"poll_proposals_enabled": value}))
                config = load(self.file)
                self.assertIs(config.vcs["poll_proposals_enabled"], expected)
        for value in ('"true"', "1", "yes"):
            with self.subTest(malformed=value):
                self.file.write_text(replace_vcs_settings(
                    original, {"poll_proposals_enabled": value}))
                with self.assertRaises(ConfigError):
                    load(self.file)

    def test_per_call_timeout_capped(self):
        out = capped_vcs_settings({"timeout_seconds": 1000}, 15)
        self.assertEqual(out["timeout_seconds"], 15)
        kept = capped_vcs_settings({"timeout_seconds": 5}, 15)
        self.assertEqual(kept["timeout_seconds"], 5)

    def test_branch_fanout_bounded(self):
        import dataclasses
        self.assertEqual(MAX_CI_BRANCHES, 4)
        self.assertEqual(ci_poll_max_branches(object()), 4)
        cfg = dataclasses.replace(self.config, vcs={**self.config.vcs,
            "command": ["true"], "poll_enabled": True})
        event = poll_ci(cfg, self.project, {}, now=0.0, interval=15.0,
                        branches=["a", "b", "c", "d", "e"])
        self.assertEqual(event["event"], "ci_poll")
        self.assertFalse(event["ok"])
        self.assertIn("Too many", event["error"])

    def test_ci_wait_target_budget_defaults_validation_and_independence(self):
        self.assertEqual(MAX_CI_WAIT_TARGETS, 16)
        self.assertEqual(self.config.vcs["poll_max_ci_wait_targets"], 16)
        self.assertEqual(ci_wait_max_targets(self.config), 16)
        original = self.file.read_text()
        for value in ('1', '16', '64', '0', '-1', '65', 'true', '1.5', '"2"'):
            with self.subTest(value=value):
                self.file.write_text(original.replace('poll_max_ci_wait_targets = 16', f'poll_max_ci_wait_targets = {value}'))
                if value in ('1', '16', '64'):
                    config = load(self.file)
                    self.assertEqual(ci_wait_max_targets(config), int(value))
                    self.assertEqual(config.vcs["poll_max_branches"], 4)
                else:
                    with self.assertRaisesRegex(ConfigError, 'vcs.poll_max_ci_wait_targets'):
                        load(self.file)
        for value in (None, 0, -1, 'bad'):
            config = dataclasses.replace(self.config, vcs={"poll_max_ci_wait_targets": value})
            self.assertEqual(ci_wait_max_targets(config), 16)
        self.assertEqual(ci_wait_max_targets(object()), 16)

    def test_poll_bounds_follow_operator_config(self):
        self.assertEqual(self.config.vcs["poll_max_branches"], 4)
        self.assertEqual(self.config.vcs["poll_fetch_timeout_seconds"], 30)
        self.assertEqual(self.config.vcs["poll_status_timeout_seconds"], 15)
        cfg = dataclasses.replace(self.config, vcs={**self.config.vcs,
            "command": ["true"], "poll_enabled": True, "poll_max_branches": 2})
        self.assertEqual(ci_poll_max_branches(cfg), 2)
        def reader(settings, op, params):
            return {"checks": [], "trust": "external-untrusted"}
        ok = poll_ci(cfg, self.project, {}, now=0.0, interval=15.0,
                     branches=["a", "b"], reader=reader)
        self.assertTrue(ok["ok"])
        refused = poll_ci(cfg, self.project, {}, now=100.0, interval=15.0,
                          branches=["a", "b", "c"], reader=reader)
        self.assertFalse(refused["ok"])
        self.assertIn("Too many", refused["error"])

    def test_per_project_lock_is_single_flight(self):
        path = self.project.root / "locks" / "vcs-poll.lock"
        with lock(path, blocking=False):
            with self.assertRaises(Busy):
                with lock(path, blocking=False):
                    pass


if __name__ == "__main__":
    raise SystemExit(unittest.main())
