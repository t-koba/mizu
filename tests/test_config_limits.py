"""Limits validation and settings-table coverage, not a code-only bounds inventory."""
import dataclasses
import json
import threading
import types
from pathlib import Path
import re
import unittest

from support import Fixture, completion_table
from mizu.config import (DEFAULT_PROBE_EXECUTABLE_BYTES, DEFAULT_PROGRESS_OUTCOMES,
                         MAX_QUEUE_OBSERVATIONS,
                         MAX_PROJECT_GOAL_BYTES, MAX_CHECK_INPUT_BOUND, TOML_INTEGER_MAX,
                         MAX_STORAGE_RUN_ENTRIES,
                         Limits, ROOT_KEYS, _LIMIT_RANGES, load, outcome_effects,
                         role_progress_outcomes)
from mizu.errors import ConfigError, Denied
from mizu.project import Project
from mizu import fs, platform


class CheckInputBoundConfigTests(Fixture):
    def test_shared_absolute_ceiling_and_refusal_above_it(self):
        base = self.file.read_text()
        for key, field in (('check_input_files', 'check_input_files'),
                           ('check_input_bytes', 'check_input_bytes')):
            with self.subTest(key=key):
                pattern = re.compile(rf'(?m)^{key} = .*?$')
                at_limit, count = pattern.subn(f'{key} = {MAX_CHECK_INPUT_BOUND}', base)
                self.assertEqual(count, 1)
                self.file.write_text(at_limit)
                self.assertEqual(getattr(load(self.file).sandbox, field),
                                 MAX_CHECK_INPUT_BOUND)
                self.file.write_text(pattern.sub(f'{key} = {MAX_CHECK_INPUT_BOUND + 1}', base))
                with self.assertRaises(ConfigError):
                    load(self.file)



class PriorRoleReportPreviewConfigTests(Fixture):
    def test_default_range_and_refusals(self):
        key = 'prior_role_report_preview_bytes'
        base = re.sub(rf'(?m)^{key} = .*\n', '', self.file.read_text())
        self.file.write_text(base)
        self.assertEqual(getattr(load(self.file).limits, key), 4000)
        self.assertEqual(getattr(Limits(), key), 4000)
        self.assertEqual(_LIMIT_RANGES[key], (0, 128000))
        for value in ('0', '1', '4000', '5000', '128000', '-1', '128001',
                      'true', '1.5', '"4000"', '[]', '{}'):
            with self.subTest(value=value):
                self.file.write_text(base.replace(
                    '\n[limits]\n', f'\n[limits]\n{key} = {value}\n'))
                if value in ('0', '1', '4000', '5000', '128000'):
                    self.assertEqual(getattr(load(self.file).limits, key), int(value))
                else:
                    with self.assertRaisesRegex(ConfigError, f'limits.{key}'):
                        load(self.file)


class SelectionIntervalLimitConfigTests(Fixture):
    def test_default_range_and_refusals(self):
        base = re.sub(r'(?m)^selection_max_interval_seconds = .*\n', '', self.file.read_text())
        self.file.write_text(base)
        self.assertEqual(load(self.file).limits.selection_max_interval_seconds, 31536000)
        self.assertEqual(Limits().selection_max_interval_seconds, 31536000)
        self.assertEqual(_LIMIT_RANGES['selection_max_interval_seconds'], (1, TOML_INTEGER_MAX))
        for value in ('1', '31536001', str(TOML_INTEGER_MAX), '0', '-1',
                      str(TOML_INTEGER_MAX + 1), 'true', '1.5', '"1"', '[]', '{}'):
            with self.subTest(value=value):
                self.file.write_text(base.replace(
                    '\n[limits]\n', f'\n[limits]\nselection_max_interval_seconds = {value}\n'))
                if value in ('1', '31536001', str(TOML_INTEGER_MAX)):
                    self.assertEqual(load(self.file).limits.selection_max_interval_seconds, int(value))
                else:
                    with self.assertRaisesRegex(ConfigError, 'limits.selection_max_interval_seconds'):
                        load(self.file)

    def test_one_cap_applies_to_every_configuration_timer(self):
        base = re.sub(r'(?m)^selection_max_interval_seconds = .*\n', '', self.file.read_text())
        policy = self.root / 'classifier.md'
        policy.write_text('Synthetic classifier policy')
        fields = ('retry', 'classifier_retry', 'error_seconds', 'probe_seconds',
                  'probe_expiry', 'reselection')
        for cap in (None, 10, 31536001):
            maximum = 31536000 if cap is None else cap
            configured = base if cap is None else base.replace(
                '\n[limits]\n', f'\n[limits]\nselection_max_interval_seconds = {cap}\n')
            for field in fields:
                for value in (0, 1, maximum, maximum + 1):
                    with self.subTest(cap=cap, field=field, value=value):
                        timers = dict.fromkeys(fields, 1)
                        timers[field] = value
                        selector = f"""
[selectors.timer]
retry_seconds = {timers['retry']}
reselection_interval_seconds = {timers['reselection']}
rules = [{{candidates = [{{profile = "primary"}}]}}]
on_error = [{{scope = "profile", seconds = {timers['error_seconds']}}}, {{scope = "profile", probe_seconds = {timers['probe_seconds']}, seconds = {timers['probe_expiry']}}}]
[selectors.timer.classifier]
profile = "primary"
policy = {json.dumps(str(policy))}
on_failure = "continue"
retry_seconds = {timers['classifier_retry']}
attributes = {{label = {{type = "string"}}}}
"""
                        self.file.write_text(configured + selector)
                        if value > maximum or value == 0 and field != 'reselection':
                            with self.assertRaisesRegex(ConfigError, 'seconds'):
                                load(self.file)
                        else:
                            spec = load(self.file).selectors['timer']
                            self.assertEqual((spec['retry_seconds'], spec['classifier']['retry_seconds'],
                                              spec['on_error'][0]['seconds'], spec['on_error'][1]['probe_seconds'],
                                              spec['on_error'][1]['seconds'], spec['reselection_interval_seconds']),
                                             tuple(timers[f] for f in fields))



class WaitEventsLimitConfigTests(Fixture):
    def test_default_override_and_refusals(self):
        base = re.sub(r'(?m)^wait_events_limit = .*\n', '', self.file.read_text())
        self.file.write_text(base)
        self.assertEqual(load(self.file).limits.wait_events_limit, 10)
        self.assertEqual(Limits().wait_events_limit, 10)
        self.assertEqual(_LIMIT_RANGES["wait_events_limit"], (1, 100))
        for value in ("1", "10", "100", "0", "101", "-1", "true", "1.0", '"10"', "[]", "{}"):
            with self.subTest(value=value):
                self.file.write_text(base.replace(
                    "\n[limits]\n", f"\n[limits]\nwait_events_limit = {value}\n"))
                if value in ("1", "10", "100"):
                    self.assertEqual(load(self.file).limits.wait_events_limit, int(value))
                else:
                    with self.assertRaisesRegex(ConfigError, "limits.wait_events_limit"):
                        load(self.file)


class QueueOpeningRefBytesConfigTests(Fixture):
    def test_default_range_boundaries_and_refusals(self):
        key = "queue_opening_ref_bytes"
        base = re.sub(rf"(?m)^{key} = .*\n", "", self.file.read_text())
        self.file.write_text(base)
        self.assertEqual(load(self.file).limits.queue_opening_ref_bytes, 65536)
        self.assertEqual(Limits().queue_opening_ref_bytes, 65536)
        self.assertEqual(_LIMIT_RANGES[key], (0, 16777216))
        for value in ("0", "1", "65536", "16777216", "-1", "16777217",
                      "true", "1.0", '"65536"', "[]", "{}"):
            with self.subTest(value=value):
                self.file.write_text(base.replace(
                    "\n[limits]\n", f"\n[limits]\n{key} = {value}\n", 1))
                if value in ("0", "1", "65536", "16777216"):
                    self.assertEqual(load(self.file).limits.queue_opening_ref_bytes, int(value))
                else:
                    with self.assertRaisesRegex(ConfigError, rf"limits\.{key}"):
                        load(self.file)


class SessionDeltaDetailConfigTests(Fixture):
    def test_default_override_and_invalid_values(self):
        base = re.sub(r'(?m)^session_delta_details = .*\n', '', self.file.read_text())
        self.file.write_text(base)
        self.assertEqual(load(self.file).limits.session_delta_details, "elide")
        for value in ('"full"', '"elide"', '"unknown"', '"FULL"', 'true', '1', '[]', '{}'):
            with self.subTest(value=value):
                self.file.write_text(base.replace(
                    "\n[limits]\n", f"\n[limits]\nsession_delta_details = {value}\n"))
                if value in ('"full"', '"elide"'):
                    self.assertEqual(load(self.file).limits.session_delta_details, json.loads(value))
                else:
                    with self.assertRaisesRegex(ConfigError, "limits.session_delta_details"):
                        load(self.file)


class ProbeExecutableLimitConfigTests(Fixture):
    def test_default_override_and_fail_closed_range(self):
        self.assertEqual(DEFAULT_PROBE_EXECUTABLE_BYTES, 256 * 1024 * 1024)
        self.assertEqual(Limits().probe_executable_bytes, DEFAULT_PROBE_EXECUTABLE_BYTES)
        self.assertEqual(_LIMIT_RANGES["probe_executable_bytes"], (1, TOML_INTEGER_MAX))
        base = re.sub(r'(?m)^probe_executable_bytes = .*\n', '', self.file.read_text())
        self.file.write_text(base)
        self.assertEqual(load(self.file).limits.probe_executable_bytes,
                         DEFAULT_PROBE_EXECUTABLE_BYTES)
        for value in ("1", "268435456", str(TOML_INTEGER_MAX), "0", "-1",
                      "true", "1.5", "\"268435456\"", "[]", "{}"):
            with self.subTest(value=value):
                self.file.write_text(base.replace(
                    "\n[limits]\n", f"\n[limits]\nprobe_executable_bytes = {value}\n"))
                if value in ("1", "268435456", str(TOML_INTEGER_MAX)):
                    self.assertEqual(load(self.file).limits.probe_executable_bytes, int(value))
                else:
                    with self.assertRaisesRegex(ConfigError, "limits.probe_executable_bytes"):
                        load(self.file)


class LimitsCoverageTests(unittest.TestCase):
    def test_every_field_has_explicit_validation(self):
        # These fields use the boolean, progress-list or finite-cost validators
        # in load(), rather than the integer range table.
        special = {"lock_diagnostics", "drain_yield", "missing_finish_counts_as_failure",
                   "progress_signals", "progress_outcomes", "outcome_effects",
                   "session_max_cost_usd",
                   "session_delta_details",
                   "failure_pause_scope", "failure_pause_end_role"}
        fields = {field.name for field in dataclasses.fields(Limits)}
        self.assertFalse(set(_LIMIT_RANGES) & special)
        self.assertEqual(fields, set(_LIMIT_RANGES) | special)

    def test_every_field_is_in_limits_settings_table(self):
        text = (Path(__file__).resolve().parents[1] / "docs" / "configuration.md").read_text()
        section = text.split("\n## Limits\n", 1)[1].split("\n## ", 1)[0]
        table = section.split("| Key | Scope and description |\n|---|---|\n", 1)[1].split("\n\n", 1)[0]
        documented = {key for row in table.splitlines()
                      for key in re.findall(r"`([a-z_]+)`", row.split("|")[1])}
        self.assertEqual({field.name for field in dataclasses.fields(Limits)}, documented)


class FailurePauseRetryLimitConfigTests(Fixture):
    """The self-admission spacing is an ordinary bounded integer limit."""

    def test_default_range_and_refusals(self):
        key = 'failure_pause_retry_seconds'
        base = self.file.read_text()
        self.assertEqual(getattr(load(self.file).limits, key), 0)
        self.assertEqual(getattr(Limits(), key), 0)
        self.assertEqual(_LIMIT_RANGES[key], (0, 86400))
        for value in ('0', '1', '60', '86400', '-1', '86401',
                      'true', '1.5', '"60"', '[]', '{}'):
            with self.subTest(value=value):
                pattern = re.compile(rf'(?m)^#? ?{key} = .*$')
                updated, count = pattern.subn(f'{key} = {value}', base)
                if count == 0:
                    updated = base.replace('\n[limits]\n',
                                           f'\n[limits]\n{key} = {value}\n', 1)
                self.file.write_text(updated)
                if value in ('0', '1', '60', '86400'):
                    self.assertEqual(getattr(load(self.file).limits, key), int(value))
                else:
                    with self.assertRaisesRegex(ConfigError, f'limits.{key}'):
                        load(self.file)


class ProgressOutcomesConfigTests(Fixture):
    def _reload_with(self, section, line):
        raw = self.file.read_text()
        anchor = f"[{section}]\n"
        self.assertIn(anchor, raw)
        self.file.write_text(raw.replace(anchor, anchor + line + "\n", 1))
        try:
            return load(self.file)
        finally:
            self.file.write_text(raw)

    def test_limits_default_and_valid_overrides(self):
        self.assertEqual(Limits().progress_outcomes, DEFAULT_PROGRESS_OUTCOMES)
        self.assertEqual(self.config.limits.progress_outcomes, DEFAULT_PROGRESS_OUTCOMES)
        config = self._reload_with("limits", 'progress_outcomes = ["wait", "bounded"]')
        self.assertEqual(config.limits.progress_outcomes, ("wait", "bounded"))
        empty = self._reload_with("limits", "progress_outcomes = []")
        self.assertEqual(empty.limits.progress_outcomes, ())

    def test_limits_reject_duplicate_unsupported_and_wrong_type(self):
        for line in ('progress_outcomes = ["wait", "wait"]',
                     'progress_outcomes = ["Bad Name!"]',
                     'progress_outcomes = "wait"'):
            with self.subTest(line=line):
                with self.assertRaisesRegex(ConfigError, "limits.progress_outcomes"):
                    self._reload_with("limits", line)

    def test_role_override_loads_and_invalid_override_fails(self):
        self.assertIsNone(self.config.roles["worker"].progress_outcomes)
        config = self._reload_with("roles.worker", 'progress_outcomes = ["blocked", "custom"]')
        self.assertEqual(config.roles["worker"].progress_outcomes, ("blocked", "custom"))
        self.assertIsNone(config.roles["searcher"].progress_outcomes)
        empty = self._reload_with("roles.worker", "progress_outcomes = []")
        self.assertEqual(empty.roles["worker"].progress_outcomes, ())
        for line in ('progress_outcomes = ["wait", "wait"]',
                     'progress_outcomes = ["Bad Name!"]',
                     'progress_outcomes = "wait"'):
            with self.subTest(line=line):
                with self.assertRaisesRegex(ConfigError, r"roles\.worker\.progress_outcomes"):
                    self._reload_with("roles.worker", line)

    def test_helper_resolves_override_project_default_and_malformed_values(self):
        role = self.config.roles["worker"]
        self.assertEqual(role_progress_outcomes(self.config, role), DEFAULT_PROGRESS_OUTCOMES)
        project = self._reload_with("limits", 'progress_outcomes = ["wait"]')
        self.assertEqual(role_progress_outcomes(project, project.roles["worker"]), ("wait",))
        override = dataclasses.replace(role, progress_outcomes=("blocked",))
        self.assertEqual(role_progress_outcomes(self.config, override), ("blocked",))
        reassigned = dataclasses.replace(role, progress_outcomes=("done",), outcome_effects={"terminal": ()})
        self.assertEqual(role_progress_outcomes(self.config, reassigned), ("done",))
        self.assertEqual(role_progress_outcomes(self.config, dataclasses.replace(role, progress_outcomes=())), ())
        self.assertEqual(role_progress_outcomes(None, role), DEFAULT_PROGRESS_OUTCOMES)
        self.assertEqual(role_progress_outcomes(self.config, None), DEFAULT_PROGRESS_OUTCOMES)
        malformed_project = dataclasses.replace(
            self.config,
            limits=dataclasses.replace(project.limits, progress_outcomes=("wait", "wait")))
        self.assertEqual(role_progress_outcomes(malformed_project, role), DEFAULT_PROGRESS_OUTCOMES)
        malformed_role = types.SimpleNamespace(progress_outcomes="wait")
        self.assertEqual(role_progress_outcomes(self.config, malformed_role), DEFAULT_PROGRESS_OUTCOMES)


class OutcomeEffectsConfigTests(Fixture):
    def _reload_with(self, section, line):
        raw = self.file.read_text()
        anchor = f"[{section}]\n"
        self.assertIn(anchor, raw)
        self.file.write_text(raw.replace(anchor, anchor + line + "\n", 1))
        try:
            return load(self.file)
        finally:
            self.file.write_text(raw)

    def test_effects_resolve_defaults_project_role_and_terminal(self):
        self.assertEqual(outcome_effects(self.config).no_progress,
                         ("continue", "bounded", "wait", "blocked"))
        self.assertEqual(outcome_effects(self.config).continuation, ("continue", "bounded"))
        self.assertEqual(outcome_effects(self.config).waiting, ("wait",))
        # accepts_ready survives only for configuration compatibility; no
        # finish is gated by ready work or by the obsolete ready_check effect.
        self.assertEqual(outcome_effects(self.config).accepts_ready, ("wait", "blocked"))
        self.assertEqual(outcome_effects(self.config).ready_check, ())
        project = self._reload_with(
            "limits", 'outcome_effects = {idle = ["bounded"], no_progress = ["wait"]}')
        worker = project.roles["worker"]
        self.assertEqual(project.limits.outcome_effects,
                         {"idle": ("bounded",), "no_progress": ("wait",)})
        self.assertEqual(outcome_effects(project, worker).idle, ("bounded",))
        self.assertEqual(outcome_effects(project, worker).no_progress, ("wait",))
        override = dataclasses.replace(worker, outcome_effects={"idle": (), "waiting": ("wait",)})
        resolved = outcome_effects(project, override)
        self.assertEqual(resolved.idle, ())
        self.assertEqual(resolved.waiting, ("wait",))
        self.assertEqual(resolved.no_progress, ("wait",))

    def test_terminal_conflicts_rejected_after_inheritance(self):
        for section in ("limits", "roles.worker"):
            for line in ('progress_outcomes = ["done"]', 'outcome_effects = {terminal = ["continue"]}',
                         'outcome_effects = {waiting = ["done"]}',
                         'outcome_effects = {terminal = ["shipped"], idle = ["shipped"]}'):
                with self.subTest(section=section, line=line), self.assertRaisesRegex(ConfigError, "terminal conflicts"):
                    self._reload_with(section, line)

    def test_malformed_effects_fail_closed_at_runtime(self):
        limits = dataclasses.replace(self.config.limits,
                                     outcome_effects={"idle": ("wait", "wait"), "waiting": ("wait",)})
        project = dataclasses.replace(self.config, limits=limits)
        self.assertEqual(outcome_effects(project).idle, ("wait", "continue"))
        self.assertEqual(outcome_effects(project).waiting, ("wait",))
        bad_role = dataclasses.replace(self.config.roles["worker"], outcome_effects="wait")
        self.assertEqual(outcome_effects(self.config, bad_role).idle, ("wait", "continue"))

    def test_load_refuses_unknown_effect_duplicate_and_unsupported_outcome(self):
        for line in ('outcome_effects = {unknown = ["wait"]}',
                     'outcome_effects = {idle = ["wait", "wait"]}',
                     'outcome_effects = {idle = ["Bad Name!"]}',
                     'outcome_effects = {progress = ["wait"]}',
                     'outcome_effects = "wait"'):
            with self.subTest(line=line):
                with self.assertRaisesRegex(ConfigError, "limits.outcome_effects"):
                    self._reload_with("limits", line)
        for line in ('outcome_effects = {unknown = ["wait"]}',
                     'outcome_effects = {idle = ["Bad Name!"]}'):
            with self.subTest(line=line):
                with self.assertRaisesRegex(ConfigError, r"roles\.worker\.outcome_effects"):
                    self._reload_with("roles.worker", line)


class LockTimeoutConfigTests(Fixture):
    def test_default_override_and_fail_closed_range(self):
        self.assertEqual(Limits().lock_timeout_seconds, 30)
        self.assertEqual(_LIMIT_RANGES["lock_timeout_seconds"], (0, 86400))
        original = re.sub(r'(?m)^lock_timeout_seconds = .*\n', '', self.file.read_text())
        self.file.write_text(original)
        self.assertEqual(load(self.file).limits.lock_timeout_seconds, 30)
        for value in ('0', '1', '30', '86400', '-1', '86401', 'true', 'false',
                      '1.5', 'nan', 'inf', '"30"', '[]', '{}'):
            with self.subTest(value=value):
                self.file.write_text(original.replace(
                    '\n[limits]\n', f'\n[limits]\nlock_timeout_seconds = {value}\n'))
                if value in ('0', '1', '30', '86400'):
                    self.assertEqual(load(self.file).limits.lock_timeout_seconds, int(value))
                else:
                    with self.assertRaisesRegex(ConfigError, 'limits.lock_timeout_seconds'):
                        load(self.file)


class PipePollConfigTests(Fixture):
    def test_default_override_and_fail_closed_range(self):
        self.assertEqual(Limits().pipe_poll_interval_ms, 100)
        self.assertEqual(_LIMIT_RANGES['pipe_poll_interval_ms'], (1, 500))
        original = re.sub(r'(?m)^pipe_poll_interval_ms = .*\n', '', self.file.read_text())
        self.file.write_text(original)
        self.assertEqual(load(self.file).limits.pipe_poll_interval_ms, 100)
        for value in ('1', '100', '500', '0', '-1', '501', 'true', 'false',
                      '1.5', 'nan', 'inf', '"100"', '[]', '{}'):
            with self.subTest(value=value):
                self.file.write_text(original.replace(
                    '\n[limits]\n', f'\n[limits]\npipe_poll_interval_ms = {value}\n'))
                if value in ('1', '100', '500'):
                    self.assertEqual(load(self.file).limits.pipe_poll_interval_ms, int(value))
                else:
                    with self.assertRaisesRegex(ConfigError, 'limits.pipe_poll_interval_ms'):
                        load(self.file)

    def configured(self, value):
        return dataclasses.replace(self.config, limits=dataclasses.replace(
            self.config.limits, pipe_poll_interval_ms=value, lock_timeout_seconds=7,
            lock_retry_interval_ms=9))

    def test_runtime_policy_is_nested_exception_safe_and_thread_local(self):
        outer, inner = self.configured(500), self.configured(1)
        self.assertEqual(platform.current_pipe_poll_interval(), .1)
        seen = []
        def worker():
            seen.append(platform.current_pipe_poll_interval())
            with inner.runtime_policy():
                seen.append(platform.current_pipe_poll_interval())
            seen.append(platform.current_pipe_poll_interval())
        with outer.runtime_policy():
            self.assertEqual(platform.current_pipe_poll_interval(), .5)
            self.assertEqual(fs._lock_timeout.get(), 7)
            self.assertEqual(fs._lock_retry_interval_ms.get(), 9)
            with self.assertRaisesRegex(RuntimeError, 'restore'):
                with inner.runtime_policy():
                    self.assertEqual(platform.current_pipe_poll_interval(), .001)
                    raise RuntimeError('restore')
            self.assertEqual(platform.current_pipe_poll_interval(), .5)
            thread = threading.Thread(target=worker)
            thread.start()
            thread.join(1)
            self.assertFalse(thread.is_alive())
            self.assertEqual(platform.current_pipe_poll_interval(), .5)
        self.assertEqual(seen, [.1, .001, .1])
        self.assertEqual(platform.current_pipe_poll_interval(), .1)
        for value in (0, 501, True, 1.5, '100'):
            with self.subTest(value=value), self.assertRaisesRegex(ConfigError, 'limits.pipe_poll_interval_ms'):
                with self.configured(value).runtime_policy():
                    self.fail('invalid derived config bound policy')
        self.assertEqual(platform.current_pipe_poll_interval(), .1)


class WriterWaitPolicyConfigTests(Fixture):
    def test_obsolete_ready_work_timer_is_not_configuration(self):
        self.file.write_text(self.file.read_text().replace(
            '\n[limits]\n', '\n[limits]\nwriter_wait_with_ready_work = true\n'))
        with self.assertRaisesRegex(ConfigError, 'writer_wait_with_ready_work'):
            load(self.file)


class RootOwnerTemplateTests(unittest.TestCase):
    def test_template_names_every_accepted_root_owner(self):
        root = Path(__file__).resolve().parents[1]
        template = (root / "config/config.example.toml").read_text()
        tables = set(re.findall(r"(?m)^(?:# ?)?\[([a-z_]+)(?:\.|\])", template))
        scalars = set(re.findall(r"(?m)^(?:# ?)?([a-z_]+) =", template))
        # record_kinds is the one deliberate default-closed declaration; the
        # template explains its absence in a wrapped comment instead of
        # showing a block.
        self.assertEqual(ROOT_KEYS - (tables | scalars), {"record_kinds"})
        explanation = " ".join(line.removeprefix("#").strip()
                               for line in template.splitlines()
                               if line.lstrip().startswith("#"))
        self.assertIn("record_kinds absent", explanation)

    def test_limits_template_names_every_field(self):
        root = Path(__file__).resolve().parents[1]
        template = (root / "config/config.example.toml").read_text()
        section = template.split("\n[limits]\n", 1)[1].split("\n[", 1)[0]
        keys = set(re.findall(r"(?m)^(?:# ?)?([a-z_]+) =", section))
        self.assertEqual(sorted({field.name for field in dataclasses.fields(Limits)} - keys), [])


class ProjectGoalBytesConfigTests(Fixture):
    def test_default_and_strict_range(self):
        self.assertEqual(MAX_PROJECT_GOAL_BYTES, 1073741824)
        self.assertEqual(Limits().project_goal_bytes, 65536)
        original = re.sub(r'(?m)^project_goal_bytes = .*\n', '', self.file.read_text())
        self.file.write_text(original)
        self.assertEqual(load(self.file).limits.project_goal_bytes, 65536)
        for value in ('1', '65536', '1073741824', '0', '-1', '1073741825',
                      'true', 'false', '1.5', '"1"', '[]', '{}'):
            with self.subTest(value=value):
                self.file.write_text(original.replace(
                    '\n[limits]\n', f'\n[limits]\nproject_goal_bytes = {value}\n'))
                if value in ('1', '65536', '1073741824'):
                    self.assertEqual(load(self.file).limits.project_goal_bytes, int(value))
                else:
                    with self.assertRaisesRegex(ConfigError, 'limits.project_goal_bytes'):
                        load(self.file)


class CheckJobLifecycleConfigTests(Fixture):
    def test_removed_retention_target_is_rejected(self):
        self.assertFalse(hasattr(load(self.file).limits, 'check_retained'))
        self.file.write_text(self.file.read_text().replace(
            '\n[limits]\n', '\n[limits]\ncheck_retained = 2\n'))
        with self.assertRaises(ConfigError):
            load(self.file)


class RunRetentionScanConfigTests(Fixture):
    def test_default_and_strict_range(self):
        self.assertEqual(MAX_STORAGE_RUN_ENTRIES, 100000)
        self.assertEqual(_LIMIT_RANGES["run_retention_scan_runs"],
                         (1, MAX_STORAGE_RUN_ENTRIES))
        self.assertEqual(Limits().run_retention_scan_runs, 5000)
        original = re.sub(r'(?m)^run_retention_scan_runs = .*\n', '', self.file.read_text())
        self.file.write_text(original)
        self.assertEqual(load(self.file).limits.run_retention_scan_runs, 5000)
        for value in ('1', '5000', '100000', '0', '-1', '100001',
                      'true', 'false', '1.5', '"1"', '[]', '{}'):
            with self.subTest(value=value):
                self.file.write_text(original.replace(
                    '\n[limits]\n', f'\n[limits]\nrun_retention_scan_runs = {value}\n'))
                if value in ('1', '5000', '100000'):
                    limits = load(self.file).limits
                    self.assertEqual(limits.run_retention_scan_runs, int(value))
                    self.assertEqual(limits.run_retention_days, 31)
                    self.assertEqual(load(self.file).usage.runs_scanned, 5000)
                else:
                    with self.assertRaisesRegex(ConfigError, 'limits.run_retention_scan_runs'):
                        load(self.file)


class HostRecordReferenceScanLimitTests(Fixture):
    def test_default_and_toml_integer_range(self):
        key = "host_record_reference_scan_entries"
        self.assertEqual(Limits().host_record_reference_scan_entries, 5000)
        self.assertEqual(_LIMIT_RANGES[key], (1, TOML_INTEGER_MAX))
        original = re.sub(rf'(?m)^{key} = .*\n', '', self.file.read_text())
        self.file.write_text(original)
        self.assertEqual(load(self.file).limits.host_record_reference_scan_entries, 5000)
        for value in ('1', '5000', str(TOML_INTEGER_MAX), '0', '-1',
                      str(TOML_INTEGER_MAX + 1), 'true', '1.5', '"1"', '[]', '{}'):
            with self.subTest(value=value):
                self.file.write_text(original.replace(
                    '\n[limits]\n',
                    f'\n[limits]\nhost_record_reference_scan_entries = {value}\n'))
                if value in ('1', '5000', str(TOML_INTEGER_MAX)):
                    self.assertEqual(load(self.file).limits.host_record_reference_scan_entries, int(value))
                else:
                    with self.assertRaisesRegex(ConfigError, f'limits.{key}'):
                        load(self.file)


class SmokeRetentionScanConfigTests(Fixture):
    DEFAULTS = {
        "smoke_retention_projects": 5000,
        "smoke_retention_pairs": 5000,
        "smoke_retention_refs": 20000,
        "smoke_retention_entries": 100000,
        "smoke_retention_metadata_bytes": 64 * 1024 * 1024,
        "smoke_retention_report_bytes": 5000 * 16 * 1024 * 1024,
    }

    def test_defaults_and_format_bound_ranges(self):
        self.assertEqual(TOML_INTEGER_MAX, (1 << 63) - 1)
        self.assertEqual({name: getattr(Limits(), name) for name in self.DEFAULTS},
                         self.DEFAULTS)
        for name in self.DEFAULTS:
            self.assertEqual(_LIMIT_RANGES[name], (1, TOML_INTEGER_MAX))
        base = self.file.read_text()
        for name, default in self.DEFAULTS.items():
            with self.subTest(name=name):
                original = re.sub(rf'(?m)^{name} = .*\n', '', base)
                self.file.write_text(original)
                self.assertEqual(getattr(load(self.file).limits, name), default)
                for value in ('1', str(default), str(TOML_INTEGER_MAX),
                              '0', '-1', 'true', 'false', '1.5', '"1"', '[]', '{}'):
                    with self.subTest(value=value):
                        self.file.write_text(original.replace(
                            '\n[limits]\n', f'\n[limits]\n{name} = {value}\n'))
                        if value in ('1', str(default), str(TOML_INTEGER_MAX)):
                            self.assertEqual(getattr(load(self.file).limits, name), int(value))
                        else:
                            with self.assertRaisesRegex(ConfigError, f'limits.{name}'):
                                load(self.file)
                self.file.write_text(base)


class CompletionEvidenceConfigTests(Fixture):
    def test_absent_table_disables_done_but_empty_table_is_invalid(self):
        base = re.sub(r'(?ms)^\[completion_evidence\].*?(?=^\[(?!completion_evidence\.)|\Z)', '', self.file.read_text())
        self.file.write_text(base)
        items = Project(load(self.file), self.project.name).work_items
        item = items.create(actor="worker", idempotency_key="new", title="Test")["record"]["work_item"]
        with self.assertRaisesRegex(Denied, "Unknown completion contract"):
            items.transition(item["id"], expected_rev=1, actor="worker", status="done")
        self.file.write_text(base + '\n[completion_evidence]\n')
        with self.assertRaises(ConfigError):
            load(self.file)

    def test_invalid_declarations(self):
        from mizu.config import completion_evidence_policy
        base = completion_table()
        policy = base["policies"][base["default"]]

        def parse(**changes):
            return completion_evidence_policy({**base, **changes}, self.config.roles)

        for bad in (dict(default="unknown"), dict(default=1), dict(typo=True), dict(by_role=[]),
                    dict(by_role={"missing": base["default"]}), dict(by_role={"worker": "unknown"}),
                    dict(by_role={"worker": False}), dict(policies={}), dict(policies={"bad id": policy}),
                    dict(policies={base["default"]: {"ordinary": policy["ordinary"]}}),
                    dict(sealed_handoff=1), dict(sealed_handoff="unknown"),
                    dict(sealed_handoff="")):
            with self.subTest(bad=bad), self.assertRaises(ConfigError):
                parse(**bad)
        for case in ("ordinary", "dropped"):
            for change in (dict(required_keys=["note"]), dict(require_snapshot=False, require_retained=False),
                           dict(require_delivery=False)):
                with self.subTest(case=case, change=change), self.assertRaisesRegex(ConfigError, "sealed_handoff"):
                    incompatible = {**policy, case: {**policy[case], **change}}
                    parse(policies={base["default"]: incompatible})
        for budget in (0, 65537, True, 1.5):
            with self.subTest(budget=budget), self.assertRaises(ConfigError):
                parse(maximum_evidence_bytes=budget)
        for budget in (1, 65536):
            self.assertEqual(parse(maximum_evidence_bytes=budget).maximum_evidence_bytes, budget)
        for bad in (1, {}, dict(require_holder=1), dict(typo=False), dict(required_keys=[" "]),
                    dict(required_keys=["x", "x"]), dict(required_keys=[1]), dict(required_keys="x"),
                    dict(require_retained=True, require_snapshot=False)):
            rule = {**policy["ordinary"], **bad} if bad and isinstance(bad, dict) else bad
            with self.subTest(bad=bad), self.assertRaises(ConfigError):
                parse(policies={base["default"]: dict(policy, ordinary=rule)})


if __name__ == "__main__":
    unittest.main()
