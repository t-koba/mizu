"""Limits validation and settings-table coverage, not a code-only bounds inventory."""
import dataclasses
import json
import re
import threading
import types
import unittest
from pathlib import Path

from support import Fixture, completion_table
from mizu_development.project_config import LIMIT_RANGES, ROOT_KEYS, Limits
from mizu.config import (DEFAULT_PROBE_EXECUTABLE_BYTES, DEFAULT_PROGRESS_OUTCOMES,
                         MAX_CHECK_INPUT_BOUND, MAX_INCLUDE_BYTES, MAX_PROJECT_GOAL_BYTES,
                         MAX_STORAGE_RUN_ENTRIES, TOML_INTEGER_MAX,
                         configuration_file_digest, load, outcome_effects,
                         role_progress_outcomes)
from mizu.errors import ConfigError, Denied
from mizu.project import Project
from mizu import fs, platform


class ConfigFileDigestTests(Fixture):
    def test_reuses_configuration_byte_ceiling(self):
        path = self.root / "config.toml"
        bounded = b"x" * MAX_INCLUDE_BYTES
        path.write_bytes(bounded)
        self.assertEqual(configuration_file_digest(path), fs.digest(bounded))
        path.write_bytes(bounded + b"x")
        with self.assertRaisesRegex(ConfigError, "Configuration exceeds"):
            configuration_file_digest(path)


class CheckInputBoundConfigTests(Fixture):
    def test_shared_minimum_and_absolute_ceiling(self):
        base = self.file.read_text()
        for key, field in (('check_input_files', 'check_input_files'),
                           ('check_input_bytes', 'check_input_bytes')):
            with self.subTest(key=key):
                pattern = re.compile(rf'(?m)^{key} = .*?$')
                at_minimum, count = pattern.subn(f'{key} = 1', base)
                self.assertEqual(count, 1)
                self.file.write_text(at_minimum)
                self.assertEqual(getattr(load(self.file).sandbox, field), 1)
                at_limit, count = pattern.subn(f'{key} = {MAX_CHECK_INPUT_BOUND}', base)
                self.assertEqual(count, 1)
                self.file.write_text(at_limit)
                self.assertEqual(getattr(load(self.file).sandbox, field),
                                 MAX_CHECK_INPUT_BOUND)
                for invalid in (0, MAX_CHECK_INPUT_BOUND + 1):
                    with self.subTest(invalid=invalid):
                        self.file.write_text(pattern.sub(f'{key} = {invalid}', base))
                        with self.assertRaises(ConfigError):
                            load(self.file)

class LimitsIntegerConfigTests(Fixture):
    FIELDS = (
        ("prior_role_report_preview_bytes", 4000, (0, 128000)),
        ("selection_max_interval_seconds", 31536000, (1, TOML_INTEGER_MAX)),
        ("wait_events_limit", 10, (1, 100)),
        ("queue_opening_ref_bytes", 65536, (0, 16777216)),
        ("probe_executable_bytes", DEFAULT_PROBE_EXECUTABLE_BYTES, (1, TOML_INTEGER_MAX)),
        ("failure_event_retry_seconds", 0, (0, 86400)),
        ("lock_timeout_seconds", 30, (0, 86400)),
        ("pipe_poll_interval_ms", 100, (1, 500)),
        ("project_goal_bytes", 65536, (1, MAX_PROJECT_GOAL_BYTES)),
        ("run_retention_scan_runs", 5000, (1, MAX_STORAGE_RUN_ENTRIES)),
        ("host_record_reference_scan_entries", 5000, (1, TOML_INTEGER_MAX)),
    )

    def test_field_defaults_ranges_and_strict_integers(self):
        self.assertEqual(TOML_INTEGER_MAX, (1 << 63) - 1)
        self.assertEqual(DEFAULT_PROBE_EXECUTABLE_BYTES, 256 * 1024 * 1024)
        self.assertEqual(MAX_PROJECT_GOAL_BYTES, 1073741824)
        self.assertEqual(MAX_STORAGE_RUN_ENTRIES, 100000)
        base = self.file.read_text()
        for field, default, (low, high) in self.FIELDS:
            with self.subTest(field=field):
                self.assertEqual(getattr(Limits(), field), default)
                self.assertEqual(getattr(self.config.limits, field), default)
                self.assertEqual(LIMIT_RANGES[field], (low, high))
            original = re.sub(rf'(?m)^{field} = .*\n', '', base)
            self.file.write_text(original)
            self.assertEqual(getattr(load(self.file).limits, field), default)
            accepted = sorted({low, default, high, low + 1})
            invalid = {low - 1, high + 1} | ({0, -1} if low > 0 else set())
            values = [*map(str, accepted), *(str(item) for item in sorted(invalid)),
                      "true", "1.5"]
            if field == "lock_timeout_seconds":
                values.extend(("false", "nan", "inf", '"30"', "[]", "{}"))
            for value in dict.fromkeys(values):
                with self.subTest(field=field, value=value):
                    self.file.write_text(original.replace(
                        "\n[limits]\n", f"\n[limits]\n{field} = {value}\n", 1))
                    if value in {str(item) for item in accepted}:
                        config = load(self.file)
                        self.assertEqual(getattr(config.limits, field), int(value))
                        if field == "run_retention_scan_runs":
                            self.assertEqual(config.limits.run_retention_days, 31)
                            self.assertEqual(config.usage.runs_scanned, 5000)
                    else:
                        with self.assertRaisesRegex(ConfigError, re.escape(f"limits.{field}")):
                            load(self.file)
            self.file.write_text(base)


class SelectionIntervalLimitTimerTests(Fixture):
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

class LimitsCoverageTests(unittest.TestCase):
    def test_every_field_has_explicit_validation(self):
        # These fields use the boolean, progress-list or finite-cost validators
        # in load(), rather than the integer range table.
        special = {"lock_diagnostics", "drain_yield", "missing_finish_counts_as_failure",
                   "progress_signals", "progress_outcomes", "outcome_effects",
                   "session_max_cost_usd",
                   "session_delta_details"}
        fields = {field.name for field in dataclasses.fields(Limits)}
        self.assertFalse(set(LIMIT_RANGES) & special)
        self.assertEqual(fields, set(LIMIT_RANGES) | special)

    def test_every_field_is_in_limits_settings_table(self):
        text = (Path(__file__).resolve().parents[1] / "docs" / "configuration.md").read_text()
        section = text.split("\n## Limits\n", 1)[1].split("\n## ", 1)[0]
        table = section.split("| Key | Scope and description |\n|---|---|\n", 1)[1].split("\n\n", 1)[0]
        documented = {key for row in table.splitlines()
                      for key in re.findall(r"`([a-z_]+)`", row.split("|")[1])}
        self.assertEqual({field.name for field in dataclasses.fields(Limits)}, documented)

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

class PipePollRuntimeTests(Fixture):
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

class CheckJobLifecycleConfigTests(Fixture):
    def test_removed_retention_target_is_rejected(self):
        self.assertFalse(hasattr(load(self.file).limits, 'check_retained'))
        self.file.write_text(self.file.read_text().replace(
            '\n[limits]\n', '\n[limits]\ncheck_retained = 2\n'))
        with self.assertRaises(ConfigError):
            load(self.file)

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
        from mizu_development import completion
        base = completion_table()
        policy = base["policies"][base["default"]]

        def parse(**changes):
            return completion.parse({**base, **changes}, self.config.roles)

        for bad in (dict(default="unknown"), dict(default=1), dict(typo=True), dict(by_role=[]),
                    dict(by_role={"missing": base["default"]}), dict(by_role={"worker": "unknown"}),
                    dict(by_role={"worker": False}), dict(policies={}), dict(policies={"bad id": policy}),
                    dict(policies={base["default"]: {"ordinary": policy["ordinary"]}})):
            with self.subTest(bad=bad), self.assertRaises(ConfigError):
                parse(**bad)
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


if __name__ == "__main__":
    unittest.main()
