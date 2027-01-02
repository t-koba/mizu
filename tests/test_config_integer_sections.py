"""Strict integer policy sections share defaults, bounds and fragment loading."""
import dataclasses
import re

from support import Fixture
from mizu.config import (DEFAULT_SERVICE_DEFINITION_BYTES, DOCTOR_TIMEOUT_MAX_SECONDS,
                         MAX_CHECK_RECOVERY_INTERVAL_SECONDS, MAX_DISPATCH_EVIDENCE_BYTES,
                         MAX_DISPATCH_EVIDENCE_COUNT, MAX_SERVICE_DEFINITION_BYTES,
                         MAX_SYSTEMD_VERIFY_TIMEOUT_SECONDS, MAX_USAGE_POLICY_COUNT,
                         MAX_USAGE_RUNS_SCANNED, MIN_CHECK_RECOVERY_INTERVAL_SECONDS,
                         MIN_DISPATCH_EVIDENCE_BYTES, TOML_INTEGER_MAX,
                         DispatchEvidence, Doctor, ProjectImport,
                         SchedulerEvidence, ServiceSettings, Usage, load)
from mizu.errors import ConfigError
from mizu_development.driver_config import EvidenceBounds


_POLICIES = (
    ("ci_requests", EvidenceBounds,
     {"name_processing_limit": 10000, "record_limit": 1000},
     {"name_processing_limit": (1, MAX_USAGE_POLICY_COUNT),
      "record_limit": (1, MAX_USAGE_POLICY_COUNT)}),
    ("dispatch_evidence", DispatchEvidence,
     {"max_attempts": 64, "max_bytes": 262144, "max_models": 16, "unknown_keys": 20},
     {"max_attempts": (1, MAX_DISPATCH_EVIDENCE_COUNT),
      "max_bytes": (MIN_DISPATCH_EVIDENCE_BYTES, MAX_DISPATCH_EVIDENCE_BYTES),
      "max_models": (0, MAX_DISPATCH_EVIDENCE_COUNT),
      "unknown_keys": (0, MAX_DISPATCH_EVIDENCE_COUNT)}),
    ("doctor", Doctor,
     {"runtime_version_seconds": 20, "namespace_helper_seconds": 10,
      "image_inspect_seconds": 15, "node_capability_seconds": 10,
      "sandbox_smoke_seconds": 30},
     {name: (1, DOCTOR_TIMEOUT_MAX_SECONDS) for name in (
         "runtime_version_seconds", "namespace_helper_seconds", "image_inspect_seconds",
         "node_capability_seconds", "sandbox_smoke_seconds")}),
    ("project_import", ProjectImport,
     {"status_timeout_seconds": 30, "clone_timeout_seconds": 300,
      "local_timeout_seconds": 15},
     {name: (1, TOML_INTEGER_MAX) for name in (
         "status_timeout_seconds", "clone_timeout_seconds", "local_timeout_seconds")}),
    ("publication_evidence", EvidenceBounds,
     {"name_processing_limit": 10000, "record_limit": 1000},
     {"name_processing_limit": (1, MAX_USAGE_POLICY_COUNT),
      "record_limit": (1, MAX_USAGE_POLICY_COUNT)}),
    ("scheduler_evidence", SchedulerEvidence,
     {"candidate_entries": 5000, "files": 200, "scan_seconds": 2},
     {"candidate_entries": (1, MAX_USAGE_POLICY_COUNT),
      "files": (1, MAX_USAGE_POLICY_COUNT),
      "scan_seconds": (1, TOML_INTEGER_MAX)}),
    ("services", ServiceSettings,
     {"max_definition_bytes": DEFAULT_SERVICE_DEFINITION_BYTES,
      "systemd_restart_delay_seconds": 15, "systemd_stop_timeout_seconds": 45,
      "systemd_verify_timeout_seconds": 60, "check_recovery_interval_seconds": 30},
     {"max_definition_bytes": (1, MAX_SERVICE_DEFINITION_BYTES),
      "systemd_restart_delay_seconds": (1, TOML_INTEGER_MAX),
      "systemd_stop_timeout_seconds": (1, TOML_INTEGER_MAX),
      "systemd_verify_timeout_seconds": (1, MAX_SYSTEMD_VERIFY_TIMEOUT_SECONDS),
      "check_recovery_interval_seconds": (MIN_CHECK_RECOVERY_INTERVAL_SECONDS,
                                          MAX_CHECK_RECOVERY_INTERVAL_SECONDS)}),
    ("usage", Usage,
     {"runs_scanned": 5000, "finish_rate_runs_scanned": 512, "recent_entries": 200,
      "cache_affinity_runs": 200, "cache_affinity_rows": 200, "unknown_keys": 20},
     {"runs_scanned": (1, MAX_USAGE_RUNS_SCANNED),
      "finish_rate_runs_scanned": (1, MAX_USAGE_RUNS_SCANNED),
      "recent_entries": (1, MAX_USAGE_POLICY_COUNT),
      "cache_affinity_runs": (0, MAX_USAGE_POLICY_COUNT),
      "cache_affinity_rows": (0, MAX_USAGE_POLICY_COUNT),
      "unknown_keys": (0, MAX_USAGE_POLICY_COUNT)}),
)
_INVALID_TYPES = ('true', 'false', '1.5', '"1"', '[]', '{}')


class IntegerSectionConfigTests(Fixture):
    def test_defaults_bounds_and_strict_integers(self):
        for section, dataclass_type, expected, bounds in _POLICIES:
            with self.subTest(section=section):
                self.assertEqual(dataclasses.asdict(dataclass_type()), expected)
                self.assertEqual(dataclasses.asdict(getattr(self.config, section)), expected)
            original = self.file.read_text()
            for index, (field, default) in enumerate(expected.items()):
                low, high = bounds[field]
                accepted = {low, default, default + 1, high}
                invalid = {low - 1, high + 1} | ({-1} if low == 0 else {0, -1})
                types = _INVALID_TYPES if index == 0 else ()
                values = [*sorted(accepted), *sorted(invalid), *types]
                for value in values:
                    with self.subTest(section=section, field=field, value=value):
                        self.file.write_text(
                            original + f"\n[{section}]\n{field} = {value}\n")
                        if str(value) in {str(item) for item in accepted}:
                            actual = dataclasses.asdict(getattr(load(self.file), section))
                            self.assertEqual(actual, {**expected, field: int(value)})
                        else:
                            with self.assertRaisesRegex(
                                    ConfigError, re.escape(f"{section}.{field}")):
                                load(self.file)
            self.file.write_text(original)

    def test_unknown_keys_and_non_table_declarations_are_refused(self):
        original = self.file.read_text()
        for section, _, _, _ in _POLICIES:
            for text in (original + f"\n[{section}]\nunknown_setting = 1\n",
                         f"{section} = 1\n" + original,
                         f"{section} = []\n" + original):
                with self.subTest(section=section, text=text[-40:]):
                    self.file.write_text(text)
                    with self.assertRaisesRegex(ConfigError, re.escape(section)):
                        load(self.file)
            self.file.write_text(original)

    def test_included_fragments_override_each_section(self):
        original = self.file.read_text()
        for section, _, expected, bounds in _POLICIES:
            with self.subTest(section=section):
                overrides = {}
                for field, default in expected.items():
                    low, high = bounds[field]
                    overrides[field] = default + 1 if default < high else default - 1
                lines = "".join(f"{field} = {value}\n" for field, value in overrides.items())
                fragment = f"{section}.toml"
                (self.file.parent / fragment).write_text(f"[{section}]\n{lines}")
                self.file.write_text(f'include = ["{fragment}"]\n' + original)
                actual = dataclasses.asdict(getattr(load(self.file), section))
                self.assertEqual(actual, overrides)
        self.file.write_text(original)
