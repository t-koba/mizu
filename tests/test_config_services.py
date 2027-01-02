"""Systemd deployment timing and example configuration checks."""
import subprocess
import sys
from pathlib import Path

from support import Fixture
from mizu.config import (DEFAULT_SERVICE_DEFINITION_BYTES, MAX_SERVICE_DEFINITION_BYTES,
                         MAX_SYSTEMD_VERIFY_TIMEOUT_SECONDS, service_settings)
from mizu.errors import ConfigError


class ServiceSettingsTests(Fixture):
    def test_maximum_timeout_is_representable_by_subprocess(self):
        result = subprocess.run(
            [sys.executable, "-c", "import time; time.sleep(0.05)"],
            capture_output=True, timeout=MAX_SYSTEMD_VERIFY_TIMEOUT_SECONDS)
        self.assertEqual(result.returncode, 0)

    def test_definition_limit_is_configurable_and_bounded(self):
        self.assertEqual(service_settings({}).max_definition_bytes,
                         DEFAULT_SERVICE_DEFINITION_BYTES)
        self.assertEqual(service_settings({"max_definition_bytes": 4096}).max_definition_bytes,
                         4096)
        at_ceiling = service_settings({"max_definition_bytes": MAX_SERVICE_DEFINITION_BYTES})
        self.assertEqual(at_ceiling.max_definition_bytes, MAX_SERVICE_DEFINITION_BYTES)
        for value in (0, MAX_SERVICE_DEFINITION_BYTES + 1):
            with self.subTest(value=value), self.assertRaises(ConfigError):
                service_settings({"max_definition_bytes": value})

    def test_example_documents_optional_service_defaults(self):
        example = Path(__file__).resolve().parents[1] / "config" / "config.example.toml"
        text = example.read_text(encoding="utf-8")
        self.assertIn("# [services]", text)
        self.assertIn("# max_definition_bytes = 1048576", text)
        self.assertIn("# systemd_restart_delay_seconds = 15", text)
        self.assertIn("# systemd_stop_timeout_seconds = 45", text)
        self.assertIn("# systemd_verify_timeout_seconds = 60", text)
        self.assertIn("# check_recovery_interval_seconds = 30 # 1-86400", text)
