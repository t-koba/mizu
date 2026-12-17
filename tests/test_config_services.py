"""Systemd deployment timing and example configuration checks."""
import subprocess
import sys
from pathlib import Path

from support import Fixture
from mizu.config import MAX_SYSTEMD_VERIFY_TIMEOUT_SECONDS


class ServiceSettingsTests(Fixture):
    def test_maximum_timeout_is_representable_by_subprocess(self):
        result = subprocess.run(
            [sys.executable, "-c", "import time; time.sleep(0.05)"],
            capture_output=True, timeout=MAX_SYSTEMD_VERIFY_TIMEOUT_SECONDS)
        self.assertEqual(result.returncode, 0)

    def test_example_documents_the_optional_systemd_defaults(self):
        example = Path(__file__).resolve().parents[1] / "config" / "config.example.toml"
        text = example.read_text(encoding="utf-8")
        self.assertIn("# [services]", text)
        self.assertIn("# systemd_restart_delay_seconds = 15", text)
        self.assertIn("# systemd_stop_timeout_seconds = 45", text)
        self.assertIn("# systemd_verify_timeout_seconds = 60", text)
        self.assertIn("# check_recovery_interval_seconds = 30 # 1-86400", text)
