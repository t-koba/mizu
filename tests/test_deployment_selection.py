"""Bootstrap deployment selection fails closed and defaults to the shipped one."""
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from mizu.config import shipped_deployment
from mizu_development import project_config
from mizu.errors import ConfigError


class DeploymentSelectionTests(unittest.TestCase):
    def test_default_is_the_shipped_development_deployment(self):
        with patch.dict(os.environ):
            os.environ.pop("MIZU_DEPLOYMENT", None)
            self.assertIs(shipped_deployment(), project_config)

    def test_environment_selects_the_deployment_module(self):
        with patch.dict(os.environ, {"MIZU_DEPLOYMENT": "mizu_development.project_config"}):
            self.assertIs(shipped_deployment(), project_config)

    def test_environment_can_select_another_installed_deployment(self):
        with tempfile.TemporaryDirectory() as directory:
            Path(directory, "alt_deployment.py").write_text(
                "ROOT_KEYS = frozenset()\nCAPABILITIES = frozenset()\n"
                "class Role: pass\nclass Config: pass\n"
                "def record_kinds(value): return value\n"
                "def parse_queue_consumers(value, queues, roles): return {}\n"
                "driver_config = None\n")
            sys.path.insert(0, directory)
            self.addCleanup(sys.path.remove, directory)
            self.addCleanup(sys.modules.pop, "alt_deployment", None)
            with patch.dict(os.environ, {"MIZU_DEPLOYMENT": "alt_deployment"}):
                self.assertIs(shipped_deployment(), sys.modules["alt_deployment"])

    def test_unloadable_empty_or_incomplete_deployment_refuses(self):
        cases = (("no.such.module", "cannot be loaded"),
                 ("  ", "MIZU_DEPLOYMENT is empty"),
                 ("os", "lacks required interface"))
        for name, message in cases:
            with self.subTest(name=name), \
                    patch.dict(os.environ, {"MIZU_DEPLOYMENT": name}), \
                    self.assertRaisesRegex(ConfigError, message):
                shipped_deployment()
