"""Bootstrap deployment selection fails closed and defaults to the shipped one."""
import os
import unittest
from unittest.mock import patch

from mizu.config import shipped_deployment
from mizu_development import project_config
from mizu.errors import ConfigError


class DeploymentSelectionTests(unittest.TestCase):
    def test_default_is_the_shipped_development_deployment(self):
        with patch.dict(os.environ):
            os.environ.pop("MIZU_DEPLOYMENT", None)
            self.assertIs(shipped_deployment(), project_config)

    def test_missing_driver_hook_refuses_before_loading_project_input(self):
        with patch.dict(os.environ, {"MIZU_DEPLOYMENT": project_config.__name__}), \
                patch.object(project_config.driver_config, "parse", None), \
                self.assertRaisesRegex(ConfigError, "driver_config.parse"):
            shipped_deployment()

    def test_unloadable_empty_or_incomplete_deployment_refuses(self):
        cases = (("no.such.module", "cannot be loaded"),
                 ("  ", "MIZU_DEPLOYMENT is empty"),
                 ("os", "lacks required interface"))
        for name, message in cases:
            with self.subTest(name=name), \
                    patch.dict(os.environ, {"MIZU_DEPLOYMENT": name}), \
                    self.assertRaisesRegex(ConfigError, message):
                shipped_deployment()
