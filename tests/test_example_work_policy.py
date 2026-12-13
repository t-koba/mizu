"""Keep the development wait-resolution policy project-scoped and valid."""
from pathlib import Path
import tomllib
import unittest

import support  # noqa: F401 (puts src on the path)
from mizu.errors import ConfigError
from mizu.project import check_project_settings

ROOT = Path(__file__).resolve().parents[1]
POLICY = ROOT / "examples" / "development" / "work_policy.toml"


class DevelopmentWorkPolicyTests(unittest.TestCase):
    def test_policy_fragment_defaults_to_reopen_and_accepts_manual(self):
        fragment = tomllib.loads(POLICY.read_text(encoding="utf-8"))
        self.assertEqual(fragment.pop("object_wait_chain_limit"), 64)  # userland only
        self.assertEqual(fragment.pop("admission_rows"), 32)
        self.assertEqual(fragment.pop("admission_bytes"), 1048576)
        for kind in ("object", "fact", "proposal", "ci"):
            self.assertEqual(fragment.pop(f"ready_{kind}_budget"), 64)
        self.assertEqual(fragment, {"work_item_wait_resolution": "reopen",
                                      "published_content_change": {"register": True, "reopen": True,
                                                                   "sole_writer_actionable": True}})
        check_project_settings({"roles": ["worker"], **fragment})
        check_project_settings({"roles": ["worker"], "work_item_wait_resolution": "manual"})

    def test_subscription_requires_exact_boolean_flags(self):
        flags = {"register": False, "reopen": False, "sole_writer_actionable": False}
        for bad in (None, [], {"register": True}, {**flags, "extra": True},
                    {**flags, "register": 1}, {**flags, "reopen": "false"}):
            with self.subTest(bad=bad), self.assertRaises(ConfigError):
                check_project_settings({"roles": ["worker"], "published_content_change": bad})
