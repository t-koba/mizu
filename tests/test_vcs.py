"""M1 step 1: [vcs] trusted-adapter configuration. Offline only."""
import unittest
from support import Fixture
from mizu_development import vcs
from mizu.config import load
from mizu.errors import ConfigError
from mizu_development import vcs_responses


def replace_vcs_setting(text, name, old, new):
    """Replace one option only inside the top-level [vcs] table."""
    start = text.index("[vcs]") + len("[vcs]")
    end = text.find("\n[", start)
    if end < 0:
        end = len(text)
    section = text[start:end]
    setting = f"{name} = {old}"
    if setting not in section:
        raise AssertionError(f"missing [vcs] setting: {setting}")
    return text[:start] + section.replace(setting, f"{name} = {new}", 1) + text[end:]


class VcsConfigTests(Fixture):
    def test_defaults_keep_existing_configs_loading(self):
        self.assertEqual(self.config.vcs["command"], [])
        self.assertEqual(self.config.vcs["timeout_seconds"], 20)
        self.assertEqual(self.config.vcs["max_bytes"], 524288)
        self.assertEqual(self.config.vcs["diagnostic_bytes"], 2048)
        self.assertEqual(self.config.vcs["wait_driver"], "")

    def test_example_config_documents_vcs(self):
        from support import ROOT
        example = (ROOT / "config/config.example.toml").read_text()
        self.assertIn("[vcs]", example)
        self.assertIn("timeout_seconds", example)
        self.assertIn("max_bytes", example)
        self.assertIn("diagnostic_bytes", example)
        self.assertIn('wait_driver = ""', example)

    def test_unknown_vcs_keys_fail(self):
        path = self.root / "config/bad-vcs.toml"
        base = self.file.read_text()
        assert "[vcs]" in base
        path.write_text(base.replace("[vcs]", "[vcs]\nunknown_key = 1"))
        with self.assertRaises(ConfigError):
            load(path)

    def test_bad_argv_refused(self):
        for bad in ('command = [""]', 'command = ["ok\\nbad"]',
                    'command = "vcs"'):
            path = self.root / "config/bad-argv.toml"
            base = self.file.read_text()
            assert "command = []" in base
            path.write_text(base.replace("command = []", bad, 1))
            with self.assertRaises(ConfigError, msg=bad):
                load(path)

    def test_bounds_refused(self):
        for key, value in (("timeout_seconds", 0), ("max_bytes", 0),
                           ("timeout_seconds", 16777217), ("max_bytes", 99999999),
                           ("diagnostic_bytes", -1), ("diagnostic_bytes", 8193)):
            path = self.root / "config/bad-bound.toml"
            base = self.file.read_text()
            lines = base.splitlines()
            out = []
            in_vcs = False
            for line in lines:
                if line.strip() == "[vcs]":
                    in_vcs = True
                    out.append(line)
                    continue
                if in_vcs and line.startswith(key + " ="):
                    continue
                if line.startswith("[") and in_vcs:
                    in_vcs = False
                    out.append(f"{key} = {value}")
                out.append(line)
            # ensure override present
            text = "\n".join(out)
            if f"{key} = {value}" not in text:
                text = text.replace("[vcs]", f"[vcs]\n{key} = {value}")
            path.write_text(text + "\n")
            with self.assertRaises(ConfigError, msg=f"{key}={value}"):
                load(path)

    def test_valid_vcs_loads(self):
        path = self.root / "config/good-vcs.toml"
        base = self.file.read_text()
        text = replace_vcs_setting(base, "command", "[]", '["vcs-adapter"]')
        text = replace_vcs_setting(text, "timeout_seconds", "20", "5")
        text = replace_vcs_setting(text, "max_bytes", "524288", "1024")
        assert text != base
        path.write_text(text)
        config = load(path)
        self.assertEqual(list(config.vcs["command"]), ["vcs-adapter"])
        self.assertEqual(config.vcs["timeout_seconds"], 5)
        self.assertEqual(config.vcs["max_bytes"], 1024)

    def test_active_polling_requires_a_host_only_wait_driver(self):
        path = self.root / "config/active-vcs.toml"
        text = replace_vcs_setting(self.file.read_text(), "command", "[]", '["vcs-adapter"]')
        text = replace_vcs_setting(text, "poll_enabled", "false", "true")
        path.write_text(text)
        with self.assertRaisesRegex(ConfigError, "explicit host-only vcs.wait_driver"):
            load(path)

        text = replace_vcs_setting(text, "wait_driver", '""', '"vcs_wait"')
        text += '\n[drivers.vcs_wait]\ncommand = ["vcs-wait-adapter"]\ntimeout_seconds = 15\n'
        path.write_text(text)
        config = load(path)
        self.assertEqual(config.vcs["wait_driver"], "vcs_wait")
        self.assertIsNone(config.drivers["vcs_wait"].observation_queue)
        self.assertEqual(config.drivers["vcs_wait"].roles, ())

        text = text.replace('[drivers.vcs_wait]\ncommand = ["vcs-wait-adapter"]\ntimeout_seconds = 15',
                            '[drivers.vcs_wait]\ncommand = ["vcs-wait-adapter"]\ntimeout_seconds = 16')
        path.write_text(text)
        with self.assertRaisesRegex(ConfigError, "must not exceed poll_status_timeout_seconds"):
            load(path)

    def test_unknown_root_keys_still_fail(self):
        path = self.root / "config/bad-root.toml"
        path.write_text(self.file.read_text() + '\n[unknown_table]\nx = 1\n')
        with self.assertRaises(ConfigError):
            load(path)


class VcsStatusRunTests(unittest.TestCase):
    def test_nonempty_status_runs_are_validated_and_normalized(self):
        runs = [
            {"run_id": "queued-123", "sha": "a" * 40,
             "status": "queued", "conclusion": None},
            {"run_id": "completed-456", "sha": "b" * 40,
             "status": "completed", "conclusion": "success"},
        ]
        self.assertEqual(vcs_responses.parse_status_runs({"runs": runs}), runs)


if __name__ == "__main__":
    raise SystemExit(unittest.main())
