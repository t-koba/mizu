"""Installer configuration safety across staging and activation."""
import importlib.util
import io
import json
import sys
import tempfile
import unittest
from contextlib import nullcontext, redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import patch

from support import ROOT


SPEC = importlib.util.spec_from_file_location("configuration_installer", ROOT / "scripts/install.py")
INSTALLER = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(INSTALLER)


class InstallerConfiguration(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.file = self.root / "config.toml"
        self.file.write_text('''data_dir = "state"
[limits]
free_disk_mb = 0
[engines.codex]
command = ["codex"]
[profiles.test]
engine = "codex"
session = "ephemeral"
provider = "test-provider"
model = "test-model"
[roles.worker]
profile = "test"
policy = "policy.md"
capabilities = ["finish"]
[queues.notes]
write = ["operator"]
read = ["operator"]
''', encoding="utf-8")
        (self.root / "policy.md").write_text("Fixture policy.\n", encoding="utf-8")
        self.prefix = self.root / "install"
        self.current = self.prefix / "current"
        self.source = self.root / "source"
        launcher = self.source / "bin/mizu"
        launcher.parent.mkdir(parents=True)
        launcher.write_text('print("test version")\n', encoding="utf-8")

    def run_installer(self, *args, config=None):
        out, err = io.StringIO(), io.StringIO()
        argv = ["install.py", "--prefix", str(self.prefix), "--bin-dir", str(self.root / "bin"),
                "--config", str(config or self.file), "--core-only", *args]
        with (patch.object(sys, "argv", argv), patch.object(INSTALLER, "ROOT", self.source),
              patch.object(INSTALLER, "source_manifest",
                           lambda root=self.source: INSTALLER.distribution_manifest(root)),
              patch.object(INSTALLER._platform, "is_root", return_value=False),
              patch.object(INSTALLER, "active_service_units", return_value=[]),
              patch.object(INSTALLER, "command"),
              redirect_stdout(out), redirect_stderr(err)):
            code = INSTALLER.main()
        return code, out.getvalue(), err.getvalue()

    def install(self, *args, config=None):
        code, out, err = self.run_installer(*args, config=config)
        self.assertEqual(code, 0, err)
        self.assertEqual(err, "")
        return json.loads(out)

    def test_empty_and_unavailable_config_preview_does_not_activate(self):
        self.assertEqual(self.install("--stage-only")["status"], "staged")
        self.file.write_bytes(b"invalid config")
        self.assertEqual(self.install("--stage-only")["status"], "staged")
        self.assertFalse(self.current.is_symlink())

    def assert_config_unavailable(self, config):
        with (patch.object(INSTALLER, "recover_link", side_effect=AssertionError("link recovery")),
              patch.object(INSTALLER, "link_atomically", side_effect=AssertionError("link switch")),
              patch.object(INSTALLER, "configure", side_effect=AssertionError("config creation"))):
            preview = self.install("--stage-only", config=config)
            with self.subTest(args=("--stage-only",)):
                self.assertEqual(preview["status"], "staged")
            for args in (("--promote", preview["release"]), ("--activate",)):
                with self.subTest(args=args):
                    code, out, err = self.run_installer(*args, config=config)
                    self.assertEqual(code, INSTALLER.Denied.code)
                    self.assertEqual(out, "")
                    self.assertEqual(json.loads(err), {"error": "Installer configuration is unavailable or unreadable"})

    def test_dangling_config_symlink_is_unavailable_and_refuses_promotion(self):
        target = self.root / "missing.toml"
        link = self.root / "config-link.toml"
        link.symlink_to(target)
        self.assert_config_unavailable(link)
        self.assertFalse(target.exists())

    def test_readable_config_symlink_is_usable_without_recreating_config(self):
        link = self.root / "config-link.toml"
        link.symlink_to(self.file)
        with (patch.object(INSTALLER, "link_atomically") as switch,
              patch.object(INSTALLER, "configure", side_effect=AssertionError("config creation"))):
            self.assertEqual(self.install("--stage-only", config=link)["status"], "staged")
            switch.assert_not_called()
            self.assertEqual(self.install("--activate", config=link)["status"], "promoted")
            self.assertEqual(switch.call_count, 2)

    def test_missing_config_allows_first_install(self):
        missing = self.root / "missing.toml"
        with (patch.object(INSTALLER, "link_atomically") as switch,
              patch.object(INSTALLER, "configure", return_value={"status": "created"}) as configure):
            self.assertEqual(self.install("--stage-only", config=missing)["status"], "staged")
            switch.assert_not_called()
            configure.assert_not_called()
            activation = self.install(config=missing)
            self.assertEqual(activation["status"], "promoted")
            self.assertEqual(activation["configuration"], {"status": "created"})
            self.assertEqual(switch.call_count, 2)
            configure.assert_called_once_with(missing, None)

    def test_config_stat_denial_is_unavailable_and_refuses_promotion(self):
        original_lstat = Path.lstat

        def denied_config_lstat(path, *args, **kwargs):
            if path == self.file:
                raise PermissionError(13, "Permission denied", str(path))
            return original_lstat(path, *args, **kwargs)

        with patch.object(Path, "lstat", new=denied_config_lstat):
            self.assert_config_unavailable(self.file)

    def test_config_read_denial_after_stat_is_private_and_refuses_promotion(self):
        original_open = Path.open

        def denied_config_open(path, *args, **kwargs):
            if path == self.file:
                raise PermissionError(13, "Permission denied", str(path))
            return original_open(path, *args, **kwargs)

        self.file.chmod(0)
        self.addCleanup(self.file.chmod, 0o600)
        self.assertEqual(INSTALLER._configuration_state(self.file), "file")
        try:
            with self.file.open("rb"):
                pass
        except PermissionError:
            read_denial = nullcontext()
        else:
            read_denial = patch.object(Path, "open", new=denied_config_open)
        with read_denial:
            self.assert_config_unavailable(self.file)
