"""Doctor and the installer report queue migration without changing it."""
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
from mizu import doctor
from mizu.config import load
from mizu.fs import write_json
from mizu.kernel import QueueStore


SPEC = importlib.util.spec_from_file_location("migration_report_installer", ROOT / "scripts/install.py")
INSTALLER = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(INSTALLER)


class QueueMigrationReports(unittest.TestCase):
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
        self.config = load(self.file)
        self.projects = self.config.data / "projects"
        self.prefix = self.root / "install"
        self.current = self.prefix / "current"
        self.source = self.root / "source"
        launcher = self.source / "bin/mizu"
        launcher.parent.mkdir(parents=True)
        launcher.write_text('print("test version")\n', encoding="utf-8")

    def doctor_report(self):
        # Stub only host-dependent capability checks, not the migration or project reads.
        with patch.multiple(doctor, service_units=lambda: {}, container_runtime=lambda _: {},
                            sandbox_image=lambda _: "test image", engine_contract=lambda *_: {}):
            result = doctor.check(self.config)
        self.assertTrue(result["ok"], result["checks"])
        return result["queue_identity_migration"]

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

    def test_progress_matches_stage_preview_and_promotion_without_project_mutation(self):
        sample = self.projects / "sample"
        store = QueueStore(sample, self.config.queues)
        store.append("notes", {"text": "fixture"}, "operator", now="2026-01-01T00:00:00+00:00")
        write_json(sample / "queues/identity-migration.json", {
            "at": "2026-01-01T00:00:00+00:00", "done": False, "scan": {"notes": 1},
        })
        broken = self.projects / "broken" / "queues"
        broken.mkdir(parents=True)
        (broken / "identity-migration.json").write_bytes(b"not json")
        old = self.prefix / "releases/old"
        old.mkdir(parents=True)
        self.current.symlink_to(old, target_is_directory=True)

        def project_tree():
            return {path.relative_to(self.projects):
                    (path.read_bytes(), path.stat().st_mtime_ns) if path.is_file() else None
                    for path in self.projects.rglob("*")}

        before = project_tree()
        report = self.doctor_report()
        self.assertEqual(report, {"status": "available", "projects": {
            "broken": {"status": "unavailable", "progress": None},
            "sample": {"status": "pending", "progress": {
                "legacy_ids_remaining": False, "next_sequence_by_queue": {"notes": 1},
            }},
        }})
        stage = self.install("--stage-only")
        self.assertEqual(stage["status"], "staged")
        self.assertEqual(stage["queue_identity_migration"], report)
        self.assertTrue(self.current.is_symlink())
        self.assertTrue(self.current.samefile(old))
        self.assertEqual(project_tree(), before)

        promoted = self.install("--promote", stage["release"])
        self.assertEqual(promoted["status"], "promoted")
        self.assertEqual(promoted["queue_identity_migration"], report)
        self.assertTrue(self.current.is_symlink())
        self.assertTrue(self.current.samefile(Path(stage["release"])))
        self.assertEqual(project_tree(), before)

    def test_empty_and_unavailable_config_preview_does_not_activate(self):
        empty = {"status": "available", "projects": {}}
        self.assertEqual(self.doctor_report(), empty)
        self.assertEqual(self.install("--stage-only")["queue_identity_migration"], empty)
        self.file.write_bytes(b"invalid config")
        self.assertEqual(self.install("--stage-only")["queue_identity_migration"],
                         {"status": "unavailable", "projects": {}})
        self.assertFalse(self.current.is_symlink())

    def assert_config_unavailable(self, config):
        with (patch.object(INSTALLER, "recover_link", side_effect=AssertionError("link recovery")),
              patch.object(INSTALLER, "link_atomically", side_effect=AssertionError("link switch")),
              patch.object(INSTALLER, "configure", side_effect=AssertionError("config creation"))):
            preview = self.install("--stage-only", config=config)
            with self.subTest(args=("--stage-only",)):
                self.assertEqual(preview["queue_identity_migration"], {"status": "unavailable", "projects": {}})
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
        report = {"status": "available", "projects": {}}
        with (patch.object(INSTALLER, "link_atomically") as switch,
              patch.object(INSTALLER, "configure", side_effect=AssertionError("config creation"))):
            self.assertEqual(self.install("--stage-only", config=link)["queue_identity_migration"], report)
            switch.assert_not_called()
            self.assertEqual(self.install("--activate", config=link)["queue_identity_migration"], report)
            self.assertEqual(switch.call_count, 2)

    def test_missing_config_allows_first_install(self):
        missing = self.root / "missing.toml"
        report = {"status": "not_configured", "projects": {}}
        with (patch.object(INSTALLER, "link_atomically") as switch,
              patch.object(INSTALLER, "configure", return_value={"status": "created"}) as configure):
            self.assertEqual(self.install("--stage-only", config=missing)["queue_identity_migration"], report)
            switch.assert_not_called()
            configure.assert_not_called()
            activation = self.install(config=missing)
            self.assertEqual(activation["queue_identity_migration"], report)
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
        original_read = Path.read_bytes

        def denied_config_read(path):
            if path == self.file:
                raise PermissionError(13, "Permission denied", str(path))
            return original_read(path)

        self.file.chmod(0)
        self.addCleanup(self.file.chmod, 0o600)
        self.assertEqual(INSTALLER._configuration_state(self.file), "file")
        try:
            self.file.read_bytes()
        except PermissionError:
            read_denial = nullcontext()
        else:
            read_denial = patch.object(Path, "read_bytes", new=denied_config_read)
        with read_denial:
            self.assert_config_unavailable(self.file)

    def test_preview_ignores_hidden_invalid_and_linked_projects(self):
        outside = self.root / "outside"
        outside.mkdir()
        for name in (".hidden", "invalid name", "safe"):
            (self.projects / name).mkdir(parents=True)
        (self.projects / "linked").symlink_to(outside, target_is_directory=True)
        (self.projects / "file").write_bytes(b"not a directory")
        report = self.install("--stage-only")["queue_identity_migration"]
        self.assertEqual(report, {"status": "available", "projects": {
            "safe": {"status": "not_started", "progress": None},
        }})
