"""Doctor and the installer report queue migration without changing it."""
import importlib.util
import io
import json
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from types import SimpleNamespace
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

    def install(self, *args, config=None):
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
        self.assertEqual(code, 0, err.getvalue())
        return json.loads(out.getvalue())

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
        missing = self.root / "missing.toml"
        self.assertEqual(self.install("--stage-only", config=missing)["queue_identity_migration"],
                         {"status": "not_configured", "projects": {}})
        self.assertFalse(missing.exists())
        with INSTALLER.stopped(missing) as (config, projects):
            self.assertIsNone(config)
            self.assertEqual(projects, [])
        self.file.write_bytes(b"invalid config")
        self.assertEqual(self.install("--stage-only")["queue_identity_migration"],
                         {"status": "unavailable", "projects": {}})
        self.assertFalse(self.current.is_symlink())

    def test_unreadable_config_is_unavailable_and_refuses_promotion(self):
        old = self.prefix / "releases/old"
        release = self.prefix / "releases/new"
        old.mkdir(parents=True)
        release.mkdir()
        (release / "installation.json").write_text("{}", encoding="utf-8")
        self.current.symlink_to(old, target_is_directory=True)
        args = SimpleNamespace(prefix=self.prefix, bin_dir=self.root / "bin",
                               config=self.file, allow_mode_change=False)
        original_lstat = Path.lstat

        def denied_config_lstat(path, *args, **kwargs):
            if path == self.file:
                raise PermissionError("private fixture path")
            return original_lstat(path, *args, **kwargs)

        with patch.object(Path, "lstat", new=denied_config_lstat):
            self.assertEqual(INSTALLER.staged_migration_report(self.file),
                             {"status": "unavailable", "projects": {}})
            with (patch.object(INSTALLER, "verify_release", return_value={}),
                  patch.object(INSTALLER, "command"),
                  self.assertRaisesRegex(INSTALLER.Denied, "configuration.*unreadable")):
                INSTALLER.promote(args, release)
        self.assertTrue(self.current.is_symlink())
        self.assertEqual(self.current.resolve(), old.resolve())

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
