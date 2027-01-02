"""Doctor runner diagnosis is scoped explicitly, never inferred from roles.

A project can grant ``check_job`` with no runner installed, leaving its queue
empty without a visible defect. A selected project's missing Linux runner
units fail with their exact names; macOS/Windows runners are operator-managed
and report ``not_run``. Without an explicit project selection, shared project
data cannot establish which configuration operates which project, even when
role names match, so the diagnostic is unscoped rather than a health claim.
Selected projects with roles outside the supplied configuration are unjudged;
malformed selected settings still fail closed.
"""
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from support import Fixture
from mizu import doctor
from mizu_development import project_config
from mizu.errors import ConfigError


def make_config(root: Path, grants=()) -> SimpleNamespace:
    """A minimal config: ``grants`` names the roles holding check_job."""
    roles = {
        "worker": SimpleNamespace(capabilities=("check_job",) if "worker" in grants else ()),
        "reviewer": SimpleNamespace(capabilities=("check_job",) if "reviewer" in grants else ()),
    }
    return SimpleNamespace(data=root, roles=roles, deployment=project_config)


def write_project(root: Path, name: str, roles) -> Path:
    target = root / "projects" / name
    target.mkdir(parents=True, exist_ok=True)
    if isinstance(roles, str):
        (target / "project.toml").write_text(roles, encoding="utf-8")
    else:
        (target / "project.toml").write_text(
            "roles = [%s]\n" % ", ".join('"%s"' % role for role in roles),
            encoding="utf-8")
    return target


class CheckRunnerDoctorTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="mizu-check-runner-")
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.units = self.root / "units"
        self.units.mkdir()

    def test_unscoped_diagnostic_does_not_claim_runner_health(self):
        config = make_config(self.root, grants={"worker"})
        write_project(self.root, "demo", ["worker"])
        report = doctor.check_runner(config, self.units, system="linux")
        self.assertEqual(report["state"], "unscoped")
        self.assertEqual(report["scope"], "none")
        self.assertEqual(report["projects"], [])
        self.assertIn("--project PROJECT", report["detail"])
        row = doctor.check_runner_row(config, self.units, system="linux")
        self.assertEqual((row["name"], row["status"]), ("check-job runner", "not_run"))
        self.assertEqual(row["details"]["state"], "unscoped")

    def test_selected_project_without_grant_is_not_run(self):
        config = make_config(self.root, grants=set())
        write_project(self.root, "demo", ["worker"])
        report = doctor.check_runner(config, self.units, project="demo", system="linux")
        self.assertEqual(report["state"], "no_grant")
        self.assertEqual(report["scope"], "selected")
        self.assertEqual(report["projects"], ["demo"])
        row = doctor.check_runner_row(config, self.units, project="demo", system="linux")
        self.assertEqual(row["status"], "not_run")

    def test_per_project_lineage_target_is_valid_project_metadata(self):
        config = make_config(self.root, grants={"worker"})
        text = ('roles = ["worker"]\n'
                'verify = []\n'
                '[vcs.lineage_target]\n'
                'repository = "' + "1" * 64 + '"\n'
                'remote = "origin"\n'
                'target_ref = "refs/heads/main"\n'
                'version = 1\n')
        write_project(self.root, "demo", text)
        self.assertEqual(doctor._check_job_project(config, "demo"), (True, False))

    def test_missing_selected_linux_units_fail_with_exact_names(self):
        config = make_config(self.root, grants={"worker"})
        write_project(self.root, "demo", ["worker"])
        with self.assertRaises(ConfigError) as caught:
            doctor.check_runner(config, self.units, project="demo", system="linux")
        message = str(caught.exception)
        self.assertIn("mizu-4-demo-checks.service", message)
        self.assertIn("mizu-4-demo-checks.path", message)
        self.assertIn("mizu-4-demo-checks.timer", message)
        row = doctor.check_runner_row(config, self.units, project="demo", system="linux")
        self.assertEqual(row["status"], "fail")
        self.assertIn("mizu-4-demo-checks.path", row["details"])

    def test_partial_selected_linux_units_still_fail_on_the_missing_ones(self):
        from mizu.services import check_runner_units
        config = make_config(self.root, grants={"worker"})
        write_project(self.root, "demo", ["worker"])
        service, path, timer = check_runner_units("demo")
        (self.units / service).write_text("unit", encoding="utf-8")
        with self.assertRaises(ConfigError) as caught:
            doctor.check_runner(config, self.units, project="demo", system="linux")
        message = str(caught.exception)
        self.assertIn(path, message)
        self.assertIn(timer, message)

    def test_complete_selected_linux_units_pass_and_report_definitions(self):
        from mizu.services import check_runner_units
        config = make_config(self.root, grants={"worker"})
        write_project(self.root, "demo", ["worker"])
        expected = sorted(check_runner_units("demo"))
        for unit in expected:
            (self.units / unit).write_text("unit", encoding="utf-8")
        report = doctor.check_runner(config, self.units, project="demo", system="linux")
        self.assertEqual(report["state"], "ready")
        self.assertEqual(report["scope"], "selected")
        self.assertEqual(report["projects"], ["demo"])
        self.assertEqual(sorted(report["units"]), expected)
        row = doctor.check_runner_row(config, self.units, project="demo", system="linux")
        self.assertEqual(row["status"], "pass")

    def test_service_units_refuse_valid_definition_over_configured_limit(self):
        import shlex

        executable = self.units / "runner"
        executable.write_bytes(b"")
        unit = self.units / "mizu-large.service"
        prefix = "[Service]\nExecStart=" + shlex.quote(executable.as_posix()) + "\n#"
        maximum = len(prefix.encode()) + 64
        unit.write_bytes((prefix + "x" * 65).encode("utf-8"))
        self.assertEqual(unit.stat().st_size, maximum + 1)
        with self.assertRaisesRegex(ConfigError, "services.max_definition_bytes"):
            doctor.service_units(self.units, system="linux", max_definition_bytes=maximum)

    def test_manual_platforms_are_not_run_without_touching_units(self):
        config = make_config(self.root, grants={"worker"})
        write_project(self.root, "demo", ["worker"])
        missing = self.root / "does-not-exist"
        for system in ("macos", "windows"):
            report = doctor.check_runner(config, missing, project="demo", system=system)
            self.assertEqual(report["state"], "manual")
            self.assertEqual(report["projects"], ["demo"])
            self.assertIn("operator-managed", report["detail"])
            self.assertIn("check-jobs", report["detail"])
            # The manual diagnostic never consults the unit directory, so a
            # missing directory still reports not_run rather than failing.
            row = doctor.check_runner_row(config, missing, project="demo", system=system)
            self.assertEqual(row["status"], "not_run")
            self.assertIn("operator-managed", str(row["details"]))

    def test_selected_malformed_settings_fail_closed_and_name_the_project(self):
        config = make_config(self.root, grants={"worker"})
        write_project(self.root, "demo", "{not toml")
        with self.assertRaises(ConfigError) as caught:
            doctor.check_runner(config, self.units, project="demo", system="linux")
        self.assertIn("demo", str(caught.exception))
        row = doctor.check_runner_row(config, self.units, project="demo", system="linux")
        self.assertEqual(row["status"], "fail")
        self.assertIn("demo", row["details"])

    def test_selected_project_with_unknown_role_is_unjudged(self):
        config = make_config(self.root, grants={"worker"})
        write_project(self.root, "other", ["specialist"])
        report = doctor.check_runner(config, self.units, project="other", system="linux")
        self.assertEqual(report["state"], "unjudged")
        self.assertEqual(report["unjudged_projects"], ["other"])
        self.assertIn("owner is not established here", report["detail"])
        row = doctor.check_runner_row(config, self.units, project="other", system="linux")
        self.assertEqual(row["status"], "not_run")

    def test_shared_role_names_do_not_define_project_scope(self):
        from mizu.services import check_runner_units
        config_with_grant = make_config(self.root, grants={"worker"})
        config_without_grant = make_config(self.root, grants=set())
        write_project(self.root, "with-checks", ["worker"])
        write_project(self.root, "without-checks", ["worker"])
        for unit in check_runner_units("with-checks"):
            (self.units / unit).write_text("unit", encoding="utf-8")

        unscoped = doctor.check_runner(config_with_grant, self.units, system="linux")
        self.assertEqual(unscoped["state"], "unscoped")
        self.assertEqual(unscoped["projects"], [])
        with_checks = doctor.check_runner(
            config_with_grant, self.units, project="with-checks", system="linux")
        self.assertEqual((with_checks["state"], with_checks["projects"]),
                         ("ready", ["with-checks"]))
        without_checks = doctor.check_runner(
            config_without_grant, self.units, project="without-checks", system="linux")
        self.assertEqual((without_checks["state"], without_checks["projects"]),
                         ("no_grant", ["without-checks"]))

    def test_unselected_project_does_not_affect_selected_missing_runner(self):
        config = make_config(self.root, grants={"worker"})
        write_project(self.root, "a-unjudged", ["specialist"])
        write_project(self.root, "z-demo", ["worker"])
        with self.assertRaises(ConfigError) as caught:
            doctor.check_runner(config, self.units, project="z-demo", system="linux")
        message = str(caught.exception)
        self.assertIn("mizu-6-z-demo-checks.service", message)
        self.assertNotIn("a-unjudged", message)
        row = doctor.check_runner_row(config, self.units, project="z-demo", system="linux")
        self.assertEqual(row["status"], "fail")
        self.assertIn("mizu-6-z-demo-checks.service", row["details"])
        self.assertNotIn("a-unjudged", str(row["details"]))

    def test_empty_selected_project_roles_fail_closed(self):
        config = make_config(self.root, grants={"worker"})
        write_project(self.root, "demo", [])
        with self.assertRaises(ConfigError) as caught:
            doctor.check_runner(config, self.units, project="demo", system="linux")
        self.assertIn("demo", str(caught.exception))
        self.assertIn("Project roles", str(caught.exception))

    def test_unknown_selected_project_settings_key_fail_closed(self):
        config = make_config(self.root, grants={"worker"})
        write_project(self.root, "demo", 'roles = ["worker"]\nmisspelled = true\n')
        with self.assertRaises(ConfigError) as caught:
            doctor.check_runner(config, self.units, project="demo", system="linux")
        self.assertIn("demo", str(caught.exception))
        self.assertIn("Unknown keys", str(caught.exception))

    def test_selected_project_toml_directory_is_not_ignored(self):
        config = make_config(self.root, grants={"worker"})
        project = self.root / "projects" / "demo"
        (project / "project.toml").mkdir(parents=True)
        with self.assertRaises(ConfigError) as caught:
            doctor.check_runner(config, self.units, project="demo", system="linux")
        self.assertIn("demo", str(caught.exception))

    def test_symlink_project_directory_fails_closed(self):
        config = make_config(self.root, grants={"worker"})
        projects = self.root / "projects"
        projects.mkdir()
        target = self.root / "external-project"
        target.mkdir()
        (target / "project.toml").write_text('roles = ["worker"]\n', encoding="utf-8")
        try:
            (projects / "demo").symlink_to(target, target_is_directory=True)
        except OSError as exc:
            self.skipTest(f"directory symlinks unavailable: {exc}")
        with self.assertRaises(ConfigError) as caught:
            doctor.check_runner(config, self.units, project="demo", system="linux")
        self.assertIn("demo", str(caught.exception))
        self.assertIn("symlink", str(caught.exception))

    def test_unsupported_platform_fails(self):
        config = make_config(self.root, grants=set())
        with self.assertRaises(ConfigError):
            doctor.check_runner(config, self.units, system="plan9")

    def test_unit_names_share_one_source_of_truth_with_generation(self):
        from mizu.services import check_runner_base, check_runner_units
        self.assertEqual(check_runner_base("sample"), "mizu-6-sample-checks")
        self.assertEqual(check_runner_units("sample"),
                         ("mizu-6-sample-checks.service",
                          "mizu-6-sample-checks.path",
                          "mizu-6-sample-checks.timer"))


class CheckRunnerRenderAgreementTests(Fixture):
    def test_rendered_linux_units_match_the_shared_names(self):
        import dataclasses
        from mizu.services import check_runner_units, render
        roles = dict(self.config.roles)
        roles["worker"] = dataclasses.replace(
            roles["worker"], capabilities=(*roles["worker"].capabilities, "check_job"))
        config = dataclasses.replace(self.config, roles=roles)
        units = render(config, self.project, ROOT / "bin/mizu", system="linux")
        for unit in check_runner_units(self.project.name):
            self.assertIn(unit, units)


if __name__ == "__main__":
    unittest.main()
