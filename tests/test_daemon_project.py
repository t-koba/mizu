"""Daemon Project lifetime across configuration reloads; no sleep or adapters."""
import dataclasses
import json
from contextlib import nullcontext
from unittest.mock import Mock, patch

from support import Fixture
from mizu.errors import ConfigError
from mizu.project import Project, ProjectSettings
from mizu.runtime import Denied, Engine, daemon


class DaemonProjectTests(Fixture):
    def test_settings_only_refresh_never_opens_stores(self):
        root = self.project.root.with_name("settings-only")
        root.mkdir()
        path = root / "project.toml"
        path.write_text('roles = ["worker"]')
        with (patch("mizu.project.open_store", side_effect=AssertionError),
              patch("mizu.project.Ledger", side_effect=AssertionError),
              nullcontext()):
            reader = ProjectSettings(self.config, root.name)
            self.assertEqual(reader.roles, ("worker",))
            path.write_text('roles = ["searcher"]\nverify = ["check"]')
            reader.refresh_settings()
            self.assertEqual(reader.verify, ("check",))
            writer = ProjectSettings(self.config, root.name, _read_only=False)
            path.write_text(path.read_text() + " " * 65536)
            for project in (reader, writer):
                with self.assertRaisesRegex(ConfigError, "bounded project settings"):
                    project.refresh_settings()
                self.assertEqual((project.settings, project.roles, project.verify), ({}, [], ()))
        self.assertEqual(list(root.iterdir()), [path])

    def run_polls(self, configs, *, ready_side_effect=None):
        stop = Mock()
        stop.is_set.side_effect = [False] * len(configs) + [True]
        projects = []

        def construct(config, name):
            project = Project(config, name)
            projects.append(project)
            return project

        with (patch("mizu.runtime.threading.Event", return_value=stop),
              patch("mizu.runtime.signal.signal"),
              patch("mizu.daemon_runtime.lock", return_value=nullcontext()),
              patch("mizu.daemon_runtime.load", side_effect=configs),
              patch("mizu.daemon_runtime.Project", side_effect=construct),
              patch("mizu.daemon_runtime.should_run", side_effect=ready_side_effect,
                    return_value=False) as ready,
              patch("mizu_development.vcs_poll.poll_project_vcs", return_value=[]) as poll,
              patch("mizu.probes.service_due", return_value=None),
              patch("mizu.probes.next_deadline", return_value=None),
              patch("mizu.runtime.Engine") as engine,
              patch("mizu.daemon_runtime.daemon_wake.wait") as wake_wait,
              patch("builtins.print") as output):
            daemon(self.config, "sample", "worker")
        engine.assert_not_called()
        self.assertEqual(wake_wait.call_count, len(configs))
        return projects, ready, poll, output

    def test_equal_reload_refreshes_project_settings_without_rebuilding_stores(self):
        settings = self.project.root / "project.toml"
        original = settings.read_text(encoding="utf-8")
        updated = original.replace(
            'roles = ["worker", "searcher", "reviewer", "reporter", "consult"]',
            'roles = ["searcher"]').replace(
                'verify = ["python3 -m unittest"]',
                'verify = ["python3 -m unittest -q"]')
        self.assertNotEqual(updated, original)
        observations = []
        stores = []

        def ready(project, *_args, **_kwargs):
            observations.append((list(project.roles), project.verify))
            if not stores:
                stores.append((project.snapshots, project.work_items))
            if len(observations) == 1:
                settings.write_text(updated, encoding="utf-8")
            return False

        projects, _, _, _ = self.run_polls(
            [dataclasses.replace(self.config) for _ in range(3)], ready_side_effect=ready)
        self.assertEqual(len(projects), 1)
        # The third pass reuses the memoized negative admission result: the
        # project settings are still refreshed on every pass, but admission
        # is not re-evaluated until state or configuration changes.
        self.assertEqual(observations, [
            (["worker", "searcher", "reviewer", "reporter", "consult"],
             ("python3 -m unittest",)),
            (["searcher"], ("python3 -m unittest -q",)),
        ])
        self.assertEqual(projects[0].roles, ("searcher",))
        self.assertIs(projects[0].snapshots, stores[0][0])
        self.assertIs(projects[0].work_items, stores[0][1])

    def test_invalid_or_deleted_project_settings_fail_closed_on_equal_reload(self):
        settings = self.project.root / "project.toml"
        original = settings.read_text(encoding="utf-8")
        configs = [dataclasses.replace(self.config) for _ in range(3)]
        for change in ("invalid", "deleted"):
            with self.subTest(change=change):
                settings.write_text(original, encoding="utf-8")
                observations = []

                def ready(project, *_args, **_kwargs):
                    observations.append(project)
                    if len(observations) == 1:
                        if change == "invalid":
                            settings.write_text("roles = [", encoding="utf-8")
                        else:
                            settings.unlink()
                    return False

                projects, ready_mock, _, output = self.run_polls(
                    configs, ready_side_effect=ready)
                self.assertEqual(len(projects), 1)
                self.assertEqual(ready_mock.call_count, 1)
                self.assertEqual(projects[0].roles, [])
                self.assertEqual(projects[0].verify, ())
                events = [json.loads(call.args[0]) for call in output.call_args_list]
                self.assertEqual(len(events), 2)
                self.assertTrue(all(event["event"] == "run_deferred" for event in events))

    def test_reload_rebinds_polling_and_admission_but_not_data_directory(self):
        disabled = self.config
        self.enable_ci_polling()
        changed = dataclasses.replace(self.config, data=self.root / "other-data")
        projects, ready, poll, output = self.run_polls([self.config, disabled, self.config, changed])
        self.assertEqual(len(projects), 3)
        self.assertEqual(ready.call_count, 3)
        first, resumed = poll.call_args_list
        self.assertIs(first.args[1], projects[0])
        self.assertIs(resumed.args[1], projects[2])
        # Only durable shared observations survive disabling the source.
        self.assertIsNot(first.args[2], resumed.args[2])
        event = json.loads(output.call_args.args[0])
        self.assertEqual(event["event"], "run_deferred")
        self.assertEqual(event["error"], "Changing data_dir requires a daemon restart")


class PausedProjectIdleTests(Fixture):
    def test_paused_run_is_denied_before_maintenance_and_deferral(self):
        self.project.set_control(paused=True)
        with (patch("mizu.runtime.check_jobs.deferral") as deferral,
              patch("mizu.storage.maintain_automatic_prune") as prune,
              patch("mizu.probes.service_due") as probes):
            with self.assertRaisesRegex(Denied, "Project is unarmed or paused"):
                Engine(self.config).run(self.project, "worker")
        for fake in (deferral, prune, probes):
            fake.assert_not_called()
