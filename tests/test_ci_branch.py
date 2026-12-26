"""Operator-selected CI facts and their declared queue wake route."""
import dataclasses
import datetime as dt
import json
import time
import unittest
from unittest.mock import patch

from support import Fixture, ScriptDriver
from mizu_development import ci_wake
from mizu.config import load
from mizu.errors import ConfigError
from mizu.fs import mkdir, read_json, write_json
from mizu.runtime import Context, Engine, prompt_delta_for, prompt_for


def _configured(fixture, branch):
    cfg = dataclasses.replace(fixture.config, vcs={**fixture.config.vcs, "ci_branch": branch})
    roles = dict(cfg.roles)
    roles["reporter"] = dataclasses.replace(
        roles["reporter"],
        capabilities=tuple((*roles["reporter"].capabilities, "vcs_read")))
    return dataclasses.replace(cfg, roles=roles)


def _context(fixture, config, name):
    run = fixture.project.root / "runs" / "ci-branch-probe"
    mkdir(run)
    return Context(config, fixture.project, config.roles[name], run,
                   fixture.project.snapshots.get(), fixture.project.workspace)


class CiBranchTests(Fixture):
    def test_unset_branch_reads_null_everywhere(self):
        self.assertEqual(self.config.vcs["ci_branch"], "")
        self.assertIsNone(json.loads(prompt_for(self.context("reporter")))["ci_branch"])
        self.assertIsNone(json.loads(prompt_for(self.context("worker")))["ci_branch"])

    def test_branch_offered_only_to_vcs_read_roles(self):
        cfg = _configured(self, "mizu")
        self.assertEqual(json.loads(prompt_for(_context(self, cfg, "reporter")))["ci_branch"], "mizu")
        self.assertIsNone(json.loads(prompt_for(_context(self, cfg, "worker")))["ci_branch"])
        self.assertEqual(json.loads(prompt_delta_for(_context(self, cfg, "reporter")))["ci_branch"], "mizu")

    def _with_vcs_line(self, key, line):
        lines = [ln for ln in self.file.read_text().splitlines(keepends=True)
                 if not ln.lstrip().startswith(key + " =")]
        at = next(i for i, ln in enumerate(lines) if ln.strip() == "[vcs]") + 1
        lines.insert(at, line + "\n")
        self.file.write_text("".join(lines))

    def test_branch_and_extra_branch_validation(self):
        self._with_vcs_line("ci_branch", 'ci_branch = "mizu"')
        self.assertEqual(load(self.file).vcs["ci_branch"], "mizu")
        for key in ("ci_branch", "default_branch"):
            for bad in ("has space", "has\nnewline", 3, "x" * 257, "../escape", "bad:ref"):
                self._with_vcs_line(key, f"{key} = {json.dumps(bad)}")
                with self.subTest(key=key, bad=bad), self.assertRaises(ConfigError):
                    load(self.file)
            self._with_vcs_line(key, f'{key} = ""')
        self._with_vcs_line("ci_wake_extra_branches",
                            'ci_wake_extra_branches = ["release/next", "mizu"]')
        self.assertEqual(load(self.file).vcs["ci_wake_extra_branches"],
                         ("release/next", "mizu"))
        for bad in ('ci_wake_extra_branches = "release"',
                    'ci_wake_extra_branches = ["bad branch"]',
                    'ci_wake_extra_branches = ["../escape"]',
                    'ci_wake_extra_branches = [' + ", ".join(f'"b{i}"' for i in range(65)) + ']'):
            self._with_vcs_line("ci_wake_extra_branches", bad)
            with self.assertRaises(ConfigError):
                load(self.file)

    def test_role_wake_subscription_is_the_declared_queue_not_a_ci_field(self):
        queue_name = self.config.vcs["ci_wake_queue"]
        queue = self.config.queues[queue_name]
        self.assertIn("role:worker", queue.read)
        self.assertEqual(queue.wake, ("role:worker",))
        self.assertNotIn("ci_wake", self.config.roles["worker"].__dataclass_fields__)
        original = self.file.read_text()
        lines = original.splitlines(keepends=True)
        start = next(i for i, line in enumerate(lines) if line.strip() == "[roles.worker]")
        end = next((i for i in range(start + 1, len(lines)) if lines[i].startswith("[")), len(lines))
        lines.insert(end, "ci_wake = true\n")
        self.file.write_text("".join(lines))
        try:
            with self.assertRaises(ConfigError):
                load(self.file)
        finally:
            self.file.write_text(original)

    def test_active_poll_requires_an_explicit_event_route_choice(self):
        original = self.file.read_text()
        active = original.replace('ci_branch = ""', 'ci_branch = "mizu"', 1)
        active = active.replace("command = []", 'command = ["test-adapter"]', 1)
        active = active.replace("poll_enabled = false", "poll_enabled = true", 1)
        active = active.replace('wait_driver = ""', 'wait_driver = "vcs_wait"', 1)
        active += '\n[drivers.vcs_wait]\ncommand = ["test-adapter"]\ntimeout_seconds = 15\n'
        without_route = "".join(
            line for line in active.splitlines(keepends=True)
            if not line.lstrip().startswith("ci_wake_queue ="))
        self.file.write_text(without_route)
        with self.assertRaisesRegex(ConfigError, "explicit vcs.ci_wake_queue"):
            load(self.file)
        self.file.write_text(original)

    def test_queue_declaration_fails_closed_for_unreadable_or_unprompted_readers(self):
        original = self.file.read_text()
        variants = (
            original.replace('read = ["host", "role:worker", "operator"]',
                             'read = ["host", "operator"]', 1),
            original.replace('wake = ["role:worker"]', 'wake = ["role:searcher"]', 1),
            original.replace('workspace = "write"\n',
                             'workspace = "write"\ncontext_sections = {exclude = ["queues"]}\n', 1),
            original.replace('replace = ["author"]', 'replace = ["operator"]', 1),
        )
        for text in variants:
            with self.subTest(config=text[:100]):
                self.file.write_text(text)
                with self.assertRaises(ConfigError):
                    load(self.file)
        self.file.write_text(original)


RED_SHA = "a" * 40


def _red_config(fixture):
    config = dataclasses.replace(
        fixture.config, vcs={**fixture.config.vcs, "ci_branch": "mizu"})
    fixture.project.config = config
    fixture.project._kernel_queues = None
    write_json(fixture.project.root / "vcs-poll.json",
               {"failures": {"mizu": [{"sha": RED_SHA, "check": "Offline checks"}]}})
    return config


def _emit_ci_wake(fixture, config, now=None, *, snapshot_id=None):
    return ci_wake.publish_ci_wake_observation(
        fixture.project, config, snapshot_id or fixture.project.snapshots.current_id(), now)


def _subscribe_role(fixture, config, name):
    queue_name = config.vcs["ci_wake_queue"]
    queues = dict(config.queues)
    queue = queues[queue_name]
    actor = "role:" + name
    queues[queue_name] = dataclasses.replace(
        queue, read=tuple(dict.fromkeys((*queue.read, actor))),
        wake=tuple(dict.fromkeys((*queue.wake, actor))))
    roles = dict(config.roles)
    roles[name] = dataclasses.replace(
        roles[name], event_wakes=tuple(dict.fromkeys((*roles[name].event_wakes, "queue"))))
    config = dataclasses.replace(config, queues=queues, roles=roles)
    fixture.project.config = config
    fixture.project._kernel_queues = None
    return config


class CiWakeQueueTests(Fixture):
    def setUp(self):
        super().setUp()
        self.config = _red_config(self)
        self.queue = self.config.vcs["ci_wake_queue"]

    def test_only_declared_queue_event_admits_and_unsubscribed_roles_stay_idle(self):
        queue = self.config.queues[self.queue]
        queues = dict(self.config.queues)
        queues[self.queue] = dataclasses.replace(
            queue, read=tuple(dict.fromkeys((*queue.read, "role:searcher"))))
        config = dataclasses.replace(self.config, queues=queues)
        self.project.config = config
        self.project._kernel_queues = None
        self.project.set_control(wake_generation="")
        driver = ScriptDriver()
        engine = Engine(config, driver=driver)
        self.assertEqual(engine.run(self.project, "worker", event_trigger=True).get("skipped"),
                         "no-event")
        self.assertEqual(driver.calls, [])

        self.assertIsInstance(_emit_ci_wake(self, config, time.time()), dict)
        # Read permission alone does not subscribe the role to queue wakes.
        self.assertEqual(engine.run(self.project, "searcher", event_trigger=True).get("skipped"),
                         "no-event")
        result = engine.run(self.project, "worker", event_trigger=True)
        self.assertEqual(result["status"], "completed")
        self.assertEqual(read_json(self.project.root / "runs" / result["run"] / "started.json")["admission"],
                         "queue")
        prompt = json.loads(driver.calls[-1][1])
        self.assertEqual(prompt["external_check_wake"]["facts"][0]["subject"], "mizu")

    def test_queue_declaration_can_opt_in_another_role(self):
        config = _subscribe_role(self, self.config, "searcher")
        self.assertIsInstance(_emit_ci_wake(self, config, time.time()), dict)
        driver = ScriptDriver()
        result = Engine(config, driver=driver).run(
            self.project, "searcher", event_trigger=True)
        self.assertEqual(result["status"], "completed")
        started = read_json(self.project.root / "runs" / result["run"] / "started.json")
        self.assertEqual(started["admission"], "queue")
        prompt = json.loads(driver.calls[-1][1])
        self.assertEqual(prompt["external_check_wake"]["facts"][0]["subject"], "mizu")

    def test_changed_red_replaces_event_and_unchanged_red_rewakes_after_delivery(self):
        store = self.project.kernel_queues
        now = time.time()

        def instant(seconds):
            return dt.datetime.fromtimestamp(seconds, dt.timezone.utc).isoformat()

        first = _emit_ci_wake(self, self.config, now)
        self.assertIsInstance(first, dict)
        pending = store.pending(self.queue, "role:worker", now=instant(now))
        self.assertEqual(pending["count"], 1)
        first_digest = pending["messages"][0]["body"]["digest"]
        self.assertIsNone(_emit_ci_wake(self, self.config, now + 10))
        # Snapshot metadata can change when the reader itself publishes; it
        # must not turn unchanged CI failure facts into a new wake.
        self.assertIsNone(_emit_ci_wake(
            self, self.config, now + 15, snapshot_id="b" * 64))
        pending = store.pending(self.queue, "role:worker", now=instant(now + 15))
        self.assertEqual(pending["count"], 1)
        self.assertEqual(pending["messages"][0]["id"], first["id"])

        write_json(self.project.root / "vcs-poll.json", {"failures": {"mizu": [
            {"sha": RED_SHA, "check": "Offline checks", "run": "attempt-2"}]}})
        changed = _emit_ci_wake(self, self.config, now + 20)
        self.assertIsInstance(changed, dict)
        pending = store.pending(self.queue, "role:worker", now=instant(now + 20))
        self.assertEqual(pending["count"], 1)
        self.assertNotEqual(pending["messages"][0]["body"]["digest"], first_digest)

        self.assertIsNone(_emit_ci_wake(self, self.config, now + 1820))
        consumed = store.read(self.queue, "role:worker", unit="test-reader", now=instant(now + 1821))
        self.assertEqual(len(consumed["messages"]), 1)
        rewake = _emit_ci_wake(
            self, self.config, now + 1821, snapshot_id="c" * 64)
        self.assertIsInstance(rewake, dict)
        pending = store.pending(self.queue, "role:worker", now=instant(now + 1821))
        self.assertEqual(pending["count"], 1)
        self.assertEqual(pending["messages"][0]["body"]["snapshot"], "c" * 64)

    def test_incompatible_queue_schema_is_rejected_during_config_load(self):
        original = self.file.read_text()
        start = original.index("[queues.ci_wake_observations.schema]")
        end = original.index("\n[queues.ci_observations]", start)
        schema = original[start:end]
        variants = (
            schema.replace('digest = {type = "digest", required = true}\n', ""),
            schema.replace('kind = {type = "string", max = 80, required = true}',
                           'kind = {type = "string", max = 80, required = true, values = ["success"]}'),
            schema.replace('snapshot = {type = "string", max = 64, required = true}',
                           'snapshot = {type = "string", max = 32, required = true}'),
            schema.replace('digest = {type = "digest", required = true}',
                           'digest = {type = "string", max = 64, required = true}'),
            schema + '\nextra = {type = "string", required = true}',
            "",
        )
        for incompatible in variants:
            with self.subTest(schema=incompatible[-80:]):
                self.file.write_text(original[:start] + incompatible + original[end:])
                with self.assertRaisesRegex(ConfigError, "vcs.ci_wake_queue schema"):
                    load(self.file)
        self.file.write_text(original)

    def test_runtime_queue_schema_failure_has_no_direct_wake_fallback(self):
        queue = self.config.queues[self.queue]
        fields = dict(queue.fields)
        fields.pop("digest")
        queues = dict(self.config.queues)
        queues[self.queue] = dataclasses.replace(queue, fields=fields)
        config = dataclasses.replace(self.config, queues=queues)
        self.project.config = config
        self.project._kernel_queues = None
        result = _emit_ci_wake(self, config, time.time())
        self.assertIsNone(result)
        self.assertEqual(self.project.kernel_queues.pending(
            self.queue, "role:worker")["count"], 0)

    def test_poll_persists_cache_before_publishing_queue_event(self):
        from mizu_development.vcs_poll import poll_project_vcs
        stamp = time.time()
        with patch("mizu_development.vcs_poll.poll_ci", return_value=None):
            poll_project_vcs(self.config, self.project, {}, now=stamp, interval=15.0)
        pending = self.project.kernel_queues.pending(
            self.queue, "role:worker",
            now=dt.datetime.fromtimestamp(stamp, dt.timezone.utc).isoformat())
        self.assertEqual(pending["count"], 1)
        self.assertEqual(read_json(self.project.root / "vcs-poll.json")["failures"]["mizu"][0]["sha"],
                         RED_SHA)

    def test_event_digest_covers_every_selected_failure_row(self):
        branches = ("primary", "extra-a", "extra-b")
        config = dataclasses.replace(
            self.config, vcs={**self.config.vcs, "ci_branch": "primary",
                              "ci_wake_extra_branches": branches[1:]})
        failures = {branch: [{"sha": RED_SHA, "check": f"check-{i:02d}"}
                             for i in range(16)] for branch in branches}
        write_json(self.project.root / "vcs-poll.json", {"failures": failures})
        first = _emit_ci_wake(self, config, time.time())
        self.assertIsInstance(first, dict)
        first_body = self.project.kernel_queues.read(
            self.queue, "role:worker", unit="digest-reader")["messages"][0]["body"]
        failures["extra-b"][15] = {"sha": "b" * 40, "check": "check-15"}
        write_json(self.project.root / "vcs-poll.json", {"failures": failures})
        changed = _emit_ci_wake(self, config, time.time() + 1)
        self.assertIsInstance(changed, dict)
        pending = self.project.kernel_queues.pending(self.queue, "role:worker")
        self.assertNotEqual(pending["messages"][0]["body"]["digest"], first_body["digest"])


if __name__ == "__main__":
    unittest.main()
