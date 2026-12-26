"""Shared poll behavior and resident daemon scheduling."""
import dataclasses
import json
import threading
import time
from contextlib import nullcontext
from pathlib import Path
from unittest.mock import Mock, patch

from support import Fixture
from mizu import daemon_runtime
from mizu_development import vcs_poll
from mizu.errors import Busy
from mizu.config import load as load_config, outcome_effects
from mizu.project import Project


class DaemonRuntimeOwnershipTests(Fixture):
    def _settled_daemon_project(self, *, idle_seconds=None, backlog=0, paused=False, wake_at=None):
        if idle_seconds is not None:
            text = self.file.read_text()
            setting = "idle_seconds = 15"
            if setting not in text:
                raise AssertionError("fixture default idle_seconds setting changed")
            self.file.write_text(text.replace(setting, f"idle_seconds = {idle_seconds}", 1))
        config = load_config(self.file)
        project = Project(config, "sample")
        project.set_control(armed=True, paused=paused, wake_generation="w")
        for _ in range(backlog):
            project.kernel_queues.append(
                "questions", {"question": "s", "default": "x", "context": "c"}, "role:worker")
        project = Project(config, "sample")
        snap = project.snapshots.get()
        captured = {"files": snap["files"], "code_digest": snap["code_digest"],
                    "goal_digest": snap["goal_digest"], "goal": snap["goal"]}
        snapshot_fields = {"goal": snap["goal"], "state": "wait", "run": None,
                           "author": "worker", "outcome": "wait", "summary": "idle",
                           "wake_generation": "w", "parent": snap["id"]}
        if wake_at is not None:
            snapshot_fields["wake_at"] = wake_at
        settled = project.snapshots.create(captured, **snapshot_fields)
        project.snapshots.publish(settled)
        return config

    def test_poll_inherits_lock_state_event(self):
        # Busy lock yields no events without touching helpers.
        with patch.object(vcs_poll, "lock", side_effect=Busy("busy")):
            self.assertEqual(
                vcs_poll.poll_project_vcs(self.config, self.project, {}, now=1000.0, interval=15.0), [])
        # Representative event path via the new owner.
        marker = {"event": "upstream_fetch", "ok": True}
        with (patch.object(vcs_poll, "poll_upstream", return_value=marker),
              patch.object(vcs_poll, "poll_ci", return_value=None),
              patch.object(vcs_poll.ci_waits, "poll", return_value=None),
              patch.object(vcs_poll, "poll_proposals", return_value=None),
              patch.object(vcs_poll.work_wait_results, "mirror_page",
                           return_value={"rows": [], "ready": True, "done": True,
                                         "next_cursor": None}) as mirror):
            events = vcs_poll.poll_project_vcs(self.config, self.project, {}, now=1000.0, interval=15.0)
        self.assertEqual(events, [marker])
        mirror.assert_called_once()
        self.assertEqual(mirror.call_args.args, (self.project,))
        self.assertEqual(mirror.call_args.kwargs["limit"], self.config.limits.wait_events_limit)
        self.assertIsNone(mirror.call_args.kwargs["cursor"])
        self.assertTrue(callable(mirror.call_args.kwargs["on_error"]))

    def test_wait_result_production_skips_unchanged_inputs(self):
        state = {}
        with (patch.object(vcs_poll, "lock", return_value=nullcontext()),
              patch.object(vcs_poll, "poll_upstream", return_value=None),
              patch.object(vcs_poll, "poll_ci", return_value=None),
              patch.object(vcs_poll.ci_waits, "poll", return_value=None),
              patch.object(vcs_poll, "poll_proposals", return_value=None),
              patch.object(vcs_poll.work_wait_results, "mirror_page",
                           return_value={"rows": [], "ready": True, "done": True,
                                         "next_cursor": None}) as mirror):
            vcs_poll.poll_project_vcs(self.config, self.project, state,
                                            now=1000.0, interval=15.0)
            vcs_poll.poll_project_vcs(self.config, self.project, state,
                                            now=1015.0, interval=15.0)
        mirror.assert_called_once()

    def test_wait_result_evidence_change_reenables_production(self):
        state = {}
        with (patch.object(vcs_poll, "lock", return_value=nullcontext()),
              patch.object(vcs_poll, "poll_upstream", return_value=None),
              patch.object(vcs_poll, "poll_ci", return_value=None),
              patch.object(vcs_poll.ci_waits, "poll", return_value=None),
              patch.object(vcs_poll, "poll_proposals", return_value=None),
              patch.object(vcs_poll.work_wait_results, "mirror_page",
                           return_value={"rows": [], "ready": True, "done": True,
                                         "next_cursor": None}) as mirror):
            vcs_poll.poll_project_vcs(self.config, self.project, state,
                                            now=1000.0, interval=15.0)
            source = self.project.work_items.root / "evidence" / "ci-waits"
            source.mkdir(parents=True)
            (source / "new-result.json").write_text("{}")
            vcs_poll.poll_project_vcs(self.config, self.project, state,
                                            now=1015.0, interval=15.0)
        self.assertEqual(mirror.call_count, 2)

    def test_wait_result_append_failure_remains_retryable(self):
        state = {}
        def fail(project, *, cursor, limit, on_error):
            on_error()
            return {"rows": [], "ready": True, "done": False, "next_cursor": cursor}
        with (patch.object(vcs_poll, "lock", return_value=nullcontext()),
              patch.object(vcs_poll, "poll_upstream", return_value=None),
              patch.object(vcs_poll, "poll_ci", return_value=None),
              patch.object(vcs_poll.ci_waits, "poll", return_value=None),
              patch.object(vcs_poll, "poll_proposals", return_value=None),
              patch.object(vcs_poll.work_wait_results, "mirror_page",
                           side_effect=[fail, {"rows": [], "ready": True, "done": True,
                                              "next_cursor": None}]) as mirror):
            vcs_poll.poll_project_vcs(self.config, self.project, state,
                                            now=1000.0, interval=15.0)
            vcs_poll.poll_project_vcs(self.config, self.project, state,
                                            now=1015.0, interval=15.0)
        self.assertEqual(mirror.call_count, 2)
        self.assertFalse(state["wait_result_retry"])

    def test_wait_result_scan_resumes_bounded_pages(self):
        state = {}
        pages = [{"rows": [], "ready": True, "done": False, "next_cursor": "cursor-1"},
                 {"rows": [], "ready": True, "done": True, "next_cursor": None}]
        with (patch.object(vcs_poll, "lock", return_value=nullcontext()),
              patch.object(vcs_poll, "poll_upstream", return_value=None),
              patch.object(vcs_poll, "poll_ci", return_value=None),
              patch.object(vcs_poll.ci_waits, "poll", return_value=None),
              patch.object(vcs_poll, "poll_proposals", return_value=None),
              patch.object(vcs_poll.work_wait_results, "mirror_page", side_effect=pages) as mirror):
            vcs_poll.poll_project_vcs(self.config, self.project, state,
                                            now=1000.0, interval=15.0)
            persisted = json.loads((self.project.root / "vcs-poll.json").read_text())
            resumed = {}
            vcs_poll.refresh_poll_state(resumed, persisted, refresh_ci=False)
            self.assertEqual(resumed["wait_result_scan_cursor"], "cursor-1")
            vcs_poll.poll_project_vcs(self.config, self.project, resumed,
                                            now=1015.0, interval=15.0)
            vcs_poll.poll_project_vcs(self.config, self.project, resumed,
                                            now=1030.0, interval=15.0)
        self.assertEqual(mirror.call_count, 2)
        self.assertEqual([call.kwargs["cursor"] for call in mirror.call_args_list], [None, "cursor-1"])
        self.assertFalse(resumed["wait_result_retry"])

    def test_poll_reports_wait_result_mirror_failures(self):
        def fail_mirror(project, *, cursor, limit, on_error):
            on_error()
            return {"rows": [], "ready": True, "done": False, "next_cursor": cursor}

        with (patch.object(vcs_poll, "lock", return_value=nullcontext()),
              patch.object(vcs_poll, "poll_upstream", return_value=None),
              patch.object(vcs_poll, "poll_ci", return_value=None),
              patch.object(vcs_poll.ci_waits, "poll", return_value=None),
              patch.object(vcs_poll, "poll_proposals", return_value=None),
              patch.object(vcs_poll.work_wait_results, "mirror_page", side_effect=fail_mirror)):
            events = vcs_poll.poll_project_vcs(
                self.config, self.project, {}, now=1000.0, interval=15.0)
        self.assertEqual(events, [{"event": "wait_result_mirror", "ok": False,
                                   "mirrored": 0, "failed": 1}])

    def test_daemon_caps_sleep_by_queue_delivery_deadline(self):
        # Two loop passes exercise both stop.wait sites; a ~2s deadline is
        # shorter than both role spacing (5s) and the raised idle_seconds.
        self.config = dataclasses.replace(
            self.config,
            limits=dataclasses.replace(self.config.limits, idle_seconds=3600))
        stop = Mock()
        stop.is_set.side_effect = [False, False, True]
        deadline = time.time() + 2.0
        started = time.monotonic()
        with (patch.object(daemon_runtime.threading, "Event", return_value=stop),
              patch.object(daemon_runtime.signal, "signal"),
              patch.object(daemon_runtime, "lock", return_value=nullcontext()),
              patch.object(daemon_runtime, "load", return_value=self.config),
              patch.object(daemon_runtime, "Project", return_value=self.project),
              patch.object(daemon_runtime, "should_run", return_value=True),
              patch("mizu.probes.service_due", return_value=None),
              patch("mizu.probes.next_deadline", return_value=None),
              patch.object(daemon_runtime.queue_facts, "next_delivery_at",
                           return_value=deadline) as next_at,
              patch.object(daemon_runtime.daemon_wake, "wait") as wake_wait,
              patch("mizu.runtime.Engine") as engine,
              patch("builtins.print")):
            engine.return_value.run.return_value = {"status": "done", "next_evaluation_at": 0.0}
            daemon_runtime.daemon(self.config, "sample", "worker")
        next_at.assert_any_call(self.project, "worker")
        deadlines = [call.args[3] for call in wake_wait.call_args_list]
        # Both loop passes must be capped by the ~2s delivery deadline. The
        # daemon now funnels every idle path through one wait: removing the cap
        # leaves each deadline at its ~5s role spacing bound and fails this test.
        self.assertEqual(len(deadlines), 2, deadlines)
        self.assertTrue(all(started < d <= started + 2.5 for d in deadlines), deadlines)

    def test_immediate_writer_continuations_obey_declared_spacing(self):
        role = dataclasses.replace(self.config.roles["worker"], daemon_policy="signals",
                                   daemon_spacing_seconds=3)
        config = dataclasses.replace(self.config,
                                     roles={**self.config.roles, "worker": role})
        project = type(self.project)(config, self.project.name)
        clock = [100.0]
        stop = Mock()
        stop.is_set.side_effect = [False, False, False, True]
        run_times = []

        def wait_until(_stop, _root, _baseline, deadline, *_args, **_kwargs):
            self.assertIsNotNone(deadline)
            clock[0] = deadline
            return "deadline"

        with (patch.object(daemon_runtime.threading, "Event", return_value=stop),
              patch.object(daemon_runtime.signal, "signal"),
              patch.object(daemon_runtime, "lock", return_value=nullcontext()),
              patch.object(daemon_runtime, "load", return_value=config),
              patch.object(daemon_runtime, "Project", return_value=project),
              patch.object(daemon_runtime, "should_run", return_value=True),
              patch("mizu.probes.service_due", return_value=None),
              patch("mizu.probes.next_deadline", return_value=None),
              patch.object(daemon_runtime.queue_facts, "next_delivery_at", return_value=None),
              patch.object(daemon_runtime, "time") as clock_time,
              patch.object(daemon_runtime.daemon_wake, "fingerprint", return_value=("stable",)),
              patch.object(daemon_runtime.daemon_wake, "wait",
                           side_effect=wait_until) as wake_wait,
              patch("mizu.runtime.Engine") as engine,
              patch("builtins.print")):
            clock_time.monotonic.side_effect = lambda: clock[0]
            engine.return_value.run.side_effect = lambda *_a, **_kw: (
                run_times.append(clock[0]) or {
                    "status": "completed",
                    "finish": {"outcome": "continue", "next_step": "Repeat the step"}})
            daemon_runtime.daemon(config, "sample", "worker")
        self.assertEqual(run_times, [100.0, 103.0, 106.0])
        self.assertEqual([call.args[3] for call in wake_wait.call_args_list],
                         [103.0, 106.0, 109.0])

    def test_daemon_wake_boundary_covers_loaded_config_inputs(self):
        # A settled daemon must arm and wait on the loaded config's bounded
        # input set (root + transitive include), not on the root path alone.
        fragment = self.file.parent / "shared.toml"
        fragment.write_text("[limits]\nidle_seconds = 15\n")
        text = "".join(ln for ln in self.file.read_text().splitlines(keepends=True)
                       if "idle_seconds = 15" not in ln)
        self.file.write_text('include = ["shared.toml"]\n' + text)
        config = load_config(self.file)
        config = dataclasses.replace(config, roles={
            **config.roles,
            "worker": dataclasses.replace(config.roles["worker"], event_poll_seconds=75)})
        expected = tuple(sorted((self.file.resolve(), fragment.resolve())))
        self.assertEqual(config.input_files, expected)

        stop = Mock()
        stop.is_set.side_effect = [False, True]
        with (patch.object(daemon_runtime.threading, "Event", return_value=stop),
              patch.object(daemon_runtime.signal, "signal"),
              patch.object(daemon_runtime, "lock", return_value=nullcontext()),
              patch.object(daemon_runtime, "load", return_value=config),
              patch.object(daemon_runtime, "Project", return_value=self.project),
              patch.object(daemon_runtime, "should_run", return_value=False),
              patch("mizu.probes.service_due", return_value=None),
              patch("mizu.probes.next_deadline", return_value=None),
              patch.object(daemon_runtime.queue_facts, "next_delivery_at", return_value=None),
              patch.object(daemon_runtime.daemon_wake, "fingerprint",
                           return_value=("baseline",)) as fingerprint,
              patch.object(daemon_runtime.daemon_wake, "wait",
                           return_value="stop") as wake_wait,
              patch("builtins.print")):
            daemon_runtime.daemon(config, "sample", "worker")
        self.assertEqual(fingerprint.call_count, 1)
        self.assertEqual(fingerprint.call_args.args[1], config.file)
        self.assertEqual(fingerprint.call_args.kwargs, {"config_files": expected})
        self.assertEqual(wake_wait.call_count, 1)
        self.assertEqual(wake_wait.call_args.args[2], ("baseline",))
        self.assertEqual(wake_wait.call_args.kwargs,
                         {"config_file": config.file, "config_files": expected,
                          "fallback_poll": 75})

    def test_daemon_survives_first_pass_config_failure(self):
        # A load failure before Project() is built leaves `project` as None at
        # the outer wait; the delivery-deadline cap must not dereference it.
        stop = Mock()
        stop.is_set.side_effect = [False, True]
        with (patch.object(daemon_runtime.threading, "Event", return_value=stop),
              patch.object(daemon_runtime.signal, "signal"),
              patch.object(daemon_runtime, "lock", return_value=nullcontext()),
              patch.object(daemon_runtime, "load", side_effect=ValueError("bad config")),
              patch("mizu.probes.next_deadline", return_value=None),
              patch.object(daemon_runtime.queue_facts, "next_delivery_at") as next_at,
              patch.object(daemon_runtime.daemon_wake, "wait") as wake_wait,
              patch("builtins.print")):
            daemon_runtime.daemon(self.config, "sample", "worker")
        next_at.assert_not_called()
        self.assertEqual(wake_wait.call_count, 1)
        self.assertIsNone(wake_wait.call_args.args[1])

    def test_daemon_invokes_engine_via_runtime_seam(self):
        # daemon_runtime owns no module-scope Engine; daemon reads it from runtime.
        self.assertFalse(hasattr(daemon_runtime, "Engine"))
        stop = Mock()
        stop.is_set.side_effect = [False, True]
        with (patch.object(daemon_runtime.threading, "Event", return_value=stop),
              patch.object(daemon_runtime.signal, "signal"),
              patch.object(daemon_runtime, "lock", return_value=nullcontext()),
              patch.object(daemon_runtime, "load", return_value=self.config),
              patch.object(daemon_runtime, "Project", return_value=self.project),
              patch.object(daemon_runtime, "should_run", return_value=True),
              patch("mizu.probes.service_due", return_value=None),
              patch("mizu.probes.next_deadline", return_value=None),
              patch.object(daemon_runtime.daemon_wake, "wait"),
              patch("mizu.runtime.Engine") as engine,
              patch("builtins.print")):
            engine.return_value.run.return_value = {"status": "done", "next_evaluation_at": 0.0}
            daemon_runtime.daemon(self.config, "sample", "worker")
        self.assertEqual(engine.call_count, 1)

    def test_undelivered_failure_retry_wakes_without_a_file_change(self):
        from mizu import failure_events
        from mizu.run_health import emit_failure_event
        config = self._settled_daemon_project()
        worker = dataclasses.replace(config.roles["worker"], event_wakes=("unit_failure",))
        config = dataclasses.replace(config, roles={**config.roles, "worker": worker},
                                     limits=dataclasses.replace(config.limits, failure_pause_retry_seconds=60))
        emit_failure_event(self.project, "reviewer", "r1", ValueError("failed"))
        page = failure_events.delivery("worker", failure_events.pending(self.project, "worker"))
        failure_events.record_attempt(self.project, "worker", page["events"], at="2026-01-01T00:00:00Z")
        clock = [1767225600.0]

        def wait(stop, root, baseline, deadline, **kwargs):
            if clock[0] == 1767225600.0:
                self.assertEqual(deadline, 160.0)
                clock[0] += 60
                return "deadline"
            stop.set()
            return "stop"

        with (patch.object(daemon_runtime, "load", return_value=config),
              patch.object(daemon_runtime.signal, "signal"),
              patch.object(daemon_runtime.daemon_wake, "wait", side_effect=wait),
              patch.object(daemon_runtime.time, "time", side_effect=lambda: clock[0]),
              patch.object(daemon_runtime.time, "monotonic", return_value=100.0),
              patch.object(vcs_poll, "next_delay", return_value=None),
              patch("mizu.probes.next_deadline", return_value=None),
              patch("mizu.runtime.Engine") as engine, patch("builtins.print")):
            engine.return_value.run.return_value = {"status": "done"}
            daemon_runtime.daemon(config, "sample", "worker")
        engine.return_value.run.assert_called_once()

    def test_settled_daemon_sleeps_without_rescanning_backlog(self):
        # With no fixed idle tick, ledger churn must not spin the daemon, and
        # retained backlog must not be rescanned on each idle deadline.
        config = self._settled_daemon_project(idle_seconds=1, backlog=200)
        loads = [0]
        admissions = [0]
        real_load = daemon_runtime.load
        real_admission = daemon_runtime.should_run

        def counted_load(*args, **kwargs):
            loads[0] += 1
            return real_load(*args, **kwargs)

        def counted_admission(*args, **kwargs):
            admissions[0] += 1
            return real_admission(*args, **kwargs)

        stop_handlers = []

        def capture_signal(sig, handler):
            if callable(handler):
                stop_handlers.append(handler)
            return None

        with (patch.object(daemon_runtime, "load", side_effect=counted_load),
              patch.object(daemon_runtime, "should_run", side_effect=counted_admission),
              patch.object(daemon_runtime.signal, "signal", side_effect=capture_signal),
              patch.object(daemon_runtime, "lock", return_value=nullcontext()),
              patch("builtins.print")):
            stopper = threading.Timer(3.2, lambda: stop_handlers[0](None, None))
            stopper.start()
            daemon_runtime.daemon(config, "sample", "worker")
            stopper.join()
        self.assertLessEqual(loads[0], 5, loads[0])
        self.assertLessEqual(admissions[0], 2, admissions[0])

    def test_goal_edit_wakes_a_settled_daemon(self):
        # An out-of-band PROJECT.md edit changes admission. It must change the
        # fingerprint, clearing the memoized negative result and waking the
        # daemon even though no writer published a hint and no deadline lapsed.
        config = self._settled_daemon_project(idle_seconds=60)
        admissions = [0]
        real_admission = daemon_runtime.should_run
        counted = lambda *a, **k: (admissions.__setitem__(0, admissions[0] + 1),
                                   real_admission(*a, **k))[1]
        waits = [0]
        real_wait = daemon_runtime.daemon_wake.wait
        # Terminate the daemon by setting its real stop event, so the
        # native notification wait is released the same way a SIGTERM
        # would release it in production.
        stop_seen = []
        def edited_wait(stop, watched_root, baseline, deadline, poll=None,
                        config_file=None, config_files=(), fallback_poll=None):
            if not stop_seen:
                stop_seen.append(stop)
                threading.Timer(2.2, stop.set).start()
            waits[0] += 1
            if waits[0] == 2:
                (watched_root / "PROJECT.md").write_text("a different goal\n")
            return real_wait(stop, watched_root, baseline, deadline, poll,
                             config_file=config_file, config_files=config_files,
                             fallback_poll=fallback_poll)
        with (patch.object(daemon_runtime, "should_run", side_effect=counted),
              patch.object(daemon_runtime.daemon_wake, "wait", side_effect=edited_wait),
              patch.object(daemon_runtime.signal, "signal"),
              patch.object(daemon_runtime, "lock", return_value=nullcontext()),
              patch("builtins.print")):
            daemon_runtime.daemon(config, "sample", "worker")
        self.assertGreaterEqual(admissions[0], 3, admissions[0])

    def test_config_edit_wakes_a_settled_daemon(self):
        # The authoritative deployment config lives outside the project root.
        # An out-of-band config edit changes policy and must wake a settled
        # daemon with no deadline and no writer hint.
        config = self._settled_daemon_project(idle_seconds=60)
        cfg = self.file
        admissions = [0]
        real_admission = daemon_runtime.should_run
        counted = lambda *a, **k: (admissions.__setitem__(0, admissions[0] + 1),
                                   real_admission(*a, **k))[1]
        waits = [0]
        real_wait = daemon_runtime.daemon_wake.wait
        # Terminate the daemon by setting its real stop event, so the
        # native notification wait is released the same way a SIGTERM
        # would release it in production.
        stop_seen = []
        def edited_wait(stop, watched_root, baseline, deadline, poll=None,
                        config_file=None, config_files=(), fallback_poll=None):
            if not stop_seen:
                stop_seen.append(stop)
                threading.Timer(2.2, stop.set).start()
            waits[0] += 1
            if waits[0] == 2:
                cfg.write_text(cfg.read_text().replace("idle_seconds = 60",
                                                       "idle_seconds = 6100"))
            return real_wait(stop, watched_root, baseline, deadline, poll,
                             config_file=config_file, config_files=config_files,
                             fallback_poll=fallback_poll)
        with (patch.object(daemon_runtime, "should_run", side_effect=counted),
              patch.object(daemon_runtime.daemon_wake, "wait", side_effect=edited_wait),
              patch.object(daemon_runtime.signal, "signal"),
              patch.object(daemon_runtime, "lock", return_value=nullcontext()),
              patch("builtins.print")):
            daemon_runtime.daemon(config, "sample", "worker")
        self.assertGreaterEqual(admissions[0], 3, admissions[0])

    def test_expired_or_unactionable_wait_contributes_no_deadline(self):
        # A persisted wake_at is an edge to observe once, not permission for a
        # fresh 0.1s timer on every pass. An elapsed bound is admitted at the
        # top of the loop; an unactionable one blocks on a real input change.
        mono, wall = 1000.0, 2000.0

        class Snaps:
            # The real shape: the outcome is in `outcome`; `state` is the role's free-text note.
            state = {"author": "worker", "outcome": "wait", "state": "Now: waiting for CI.", "wake_at": wall - 5.0,
                     "finish_effects": outcome_effects(self.config).pin("wait")}

            @classmethod
            def get(cls):
                return cls.state

        class Stub:
            root = None
            snapshots = Snaps()
            control_value = {"armed": True, "paused": False}

            @classmethod
            def control(cls):
                return cls.control_value

        with (patch.object(daemon_runtime.time, "monotonic", return_value=mono),
              patch.object(daemon_runtime.time, "time", return_value=wall),
              patch("mizu.probes.next_deadline", return_value=None),
              patch.object(daemon_runtime.check_jobs, "deferral", return_value=None),
              patch.object(daemon_runtime.queue_facts, "next_delivery_at", return_value=None)):
            project = Stub()
            # Elapsed wait: no deadline, admission observes it at pass start.
            self.assertIsNone(daemon_runtime._wake_deadline(
                self.config, project, "sample", "worker", 0.0))
            # Future wait while paused: unactionable, block on a real change.
            Snaps.state["wake_at"] = wall + 30.0
            Stub.control_value = {"armed": True, "paused": True}
            self.assertIsNone(daemon_runtime._wake_deadline(
                self.config, project, "sample", "worker", 0.0))
            # Future wait while disarmed: same.
            Stub.control_value = {"armed": False, "paused": False}
            self.assertIsNone(daemon_runtime._wake_deadline(
                self.config, project, "sample", "worker", 0.0))
            # Actionable future wait keeps the exact deadline.
            Stub.control_value = {"armed": True, "paused": False}
            self.assertEqual(daemon_runtime._wake_deadline(
                self.config, project, "sample", "worker", 0.0), 1030.0)
            Snaps.state["author"] = "peer"
            self.assertIsNone(daemon_runtime._wake_deadline(
                self.config, project, "sample", "worker", 0.0))
            # Only a wait outcome sets that deadline, whatever the free-text state says.
            Snaps.state = {"author": "worker", "outcome": "continue", "state": "wait", "wake_at": wall + 30.0,
                           "finish_effects": outcome_effects(self.config).pin("continue")}
            self.assertIsNone(daemon_runtime._wake_deadline(
                self.config, project, "sample", "worker", 0.0))

    def test_scoped_pause_end_is_a_wake_deadline(self):
        import datetime
        from mizu.scoped_pause import record_pause
        mono, wall = 1000.0, 2000.0
        at = (datetime.datetime.fromtimestamp(wall, datetime.timezone.utc)
              + datetime.timedelta(seconds=60)).isoformat()
        record_pause(self.project, name="p", scope={"kind": "role", "role": "worker"},
                     cause={"source": "test"}, ends={"kind": "time", "at": at})
        with (patch.object(daemon_runtime.time, "monotonic", return_value=mono),
              patch.object(daemon_runtime.time, "time", return_value=wall),
              patch("mizu.probes.next_deadline", return_value=None),
              patch.object(daemon_runtime.check_jobs, "deferral", return_value=None),
              patch.object(daemon_runtime.queue_facts, "next_delivery_at",
                           return_value=None),
              patch.object(self.project.snapshots, "get",
                           return_value={"state": "run"})):
            self.assertEqual(daemon_runtime._wake_deadline(
                self.config, self.project, "sample", "worker", 0.0), 1060.0)
            # A pause for another role supplies no deadline here.
            self.assertIsNone(daemon_runtime._wake_deadline(
                self.config, self.project, "sample", "reviewer", 0.0))
            self.project.set_control(paused=True)
            self.assertIsNone(daemon_runtime._wake_deadline(
                self.config, self.project, "sample", "worker", 0.0))
        self.project.set_control(paused=False)

    def test_pause_crossing_between_admission_and_wake_gets_one_clipped_wake(self):
        import datetime
        from mizu.scoped_pause import gate_paused, next_time_end, read_pauses, record_pause

        mono, wall = 1000.0, 2000.0
        end = (datetime.datetime.fromtimestamp(wall, datetime.timezone.utc)
               + datetime.timedelta(seconds=60))
        at, after = end.isoformat(), wall + 60.2
        record_pause(self.project, name="boundary", scope={"kind": "role", "role": "worker"},
                     cause={"source": "test"}, ends={"kind": "time", "at": at})
        # Admission just before the end still sees an active pause and no write.
        self.assertTrue(gate_paused(self.project, "worker",
                                    current_time=end.timestamp() - 0.1, facts={}))
        self.assertEqual(len(read_pauses(self.project)), 1)
        with (patch.object(daemon_runtime.time, "monotonic", return_value=mono),
              patch.object(daemon_runtime.time, "time", return_value=after),
              patch("mizu.probes.next_deadline", return_value=None),
              patch.object(daemon_runtime.check_jobs, "deferral", return_value=None),
              patch.object(daemon_runtime.queue_facts, "next_delivery_at",
                           return_value=None),
              patch.object(self.project.snapshots, "get",
                           return_value={"state": "run"})):
            # The pause crossed between admission and deadline calculation: the
            # crossed end is a due wake candidate, not a missing one.
            self.assertEqual(next_time_end(self.project, "worker",
                                           current_time=after), end.timestamp())
            pause_cache: dict = {}
            deadline = daemon_runtime._wake_deadline(
                self.config, self.project, "sample", "worker", 0.0,
                pause_wake_cache=pause_cache)
            self.assertIsNotNone(deadline)
            self.assertAlmostEqual(deadline, mono + 0.1)
            self.assertEqual(pause_cache, {"at": end.timestamp()})
            # The same due record must not re-arm while it persists: a second
            # pass with the still-stored record produces no pause candidate.
            self.assertEqual(len(read_pauses(self.project)), 1)
            self.assertIsNone(daemon_runtime._wake_deadline(
                self.config, self.project, "sample", "worker", 0.0,
                pause_wake_cache=pause_cache))
            self.assertEqual(pause_cache, {"at": end.timestamp()})
            # That wake drives a gate pass, which retires the pause once. The
            # next calculation then has no pause candidate and releases the guard.
            self.assertFalse(gate_paused(self.project, "worker",
                                         current_time=after, facts={}))
            self.assertEqual(read_pauses(self.project), [])
            self.assertIsNone(next_time_end(self.project, "worker", current_time=after))
            self.assertIsNone(daemon_runtime._wake_deadline(
                self.config, self.project, "sample", "worker", 0.0,
                pause_wake_cache=pause_cache))
            self.assertEqual(pause_cache, {})

    def test_due_pause_wakes_once_without_retirement_for_periodic_role(self):
        # A periodic role never retires a due pause at the gate, so the record
        # persists across passes. The crossed end is a one-shot edge: one
        # clipped wake, then no pause candidate while the same end stays due.
        import datetime
        from mizu.scoped_pause import next_time_end, read_pauses, record_pause

        mono, wall = 1000.0, 2000.0
        at = (datetime.datetime.fromtimestamp(wall, datetime.timezone.utc)
              - datetime.timedelta(seconds=5)).isoformat()
        record_pause(self.project, name="periodic-due",
                     scope={"kind": "role", "role": "worker"},
                     cause={"source": "test"}, ends={"kind": "time", "at": at})
        due = next_time_end(self.project, "worker", current_time=wall)
        self.assertIsNotNone(due)
        self.assertLessEqual(due, wall)
        pause_cache: dict = {}
        with (patch.object(daemon_runtime.time, "monotonic", return_value=mono),
              patch.object(daemon_runtime.time, "time", return_value=wall),
              patch("mizu.probes.next_deadline", return_value=None),
              patch.object(daemon_runtime.check_jobs, "deferral", return_value=None),
              patch.object(daemon_runtime.queue_facts, "next_delivery_at",
                           return_value=None),
              patch.object(self.project.snapshots, "get",
                           return_value={"state": "run"})):
            first = daemon_runtime._wake_deadline(
                self.config, self.project, "sample", "worker", 0.0,
                pause_wake_cache=pause_cache)
            self.assertIsNotNone(first)
            self.assertAlmostEqual(first, mono + 0.1)
            self.assertEqual(len(pause_cache), 1)
            # No retirement: the record persists but must not re-arm.
            self.assertEqual(len(read_pauses(self.project)), 1)
            self.assertIsNone(daemon_runtime._wake_deadline(
                self.config, self.project, "sample", "worker", 0.0,
                pause_wake_cache=pause_cache))
            self.assertIsNone(daemon_runtime._wake_deadline(
                self.config, self.project, "sample", "worker", 0.0,
                pause_wake_cache=pause_cache))
            self.assertEqual(len(read_pauses(self.project)), 1)
            self.assertEqual(len(pause_cache), 1)
            self.assertEqual(pause_cache, {"at": due})

    def test_scoped_pause_end_is_read_once(self):
        with (patch.object(daemon_runtime.time, "monotonic", return_value=1000.0),
              patch.object(daemon_runtime.time, "time", return_value=2000.0),
              patch("mizu.probes.next_deadline", return_value=None),
              patch.object(daemon_runtime.check_jobs, "deferral", return_value=None),
              patch.object(daemon_runtime.queue_facts, "next_delivery_at",
                           return_value=None),
              patch.object(daemon_runtime.scoped_pause, "next_time_end",
                           return_value=None) as read):
            self.assertIsNone(daemon_runtime._wake_deadline(
                self.config, self.project, "sample", "worker", 0.0))
        self.assertEqual(read.call_count, 1)

    def test_next_vcs_poll_is_a_wake_deadline(self):
        import json
        import tempfile
        from mizu_development.ci_observation import POLL_STATE_FILE
        mono, wall = 1000.0, 2000.0
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)

            class Snaps:
                @classmethod
                def get(cls):
                    return {"outcome": "continue", "finish_effects": outcome_effects(self.config).pin("continue"), "state": "Now: waiting for CI."}

            class Stub:
                snapshots = Snaps()
                control_value = {"armed": True, "paused": False}

                @classmethod
                def control(cls):
                    return cls.control_value

            Stub.root = root
            with (patch.object(daemon_runtime.time, "monotonic", return_value=mono),
                  patch.object(daemon_runtime.time, "time", return_value=wall),
                  patch("mizu.probes.next_deadline", return_value=None),
                  patch.object(daemon_runtime.check_jobs, "deferral", return_value=None),
                  patch.object(daemon_runtime.queue_facts, "next_delivery_at", return_value=None),
                  patch.object(vcs_poll, "vcs_poll_enabled", return_value=True),
                  patch.object(vcs_poll, "vcs_poll_interval", return_value=300.0)):
                # Never polled: due now (one-second floor).
                self.assertEqual(daemon_runtime._wake_deadline(
                    self.config, Stub(), "sample", "worker", 0.0), 1001.0)
                # Polled 100 s ago with a 300 s interval: wake in 200 s.
                (root / POLL_STATE_FILE).parent.mkdir(parents=True, exist_ok=True)
                (root / POLL_STATE_FILE).write_text(json.dumps(
                    {"last_fetch": wall - 100, "last_poll": wall - 100,
                     "last_ci_wait_poll": wall - 100, "last_proposal_poll": None}))
                self.assertEqual(daemon_runtime._wake_deadline(
                    self.config, Stub(), "sample", "worker", 0.0), 1200.0)
                # A stale proposal stamp is only a deadline while that stream is
                # enabled: a disabled proposal poll never advances it.
                (root / POLL_STATE_FILE).write_text(json.dumps(
                    {"last_fetch": wall - 100, "last_poll": wall - 100,
                     "last_ci_wait_poll": wall - 100, "last_proposal_poll": wall - 1000}))
                with patch.object(vcs_poll, "vcs_poll_proposals_enabled",
                                  return_value=False):
                    self.assertEqual(daemon_runtime._wake_deadline(
                        self.config, Stub(), "sample", "worker", 0.0), 1200.0)
                with patch.object(vcs_poll, "vcs_poll_proposals_enabled",
                                  return_value=True):
                    self.assertEqual(daemon_runtime._wake_deadline(
                        self.config, Stub(), "sample", "worker", 0.0), 1001.0)
                # A rollback makes the fetch due now, not after the old clock catches up.
                (root / POLL_STATE_FILE).write_text(json.dumps({"last_fetch": wall + 3600}))
                self.assertEqual(daemon_runtime._wake_deadline(
                    self.config, Stub(), "sample", "worker", 0.0), 1001.0)
                # A damaged cache still allows recovery at the configured cadence.
                (root / POLL_STATE_FILE).write_text("{")
                self.assertEqual(daemon_runtime._wake_deadline(
                    self.config, Stub(), "sample", "worker", 0.0), 1300.0)
                # Paused: no poll runs, so no poll deadline.
                Stub.control_value = {"armed": True, "paused": True}
                self.assertIsNone(daemon_runtime._wake_deadline(
                    self.config, Stub(), "sample", "worker", 0.0))

    def test_paused_project_has_no_overdue_probe_timer(self):
        mono, wall = 1000.0, 1795600000.0

        class Snaps:
            @classmethod
            def get(cls):
                return {"outcome": "continue", "finish_effects": outcome_effects(self.config).pin("continue"), "state": "Now."}

        class Stub:
            snapshots = Snaps()
            control_state = {"armed": True, "paused": True}
            control_reads = 0

            def control(self):
                self.control_reads += 1
                return self.control_state

        project = Stub()
        with (patch.object(daemon_runtime.time, "monotonic", return_value=mono),
              patch.object(daemon_runtime.time, "time", return_value=wall),
              patch("mizu.probes.next_deadline", return_value=wall - 10),
              patch.object(daemon_runtime.queue_facts, "next_delivery_at", return_value=None),
              patch.object(daemon_runtime.check_jobs, "deferral", return_value=None)):
            self.assertIsNone(daemon_runtime._wake_deadline(
                self.config, project, "sample", "worker", 0.0))
            self.assertEqual(project.control_reads, 1)
            project.control_state = {"armed": True, "paused": False}
            self.assertEqual(daemon_runtime._wake_deadline(
                self.config, project, "sample", "worker", 0.0), mono + 0.1)
            self.assertEqual(project.control_reads, 2)

    def test_paused_elapsed_wait_does_not_reload_in_a_busy_loop(self):
        # A paused deployment with a due wait used to reload config and re-arm a
        # 0.1s deadline ~10x/s with zero admissions. It must settle instead.
        config = self._settled_daemon_project(
            paused=True, wake_at=time.time() - 30.0)
        loads = [0]
        real_load = daemon_runtime.load
        def counted_load(*a, **k):
            loads[0] += 1
            return real_load(*a, **k)
        stop_handlers = []
        def capture_signal(sig, handler):
            if callable(handler):
                stop_handlers.append(handler)
            return None
        with (patch.object(daemon_runtime, "load", side_effect=counted_load),

              patch.object(daemon_runtime.signal, "signal", side_effect=capture_signal),
              patch.object(daemon_runtime, "lock", return_value=nullcontext()),
              patch("builtins.print")):
            stopper = threading.Timer(2.2, lambda: stop_handlers[0](None, None))
            stopper.start()
            daemon_runtime.daemon(config, "sample", "worker")
            stopper.join()
        self.assertLessEqual(loads[0], 2, loads[0])

    def test_only_real_facts_bound_the_wait_without_an_idle_tick(self):
        config = dataclasses.replace(
            self.config,
            limits=dataclasses.replace(self.config.limits, idle_seconds=3600))
        mono, wall = 1000.0, 2000.0
        with (patch.object(daemon_runtime.time, "monotonic", return_value=mono),
              patch.object(daemon_runtime.time, "time", return_value=wall),
              patch("mizu.probes.next_deadline", return_value=None),
              patch.object(daemon_runtime.check_jobs, "deferral", return_value=None),
              patch.object(self.project.snapshots, "get", return_value={"state": "run"})):
            # No fact means no deadline: a quiet daemon waits for a writer hint.
            self.assertIsNone(
                daemon_runtime._wake_deadline(config, None, "sample", "worker", 0.0))
            # Delayed delivery and cooldown are exact facts, not idle samples.
            delivery = {"baseline": (), "at": 2003.0}
            self.assertEqual(daemon_runtime._wake_deadline(
                config, None, "sample", "worker", 0.0, delivery_cache=delivery), 1003.0)
            self.assertEqual(daemon_runtime._wake_deadline(
                config, None, "sample", "worker", 1001.5, delivery_cache=delivery), 1001.5)
            # A persisted check wait survives a restart that reset cooldown.
            hold = {"id": "job", "wait_until": 2002.0, "status": "queued"}
            with patch.object(daemon_runtime.check_jobs, "deferral", return_value=hold):
                self.assertEqual(daemon_runtime._wake_deadline(
                    config, self.project, "sample", "worker", 0.0), 1002.0)
            # A malformed hold must not fall back to an idle observation.
            with patch.object(daemon_runtime.check_jobs, "deferral",
                              return_value={**hold, "wait_until": float("nan")}):
                self.assertIsNone(daemon_runtime._wake_deadline(
                    config, self.project, "sample", "worker", 0.0))

    def test_watched_dir_hint_wakes_before_the_exact_deadline(self):
        import tempfile
        import threading

        from mizu import daemon_wake, fs
        with tempfile.TemporaryDirectory(prefix="daemon-hint-") as td:
            root = Path(td)
            (root / "wake").mkdir()
            baseline = daemon_wake.fingerprint(root)
            stop = threading.Event()

            def publish_hint():
                (root / "wake" / "hint").write_text("wake\n")
                # NTFS does not reliably move a directory mtime on child
                # creation; writers publish a hint explicitly and the wait
                # path watches that hint, not raw filesystem churn.
                fs.touch_directory(root / "wake")

            hint = threading.Timer(0.05, publish_hint)
            hint.start()
            try:
                started = time.monotonic()
                reason = daemon_wake.wait(stop, root, baseline, started + 5, poll=0.01)
            finally:
                stop.set()
                hint.join(timeout=1)
            self.assertEqual(reason, "change")
            self.assertLess(time.monotonic() - started, 2.0)

    def test_deadline_wake_rechecks_admission_without_a_state_change(self):
        stop = Mock()
        stop.is_set.side_effect = [False, False, False, True]
        with (patch.object(daemon_runtime.threading, "Event", return_value=stop),
              patch.object(daemon_runtime.signal, "signal"),
              patch.object(daemon_runtime, "lock", return_value=nullcontext()),
              patch.object(daemon_runtime, "load", return_value=self.config),
              patch.object(daemon_runtime, "Project", return_value=self.project),
              patch.object(daemon_runtime, "should_run", return_value=False) as admission,
              patch("mizu.probes.service_due", return_value=None),
              patch("mizu.probes.next_deadline", return_value=None),
              patch.object(daemon_runtime.queue_facts, "next_delivery_at", return_value=None),
              patch.object(daemon_runtime.daemon_wake, "wait",
                           side_effect=["change", "deadline", "stop"]) as wake_wait,
              patch("builtins.print")):
            daemon_runtime.daemon(self.config, "sample", "worker")
        # Without memo invalidation on a deadline, the last pass would reuse the
        # negative admission and a fact that lapsed could never wake the role.
        self.assertEqual(admission.call_count, 3)
        self.assertEqual([call.args[3] for call in wake_wait.call_args_list], [None] * 3)

    def test_check_wait_result_reports_the_real_bound(self):
        from support import ScriptDriver
        from mizu import check_jobs
        from mizu.runtime import Engine

        roles = {name: dataclasses.replace(role, capabilities=(*role.capabilities, "check_job"))
                 for name, role in self.config.roles.items()}
        config = dataclasses.replace(
            self.config, roles=roles,
            limits=dataclasses.replace(self.config.limits, idle_seconds=3600))
        self.project.config = config

        def act(ctx, *_):
            job = ctx._op_verify({})
            ctx._op_finish({"outcome": "wait", "summary": "Frozen", "state": "Waiting",
                            "wait_for_check": job["id"], "wait_seconds": 42})

        before = time.time()
        result = Engine(config, driver=ScriptDriver(act)).run(self.project, "worker")
        bound = result["waiting_for_check"]["wait_until"]
        self.assertEqual(result["status"], "waiting")
        self.assertEqual(result["next_evaluation_at"], bound)
        self.assertGreaterEqual(bound, before + 41)
        self.assertEqual(check_jobs.deferral(self.project, "worker")["wait_until"], bound)
