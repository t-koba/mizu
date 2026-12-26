"""A unit's waiting bound holds dispatch only until the watched state changes."""
import contextlib
import dataclasses
import unittest
from contextlib import nullcontext
from unittest.mock import Mock, patch

from support import Fixture
from mizu.admission import queue_state_path
from mizu.runtime import daemon


class StopClock:
    """Fake clock that advances only on wait and stops after ``limit`` waits."""

    def __init__(self, limit):
        self.now = 1000.0
        self.waits = []
        self.limit = limit

    def is_set(self):
        return len(self.waits) >= self.limit

    def wait(self, seconds):
        self.waits.append(seconds)
        self.now += seconds
        return self.is_set()


class WaitingHoldTests(Fixture):
    def _run(self, change_at, met=False, delivery_at=None, vcs_poll=False):
        """Dispatch once (ending waiting with a far bound), then idle.

        ``change_at`` is the fake time at which the watched state changes
        (``None``: never). The waiter stand-in returns ``change`` at that time
        and otherwise sleeps to the deadline, like the real detector.
        ``delivery_at`` is a one-shot earlier deadline (a queued message
        becoming due) that ends the wait without a state change.
        ``vcs_poll`` seeds the periodic VCS-poll deadline, which is not a
        one-shot wake fact.
        """
        config = dataclasses.replace(
            self.config,
            limits=dataclasses.replace(self.config.limits, cooldown_seconds=5),
            roles={**self.config.roles,
                   "worker": dataclasses.replace(self.config.roles["worker"], cooldown_seconds=60)})
        clock = StopClock(limit=3)
        project = Mock()
        project.control.return_value = {"armed": True}
        if vcs_poll:
            from mizu_development.ci_observation import POLL_STATE_FILE
            from mizu.fs import write_json
            project.root = self.root
            project.snapshots.get.return_value = {}
            write_json(self.root / POLL_STATE_FILE,
                       {"last_fetch": clock.now, "last_poll": clock.now,
                        "last_ci_wait_poll": clock.now})
        dispatched_at = []
        state = {"generation": 0}
        deliveries = iter(() if delivery_at is None else (delivery_at,))

        def next_delivery(*args, **kwargs):
            return next(deliveries, None)

        def run(*args, **kwargs):
            dispatched_at.append(clock.now)
            # The unit waits for something a day away.
            return {"status": "waiting", "next_evaluation_at": clock.now + 86400}

        def probe(*args):
            if met == "during-probe":
                # Completion immediately after the probe sampled a negative.
                state["generation"] = 1
                return False
            return met

        def fingerprint(*args, **kwargs):
            return ("state", state["generation"])

        def wait(stop, root, baseline, deadline, poll=None, config_file=None, config_files=(), fallback_poll=None):
            if fingerprint() != baseline:
                return "change"
            target = deadline if deadline is not None else clock.now + 0.1
            if change_at is not None and state["generation"] == 0 and change_at < target:
                stop.wait(max(0.0, change_at - clock.now))
                state["generation"] += 1
                return "stop" if stop.is_set() else "change"
            stop.wait(max(0.0, target - clock.now))
            return "stop" if stop.is_set() else "deadline"

        with contextlib.ExitStack() as stack:
            enter = stack.enter_context
            enter(patch("mizu.runtime.threading.Event", return_value=clock))
            enter(patch("mizu.runtime.signal.signal"))
            enter(patch("mizu.daemon_runtime.lock", return_value=nullcontext()))
            enter(patch("mizu.daemon_runtime.load", return_value=config))
            enter(patch("mizu.daemon_runtime.Project", return_value=project))
            enter(patch("mizu.runtime.editor.ingest"))
            enter(patch("mizu.daemon_runtime.should_run", return_value=True))
            enter(patch("mizu_development.vcs_poll.vcs_poll_enabled", return_value=vcs_poll))
            enter(patch("mizu.daemon_runtime.recorded_finish_effects",
                        return_value={"waiting": False}))
            enter(patch("mizu_development.vcs_poll.vcs_poll_interval", return_value=300.0))
            enter(patch("mizu_development.vcs_poll.vcs_poll_proposals_enabled", return_value=False))
            enter(patch("mizu.probes.service_due", return_value=None))
            enter(patch("mizu.probes.next_deadline", return_value=None))
            enter(patch("mizu.daemon_runtime.queue_facts.next_delivery_at", side_effect=next_delivery))
            enter(patch("mizu.daemon_runtime.daemon_wake.fingerprint", side_effect=fingerprint))
            enter(patch("mizu.daemon_runtime.daemon_wake.wait", side_effect=wait))
            enter(patch("mizu.daemon_runtime._wait_already_met", side_effect=probe))
            enter(patch("mizu.runtime.time.monotonic", side_effect=lambda: clock.now))
            enter(patch("mizu.runtime.time.time", side_effect=lambda: clock.now))
            engine = enter(patch("mizu.runtime.Engine"))
            enter(patch("builtins.print"))
            engine.return_value.run.side_effect = run
            daemon(config, "sample", "worker")
        return dispatched_at

    def test_without_a_change_the_bound_holds_dispatch(self):
        dispatched_at = self._run(change_at=None)
        self.assertEqual(dispatched_at[0], 1000.0)
        self.assertTrue(all(at >= 1000.0 + 86400 for at in dispatched_at[1:]))

    def test_a_change_after_the_unit_lifts_the_bound(self):
        # A message arrives ten minutes later: the role runs then (its cooldown
        # has passed), not a day later.
        dispatched_at = self._run(change_at=1600.0)
        self.assertEqual(dispatched_at[:2], [1000.0, 1600.0])

    def test_a_wait_met_while_the_unit_ran_runs_after_the_cooldown(self):
        # The awaited result landed before the unit finished, so the hold
        # baseline already contains it: no later change will arrive.
        for met in (True, "during-probe"):
            dispatched_at = self._run(change_at=None, met=met)
            self.assertEqual(dispatched_at[:2], [1000.0, 1060.0])

    def test_an_earlier_deadline_after_the_unit_lifts_the_bound(self):
        # A queued message becomes due ten minutes later without any watched
        # file changing: the bound is a wake deadline, not a dispatch gate, so
        # the role runs at its cooldown instead of a day later.
        dispatched_at = self._run(change_at=None, delivery_at=1030.0)
        self.assertEqual(dispatched_at[:2], [1000.0, 1060.0])

    def test_a_periodic_poll_deadline_does_not_lift_the_bound(self):
        # A VCS poll deadline fires without any state change: it is a hint to
        # look, not a one-shot wake fact, so the waiting bound still holds and
        # the role is not re-dispatched every poll interval.
        dispatched_at = self._run(change_at=None, vcs_poll=True)
        self.assertEqual(dispatched_at, [1000.0])

    def test_a_change_inside_the_cooldown_waits_for_the_cooldown(self):
        dispatched_at = self._run(change_at=1010.0)
        self.assertEqual(dispatched_at[:2], [1000.0, 1060.0])


class AdmissionQueueWakeTests(Fixture):
    def _watched_inputs(self, *, queue_name=None):
        """Watch sets across a refused dispatch and a succeeding one.

        ``queue_name`` renames the owner's state filename for this run, so a
        caller that hardcodes a different name cannot pass the assertion.
        """
        from mizu.errors import Busy
        config = self.config
        clock = StopClock(limit=3)
        project = Mock()
        project.control.return_value = {"armed": True}
        outcomes = [Busy("Older execution admission is ready"), {"status": "done"}]
        watched = []

        def run(*args, **kwargs):
            outcome = outcomes.pop(0) if outcomes else {"status": "done"}
            if isinstance(outcome, Exception):
                raise outcome
            return outcome

        def wait(stop, root, baseline, deadline, poll=None, config_file=None, config_files=(), fallback_poll=None):
            watched.append(tuple(config_files))
            stop.wait(1.0)
            return "stop" if stop.is_set() else "change"

        patches = [
            patch("mizu.runtime.threading.Event", return_value=clock),
            patch("mizu.runtime.signal.signal"),
            patch("mizu.daemon_runtime.lock", return_value=nullcontext()),
            patch("mizu.daemon_runtime.load", return_value=config),
            patch("mizu.daemon_runtime.Project", return_value=project),
            patch("mizu.runtime.editor.ingest"),
            patch("mizu.daemon_runtime.should_run", return_value=True),
            patch("mizu.probes.service_due", return_value=None),
            patch("mizu.probes.next_deadline", return_value=None),
            patch("mizu.daemon_runtime.queue_facts.next_delivery_at", return_value=None),
            patch("mizu.daemon_runtime.daemon_wake.fingerprint", return_value=("state",)),
            patch("mizu.daemon_runtime.daemon_wake.wait", side_effect=wait),
            patch("mizu.runtime.time.monotonic", side_effect=lambda: clock.now),
            patch("mizu.runtime.time.time", side_effect=lambda: clock.now),
        ]
        if queue_name is not None:
            patches.append(patch("mizu.admission.QUEUE_STATE_NAME", queue_name))
        with contextlib.ExitStack() as stack:
            for context in patches:
                stack.enter_context(context)
            engine = stack.enter_context(patch("mizu.runtime.Engine"))
            stack.enter_context(patch("builtins.print"))
            engine.return_value.run.side_effect = run
            daemon(config, "sample", "worker")
        return watched

    def test_busy_dispatch_watches_the_admission_queue_until_it_runs(self):
        watched = self._watched_inputs()
        queue = queue_state_path(self.config)
        # Refused as Busy: the next wait also watches the admission queue.
        self.assertIn(queue, watched[0])
        # The pass that runs still waits on the inputs it armed with; after
        # it, the queue is no longer one of the daemon's inputs.
        self.assertNotIn(queue, watched[2])

    def test_queue_watch_follows_the_owners_state_filename(self):
        watched = self._watched_inputs(queue_name="renamed-queue.json")
        renamed = self.config.data / "slots" / "renamed-queue.json"
        self.assertIn(renamed, watched[0])
        self.assertNotIn(self.config.data / "slots" / "queue.json", watched[0])
        self.assertNotIn(renamed, watched[2])


if __name__ == "__main__":
    unittest.main()
