"""M1 step 5: daemon periodic fetch with fake-clock tests. Offline only."""
import dataclasses
import os
import sys
import unittest

from support import Fixture
from mizu_development import vcs
from mizu.errors import Denied
from mizu_development.vcs_poll_policy import upstream_fetch_due
from mizu_development.vcs_upstream_poll import poll_upstream

SHA_A = "a" * 40


def adapter_settings(code, timeout=5, maximum=524288):
    return {"command": [sys.executable, "-c", code],
            "timeout_seconds": timeout, "max_bytes": maximum}


def fetch_code(refs_json):
    return ("import sys,json; json.load(sys.stdin); "
            "print(json.dumps({'refs': %s}))" % refs_json)


class DaemonPeriodicFetchTests(Fixture):
    def _configured(self, refs_json='{"main": "%s"}' % SHA_A):
        return dataclasses.replace(
            self.config, vcs=adapter_settings(fetch_code(refs_json)))

    def test_due_needs_fake_clock_interval(self):
        self.assertTrue(upstream_fetch_due(None, 100.0, 15.0))
        self.assertTrue(upstream_fetch_due(0.0, 15.0, 15.0))
        self.assertFalse(upstream_fetch_due(0.0, 14.9, 15.0))
        self.assertTrue(upstream_fetch_due(10.0, 25.0, 15.0))
        self.assertFalse(upstream_fetch_due(10.0, 24.9, 15.0))

    def test_disabled_adapter_never_polls(self):
        calls = []
        state = {"last_fetch": None}
        out = poll_upstream(self.config, self.project, state, now=100.0,
                            interval=15.0,
                            refresh=lambda c, p: calls.append(1) or {"injected": 1})
        self.assertIsNone(out)
        self.assertEqual(calls, [])
        self.assertIsNone(state.get("last_fetch"))

    def test_poll_refreshes_once_per_interval(self):
        # Pure fake clock: no adapter subprocess, so Windows timer resolution
        # and process startup cannot affect the interval boundary.
        config = dataclasses.replace(
            self.config,
            vcs={"command": ["fake-vcs"], "timeout_seconds": 5,
                 "max_bytes": 524288})
        before = self.project.snapshots.get()["id"]
        state: dict = {"last_fetch": None}
        calls: list[int] = []

        def fake_refresh(c, p):
            calls.append(1)
            receipt = vcs.inject_refs(p.root, {"main": SHA_A})
            return {**receipt, "refs": {"main": SHA_A}}

        first = poll_upstream(config, self.project, state, now=0.0,
                              interval=15.0, refresh=fake_refresh)
        self.assertTrue(first["ok"])
        self.assertEqual(first["event"], "upstream_fetch")
        self.assertEqual(first["injected"], 1)
        self.assertEqual(vcs.read_ref(self.project.root, "main"), SHA_A)
        self.assertEqual(calls, [1])
        # Not due yet: no second refresh call, no new event.
        skipped = poll_upstream(config, self.project, state, now=14.0,
                                interval=15.0, refresh=fake_refresh)
        self.assertIsNone(skipped)
        self.assertEqual(calls, [1])
        # Due again at the interval boundary.
        second = poll_upstream(config, self.project, state, now=15.0,
                               interval=15.0, refresh=fake_refresh)
        self.assertTrue(second["ok"])
        self.assertEqual(calls, [1, 1])
        # Periodic refresh never publishes: same snapshot, refs digest-excluded.
        self.assertEqual(self.project.snapshots.get()["id"], before)

    def test_poll_failure_is_best_effort_event_never_silent_publish(self):
        config = dataclasses.replace(
            self.config, vcs=adapter_settings("import sys; sys.exit(3)"))
        before = self.project.snapshots.get()["id"]
        state: dict = {"last_fetch": None}
        event = poll_upstream(config, self.project, state, now=50.0, interval=15.0)
        self.assertEqual(event["event"], "upstream_fetch")
        self.assertFalse(event["ok"])
        self.assertIn("error", event)
        # Failure advances the clock so the daemon cannot busy-loop ...
        self.assertEqual(state["last_fetch"], 50.0)
        # ... and the very next tick stays quiet until the interval elapses.
        again = poll_upstream(config, self.project, state, now=51.0, interval=15.0)
        self.assertIsNone(again)
        # Nothing published and nothing injected on failure.
        self.assertEqual(self.project.snapshots.get()["id"], before)
        self.assertEqual(vcs.list_refs(self.project.root), [])


    def test_poll_default_refresh_caps_fetch_injects_and_stamps_event(self):
        from unittest.mock import patch
        from mizu_development import vcs_upstream_poll

        config = dataclasses.replace(
            self.config,
            vcs={"command": ["fake-vcs"], "timeout_seconds": 120,
                 "max_bytes": 524288, "poll_fetch_timeout_seconds": 7})
        refs = {"main": SHA_A}
        state: dict = {"last_fetch": None}
        with patch.object(vcs, "invoke", return_value={"refs": refs}) as fetch, \
                patch.object(vcs_upstream_poll, "now_iso", return_value="2026-01-02T03:04:05+00:00"):
            event = poll_upstream(config, self.project, state, now=123.0,
                                  interval=15.0)

        fetch.assert_called_once()
        settings = fetch.call_args.args[0]
        self.assertEqual(settings["timeout_seconds"], 7)
        self.assertEqual(fetch.call_args.args[1], {"op": "fetch"})
        self.assertEqual(vcs.read_ref(self.project.root, "main"), SHA_A)
        self.assertEqual(state, {"last_fetch": 123.0, "last_error": "", "last_ok": 123.0})
        self.assertEqual(event, {"event": "upstream_fetch", "ok": True,
                                 "injected": 1, "prefix": "refs/remotes/upstream",
                                 "trust": "external-untrusted",
                                 "time": "2026-01-02T03:04:05+00:00"})

    def test_future_timestamp_is_due_after_clock_reset(self):
        # Persisted wall-clock in the future (or stale monotonic above the new
        # clock after a reboot) must not suppress polling.
        self.assertTrue(upstream_fetch_due(200.0, 10.0, 15.0))

    def test_shared_state_refresh_suppresses_second_daemon(self):
        from mizu_development.vcs_poll import poll_project_vcs
        config = dataclasses.replace(
            self.config, vcs=adapter_settings("import sys; sys.exit(3)"))
        first_state: dict = {"last_fetch": None}
        first = poll_project_vcs(config, self.project, first_state,
                                 now=1000.0, interval=300.0)
        self.assertTrue(first)
        # A second daemon with fresh memory reads the shared file and skips
        # within the interval: once per project per interval holds.
        second_state: dict = {"last_fetch": None}
        cache = self.project.root / "vcs-poll.json"
        os.utime(cache, (1000, 1000))
        before = cache.stat().st_mtime_ns
        skipped = poll_project_vcs(config, self.project, second_state,
                                   now=1100.0, interval=300.0)
        self.assertEqual(skipped, [])
        self.assertEqual(second_state.get("last_fetch"), 1000.0)
        self.assertEqual(cache.stat().st_mtime_ns, before)

    def test_poll_failure_does_not_raise_denied(self):
        def boom(config, project):
            raise Denied("boom")
        state: dict = {"last_fetch": None}
        config = self._configured()
        event = poll_upstream(config, self.project, state, now=7.0,
                              interval=15.0, refresh=boom)
        self.assertFalse(event["ok"])
        self.assertIn("boom", event["error"])


if __name__ == "__main__":
    raise SystemExit(unittest.main())
