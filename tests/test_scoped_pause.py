"""Generic scoped pauses: durable records with cause and fact/time end-of-life.

The kernel stores the cause opaquely and ends a pause by matching a named fact
or a time, never by interpreting the cause. These tests cover the mechanism and
the two run gates that consult it, including fact ends released by durable
success facts; configuration-driven reaction and removal of the failure brake
belong to later slices.
"""
import contextlib
import datetime as dt
import threading
import time
from unittest.mock import patch

import mizu.scoped_pause as scoped_pause
from mizu import daemon_wake, fs

from support import Fixture
from mizu.errors import Busy, Denied
from mizu.fs import read_json, write_json
from mizu.scoped_pause import (
    END_ANY, END_FACT, END_TIME, MAX_ANY_ENDS, MAX_PAUSES, SCOPE_PROJECT, SCOPE_ROLE,
    UnreadablePauseState, _valid_end, admit_after_elapsed, applies_to, clear_pauses,
    end_due, end_pause,
    gate_paused, next_time_end, is_paused as _is_paused, pause_ended,
    read_pauses, record_pause,
)


def project_scope():
    return {"kind": SCOPE_PROJECT}


def role_scope(name="worker"):
    return {"kind": SCOPE_ROLE, "role": name}


def time_end(at="2030-01-01T00:00:00+00:00"):
    return {"kind": END_TIME, "at": at}


def fact_end(name="unit_failure", role="worker", generation=1):
    return {"kind": END_FACT, "name": name, "role": role, "generation": generation}


def any_end(*subs):
    return {"kind": END_ANY, "of": list(subs)}


def cause(**fields):
    return fields or {"kind": "failure_brake", "error_class": "ProtocolError"}


def corrupt_store(project):
    """Leave managed pause state unreadable without exercising a product writer."""
    path = project.root / "health" / "pauses" / "records.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("not json")
    return path


class ScopedPauseTests(Fixture):

    def _eventually_woken(self, baseline):
        deadline = time.monotonic() + 3.0
        root = self.project.root
        while daemon_wake.fingerprint(root) == baseline and time.monotonic() < deadline:
            time.sleep(0.02)
        self.assertNotEqual(daemon_wake.fingerprint(root), baseline)

    def test_pause_record_and_end_publish_wake_hint(self):
        directory = self.project.root / "health" / "pauses"
        directory.mkdir(parents=True, exist_ok=True)
        baseline = daemon_wake.fingerprint(self.project.root)
        with patch("mizu.scoped_pause.touch_directory",
                   wraps=fs.touch_directory) as touch:
            self.assertIsNotNone(record_pause(
                self.project, name="wake", scope=role_scope(),
                cause=cause(), ends=time_end()))
            touch.assert_called_once_with(directory)
        self._eventually_woken(baseline)
        baseline = daemon_wake.fingerprint(self.project.root)
        with patch("mizu.scoped_pause.touch_directory",
                   wraps=fs.touch_directory) as touch:
            self.assertTrue(end_pause(self.project, "wake"))
            touch.assert_called_once_with(directory)
        self._eventually_woken(baseline)

    def test_pause_retirement_writes_publish_wake_hint(self):
        directory = self.project.root / "health" / "pauses"
        self.assertIsNotNone(record_pause(
            self.project, name="due", scope=project_scope(),
            cause=cause(), ends=time_end("2030-01-01T00:00:00+00:00")))
        with patch("mizu.scoped_pause.touch_directory",
                   wraps=fs.touch_directory) as touch:
            self.assertFalse(gate_paused(
                self.project, "worker", current_time="2031-01-01T00:00:00+00:00"))
            touch.assert_called_once_with(directory)
        self.assertIsNotNone(record_pause(
            self.project, name="due", scope=project_scope(),
            cause=cause(), ends=time_end("2030-01-01T00:00:00+00:00")))
        with patch("mizu.scoped_pause.touch_directory",
                   wraps=fs.touch_directory) as touch:
            self.assertEqual(end_due(
                self.project, current_time="2031-01-01T00:00:00+00:00", facts={}),
                ["due"])
            touch.assert_called_once_with(directory)

    def test_record_and_read_pause(self):
        record = record_pause(self.project, name="p1", scope=role_scope(),
                              cause=cause(), ends=time_end())
        self.assertIsNotNone(record)
        stored = read_pauses(self.project)
        self.assertEqual(len(stored), 1)
        self.assertEqual(stored[0], record)
        self.assertEqual(record["name"], "p1")
        self.assertEqual(record["scope"]["role"], "worker")
        self.assertIn("created_at", record)

    def test_record_is_idempotent_by_name(self):
        record_pause(self.project, name="p1", scope=project_scope(),
                     cause=cause(a=1), ends=time_end())
        record_pause(self.project, name="p1", scope=project_scope(),
                     cause=cause(a=2), ends=time_end())
        stored = read_pauses(self.project)
        self.assertEqual(len(stored), 1)
        self.assertEqual(stored[0]["cause"], {"a": 2})

    def test_project_and_role_scopes_are_distinct(self):
        record_pause(self.project, name="all", scope=project_scope(),
                     cause=cause(), ends=time_end())
        record_pause(self.project, name="one", scope=role_scope("reviewer"),
                     cause=cause(), ends=time_end())
        pauses = read_pauses(self.project)
        by_name = {r["name"]: r for r in pauses}
        self.assertTrue(applies_to(by_name["all"], role_name="worker"))
        self.assertTrue(applies_to(by_name["all"], role_name="reviewer"))
        self.assertFalse(applies_to(by_name["one"], role_name="worker"))
        self.assertTrue(applies_to(by_name["one"], role_name="reviewer"))

    def test_time_end_ends_without_reading_cause(self):
        pause = {"scope": project_scope(), "cause": {"opaque": "ignored"},
                 "ends": time_end("2030-01-01T00:00:00+00:00")}
        self.assertFalse(pause_ended(pause, current_time="2029-01-01T00:00:00+00:00",
                                     facts={}))
        self.assertTrue(pause_ended(pause, current_time="2030-01-01T00:00:00+00:00",
                                    facts={}))
        self.assertTrue(pause_ended(pause, current_time="2031-01-01T00:00:00+00:00",
                                    facts={}))

    def test_fact_end_matches_name_role_and_generation(self):
        pause = {"scope": role_scope(), "cause": {"opaque": "ignored"},
                 "ends": fact_end("unit_success", "worker", 4)}
        self.assertFalse(pause_ended(pause, current_time="2020-01-01T00:00:00+00:00",
                                     facts={("unit_success", "worker"): 3}))
        self.assertTrue(pause_ended(pause, current_time="2020-01-01T00:00:00+00:00",
                                    facts={("unit_success", "worker"): 4}))
        self.assertTrue(pause_ended(pause, current_time="2020-01-01T00:00:00+00:00",
                                    facts={("unit_success", "worker"): 9}))
        self.assertFalse(pause_ended(pause, current_time="2020-01-01T00:00:00+00:00",
                                     facts={("unit_success", "reviewer"): 9}))
        self.assertFalse(pause_ended(pause, current_time="2020-01-01T00:00:00+00:00",
                                     facts={("other", "worker"): 9}))

    def test_any_end_ends_when_any_sub_condition_is_met(self):
        pause = {"scope": role_scope(), "cause": {"opaque": "ignored"},
                 "ends": any_end(time_end("2030-01-01T00:00:00+00:00"),
                                 fact_end("unit_success", "worker", 2))}
        self.assertTrue(_valid_end(pause["ends"]))
        self.assertFalse(pause_ended(pause, current_time="2029-01-01T00:00:00+00:00",
                                     facts={("unit_success", "worker"): 1}))
        self.assertTrue(pause_ended(pause, current_time="2029-01-01T00:00:00+00:00",
                                    facts={("unit_success", "worker"): 2}))
        self.assertTrue(pause_ended(pause, current_time="2030-01-01T00:00:00+00:00",
                                    facts={}))
        self.assertFalse(pause_ended(pause, current_time="2029-01-01T00:00:00+00:00",
                                     facts={("unit_success", "reviewer"): 9}))

    def test_any_end_rejects_empty_nested_and_invalid_sub_conditions(self):
        invalid = [
            any_end(),
            any_end({"kind": "other"}),
            any_end(None),
            any_end(time_end(), {"kind": "not-an-end"}),
            any_end(any_end(time_end())),
            any_end(time_end(), {"kind": END_ANY, "of": [fact_end()]}),
            any_end(*[time_end()] * (MAX_ANY_ENDS + 1)),
            {"kind": END_ANY, "of": "not a list"},
        ]
        for ends in invalid:
            with self.subTest(ends=ends):
                self.assertFalse(_valid_end(ends))
                self.assertIsNone(record_pause(self.project, name="p",
                                               scope=project_scope(), cause=cause(),
                                               ends=ends))

    def test_any_end_is_stored_opaquely_and_releases_the_gate(self):
        opaque = {"kind": "policy-owned", "note": "any bounded data"}
        record = record_pause(self.project, name="p", scope=role_scope(),
                              cause=opaque,
                              ends=any_end(time_end("2030-01-01T00:00:00+00:00"),
                                           fact_end("unit_success", "worker", 2)))
        self.assertEqual(record["cause"], opaque)
        self.assertEqual(read_pauses(self.project), [record])
        facts = {("unit_success", "worker"): 1}
        self.assertTrue(_is_paused(self.project, "worker", facts=facts))
        facts = {("unit_success", "worker"): 2}
        self.assertFalse(_is_paused(self.project, "worker", facts=facts))
        self.assertFalse(_is_paused(self.project, "worker", facts=facts,
                                    current_time="2031-01-01T00:00:00+00:00"))
        self.assertEqual(end_due(self.project,
                                 current_time="2029-01-01T00:00:00+00:00",
                                 facts=facts), ["p"])
        self.assertEqual(read_pauses(self.project), [])

    def test_end_due_removes_only_matching_records(self):
        record_pause(self.project, name="by-time", scope=project_scope(),
                     cause=cause(), ends=time_end("2030-01-01T00:00:00+00:00"))
        record_pause(self.project, name="by-fact", scope=role_scope(),
                     cause=cause(), ends=fact_end("unit_success", "worker", 2))
        record_pause(self.project, name="stays", scope=project_scope(),
                     cause=cause(), ends=time_end("2040-01-01T00:00:00+00:00"))
        ended = end_due(self.project, current_time="2031-01-01T00:00:00+00:00",
                        facts={("unit_success", "worker"): 2})
        self.assertEqual(sorted(ended), ["by-fact", "by-time"])
        self.assertEqual([r["name"] for r in read_pauses(self.project)], ["stays"])

    def test_end_pause_is_idempotent(self):
        record_pause(self.project, name="p1", scope=project_scope(),
                     cause=cause(), ends=time_end())
        self.assertTrue(end_pause(self.project, "p1"))
        self.assertTrue(end_pause(self.project, "p1"))
        self.assertEqual(read_pauses(self.project), [])

    def test_invalid_records_are_rejected(self):
        self.assertIsNone(record_pause(self.project, name="", scope=project_scope(),
                                       cause=cause(), ends=time_end()))
        self.assertIsNone(record_pause(self.project, name="p", scope={"kind": "other"},
                                       cause=cause(), ends=time_end()))
        self.assertIsNone(record_pause(self.project, name="p", scope=project_scope(),
                                       cause={}, ends=time_end()))
        self.assertIsNone(record_pause(self.project, name="p", scope=project_scope(),
                                       cause=cause(), ends={"kind": "other"}))
        self.assertIsNone(record_pause(self.project, name="p", scope=project_scope(),
                                       cause=cause(), ends=fact_end("f", "worker", -1)))

    def test_read_fails_closed_on_malformed_state(self):
        path = self.project.root / "health" / "pauses" / "records.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        for raw in ('not json', '[]', '{"version":2,"pauses":[]}',
                    '{"version":true,"pauses":[]}', '{"version":1,"pauses":"wrong"}',
                    '{"version":1,"pauses":[{}],"pauses":[]}'):
            with self.subTest(raw=raw):
                path.write_text(raw)
                with self.assertRaises(UnreadablePauseState):
                    read_pauses(self.project)

    def test_links_are_not_empty_stores_or_reset_targets(self):
        path = corrupt_store(self.project)
        path.unlink()
        try:
            path.symlink_to("missing")
        except OSError as exc:
            self.skipTest(str(exc))
        self.assertTrue(gate_paused(self.project, "worker"))
        path.unlink()
        path.parent.rmdir()
        target = self.project.root / "other"
        target.mkdir()
        path.parent.symlink_to(target, target_is_directory=True)
        self.assertTrue(gate_paused(self.project, "worker"))
        self.assertFalse(clear_pauses(self.project))
        self.assertFalse((target / path.name).exists())

    def test_reader_rejects_malformed_and_duplicate_records(self):
        path = self.project.root / "health" / "pauses" / "records.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        good = {"name": "ok", "scope": project_scope(), "cause": cause(),
                "ends": time_end(), "created_at": "2026-01-01T00:00:00+00:00"}
        for bad in ({"name": "bad"}, "junk", None):
            with self.subTest(record=bad):
                write_json(path, {"version": 1, "pauses": [good, bad]})
                with self.assertRaises(UnreadablePauseState):
                    read_pauses(self.project)
        write_json(path, {"version": 1, "pauses": [good, good]})
        with self.assertRaises(UnreadablePauseState):
            read_pauses(self.project)

    def test_reader_rejects_invalid_admit_after(self):
        path = self.project.root / "health" / "pauses" / "records.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        good = {"name": "ok", "scope": project_scope(), "cause": cause(),
                "ends": time_end(), "created_at": "2026-01-01T00:00:00+00:00"}
        for value in (123, "", [], None):
            with self.subTest(value=value):
                write_json(path, {"version": 1, "pauses": [{**good, "admit_after": value}]})
                with self.assertRaises(UnreadablePauseState):
                    read_pauses(self.project)
        valid = {**good, "admit_after": "2030-01-01T00:00:00+00:00"}
        write_json(path, {"version": 1, "pauses": [valid]})
        self.assertEqual(read_pauses(self.project), [valid])

    def test_reader_rejects_an_over_cap_store(self):
        path = self.project.root / "health" / "pauses" / "records.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        good = {"scope": project_scope(), "cause": cause(), "ends": time_end(),
                "created_at": "2026-01-01T00:00:00+00:00"}
        write_json(path, {"version": 1, "pauses": [
            {**good, "name": "p%04d" % i} for i in range(MAX_PAUSES + 1)]})
        with self.assertRaises(UnreadablePauseState):
            read_pauses(self.project)

    def test_cause_is_stored_opaquely(self):
        opaque = {"kind": "failure_brake", "error_class": "OSError",
                  "roles": ["worker"], "note": "any policy-owned data"}
        record = record_pause(self.project, name="p", scope=project_scope(),
                              cause=opaque, ends=time_end())
        self.assertEqual(record["cause"], opaque)
        self.assertEqual(read_pauses(self.project)[0]["cause"], opaque)

    def test_oversized_cause_is_rejected(self):
        big = {"blob": "x" * 2048}
        self.assertIsNone(record_pause(self.project, name="p", scope=project_scope(),
                                       cause=big, ends=time_end()))

    def test_pause_count_is_bounded(self):
        for i in range(MAX_PAUSES):
            self.assertIsNotNone(record_pause(
                self.project, name="p%04d" % i, scope=project_scope(),
                cause=cause(), ends=time_end()))
        self.assertIsNone(record_pause(self.project, name="overflow",
                                       scope=project_scope(), cause=cause(),
                                       ends=time_end()))
        self.assertEqual(len(read_pauses(self.project)), MAX_PAUSES)

    def test_store_never_grows_past_the_read_ceiling(self):
        # Individually valid records whose canonical store exceeds MAX_RECORD_BYTES
        # must be refused on write, so readers never silently see zero pauses.
        big_name = "\U0001F600" * 120  # 480 bytes, still <= MAX_NAME_CHARS.
        big_cause = {"blob": "\U0001F600" * 250}
        accepted = []
        for i in range(MAX_PAUSES):
            record = record_pause(
                self.project, name="%s%03d" % (big_name, i), scope=project_scope(),
                cause=big_cause, ends=fact_end(big_name, "worker", 1))
            if record is None:
                break
            accepted.append(record["name"])
        # The byte ceiling, not the count cap, is what stops further records.
        self.assertGreater(len(accepted), 0)
        self.assertLess(len(accepted), MAX_PAUSES)
        path = self.project.root / "health" / "pauses" / "records.json"
        self.assertLessEqual(path.stat().st_size, 256 * 1024)
        # Every accepted record is still readable: no clobber, no silent loss.
        self.assertEqual([r["name"] for r in read_pauses(self.project)],
                         sorted(accepted))

    def test_additive_no_control_or_brake_change(self):
        record_pause(self.project, name="p", scope=project_scope(),
                     cause=cause(), ends=time_end())
        control = self.project.control()
        self.assertFalse(control["paused"])
        self.assertNotIn("pause_cause", control)
        health = self.project.root / "health" / "worker.json"
        self.assertFalse(health.exists())


class UnreadablePauseTests(Fixture):

    def test_valid_empty_store_still_reads_as_empty(self):
        self.assertEqual(read_pauses(self.project), [])  # no store written yet
        path = self.project.root / "health" / "pauses" / "records.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        write_json(path, {"version": 1, "pauses": []})
        self.assertEqual(read_pauses(self.project), [])
        self.assertFalse(_is_paused(self.project, "worker"))
        self.assertFalse(gate_paused(self.project, "worker"))

    def test_transient_read_error_clears_on_the_next_successful_read(self):
        path = corrupt_store(self.project)
        with self.assertRaises(UnreadablePauseState):
            read_pauses(self.project)
        self.assertTrue(_is_paused(self.project, "worker"))
        write_json(path, {"version": 1, "pauses": []})
        self.assertEqual(read_pauses(self.project), [])
        self.assertFalse(_is_paused(self.project, "worker"))
        self.assertFalse(gate_paused(self.project, "worker"))

    def test_unreadable_state_gates_role_and_project_scopes(self):
        corrupt_store(self.project)
        for role in ("worker", "reviewer", None):
            with self.subTest(role=role):
                self.assertTrue(_is_paused(self.project, role))
                self.assertTrue(gate_paused(self.project, role))
        # Neither a satisfied fact nor a distant time end can release state
        # whose records cannot be read.
        facts = {("unit_success", "worker"): 99}
        when = "2040-01-01T00:00:00+00:00"
        self.assertTrue(_is_paused(self.project, "worker", facts=facts,
                                   current_time=when))
        self.assertTrue(gate_paused(self.project, "worker", facts=facts,
                                    current_time=when))

    def test_gate_never_writes_over_unreadable_state(self):
        path = corrupt_store(self.project)
        before = path.read_bytes()
        with patch("mizu.scoped_pause.safe_write",
                   side_effect=AssertionError("wrote over unreadable state")):
            self.assertTrue(gate_paused(self.project, "worker"))
            self.assertTrue(gate_paused(self.project, "worker",
                                        current_time="2040-01-01T00:00:00+00:00"))
        self.assertEqual(path.read_bytes(), before)

    def test_gate_never_writes_over_unreadable_state_after_busy_probe(self):
        path = corrupt_store(self.project)
        before = path.read_bytes()

        @contextlib.contextmanager
        def busy_probe(_path, *, blocking=True, **_kwargs):
            if not blocking:
                raise Busy("writer in flight")
            yield

        with patch("mizu.scoped_pause.lock", side_effect=busy_probe):
            with patch("mizu.scoped_pause.safe_write",
                       side_effect=AssertionError("wrote over unreadable state")):
                self.assertTrue(gate_paused(self.project, "worker"))
        self.assertEqual(path.read_bytes(), before)

    def test_writers_refuse_unreadable_state_without_writing(self):
        path = corrupt_store(self.project)
        before = path.read_bytes()
        with patch("mizu.scoped_pause.safe_write",
                   side_effect=AssertionError("wrote over unreadable state")):
            self.assertIsNone(record_pause(
                self.project, name="p", scope=role_scope(), cause=cause(),
                ends=time_end()))
            self.assertFalse(end_pause(self.project, "p"))
            self.assertEqual(end_due(self.project,
                                     current_time="2040-01-01T00:00:00+00:00",
                                     facts={}), [])
        self.assertEqual(path.read_bytes(), before)

    def test_next_time_end_is_none_when_unreadable(self):
        corrupt_store(self.project)
        self.assertIsNone(next_time_end(self.project, "worker",
                                        current_time="2029-06-01T00:00:00+00:00"))
        self.assertIsNone(next_time_end(self.project, "worker"))

    def test_clear_pauses_recovers_an_unreadable_store(self):
        path = corrupt_store(self.project)
        self.assertTrue(clear_pauses(self.project))
        self.assertEqual(read_pauses(self.project), [])
        self.assertEqual(read_json(path), {"version": 1, "pauses": []})
        for role in ("worker", "reviewer", None):
            with self.subTest(role=role):
                self.assertFalse(_is_paused(self.project, role))
                self.assertFalse(gate_paused(self.project, role))
        self.assertTrue(clear_pauses(self.project))
        self.assertEqual(read_pauses(self.project), [])


class _ReachedGuard(Exception):
    pass


class ScopedPauseGatingTests(Fixture):

    @staticmethod
    def _counted_lock(calls):
        """Simulated lock: counts blocking flags, exercises no real lock.

        This is a call-level simulation of lock acquisition; the record store
        remains the fixture's real on-disk store, but no filesystem lock
        contention is exercised here.
        """
        @contextlib.contextmanager
        def counted(path, **kwargs):
            calls.append(kwargs.get("blocking", True))
            yield
        return counted

    def test_no_pauses_behaves_like_the_control_flag(self):
        # Armed, unpaused project with no scoped pauses: gate is open.
        self.assertFalse(_is_paused(self.project, "worker"))
        control = self.project.set_control(paused=True, reason="manual")
        self.assertTrue(_is_paused(self.project, "worker", control=control))
        self.project.set_control(paused=False)
        self.assertFalse(_is_paused(self.project, "worker"))

    def test_role_scoped_pause_gates_only_that_role(self):
        record_pause(self.project, name="p", scope=role_scope("worker"),
                     cause=cause(), ends=time_end("2040-01-01T00:00:00+00:00"))
        self.assertTrue(_is_paused(self.project, "worker"))
        self.assertFalse(_is_paused(self.project, "reviewer"))

    def test_project_scoped_pause_gates_every_role(self):
        record_pause(self.project, name="p", scope=project_scope(),
                     cause=cause(), ends=time_end("2040-01-01T00:00:00+00:00"))
        self.assertTrue(_is_paused(self.project, "worker"))
        self.assertTrue(_is_paused(self.project, "reviewer"))
        self.assertTrue(_is_paused(self.project, None))

    def test_next_time_end_is_earliest_due_or_future_end_for_the_role(self):
        record_pause(self.project, name="late", scope=role_scope("worker"),
                     cause=cause(), ends=time_end("2030-06-01T00:00:00+00:00"))
        record_pause(self.project, name="early", scope=role_scope("worker"),
                     cause=cause(), ends=any_end(
                         fact_end("unit_success", "worker", 1),
                         time_end("2030-01-01T00:00:00+00:00")))
        record_pause(self.project, name="other", scope=role_scope("reviewer"),
                     cause=cause(), ends=time_end("2029-01-01T00:00:00+00:00"))
        self.assertEqual(next_time_end(self.project, "worker",
                                       current_time="2029-06-01T00:00:00+00:00"),
                         1893456000.0)
        # An elapsed end is due, not absent; another role's due end stays out.
        self.assertEqual(next_time_end(self.project, "reviewer",
                                       current_time="2029-06-01T00:00:00+00:00"),
                         1861920000.0)
        self.assertEqual(next_time_end(self.project, "worker",
                                       current_time="2031-01-01T00:00:00+00:00"),
                         1893456000.0)
        self.assertIsNone(next_time_end(self.project, "observer",
                                        current_time="2031-01-01T00:00:00+00:00"))

    def test_time_end_releases_the_gate(self):
        record_pause(self.project, name="p", scope=role_scope("worker"),
                     cause=cause(), ends=time_end("2030-01-01T00:00:00+00:00"))
        self.assertTrue(_is_paused(self.project, "worker",
                                   current_time="2029-06-01T00:00:00+00:00"))
        self.assertFalse(_is_paused(self.project, "worker",
                                    current_time="2030-06-01T00:00:00+00:00"))
        # Epoch seconds, the daemon clock, work too.
        self.assertFalse(_is_paused(self.project, "worker", current_time=1900000000))

    def test_fact_end_releases_the_gate_when_fact_supplied(self):
        record_pause(self.project, name="p", scope=role_scope("worker"),
                     cause=cause(), ends=fact_end("unit_success", "worker", 3))
        self.assertTrue(_is_paused(self.project, "worker", facts={}))
        self.assertTrue(_is_paused(self.project, "worker",
                                   facts={("unit_success", "worker"): 2}))
        self.assertFalse(_is_paused(self.project, "worker",
                                    facts={("unit_success", "worker"): 3}))
        self.assertFalse(_is_paused(self.project, "worker",
                                    facts={("unit_success", "worker"): 9}))
        self.assertTrue(_is_paused(self.project, "worker",
                                   facts={("unit_success", "reviewer"): 9}))

    def test_global_pause_still_gates_despite_fact_end(self):
        record_pause(self.project, name="p", scope=role_scope("worker"),
                     cause=cause(), ends=fact_end("unit_success", "worker", 3))
        control = self.project.set_control(paused=True, reason="manual")
        self.assertTrue(_is_paused(self.project, "worker", control=control,
                                   facts={("unit_success", "worker"): 99}))

    def test_end_due_then_gate_is_open(self):
        record_pause(self.project, name="p", scope=role_scope("worker"),
                     cause=cause(), ends=time_end("2030-01-01T00:00:00+00:00"))
        ended = end_due(self.project, current_time="2031-01-01T00:00:00+00:00", facts={})
        self.assertEqual(ended, ["p"])
        self.assertFalse(_is_paused(self.project, "worker"))

    def test_gate_retires_time_ended_pause_without_resume(self):
        record_pause(self.project, name="p", scope=role_scope("worker"),
                     cause=cause(), ends=time_end("2030-01-01T00:00:00+00:00"))
        self.assertTrue(gate_paused(self.project, "worker",
                                    current_time="2029-01-01T00:00:00+00:00"))
        self.assertEqual(len(read_pauses(self.project)), 1)
        self.assertFalse(gate_paused(self.project, "worker",
                                     current_time="2031-01-01T00:00:00+00:00"))
        self.assertEqual(read_pauses(self.project), [])

    def test_gate_rechecks_shared_observation_before_retirement(self):
        for name in ("one", "two"):
            record_pause(self.project, name=name, scope=role_scope("worker"),
                         cause=cause(), ends=fact_end("unit_success", "reviewer", 3))
        # The generation looked sufficient in the probe, then became unreadable
        # before retirement. Neither pause may end on the stale observation.
        reads = []
        def lookup(key):
            reads.append(key)
            return 3 if len(reads) == 1 else None

        self.assertTrue(gate_paused(self.project, "worker", facts=lookup))
        self.assertEqual(reads, [("unit_success", "reviewer")] * 2)
        self.assertEqual(len(read_pauses(self.project)), 2)
        self.assertFalse(gate_paused(self.project, "worker",
                                     facts={("unit_success", "reviewer"): 3}))
        self.assertEqual(read_pauses(self.project), [])

    def test_gate_reuses_capacity_after_many_expired_pauses(self):
        for round_no in range(2):
            for i in range(MAX_PAUSES):
                self.assertIsNotNone(record_pause(
                    self.project, name="p%d-%04d" % (round_no, i),
                    scope=project_scope(), cause=cause(),
                    ends=time_end("2030-01-01T00:00:00+00:00")))
            self.assertIsNone(record_pause(
                self.project, name="overflow", scope=project_scope(),
                cause=cause(), ends=time_end("2040-01-01T00:00:00+00:00")))
            self.assertFalse(gate_paused(
                self.project, "worker", current_time="2031-01-01T00:00:00+00:00"))
            self.assertEqual(read_pauses(self.project), [])
        self.assertIsNotNone(record_pause(
            self.project, name="new", scope=project_scope(), cause=cause(),
            ends=time_end("2040-01-01T00:00:00+00:00")))
        self.assertEqual([r["name"] for r in read_pauses(self.project)], ["new"])

    def test_gate_without_pauses_takes_no_blocking_lock(self):
        # Simulated lock calls, not a real-lock or real-contention test.
        calls = []
        with patch("mizu.scoped_pause.lock",
                   side_effect=self._counted_lock(calls)):
            for _ in range(3):
                self.assertFalse(gate_paused(self.project, "worker"))
        self.assertTrue(calls)
        self.assertFalse(any(calls), "an empty store took the blocking lock")

    def test_stale_lock_inode_takes_no_blocking_lock_when_store_is_empty(self):
        # A previously used project: the lock inode survives, the store is empty.
        record_pause(self.project, name="old", scope=role_scope(),
                     cause=cause(), ends=time_end())
        self.assertTrue(end_pause(self.project, "old"))
        lock_path = self.project.root / "locks" / "scoped-pause.lock"
        self.assertTrue(lock_path.exists())
        self.assertEqual(read_pauses(self.project), [])
        # Simulated lock calls, not a real-lock or real-contention test.
        calls = []
        with patch("mizu.scoped_pause.lock",
                   side_effect=self._counted_lock(calls)):
            self.assertFalse(gate_paused(self.project, "worker"))
        self.assertTrue(calls)
        self.assertFalse(any(calls), "a stale lock inode took the blocking lock")
        self.assertTrue(lock_path.exists())

    def test_active_not_due_pause_gates_without_the_blocking_lock(self):
        record_pause(self.project, name="active", scope=role_scope("worker"),
                     cause=cause(), ends=time_end("2040-01-01T00:00:00+00:00"))
        # Simulated lock calls, not a real-lock or real-contention test.
        calls = []
        with patch("mizu.scoped_pause.lock",
                   side_effect=self._counted_lock(calls)):
            self.assertTrue(gate_paused(self.project, "worker"))
            self.assertFalse(gate_paused(self.project, "reviewer"))
        self.assertTrue(calls)
        self.assertFalse(any(calls), "an active, not-due pause took the blocking lock")
        self.assertEqual([r["name"] for r in read_pauses(self.project)], ["active"])

    def test_gate_waits_for_a_brake_being_recorded(self):
        entered = threading.Event()
        release = threading.Event()
        real_write = scoped_pause.safe_write

        def held_write(*args, **kwargs):
            entered.set()
            self.assertTrue(release.wait(10))
            return real_write(*args, **kwargs)

        def record():
            record_pause(self.project, name="brake", scope=role_scope("worker"),
                         cause=cause(), ends=time_end())

        with patch("mizu.scoped_pause.safe_write", side_effect=held_write):
            writer = threading.Thread(target=record)
            writer.start()
            self.assertTrue(entered.wait(10))
            outcome = {}
            gate_thread = threading.Thread(
                target=lambda: outcome.update(
                    gated=gate_paused(self.project, "worker")))
            gate_thread.start()
            try:
                gate_thread.join(0.5)
                self.assertTrue(gate_thread.is_alive(),
                                "gate admitted before the brake committed")
            finally:
                release.set()
                writer.join(10)
                gate_thread.join(10)
        self.assertTrue(outcome["gated"])
        self.assertEqual([r["name"] for r in read_pauses(self.project)], ["brake"])

    def test_slow_reader_facts_do_not_block_unrelated_admission(self):
        # Real locks and real overlapping threads: the worker reader's slow
        # fact I/O must not hold the store lock against a reviewer admission.
        record_pause(self.project, name="worker", scope=role_scope("worker"),
                     cause=cause(), ends=fact_end("unit_success", "reviewer", 1))
        entered = threading.Event()
        release = threading.Event()

        def slow_facts(key):
            entered.set()
            release.wait(10)
            return None

        worker_result = {}
        reviewer_result = {}

        def worker_gate():
            worker_result["gated"] = gate_paused(
                self.project, "worker", facts=slow_facts)

        def reviewer_gate():
            reviewer_result["gated"] = gate_paused(self.project, "reviewer")

        reviewer = None
        worker = threading.Thread(target=worker_gate)
        worker.start()
        try:
            self.assertTrue(entered.wait(10), "worker facts never started")
            reviewer = threading.Thread(target=reviewer_gate)
            reviewer.start()
            reviewer.join(2)
            self.assertFalse(reviewer.is_alive(),
                             "reviewer admission waited on the worker's facts")
            self.assertFalse(reviewer_result["gated"])
        finally:
            release.set()
            worker.join(10)
            if reviewer is not None:
                reviewer.join(10)
        self.assertFalse(worker.is_alive())
        self.assertTrue(worker_result["gated"])

    def test_control_pause_still_gates_through_gate_paused(self):
        record_pause(self.project, name="p", scope=role_scope("worker"),
                     cause=cause(), ends=time_end("2030-01-01T00:00:00+00:00"))
        control = self.project.set_control(paused=True, reason="manual")
        self.assertTrue(gate_paused(self.project, "worker", control=control,
                                    current_time="2031-01-01T00:00:00+00:00"))
        self.assertEqual([r["name"] for r in read_pauses(self.project)], ["p"])

    def test_gate_resolves_facts_lazily_and_falls_back_on_write_failure(self):
        reads = []
        record_pause(self.project, name="p", scope=role_scope("worker"),
                     cause=cause(), ends=time_end("2030-01-01T00:00:00+00:00"))
        self.assertTrue(gate_paused(self.project, "worker", facts=reads.append,
                                    current_time="2029-01-01T00:00:00+00:00"))
        self.assertEqual(reads, [])
        with patch("mizu.scoped_pause.safe_write", side_effect=OSError("read-only")):
            self.assertFalse(gate_paused(self.project, "worker",
                                         current_time="2031-01-01T00:00:00+00:00"))
        # The failed retirement cannot change the decision, and the record is
        # retried at the next gate rather than lost or left gating forever.
        self.assertEqual(len(read_pauses(self.project)), 1)
        self.assertFalse(gate_paused(self.project, "worker",
                                     current_time="2031-01-01T00:00:00+00:00"))
        self.assertEqual(read_pauses(self.project), [])

    def test_should_run_honours_a_scoped_pause(self):
        from mizu.role_admission import should_run
        snap = self.project.snapshots.get()
        self.assertTrue(should_run(self.project, snap, role_name="worker"))
        record_pause(self.project, name="p", scope=role_scope("worker"),
                     cause=cause(), ends=time_end("2040-01-01T00:00:00+00:00"))
        self.assertFalse(should_run(self.project, snap, role_name="worker"))
        self.assertTrue(should_run(self.project, snap, role_name="reviewer"))

    def test_run_entry_gates_only_the_paused_role(self):
        from mizu import engine_run
        from mizu.engine_run import EngineRunMixin

        record_pause(self.project, name="p", scope=role_scope("worker"),
                     cause=cause(), ends=time_end("2040-01-01T00:00:00+00:00"))
        mixin = EngineRunMixin.__new__(EngineRunMixin)
        mixin.config = self.config
        # Reaching DelegationJobs.guard means the entry gate was passed.
        with patch.object(engine_run.DelegationJobs, "guard", side_effect=_ReachedGuard):
            with self.assertRaisesRegex(Denied, "unarmed or paused"):
                mixin._run(self.project, "worker")
            with self.assertRaises(_ReachedGuard):
                mixin._run(self.project, "reviewer")

    def test_fact_end_releases_scheduling_gate_on_a_real_success_run(self):
        """End to end: another role's sealed success releases this role's pause.

        A role cannot emit its own success fact while its run-entry gate is
        closed, so a self-releasing same-role fact end would wedge. The release
        fact must come from a role the pause does not gate; the policy that
        records pauses owns that constraint. Here reviewer's real Engine.run
        writes the fact, not a test-injected event.
        """
        from mizu.role_admission import should_run
        from mizu.runtime import Engine
        from support import ScriptDriver

        record_pause(self.project, name="brake", scope=role_scope("worker"),
                     cause=cause(), ends=fact_end("unit_success", "reviewer", 0))
        snap = self.project.snapshots.get()
        self.assertFalse(should_run(self.project, snap, role_name="worker"))
        self.assertTrue(should_run(self.project, snap, role_name="reviewer"))
        result = Engine(self.config, driver=ScriptDriver()).run(self.project, "reviewer")
        self.assertEqual(result["status"], "completed")
        self.assertTrue(should_run(self.project, snap, role_name="worker"))
        self.assertEqual(read_pauses(self.project), [])

    def test_fact_end_releases_run_entry_on_a_real_success_run(self):
        from mizu import engine_run
        from mizu.engine_run import EngineRunMixin
        from mizu.runtime import Engine
        from support import ScriptDriver

        record_pause(self.project, name="brake", scope=role_scope("worker"),
                     cause=cause(), ends=fact_end("unit_success", "reviewer", 0))
        mixin = EngineRunMixin.__new__(EngineRunMixin)
        mixin.config = self.config
        with patch.object(engine_run.DelegationJobs, "guard", side_effect=_ReachedGuard):
            with self.assertRaisesRegex(Denied, "unarmed or paused"):
                mixin._run(self.project, "worker")
        result = Engine(self.config, driver=ScriptDriver()).run(self.project, "reviewer")
        self.assertEqual(result["status"], "completed")
        with patch.object(engine_run.DelegationJobs, "guard", side_effect=_ReachedGuard):
            with self.assertRaises(_ReachedGuard):
                mixin._run(self.project, "worker")
        self.assertEqual(read_pauses(self.project), [])

    def test_same_role_fact_end_cannot_release_itself(self):
        """Documents the reachability constraint the pause-recording policy must respect."""
        from mizu import engine_run
        from mizu.engine_run import EngineRunMixin
        from mizu.run_health import observed_facts

        record_pause(self.project, name="brake", scope=role_scope("worker"),
                     cause=cause(), ends=fact_end("unit_success", "worker", 0))
        mixin = EngineRunMixin.__new__(EngineRunMixin)
        mixin.config = self.config
        with patch.object(engine_run.DelegationJobs, "guard", side_effect=_ReachedGuard):
            with self.assertRaisesRegex(Denied, "unarmed or paused"):
                mixin._run(self.project, "worker")
        self.assertIsNone(observed_facts(self.project)(("unit_success", "worker")))

    def test_fact_lookup_error_or_invalid_generation_fails_closed(self):
        from mizu.scoped_pause import is_paused

        record_pause(self.project, name="brake", scope=role_scope("worker"),
                     cause=cause(), ends=fact_end("unit_success", "worker", 0))

        def boom(key):
            raise RuntimeError("facts unavailable")

        self.assertTrue(is_paused(self.project, "worker", facts=boom))
        self.assertTrue(is_paused(self.project, "worker", facts=lambda key: None))
        self.assertTrue(is_paused(self.project, "worker", facts=lambda key: "not a generation"))
        # A different role is never blocked by a fact end it does not satisfy,
        # even when the provider fails.
        self.assertFalse(is_paused(self.project, "reviewer", facts=boom))

    def test_admit_after_delays_the_gate_without_ending_the_record(self):
        admit = "2030-06-01T00:00:00+00:00"
        end = "2040-01-01T00:00:00+00:00"
        before = "2030-01-01T00:00:00+00:00"
        after = "2031-01-01T00:00:00+00:00"
        record = record_pause(self.project, name="spaced", scope=role_scope(),
                              cause=cause(), ends=time_end(end), admit_after=admit)
        self.assertIsNotNone(record)
        self.assertEqual(record["admit_after"], admit)
        self.assertFalse(admit_after_elapsed(record, current_time=before))
        self.assertTrue(admit_after_elapsed(record, current_time=admit))
        self.assertTrue(_is_paused(self.project, "worker", current_time=before))
        self.assertFalse(_is_paused(self.project, "worker", current_time=after))
        # The spacing releases only the gate; the record lives until its end.
        self.assertFalse(gate_paused(self.project, "worker", current_time=after))
        stored = read_pauses(self.project)
        self.assertEqual(stored, [record])
        self.assertFalse(pause_ended(stored[0], current_time=after, facts={}))
        self.assertEqual(end_due(self.project, current_time=after, facts={}), [])
        self.assertTrue(pause_ended(stored[0], current_time="2041-01-01T00:00:00+00:00",
                                    facts={}))

    def test_admit_after_is_scoped_to_its_role(self):
        end = "2040-01-01T00:00:00+00:00"
        record_pause(self.project, name="worker-space", scope=role_scope("worker"),
                     cause=cause(), ends=time_end(end),
                     admit_after="2030-01-01T00:00:00+00:00")
        record_pause(self.project, name="reviewer-hold", scope=role_scope("reviewer"),
                     cause=cause(), ends=time_end(end),
                     admit_after="2035-01-01T00:00:00+00:00")
        mid = "2031-01-01T00:00:00+00:00"
        late = "2036-01-01T00:00:00+00:00"
        self.assertFalse(_is_paused(self.project, "worker", current_time=mid))
        self.assertTrue(_is_paused(self.project, "reviewer", current_time=mid))
        self.assertFalse(_is_paused(self.project, "worker", current_time=late))
        self.assertFalse(_is_paused(self.project, "reviewer", current_time=late))

    def test_next_time_end_includes_admit_after(self):
        admit = "2030-03-01T00:00:00+00:00"
        due = "2029-03-01T00:00:00+00:00"
        reference = "2030-01-01T00:00:00+00:00"
        record_pause(self.project, name="future", scope=role_scope("worker"),
                     cause=cause(), ends=time_end("2040-01-01T00:00:00+00:00"),
                     admit_after=admit)
        self.assertEqual(next_time_end(self.project, "worker", current_time=reference),
                         dt.datetime.fromisoformat(admit).timestamp())
        record_pause(self.project, name="elapsed", scope=role_scope("reviewer"),
                     cause=cause(), ends=time_end("2040-01-01T00:00:00+00:00"),
                     admit_after=due)
        self.assertEqual(next_time_end(self.project, "reviewer", current_time=reference),
                         dt.datetime.fromisoformat(due).timestamp())
        self.assertIsNone(next_time_end(self.project, "observer", current_time=reference))
        # The earliest of a time end and an admit-after instant still wins.
        earlier = "2028-01-01T00:00:00+00:00"
        record_pause(self.project, name="earlier-end", scope=role_scope("worker"),
                     cause=cause(), ends=time_end(earlier), admit_after=admit)
        self.assertEqual(next_time_end(self.project, "worker", current_time=reference),
                         dt.datetime.fromisoformat(earlier).timestamp())

    def test_malformed_admit_after_fails_closed(self):
        for value in (123, "", [], {}):
            with self.subTest(value=value):
                self.assertIsNone(record_pause(
                    self.project, name="bad", scope=role_scope(), cause=cause(),
                    ends=time_end("2040-01-01T00:00:00+00:00"), admit_after=value))
        when = "2031-01-01T00:00:00+00:00"
        for pause in (None, {}, {"admit_after": None}, {"admit_after": 123},
                      {"admit_after": ""}, {"admit_after": "not-a-time"}):
            with self.subTest(pause=pause):
                self.assertFalse(admit_after_elapsed(pause, current_time=when))
        # A nonempty string is stored opaquely; an unparseable one contributes
        # no deadline and cannot release the gate by itself.
        record = record_pause(self.project, name="junk", scope=role_scope(),
                              cause=cause(), ends=fact_end("unit_success", "worker", 3),
                              admit_after="not-a-time")
        self.assertIsNotNone(record)
        self.assertEqual(read_pauses(self.project), [record])
        self.assertTrue(_is_paused(self.project, "worker", current_time=when, facts={}))
        self.assertIsNone(next_time_end(self.project, "worker", current_time=when))
        # A valid time end on another record still reports its deadline.
        record_pause(self.project, name="timed", scope=role_scope("reviewer"),
                     cause=cause(), ends=time_end("2040-01-01T00:00:00+00:00"),
                     admit_after="not-a-time")
        self.assertEqual(next_time_end(self.project, "reviewer", current_time=when),
                         dt.datetime.fromisoformat("2040-01-01T00:00:00+00:00").timestamp())

    def test_elapsed_admit_after_skips_fact_resolution(self):
        record_pause(self.project, name="spaced", scope=role_scope("worker"),
                     cause=cause(), ends=fact_end("unit_success", "worker", 3),
                     admit_after="2030-01-01T00:00:00+00:00")
        when = "2031-01-01T00:00:00+00:00"

        reads = []
        self.assertFalse(_is_paused(self.project, "worker", current_time=when, facts=reads.append))
        self.assertEqual(reads, [])
        # Retirement still checks a spaced record's end even when not gating.
        self.assertFalse(gate_paused(self.project, "worker", current_time=when, facts=reads.append))
        self.assertEqual(reads, [("unit_success", "worker")])
        self.assertEqual([r["name"] for r in read_pauses(self.project)], ["spaced"])

