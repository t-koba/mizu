"""Generic scoped pauses: durable records with cause and fact/time end-of-life.

The kernel stores the cause opaquely and ends a pause by matching a named fact
or a time, never by interpreting the cause. This slice covers the mechanism in
isolation; scheduling, admission, config reaction and the failure brake are
unchanged.
"""
from support import Fixture
from mizu.fs import read_json, write_json
from mizu.scoped_pause import (
    END_FACT, END_TIME, MAX_PAUSES, SCOPE_PROJECT, SCOPE_ROLE,
    applies_to, end_due, end_pause, pause_ended, read_pauses, record_pause,
)


def project_scope():
    return {"kind": SCOPE_PROJECT}


def role_scope(name="worker"):
    return {"kind": SCOPE_ROLE, "role": name}


def time_end(at="2030-01-01T00:00:00+00:00"):
    return {"kind": END_TIME, "at": at}


def fact_end(name="unit_failure", role="worker", generation=1):
    return {"kind": END_FACT, "name": name, "role": role, "generation": generation}


def cause(**fields):
    return fields or {"kind": "failure_brake", "error_class": "ProtocolError"}


class ScopedPauseTests(Fixture):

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
        path.write_text("not json")
        self.assertEqual(read_pauses(self.project), [])
        write_json(path, {"version": 2, "pauses": []})
        self.assertEqual(read_pauses(self.project), [])
        write_json(path, {"version": 1, "pauses": "wrong"})
        self.assertEqual(read_pauses(self.project), [])

    def test_reader_drops_malformed_and_duplicate_records(self):
        path = self.project.root / "health" / "pauses" / "records.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        good = {"name": "ok", "scope": project_scope(), "cause": cause(),
                "ends": time_end(), "created_at": "2026-01-01T00:00:00+00:00"}
        write_json(path, {"version": 1, "pauses": [good, good, {"name": "bad"},
                                                   "junk", None]})
        stored = read_pauses(self.project)
        self.assertEqual([r["name"] for r in stored], ["ok"])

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

    def test_additive_no_control_or_brake_change(self):
        record_pause(self.project, name="p", scope=project_scope(),
                     cause=cause(), ends=time_end())
        control = self.project.control()
        self.assertFalse(control["paused"])
        self.assertNotIn("pause_cause", control)
        health = self.project.root / "health" / "worker.json"
        self.assertFalse(health.exists())
