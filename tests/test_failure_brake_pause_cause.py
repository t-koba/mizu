"""Configured failure reaction: bounded durable pause, no control pause.

The consecutive-failure counter keeps its semantics; the reaction is declared
in configuration. A threshold failure records a bounded scoped pause with an
opaque cause, never a project-wide control pause or a control ``pause_cause``.
The control cause lifecycle itself remains covered for explicitly supplied
causes.
"""
from support import Fixture
from mizu.errors import ProtocolError
from mizu.fs import read_json, write_json
from mizu.run_health import _record_health_failure
from mizu.run_health import MAX_ERROR_TEXT
from mizu.scoped_pause import _valid_end, is_paused, read_pauses


def reaction(after=1, scope="project"):
    return {"scope": scope, "after": after, "seconds": 300, "end_role": ""}


class FailureReactionRecordTests(Fixture):

    def test_health_fact_records_error_class_and_bounded_text(self):
        # A terminal failure is recorded as a bounded fact: class plus capped
        # text, alongside the unit and time already in the health record.
        long_text = "quota exceeded " * 200
        exc = ProtocolError(long_text)
        _record_health_failure(self.project, "worker", "run-fact", exc, reaction(3))
        health = read_json(self.project.root / "health" / "worker.json")
        self.assertEqual(health["error_class"], "ProtocolError")
        self.assertEqual(health["error"], str(exc)[:MAX_ERROR_TEXT])
        self.assertEqual(len(health["error"]), MAX_ERROR_TEXT)
        self.assertEqual(health["last_run"], "run-fact")
        self.assertIn("updated_at", health)
        # Below the configured threshold, no reaction pause or control cause.
        self.assertEqual(read_pauses(self.project), [])
        self.assertFalse(self.project.control()["paused"])
        self.assertNotIn("pause_cause", self.project.control())

    def test_threshold_records_bounded_pause_and_leaves_control_untouched(self):
        exc = ProtocolError("failure detail that must stay out of control.json")
        _record_health_failure(self.project, "worker", "run-1", exc, reaction(1))
        pauses = read_pauses(self.project)
        self.assertEqual(len(pauses), 1)
        record = pauses[0]
        self.assertEqual(record["name"], "failure-project")
        self.assertEqual(record["scope"], {"kind": "project"})
        self.assertTrue(_valid_end(record["ends"]))
        self.assertEqual(record["cause"],
                         {"kind": "failure_reaction", "error_class": "ProtocolError",
                          "after": 1})
        self.assertNotIn("failure detail", repr(record))
        self.assertTrue(is_paused(self.project, "worker"))
        control = self.project.control()
        self.assertFalse(control["paused"])
        self.assertNotIn("pause_cause", control)

    def test_corrupt_counter_still_applies_reaction(self):
        path = self.project.root / "health" / "worker.json"
        for counter in ("bad", -3):
            with self.subTest(counter=counter):
                write_json(path, {"consecutive_failures": counter})
                _record_health_failure(self.project, "worker", "run-1",
                                       ProtocolError("failure"), reaction(1))
                self.assertEqual(read_json(path)["consecutive_failures"], 1)
                pauses = read_pauses(self.project)
                self.assertEqual(len(pauses), 1)
                self.assertEqual(pauses[0]["cause"]["error_class"], "ProtocolError")
                self.assertTrue(_valid_end(pauses[0]["ends"]))
                control = self.project.control()
                self.assertFalse(control["paused"])
                self.assertNotIn("pause_cause", control)

    def test_below_threshold_writes_no_pause(self):
        _record_health_failure(self.project, "worker", "run-1",
                               ProtocolError("failure"), reaction(3))
        self.assertEqual(read_pauses(self.project), [])
        self.assertFalse(is_paused(self.project, "worker"))
        self.assertFalse(self.project.control()["paused"])
        self.assertNotIn("pause_cause", self.project.control())

    def test_resume_clears_explicit_cause(self):
        cause = {"kind": "operator", "detail": "maintenance"}
        self.project.set_control(paused=True, reason="Operator paused", pause_cause=cause)
        self.assertEqual(self.project.control()["pause_cause"], cause)
        self.project.set_control(paused=False, reason="Operator resumed")
        control = self.project.control()
        self.assertFalse(control["paused"])
        self.assertNotIn("pause_cause", control)

    def test_manual_pause_clears_explicit_cause(self):
        cause = {"kind": "operator", "detail": "maintenance"}
        self.project.set_control(paused=True, reason="Operator paused", pause_cause=cause)
        self.project.set_control(paused=True, reason="Other operator paused")
        control = self.project.control()
        self.assertTrue(control["paused"])
        self.assertNotIn("pause_cause", control)

    def test_unrelated_update_preserves_explicit_cause(self):
        cause = {"kind": "operator", "detail": "maintenance"}
        self.project.set_control(paused=True, reason="Operator paused", pause_cause=cause)
        self.project.set_control(draining=True, reason="Operator requested project drain")
        control = self.project.control()
        self.assertTrue(control["paused"])
        self.assertEqual(control["pause_cause"], cause)
