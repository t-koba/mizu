"""Durable named success facts and their routing into scoped-pause gates.

A sealed unit produces a bounded, per-role success fact with a monotonic
generation. Observed facts are collected from the durable failure and success
events and routed into both run gates, so a fact-ended pause releases once a
later success of the named role is sealed. No control, config or
dispatch policy changes: the kernel only matches names and generations.
"""
from support import Fixture, pause_rules
from mizu.errors import ProtocolError
from mizu.fs import read_json, write_json
from mizu.run_health import (
    FAILURE_EVENT_KIND, MAX_SUCCESS_EVENT_BYTES, MAX_UNIT_CHARS,
    SUCCESS_EVENT_KIND, emit_failure_event, emit_success_event,
    observed_facts, read_success_event,
)
from mizu.run_health import _record_health_failure


class SuccessFactTests(Fixture):

    def test_emit_writes_named_bounded_fact(self):
        event = emit_success_event(self.project, "worker", "run-1")
        stored = read_json(self.project.root / "health" / "events" /
                           "success" / "worker.json")
        self.assertEqual(stored, event)
        self.assertEqual(stored["kind"], SUCCESS_EVENT_KIND)
        self.assertEqual(stored["role"], "worker")
        self.assertEqual(stored["unit"], "run-1")
        self.assertEqual(stored["generation"], 0)
        self.assertIn("at", stored)

    def test_generation_increments_per_role_and_is_isolated(self):
        emit_success_event(self.project, "worker", "r1")
        second = emit_success_event(self.project, "worker", "r2")
        self.assertEqual(second["generation"], 1)
        other = emit_success_event(self.project, "reviewer", "r3")
        self.assertEqual(other["generation"], 0)
        self.assertEqual(read_success_event(self.project, "worker")["generation"], 1)

    def test_emission_from_a_sealed_success_unit(self):
        from mizu.runtime import Engine
        from support import ScriptDriver
        result = Engine(self.config, driver=ScriptDriver()).run(self.project, "worker")
        self.assertEqual(result["status"], "completed")
        event = read_success_event(self.project, "worker")
        self.assertEqual(event["kind"], SUCCESS_EVENT_KIND)
        self.assertEqual(event["unit"], result["run"])
        self.assertEqual(event["generation"], 0)

    def test_failure_does_not_emit_a_success_fact(self):
        _record_health_failure(self.project, "worker", "run-1",
                               ProtocolError("terminal"), pause_rules())
        self.assertIsNone(read_success_event(self.project, "worker"))

    def test_success_and_failure_facts_are_isolated(self):
        emit_failure_event(self.project, "worker", "r1", ProtocolError("boom"))
        emit_success_event(self.project, "worker", "r2")
        self.assertEqual(read_failure_generation(self.project, "worker"), 0)
        self.assertEqual(read_success_event(self.project, "worker")["generation"], 0)

    def test_read_validates_and_fails_closed(self):
        path = self.project.root / "health" / "events" / "success" / "worker.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("not json")
        self.assertIsNone(read_success_event(self.project, "worker"))
        write_json(path, {"kind": FAILURE_EVENT_KIND, "role": "worker",
                          "unit": "r", "at": "t", "generation": 0})
        self.assertIsNone(read_success_event(self.project, "worker"))
        write_json(path, {"kind": SUCCESS_EVENT_KIND, "role": "other",
                          "unit": "r", "at": "t", "generation": 0})
        self.assertIsNone(read_success_event(self.project, "worker"))
        write_json(path, {"kind": SUCCESS_EVENT_KIND, "role": "worker",
                          "unit": "r", "at": "t", "generation": -1})
        self.assertIsNone(read_success_event(self.project, "worker"))
        write_json(path, {"kind": SUCCESS_EVENT_KIND, "role": "worker",
                          "unit": "x" * (MAX_UNIT_CHARS + 1), "at": "t", "generation": 0})
        self.assertIsNone(read_success_event(self.project, "worker"))
        path.write_bytes(b"x" * (MAX_SUCCESS_EVENT_BYTES + 1))
        self.assertIsNone(read_success_event(self.project, "worker"))

    def test_unsafe_role_name_never_writes(self):
        self.assertIsNone(emit_success_event(self.project, "../escape", "r"))
        success_dir = self.project.root / "health" / "events" / "success"
        self.assertFalse(success_dir.exists() or
                         (self.project.root / "health" / "escape.json").exists())

    def test_observed_facts_collect_both_kinds(self):
        emit_failure_event(self.project, "worker", "r1", ProtocolError("one"))
        emit_failure_event(self.project, "worker", "r2", ProtocolError("two"))
        emit_success_event(self.project, "worker", "r3")
        facts = observed_facts(self.project)
        self.assertEqual(facts[(FAILURE_EVENT_KIND, "worker")], 1)
        self.assertEqual(facts[(SUCCESS_EVENT_KIND, "worker")], 0)
        self.assertNotIn((SUCCESS_EVENT_KIND, "reviewer"), facts)

    def test_observed_facts_ignore_malformed_and_unlisted_roles(self):
        emit_success_event(self.project, "worker", "r1")
        path = self.project.root / "health" / "events" / "success" / "reviewer.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        write_json(path, {"kind": "bogus", "role": "reviewer",
                          "unit": "r", "at": "t", "generation": 9})
        facts = observed_facts(self.project)
        self.assertEqual(facts, {(SUCCESS_EVENT_KIND, "worker"): 0})

    def test_unreadable_existing_record_never_resets_generation(self):
        for _ in range(3):
            self.assertIsNotNone(emit_success_event(self.project, "worker", "r"))
        self.assertEqual(read_success_event(self.project, "worker")["generation"], 2)
        path = self.project.root / "health" / "events" / "success" / "worker.json"
        path.write_text("not json")
        # A present but unreadable record must not be mistaken for a fresh start.
        self.assertIsNone(emit_success_event(self.project, "worker", "r"))
        self.assertIsNone(read_success_event(self.project, "worker"))
        self.assertNotIn((SUCCESS_EVENT_KIND, "worker"), observed_facts(self.project))
        # A dangling symlink is present too; exists() would follow it and see
        # absence, so the counter must be checked without following links.
        path.unlink()
        path.symlink_to(path.parent / "missing-target.json")
        self.assertIsNone(emit_success_event(self.project, "worker", "r"))
        self.assertNotIn((SUCCESS_EVENT_KIND, "worker"), observed_facts(self.project))
        # Once readable again, the counter continues from its last durable value.
        path.unlink()
        write_json(path, {"kind": SUCCESS_EVENT_KIND, "role": "worker", "unit": "r",
                          "at": "t", "generation": 2})
        resumed = emit_success_event(self.project, "worker", "r")
        self.assertEqual(resumed["generation"], 3)

    def test_ambiguous_or_linked_success_is_not_an_observed_generation(self):
        emit_success_event(self.project, "worker", "before")
        path = self.project.root / "health/events/success/worker.json"
        original = path.read_bytes()
        path.write_bytes(b'{"generation":42,' + original[1:])
        self.assertIsNone(read_success_event(self.project, "worker"))
        path.unlink()
        target = self.project.root / "other.json"
        target.write_bytes(original)
        path.symlink_to(target)
        self.assertIsNone(read_success_event(self.project, "worker"))
        self.assertIsNone(emit_success_event(self.project, "worker", "after"))

    def test_generation_is_capped(self):
        from mizu.run_health import MAX_SUCCESS_GENERATION
        path = self.project.root / "health" / "events" / "success" / "worker.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        write_json(path, {"kind": SUCCESS_EVENT_KIND, "role": "worker", "unit": "r",
                          "at": "t", "generation": MAX_SUCCESS_GENERATION})
        capped = emit_success_event(self.project, "worker", "r")
        self.assertEqual(capped["generation"], MAX_SUCCESS_GENERATION)


def read_failure_generation(project, role):
    from mizu.run_health import read_failure_event
    return read_failure_event(project, role)["generation"]
