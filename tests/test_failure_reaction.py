"""Automatic failure reaction declared solely by configuration.

The reaction records a bounded scoped pause at the consecutive-failure
threshold: its scope gates only the configured roles, its wall-clock end is
bounded, and an optional observer role's success fact can end a role-scoped
pause early. Control state is never touched.
"""
import dataclasses
import re
import types

from support import Fixture
from mizu.config import failure_reaction, load
from mizu.errors import Cancelled, ConfigError, ProtocolError
from mizu.run_health import (SUCCESS_EVENT_KIND, apply_failure_reaction,
                             emit_success_event, observed_facts)
from mizu.scoped_pause import (END_ANY, END_FACT, END_TIME, _valid_end,
                               gate_paused, is_paused, read_pauses)


def inert():
    return {"scope": "none", "after": 0, "seconds": 0, "end_role": "",
            "retry_seconds": 0}


class FailureReactionTests(Fixture):

    def configured(self, **limits):
        return dataclasses.replace(
            self.config,
            limits=dataclasses.replace(self.config.limits, **limits))

    def test_role_scope_gates_only_the_failing_role(self):
        reaction = failure_reaction(self.configured(
            failure_pause_scope="role", max_failures=2))
        self.assertEqual(reaction, {"scope": "role", "after": 2,
                                    "seconds": 300, "end_role": "",
                                    "retry_seconds": 0})
        exc = ProtocolError("boom")
        self.assertIsNone(apply_failure_reaction(
            self.project, "worker", exc, reaction, failures=1))
        self.assertEqual(read_pauses(self.project), [])
        record = apply_failure_reaction(
            self.project, "worker", exc, reaction, failures=2)
        self.assertEqual(record["name"], "failure-worker")
        self.assertEqual(record["scope"], {"kind": "role", "role": "worker"})
        self.assertTrue(is_paused(self.project, "worker"))
        self.assertFalse(is_paused(self.project, "reviewer"))
        self.assertFalse(self.project.control()["paused"])
        self.assertNotIn("pause_cause", self.project.control())

    def test_time_end_expires_at_the_configured_bound(self):
        reaction = failure_reaction(self.configured(
            failure_pause_scope="project", max_failures=1,
            failure_pause_seconds=60))
        apply_failure_reaction(self.project, "worker", ProtocolError("boom"),
                               reaction, failures=1, at="2026-01-01T00:00:00Z")
        record = read_pauses(self.project)[0]
        self.assertEqual(record["ends"],
                         {"kind": END_TIME, "at": "2026-01-01T00:01:00+00:00"})
        facts = lambda: observed_facts(self.project)
        self.assertTrue(is_paused(self.project, "worker", facts=facts,
                                  current_time="2026-01-01T00:00:59+00:00"))
        self.assertFalse(is_paused(self.project, "worker", facts=facts,
                                   current_time="2026-01-01T00:01:00+00:00"))

    def test_observer_success_fact_releases_early(self):
        reaction = failure_reaction(self.configured(
            failure_pause_scope="role", max_failures=1,
            failure_pause_end_role="reviewer"))
        apply_failure_reaction(self.project, "worker", ProtocolError("boom"),
                               reaction, failures=1, at="2026-01-01T00:00:00Z")
        record = read_pauses(self.project)[0]
        self.assertTrue(_valid_end(record["ends"]))
        self.assertEqual(record["ends"]["kind"], END_ANY)
        self.assertEqual(record["ends"]["of"][1],
                         {"kind": END_FACT, "name": SUCCESS_EVENT_KIND,
                          "role": "reviewer", "generation": 0})
        facts = lambda: observed_facts(self.project)
        when = "2026-01-01T00:00:01+00:00"
        self.assertTrue(is_paused(self.project, "worker", facts=facts, current_time=when))
        emit_success_event(self.project, "reviewer", "observed")
        self.assertFalse(is_paused(self.project, "worker", facts=facts, current_time=when))
        # The observer itself was never gated by the failing role's pause.
        self.assertFalse(is_paused(self.project, "reviewer", facts=facts, current_time=when))

    def test_observer_fact_uses_the_next_generation(self):
        emit_success_event(self.project, "reviewer", "before")
        reaction = failure_reaction(self.configured(
            failure_pause_scope="role", max_failures=1,
            failure_pause_end_role="reviewer"))
        apply_failure_reaction(self.project, "worker", ProtocolError("boom"),
                               reaction, failures=1)
        record = read_pauses(self.project)[0]
        fact_end = record["ends"]["of"][1]
        self.assertEqual(fact_end["generation"], 1)
        facts = lambda: observed_facts(self.project)
        self.assertTrue(is_paused(self.project, "worker", facts=facts))
        emit_success_event(self.project, "reviewer", "after")
        self.assertFalse(is_paused(self.project, "worker", facts=facts))

    def test_self_retry_spacing_gates_only_the_failing_role(self):
        reaction = failure_reaction(self.configured(
            failure_pause_scope="role", max_failures=1,
            failure_pause_end_role="worker", failure_pause_retry_seconds=60,
            failure_pause_seconds=600))
        self.assertEqual(reaction["retry_seconds"], 60)
        apply_failure_reaction(self.project, "worker", ProtocolError("boom"),
                               reaction, failures=1, at="2026-01-01T00:00:00Z")
        record = read_pauses(self.project)[0]
        self.assertEqual(record["admit_after"], "2026-01-01T00:01:00+00:00")
        self.assertTrue(_valid_end(record["ends"]))
        self.assertEqual(record["ends"]["kind"], END_ANY)
        self.assertEqual(record["ends"]["of"][1],
                         {"kind": END_FACT, "name": SUCCESS_EVENT_KIND,
                          "role": "worker", "generation": 0})
        self.assertEqual(record["ends"]["of"][0],
                         {"kind": END_TIME, "at": "2026-01-01T00:10:00+00:00"})
        facts = lambda: observed_facts(self.project)
        before = "2026-01-01T00:00:30+00:00"
        after = "2026-01-01T00:01:00+00:00"
        self.assertTrue(gate_paused(self.project, "worker",
                                    current_time=before, facts=facts))
        self.assertFalse(gate_paused(self.project, "reviewer",
                                     current_time=before, facts=facts))
        self.assertFalse(gate_paused(self.project, "worker",
                                     current_time=after, facts=facts))
        self.assertFalse(gate_paused(self.project, "reviewer",
                                     current_time=after, facts=facts))
        # Spacing only skips the gate; the record remains until its end.
        self.assertEqual(read_pauses(self.project)[0]["admit_after"],
                         "2026-01-01T00:01:00+00:00")

    def test_self_retry_pause_ends_on_the_roles_own_success_fact(self):
        emit_success_event(self.project, "worker", "before")
        reaction = failure_reaction(self.configured(
            failure_pause_scope="role", max_failures=1,
            failure_pause_end_role="worker", failure_pause_retry_seconds=60,
            failure_pause_seconds=600))
        apply_failure_reaction(self.project, "worker", ProtocolError("boom"),
                               reaction, failures=1, at="2026-01-01T00:00:00Z")
        record = read_pauses(self.project)[0]
        self.assertEqual(record["ends"]["of"][1],
                         {"kind": END_FACT, "name": SUCCESS_EVENT_KIND,
                          "role": "worker", "generation": 1})
        facts = lambda: observed_facts(self.project)
        before = "2026-01-01T00:00:30+00:00"
        self.assertTrue(gate_paused(self.project, "worker",
                                    current_time=before, facts=facts))
        emit_success_event(self.project, "worker", "after")
        self.assertFalse(gate_paused(self.project, "worker",
                                     current_time=before, facts=facts))
        self.assertEqual(read_pauses(self.project), [])

    def test_self_observer_without_retry_keeps_a_time_only_pause(self):
        reaction = failure_reaction(self.configured(
            failure_pause_scope="role", max_failures=1,
            failure_pause_end_role="worker"))
        self.assertEqual(reaction["retry_seconds"], 0)
        apply_failure_reaction(self.project, "worker", ProtocolError("boom"),
                               reaction, failures=1, at="2026-01-01T00:00:00Z")
        record = read_pauses(self.project)[0]
        self.assertEqual(record["ends"],
                         {"kind": END_TIME, "at": "2026-01-01T00:05:00+00:00"})
        self.assertNotIn("admit_after", record)
        self.assertTrue(gate_paused(self.project, "worker",
                                    current_time="2026-01-01T00:01:00+00:00"))

    def test_observer_role_keeps_any_of_end_without_admission_spacing(self):
        reaction = failure_reaction(self.configured(
            failure_pause_scope="role", max_failures=1,
            failure_pause_end_role="reviewer", failure_pause_retry_seconds=60))
        apply_failure_reaction(self.project, "worker", ProtocolError("boom"),
                               reaction, failures=1, at="2026-01-01T00:00:00Z")
        record = read_pauses(self.project)[0]
        self.assertEqual(record["ends"]["kind"], END_ANY)
        self.assertEqual(record["ends"]["of"][1],
                         {"kind": END_FACT, "name": SUCCESS_EVENT_KIND,
                          "role": "reviewer", "generation": 0})
        self.assertNotIn("admit_after", record)
        facts = lambda: observed_facts(self.project)
        before = "2026-01-01T00:01:00+00:00"
        self.assertTrue(gate_paused(self.project, "worker", current_time=before,
                                    facts=facts))
        emit_success_event(self.project, "reviewer", "observed")
        self.assertFalse(gate_paused(self.project, "worker", current_time=before,
                                     facts=facts))

    def test_scope_none_with_retry_never_pauses(self):
        reaction = failure_reaction(self.configured(
            failure_pause_scope="none", max_failures=1,
            failure_pause_end_role="worker", failure_pause_retry_seconds=60))
        self.assertEqual(reaction["retry_seconds"], 60)
        for failures in (1, 3):
            self.assertIsNone(apply_failure_reaction(
                self.project, "worker", ProtocolError("boom"), reaction,
                failures=failures))
        self.assertEqual(read_pauses(self.project), [])
        self.assertFalse(gate_paused(self.project, "worker"))

    def test_scope_none_never_pauses(self):
        reaction = failure_reaction(self.config)
        self.assertEqual(reaction["scope"], "none")
        for failures in (1, 3, 9):
            self.assertIsNone(apply_failure_reaction(
                self.project, "worker", ProtocolError("boom"), reaction,
                failures=failures))
        self.assertEqual(read_pauses(self.project), [])
        self.assertFalse(is_paused(self.project, "worker"))
        self.assertFalse(self.project.control()["paused"])

    def test_ungated_inputs_and_unbounded_text_fail_closed(self):
        reaction = failure_reaction(self.configured(
            failure_pause_scope="role", max_failures=1,
            failure_pause_end_role="worker"))
        self.assertIsNone(apply_failure_reaction(
            self.project, "worker", ProtocolError("boom"), reaction, failures=1,
            at="not a time"))
        self.assertIsNone(apply_failure_reaction(
            self.project, "worker", Cancelled("cancelled"), reaction, failures=1))
        self.assertIsNone(apply_failure_reaction(
            self.project, "worker", ProtocolError("boom"), {"scope": "other"},
            failures=1))
        self.assertIsNotNone(apply_failure_reaction(
            self.project, "worker", ProtocolError("boom"), reaction, failures=1,
            recorded_cause="x" * 5000))
        cause = read_pauses(self.project)[0]["cause"]
        self.assertNotIn("capture_limit", cause)
        # Asking the gated role to release itself is ignored: it cannot run to
        # produce its own success fact while gated, so only the time end stays.
        self.assertEqual(cause["kind"], "failure_reaction")
        self.assertEqual(read_pauses(self.project)[0]["ends"]["kind"], END_TIME)

    def test_active_pause_is_visible_in_project_status(self):
        reaction = failure_reaction(self.configured(
            failure_pause_scope="project", max_failures=1))
        apply_failure_reaction(self.project, "worker", ProtocolError("boom"),
                               reaction, failures=1)
        status = self.project.status()
        self.assertEqual(status["control"]["paused"], False)
        self.assertFalse(status["scoped_pause_unreadable"])
        self.assertEqual(len(status["scoped_pauses"]), 1)
        shown = status["scoped_pauses"][0]
        self.assertEqual(shown["name"], "failure-project")
        self.assertEqual(shown["cause"]["kind"], "failure_reaction")
        self.assertTrue(_valid_end(shown["ends"]))
        self.assertFalse(shown["ended"])
        self.assertFalse(self.project.control()["paused"])

    def test_corrupt_pause_store_is_reported_unreadable_in_status(self):
        path = self.project.root / "health" / "pauses" / "records.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("not json")
        status = self.project.status()
        self.assertTrue(status["scoped_pause_unreadable"])
        self.assertEqual(status["scoped_pauses"], [])


class FailureReactionConfigTests(Fixture):

    def write_limit(self, line):
        raw = self.file.read_text()
        key = line.split(" =", 1)[0]
        pattern = re.compile(rf"(?m)^#? ?{re.escape(key)} = .*$")
        if pattern.search(raw):
            updated = pattern.sub(line, raw, count=1)
        else:
            updated = raw.replace("\n[limits]\n", f"\n[limits]\n{line}\n", 1)
        self.file.write_text(updated)
        return raw

    def test_scope_seconds_and_observer_are_validated(self):
        for line in ('failure_pause_scope = "project"',
                     'failure_pause_seconds = 1',
                     'failure_pause_seconds = 86400',
                     'failure_pause_retry_seconds = 0',
                     'failure_pause_retry_seconds = 60',
                     'failure_pause_retry_seconds = 86400',
                     'failure_pause_end_role = ""',
                     'failure_pause_end_role = "reviewer-two"'):
            with self.subTest(valid=line):
                raw = self.write_limit(line)
                try:
                    self.assertTrue(load(self.file).limits)
                finally:
                    self.file.write_text(raw)
        for line in ('failure_pause_scope = "everything"',
                     'failure_pause_seconds = 0',
                     'failure_pause_seconds = 86401',
                     'failure_pause_retry_seconds = -1',
                     'failure_pause_retry_seconds = 86401',
                     'failure_pause_retry_seconds = true',
                     'failure_pause_end_role = "../escape"',
                     'failure_pause_end_role = "reviewer.one-2"',
                     'failure_pause_end_role = "Reviewer"',
                     'failure_pause_end_role = "bad name"',
                     'failure_pause_end_role = "' + 'a' * 64 + '"'):
            with self.subTest(invalid=line):
                raw = self.write_limit(line)
                try:
                    with self.assertRaises(ConfigError):
                        load(self.file)
                finally:
                    self.file.write_text(raw)

    def test_resolver_fails_closed_on_malformed_state(self):
        self.assertEqual(failure_reaction(None), inert())
        self.assertEqual(failure_reaction(types.SimpleNamespace()), inert())
        limits = types.SimpleNamespace(failure_pause_scope="project",
                                       max_failures=1, failure_pause_seconds=0,
                                       failure_pause_end_role="")
        self.assertEqual(failure_reaction(types.SimpleNamespace(limits=limits)), inert())
        limits = types.SimpleNamespace(failure_pause_scope="role",
                                       max_failures=1, failure_pause_seconds=300,
                                       failure_pause_retry_seconds=60,
                                       failure_pause_end_role="Reviewer")
        self.assertEqual(failure_reaction(types.SimpleNamespace(limits=limits)), inert())
        limits = types.SimpleNamespace(failure_pause_scope="role",
                                       max_failures=1, failure_pause_seconds=300,
                                       failure_pause_retry_seconds=86401,
                                       failure_pause_end_role="")
        self.assertEqual(failure_reaction(types.SimpleNamespace(limits=limits)), inert())
