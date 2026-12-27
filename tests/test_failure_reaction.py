"""Automatic failure reaction declared solely by configuration.

A configured pause rule records a bounded scoped pause when its observed fact
reaches its threshold: the scope gates only the configured roles, its
wall-clock end is bounded, and an optional observer role's success fact can
end a role-scoped pause early. Control state is never touched.
"""
import json
import re

from support import Fixture, pause_rules
from mizu.config import load
from mizu.errors import Cancelled, ConfigError, MissingFinish, ProtocolError
from mizu.run_health import (FAILURE_COUNT_FACT, SUCCESS_EVENT_KIND,
                             _record_health_failure, apply_failure_reaction,
                             emit_success_event, observed_facts)
from mizu.scoped_pause import (END_ANY, END_FACT, END_TIME, _valid_end,
                               gate_paused, is_paused, read_pauses)


def failure_facts(count):
    return {FAILURE_COUNT_FACT: count}


class FailureReactionTests(Fixture):

    def test_role_scope_gates_only_the_failing_role(self):
        rules = pause_rules(after=2, scope="role")
        exc = ProtocolError("boom")
        self.assertIsNone(apply_failure_reaction(
            self.project, "worker", exc, rules, facts=failure_facts(1)))
        self.assertEqual(read_pauses(self.project), [])
        record = apply_failure_reaction(
            self.project, "worker", exc, rules, facts=failure_facts(2))
        self.assertEqual(record["name"], "failure-worker")
        self.assertEqual(record["scope"], {"kind": "role", "role": "worker"})
        self.assertEqual(record["cause"],
                         {"kind": "failure_reaction", "error_class": "ProtocolError",
                          "fact": "consecutive_failures", "count": 2, "after": 2})
        self.assertTrue(is_paused(self.project, "worker"))
        self.assertFalse(is_paused(self.project, "reviewer"))
        self.assertFalse(self.project.control()["paused"])
        self.assertNotIn("pause_cause", self.project.control())

    def test_time_end_expires_at_the_configured_bound(self):
        rules = pause_rules(after=1, scope="project", seconds=60)
        apply_failure_reaction(self.project, "worker", ProtocolError("boom"),
                               rules, facts=failure_facts(1),
                               at="2026-01-01T00:00:00Z")
        record = read_pauses(self.project)[0]
        self.assertEqual(record["ends"],
                         {"kind": END_TIME, "at": "2026-01-01T00:01:00+00:00"})
        facts = lambda: observed_facts(self.project)
        self.assertTrue(is_paused(self.project, "worker", facts=facts,
                                  current_time="2026-01-01T00:00:59+00:00"))
        self.assertFalse(is_paused(self.project, "worker", facts=facts,
                                   current_time="2026-01-01T00:01:00+00:00"))

    def test_observer_success_fact_releases_early(self):
        rules = pause_rules(after=1, scope="role", end_role="reviewer")
        apply_failure_reaction(self.project, "worker", ProtocolError("boom"),
                               rules, facts=failure_facts(1),
                               at="2026-01-01T00:00:00Z")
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
        rules = pause_rules(after=1, scope="role", end_role="reviewer")
        apply_failure_reaction(self.project, "worker", ProtocolError("boom"),
                               rules, facts=failure_facts(1))
        record = read_pauses(self.project)[0]
        fact_end = record["ends"]["of"][1]
        self.assertEqual(fact_end["generation"], 1)
        facts = lambda: observed_facts(self.project)
        self.assertTrue(is_paused(self.project, "worker", facts=facts))
        emit_success_event(self.project, "reviewer", "after")
        self.assertFalse(is_paused(self.project, "worker", facts=facts))

    def test_restoring_an_unreadable_success_cannot_release_a_new_pause(self):
        emit_success_event(self.project, "reviewer", "before")
        path = self.project.root / "health/events/success/reviewer.json"
        before = path.read_bytes()
        path.write_bytes(b"{")
        rules = pause_rules(after=1, scope="role", end_role="reviewer")
        apply_failure_reaction(self.project, "worker", ProtocolError("boom"), rules,
                               facts=failure_facts(1))
        path.write_bytes(before)
        self.assertTrue(gate_paused(self.project, "worker", facts=observed_facts(self.project)))
        self.assertEqual(read_pauses(self.project)[0]["ends"]["kind"], END_TIME)

    def test_self_retry_spacing_gates_only_the_failing_role(self):
        rules = pause_rules(after=1, scope="role", end_role="worker",
                            retry_seconds=60, seconds=600)
        apply_failure_reaction(self.project, "worker", ProtocolError("boom"),
                               rules, facts=failure_facts(1),
                               at="2026-01-01T00:00:00Z")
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
        rules = pause_rules(after=1, scope="role", end_role="worker",
                            retry_seconds=60, seconds=600)
        apply_failure_reaction(self.project, "worker", ProtocolError("boom"),
                               rules, facts=failure_facts(1),
                               at="2026-01-01T00:00:00Z")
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
        rules = pause_rules(after=1, scope="role", end_role="worker")
        apply_failure_reaction(self.project, "worker", ProtocolError("boom"),
                               rules, facts=failure_facts(1),
                               at="2026-01-01T00:00:00Z")
        record = read_pauses(self.project)[0]
        self.assertEqual(record["ends"],
                         {"kind": END_TIME, "at": "2026-01-01T00:05:00+00:00"})
        self.assertNotIn("admit_after", record)
        self.assertTrue(gate_paused(self.project, "worker",
                                    current_time="2026-01-01T00:01:00+00:00"))

    def test_observer_role_keeps_any_of_end_without_admission_spacing(self):
        rules = pause_rules(after=1, scope="role", end_role="reviewer",
                            retry_seconds=60)
        apply_failure_reaction(self.project, "worker", ProtocolError("boom"),
                               rules, facts=failure_facts(1),
                               at="2026-01-01T00:00:00Z")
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

    def test_default_rules_never_pause(self):
        rules = self.config.reaction_rules
        self.assertTrue(rules)
        for count in (1, 3, 9):
            self.assertIsNone(apply_failure_reaction(
                self.project, "worker", ProtocolError("boom"), rules,
                facts=failure_facts(count)))
        self.assertEqual(read_pauses(self.project), [])
        self.assertFalse(is_paused(self.project, "worker"))
        self.assertFalse(self.project.control()["paused"])

    def test_ungated_inputs_and_unbounded_text_fail_closed(self):
        rules = pause_rules(after=1, scope="role", end_role="worker")
        self.assertIsNone(apply_failure_reaction(
            self.project, "worker", ProtocolError("boom"), rules,
            facts=failure_facts(1), at="not a time"))
        self.assertIsNone(apply_failure_reaction(
            self.project, "worker", Cancelled("cancelled"), rules,
            facts=failure_facts(1)))
        self.assertIsNotNone(apply_failure_reaction(
            self.project, "worker", ProtocolError("boom"), rules,
            facts=failure_facts(1), recorded_cause="界" * 500))
        cause = read_pauses(self.project)[0]["cause"]
        self.assertNotIn("capture_limit", cause)
        # Asking the gated role to release itself is ignored: it cannot run to
        # produce its own success fact while gated, so only the time end stays.
        self.assertEqual(cause["kind"], "failure_reaction")
        self.assertEqual(read_pauses(self.project)[0]["ends"]["kind"], END_TIME)

    def test_active_pause_is_visible_in_project_status(self):
        rules = pause_rules(after=1, scope="project")
        apply_failure_reaction(self.project, "worker", ProtocolError("boom"),
                               rules, facts=failure_facts(1))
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

    def load_rules(self, expression):
        raw = self.file.read_text()
        base, count = re.subn(r"(?ms)^reaction_rules = \[\n.*?^\]\n", "", raw)
        self.assertEqual(count, 1)
        self.file.write_text(f"reaction_rules = {expression}\n{base}")
        try:
            return load(self.file)
        finally:
            self.file.write_text(raw)

    def declaration(self, *, at_least="2", fact=FAILURE_COUNT_FACT,
                    action=None, **options):
        if action is None:
            fields = {"kind": "pause", "scope": "role", "seconds": 300, **options}
            rendered = ", ".join(
                f"{key} = {json.dumps(value)}"
                for key, value in fields.items())
            action = "{ " + rendered + " }"
        return (f'{{ name = "brake", fact = "{fact}", '
                f"at_least = {at_least}, action = {action} }}")

    def test_pause_rule_fields_are_validated(self):
        valid = (
            self.declaration(),
            self.declaration(scope="project", seconds=1),
            self.declaration(seconds=86400, retry_seconds=0),
            self.declaration(retry_seconds=60, end_role=""),
            self.declaration(retry_seconds=86400, end_role="reviewer-two"),
            self.declaration(at_least="1"),
            self.declaration(at_least=str(1 << 30)),
            self.declaration(fact="consecutive_missing_finish"),
        )
        for declaration in valid:
            with self.subTest(valid=declaration):
                config = self.load_rules(f"[{declaration}]")
                self.assertEqual(len(config.reaction_rules), 1)
        invalid = (
            self.declaration(action='{ kind = "pause", seconds = 300 }'),
            self.declaration(action='{ kind = "pause", scope = "role" }'),
            self.declaration(scope="everything"),
            self.declaration(scope="none"),
            self.declaration(seconds=0),
            self.declaration(seconds=86401),
            self.declaration(seconds=True),
            self.declaration(seconds="300"),
            self.declaration(retry_seconds=-1),
            self.declaration(retry_seconds=86401),
            self.declaration(retry_seconds=True),
            self.declaration(retry_seconds="60"),
            self.declaration(end_role="../escape"),
            self.declaration(end_role="reviewer.one-2"),
            self.declaration(end_role="Reviewer"),
            self.declaration(end_role="bad name"),
            self.declaration(end_role="a" * 64),
            self.declaration(end_role=42),
            self.declaration(at_least="0"),
            self.declaration(at_least="-1"),
            self.declaration(at_least=str((1 << 30) + 1)),
            self.declaration(at_least="true"),
            self.declaration(at_least='"2"'),
            self.declaration(at_least="2.0"),
            self.declaration(fact="consecutive_finish_only"),
        )
        for declaration in invalid:
            with self.subTest(invalid=declaration):
                with self.assertRaisesRegex(ConfigError, "reaction_rules"):
                    self.load_rules(f"[{declaration}]")

    def test_configured_pause_reacts_when_observed_fact_changes(self):
        declaration = self.declaration(
            fact="consecutive_missing_finish", at_least="2", scope="project")
        config = self.load_rules(f"[{declaration}]")
        self.config = config
        self.project.config = config
        missing = MissingFinish(configured=2, used=2, counts_as_failure=True)
        # A plain failure raises consecutive_failures but not the declared fact.
        _record_health_failure(self.project, "worker", "run-1",
                               ProtocolError("boom"), config.reaction_rules)
        self.assertEqual(read_pauses(self.project), [])
        _record_health_failure(self.project, "worker", "run-2", missing,
                               config.reaction_rules)
        self.assertEqual(read_pauses(self.project), [])
        _record_health_failure(self.project, "worker", "run-3", missing,
                               config.reaction_rules)
        pauses = read_pauses(self.project)
        self.assertEqual(len(pauses), 1)
        self.assertEqual(pauses[0]["name"], "failure-project")
        self.assertEqual(pauses[0]["cause"],
                         {"kind": "failure_reaction", "error_class": "MissingFinish",
                          "fact": "consecutive_missing_finish", "count": 2, "after": 2})
