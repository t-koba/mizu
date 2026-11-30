"""Finish descriptions state resolved scheduler effects, not outcome advice."""
import json
import re
from dataclasses import replace

from mizu.config import Limits, load, outcome_effects
from mizu.scheduling import DaemonFacts, evaluate_daemon
from mizu.protocol import (MAX_FINISH_EFFECT_CONTRACT_CHARS,
                           _writer_continuation_contract, tool_definitions)
from mizu.unit_prompts import prompt_delta_for, prompt_for
from support import Fixture

EFFECTS = ("progress", "no_progress", "continuation", "idle", "waiting", "accepts_ready",
           "ready_check")
WRITER_ONLY = ("waiting", "accepts_ready", "ready_check")
ROWS = re.compile(r"\b(continue|wait|blocked|done)=\[([^\]]*)\]")
ADVICE = ("Use outcome=", "ordinary finish", "naming a new proposed follow-up",
          "to pause until", "to report what prevents", "to mark the work complete",
          "requires successful verification", "New work can wake you sooner",
          "with wait_seconds=N", "with wait_for_check=<id>")
DEPLOYMENT_WORDS = ("project", "role", "CI", "VCS", "policy", "branch", "publication")
DONE_WAKE_FACT = (
    "done closes this objective: a continuation, changed goal, operator wake, "
    "changed ready work, check result or receipt-pinned wait, or pending queue "
    "message can still admit another unit; otherwise it ignores ordinary routed "
    "events, general checks, wait deadlines and progress.")


def described(text):
    """Parse the machine-readable effect rows out of a derived contract."""
    return {outcome: set(value.split(", ")) if value else set()
            for outcome, value in ROWS.findall(text)}


def advertised_effects(config, role):
    """Effects a finish can actually apply for this unit."""
    resolved = outcome_effects(config, role)
    writer = getattr(role, "workspace", None) == "write"
    return {name: (getattr(resolved, name) if writer or name not in WRITER_ONLY else ())
            for name in EFFECTS}


class FinishOutcomeContractTests(Fixture):
    def configure(self, *, limits="", effects="", role_effects=""):
        text = self.file.read_text()
        for line in limits.splitlines():
            key = line.split("=", 1)[0].strip()
            text, count = re.subn(rf"^#?\s*{re.escape(key)}\s*=.*$", lambda _: line, text,
                                  count=1, flags=re.M)
            self.assertTrue(count, key)
        if role_effects:
            text = text.replace("[roles.consult]\n", "[roles.consult]\n" + role_effects, 1)
        if effects:
            text += "\n[limits.outcome_effects]\n" + effects
        self.file.write_text(text)
        self.config = self.project.config = load(self.file)
        return self.config.roles["consult"]

    def assert_resolved(self, text, config, role):
        rows = described(text)
        self.assertEqual(set(rows), set(role.finish_outcomes))
        resolved = advertised_effects(config, role)
        for outcome in role.finish_outcomes:
            with self.subTest(outcome=outcome):
                self.assertEqual(rows[outcome],
                                 {name for name in EFFECTS if outcome in resolved[name]})
        for phrase in ADVICE + DEPLOYMENT_WORDS:
            self.assertNotIn(phrase, text)
        self.assertLessEqual(len(text), MAX_FINISH_EFFECT_CONTRACT_CHARS)
        self.assertEqual(text, _writer_continuation_contract(role.finish_outcomes, config, role))

    def test_limits_effects_are_described_exactly(self):
        role = self.configure(
            limits='default_wait_seconds = 47\nprogress_outcomes = ["continue", "wait"]\n',
            effects=('no_progress = ["continue", "blocked"]\n'
                     'continuation = ["wait"]\n'
                     'idle = ["wait"]\n'
                     'waiting = ["continue"]\n'))
        writer = replace(role, workspace="write")
        text = _writer_continuation_contract(writer.finish_outcomes, self.config, writer)
        self.assert_resolved(text, self.config, writer)
        self.assertIn(DONE_WAKE_FACT, text)
        self.assertNotIn("done is terminal; only an operator can reopen.", text)
        self.assertIn("Writable units accept done only after configured verification passes.", text)
        self.assertIn("the configured default wait is 47 seconds", text)
        self.assertIn("messages, check results, a deadline, or an operator wake", text)
        self.assertNotIn("Immediate next-step handoff", text)

    def test_done_wake_facts_match_scheduler_gate(self):
        """The done description names the facts that actually gate re-admission."""
        role = replace(self.config.roles["consult"], workspace="write")
        contract = _writer_continuation_contract(role.finish_outcomes, self.config, role)
        base = dict(armed=True, outcome="done", continuation_ready=False,
                    goal_changed=False, operator_woke=False, ready_work_changed=False,
                    ci_wait_due=False, messages_due=False)
        closed = evaluate_daemon(DaemonFacts(**base))
        self.assertIs(closed.ready, False)
        self.assertEqual(closed.reason, "done")
        for field, phrase in (("continuation_ready", "continuation"),
                              ("goal_changed", "changed goal"),
                              ("operator_woke", "operator wake"),
                              ("ready_work_changed", "changed ready work"),
                              ("ci_wait_due", "receipt-pinned wait"),
                              ("messages_due", "pending queue message")):
            with self.subTest(field=field):
                decision = evaluate_daemon(DaemonFacts(**{**base, field: True}))
                self.assertIs(decision.ready, True)
                self.assertIn(phrase, contract)
        # These sources exist but the done gate short-circuits them: progress
        # is explicitly admitted so the gate, not configuration, suppresses it.
        suppressed = {**base, "routed_events_due": True, "ci_due": True,
                      "wait_expired": True, "progress_admits": True}
        for field, phrase in (("routed_events_due", "ordinary routed events"),
                              ("ci_due", "general checks"),
                              ("wait_expired", "wait deadlines"),
                              ("progress_admits", "progress")):
            with self.subTest(field=field):
                decision = evaluate_daemon(DaemonFacts(**{**suppressed, field: True}))
                self.assertIs(decision.ready, False)
                self.assertEqual(decision.reason, "done")
                self.assertIn(phrase, contract)
        self.assertNotIn("only an operator can reopen", contract)

    def test_role_override_changes_described_effects(self):
        role = self.configure(
            role_effects=('progress_outcomes = ["blocked"]\n'
                          'outcome_effects = { no_progress = ["done"], '
                          'continuation = ["blocked", "done"], idle = ["blocked"], '
                          'waiting = ["wait"] }\n'))
        text = _writer_continuation_contract(role.finish_outcomes, self.config, role)
        self.assert_resolved(text, self.config, role)
        self.assertEqual(described(text)["done"], set())
        self.assertNotIn("47 seconds", text)
        self.assertIn("no wake deadline for a read-only unit", text)
        self.assertIn(str(Limits().default_wait_seconds), text)
        self.assertNotIn("waiting:", text)
        self.assertNotIn("ready_check:", text)

    def test_read_only_role_omits_writer_only_effects(self):
        role = self.config.roles["consult"]
        self.assertEqual(role.workspace, "read")
        text = _writer_continuation_contract(role.finish_outcomes, self.config, role)
        self.assert_resolved(text, self.config, role)
        for names in described(text).values():
            self.assertFalse(names & set(WRITER_ONLY))
        self.assertNotIn("parks this unit", text)
        self.assertNotIn("Waiting outcomes park", text)
        self.assertIn("no wake deadline for a read-only unit", text)
        self.assertNotIn("sets a wake deadline", text)
        self.assertNotIn("wait_for_check selects", text)
        [finish] = [t for t in tool_definitions(("finish",), role=role, config=self.config) if t["operation"] == "finish"]
        self.assertIn("\n\n" + text + "\n\n", finish["description"])
        ctx = self.context("consult")
        for prompt in (prompt_for(ctx), prompt_delta_for(ctx)):
            opening = json.loads(prompt)["unit"]
            self.assertTrue(opening.endswith(text))
            self.assertEqual(described(opening), described(text))

    def test_done_verification_fact_tracks_writable_units(self):
        fact = "Writable units accept done only after configured verification passes."
        for workspace, expected in (("write", True), ("read", False)):
            with self.subTest(workspace=workspace):
                role = replace(self.config.roles["consult"], workspace=workspace)
                text = _writer_continuation_contract(role.finish_outcomes, self.config, role)
                self.assert_resolved(text, self.config, role)
                self.assertEqual(fact in text, expected)

    def test_wait_facts_track_capability_and_availability(self):
        role = self.config.roles["consult"]
        fact = "wait_for_check selects a check job owned by this unit."
        self.assertNotIn(fact, _writer_continuation_contract(
            role.finish_outcomes, self.config, role))
        checker = replace(role, capabilities=(*role.capabilities, "check_job"))
        self.assertIn(fact, _writer_continuation_contract(
            checker.finish_outcomes, self.config, checker))
        no_wait = replace(checker, finish_outcomes=("blocked", "done"))
        text = _writer_continuation_contract(no_wait.finish_outcomes, self.config, no_wait)
        self.assertNotIn(fact, text)
        self.assertNotIn("wait_seconds", text)

    def test_ready_work_ways_forward_are_writer_only(self):
        parking = ("Ready work can block parking: a finish outside accepts_ready parks "
                   "while ready work remains")
        fact = (parking + ", and the accepted ways forward are to advance an item, "
                "record a structured wait on it, or record it blocked.")
        role = self.config.roles["consult"]
        writer = replace(role, workspace="write",
                         capabilities=(*role.capabilities, "work_items_transition"))
        contract = _writer_continuation_contract(writer.finish_outcomes, self.config, writer)
        self.assertIn(fact, contract)
        self.assert_resolved(contract, self.config, writer)
        ungranted = replace(role, workspace="write")
        text = _writer_continuation_contract(ungranted.finish_outcomes, self.config, ungranted)
        self.assertIn(parking, text)
        self.assertNotIn("record a structured wait on it", text)
        self.assertNotIn("record it blocked", text)
        self.assert_resolved(text, self.config, ungranted)
        reader = _writer_continuation_contract(role.finish_outcomes, self.config, role)
        self.assertNotIn(fact, reader)
        self.assert_resolved(reader, self.config, role)
        self.configure(effects='accepts_ready = ["continue", "wait", "blocked"]\n')
        no_gate = replace(self.config.roles["consult"], workspace="write",
                          capabilities=(*role.capabilities, "work_items_transition"))
        text = _writer_continuation_contract(no_gate.finish_outcomes, self.config, no_gate)
        self.assertNotIn(fact, text)
        self.assert_resolved(text, self.config, no_gate)

    def test_wait_deadline_claim_tracks_the_scheduler_branch(self):
        """wait_seconds promises a deadline only where one is scheduled: a
        writer's wake_at, or a check-wait timeout, never an ordinary read."""
        writer_claim = "sets a wake deadline of at most"
        check_claim = "bounds the check-wait timeout of at most"
        reader_claim = "no wake deadline for a read-only unit without check_job"
        role = self.config.roles["consult"]
        checker = replace(role, capabilities=(*role.capabilities, "check_job"))
        writer = replace(role, workspace="write")
        cases = (
            (writer, writer_claim, "Sets a wake deadline of at most",
             (check_claim, reader_claim)),
            (checker, check_claim, "Bounds the check-wait timeout at most",
             (writer_claim, reader_claim)),
            (role, reader_claim, "schedules no wake deadline",
             (writer_claim, check_claim)),
        )
        for unit, claim, field_claim, forbidden in cases:
            with self.subTest(workspace=unit.workspace, caps=unit.capabilities):
                contract = _writer_continuation_contract(
                    unit.finish_outcomes, self.config, unit)
                self.assertIn(claim, contract)
                for phrase in forbidden:
                    self.assertNotIn(phrase, contract)
                [finish] = [t for t in tool_definitions(("finish",), role=unit, config=self.config) if t["operation"] == "finish"]
                field = finish["inputSchema"]["properties"]["wait_seconds"]["description"]
                self.assertIn(field_claim, field)

    def test_next_step_fact_tracks_continuation(self):
        fact = "next_step carries the continuation handoff."
        recorded = "next_step is recorded but applies no handoff here."
        role = self.config.roles["consult"]
        writer = replace(role, workspace="write")
        self.assertIn(fact, _writer_continuation_contract(
            writer.finish_outcomes, self.config, writer))
        reader_text = _writer_continuation_contract(role.finish_outcomes, self.config, role)
        self.assertNotIn(fact, reader_text)
        self.assertIn(recorded, reader_text)
        for outcomes in (("done",), ("blocked",), ("wait",)):
            with self.subTest(outcomes=outcomes):
                limited = replace(writer, finish_outcomes=outcomes)
                text = _writer_continuation_contract(
                    limited.finish_outcomes, self.config, limited)
                self.assertNotIn(fact, text)

    def test_next_step_field_description_tracks_continuation(self):
        carries = "Carries the continuation handoff."
        recorded = "Recorded in this unit's snapshot; applies no handoff here."
        role = self.config.roles["consult"]
        writer = replace(role, workspace="write")

        def description(unit):
            [finish] = [t for t in tool_definitions(("finish",), role=unit, config=self.config) if t["operation"] == "finish"]
            return finish["inputSchema"]["properties"]["next_step"]["description"]

        self.assertEqual(description(writer), carries)
        for outcomes in (("wait", "done"), ("blocked", "done")):
            with self.subTest(outcomes=outcomes):
                self.assertEqual(description(replace(writer, finish_outcomes=outcomes)), recorded)
        self.assertEqual(description(role), recorded)

    def test_next_step_readiness_fact_tracks_configured_signals(self):
        role = self.configure(limits='progress_signals = ["code"]\n')
        writer = replace(role, workspace="write")
        prefix = "Immediate next-step handoff after continue requires "
        contract = _writer_continuation_contract(
            writer.finish_outcomes, self.config, writer)
        self.assertIn(prefix + "a step differing from the published parent's step, "
                      "continue in the configured no-progress outcomes, and a selected "
                      "work signal among code; when any requirement is unmet, no handoff "
                      "occurs and the unit parks with no deadline until a ready work item "
                      "or another wake.", contract)
        self.assertNotIn("default wait", contract.split(prefix, 1)[1])
        narrowed = replace(writer, progress_signals=("state",))
        self.assertIn(prefix + "a step differing from the published parent's step, a "
                      "configured no-progress outcome and qualifying work signal, but "
                      "none applies;", _writer_continuation_contract(
                          narrowed.finish_outcomes, self.config, narrowed))
        self.assertNotIn("Immediate next-step handoff", _writer_continuation_contract(
            role.finish_outcomes, self.config, role))

    def test_tool_description_and_unit_opening_share_the_derived_text(self):
        role = self.configure(effects='waiting = ["blocked"]\n')
        contract = _writer_continuation_contract(role.finish_outcomes, self.config, role)
        [finish] = [t for t in tool_definitions(("finish",), role=role, config=self.config) if t["operation"] == "finish"]
        self.assertIn("\n\n" + contract + "\n\n", finish["description"])
        ctx = self.context("consult")
        for prompt in (prompt_for(ctx), prompt_delta_for(ctx)):
            opening = json.loads(prompt)["unit"]
            self.assertTrue(opening.endswith(contract))
            self.assertEqual(described(opening), described(contract))
