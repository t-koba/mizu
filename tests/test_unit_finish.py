"""Focused finish validation without running an engine or sealing a snapshot."""
import dataclasses
from unittest.mock import patch

from mizu.config import load
from mizu.protocol import _writer_continuation_contract
from support import Fixture
from mizu.errors import Denied

HANDOFF_REFUSAL = "Next-step handoff unavailable:"
READY_REFUSAL = "Ready work is present and outcome "
WAYS_FORWARD = "Accepted ways forward:"
CI_WAIT_FACT = "a ci wait on the item removes it from the ready page"


class UnitFinishTests(Fixture):
    def ready(self, key="ready-at-finish"):
        return self.project.work_items.create(idempotency_key=key, title="Ready work",
                                              actor="worker")["record"]["work_item"]

    def refusal(self, ctx=None, **args):
        ctx = ctx or self.context()
        with self.assertRaises(Denied) as caught:
            ctx._op_finish({"outcome": "continue", "summary": "Checked the inputs",
                            "state": "Inputs checked", "next_step": "Inspect the inputs", **args})
        self.assertIsNone(ctx.finished)
        self.assertFalse((ctx.run_dir / "finish-intent.json").exists())
        return str(caught.exception)

    def assert_finish_denied(self, message, **args):
        ctx = self.context()
        with self.assertRaisesRegex(Denied, message) as caught:
            ctx._op_finish({"outcome": "wait", "summary": "Checked the inputs",
                            "state": "Inputs checked", **args})
        self.assertIsNone(ctx.finished)
        self.assertFalse((ctx.run_dir / "finish-intent.json").exists())
        return str(caught.exception)

    def test_disallowed_outcome(self):
        self.assert_finish_denied("does not allow finish outcome", outcome="bounded")

    def test_empty_summary(self):
        self.assert_finish_denied("nonempty work summary", summary=" ")

    def test_undelivered_ack_token(self):
        self.assert_finish_denied("tokens delivered to this role", ack_events=["undelivered"])

    def test_ready_work_blocks_continue_without_handoff_progress(self):
        self.project.work_items.create(idempotency_key="ready-at-finish", title="Ready work", actor="worker")
        # The step is valid, but an unchanged workspace and no work signals
        # mean it cannot qualify as a handoff that bypasses the parking check.
        text = self.assert_finish_denied(r"1 ready item\(s\)", outcome="continue",
                                        next_step="Inspect the inputs")
        self.assertIn(HANDOFF_REFUSAL, text)
        self.assertIn("no selected progress signal in the captured progress record", text)

    def test_refusal_names_missing_next_step(self):
        self.ready()
        ctx = self.context()
        with self.assertRaises(Denied) as caught:
            ctx._check_writer_parking({"outcome": "continue"})
        message = str(caught.exception)
        self.assertIn("no next_step was given", message)
        self.assertIn(HANDOFF_REFUSAL + " no next_step was given.", message)

    def test_refusal_names_repeated_parent_step(self):
        step = "Inspect the inputs"
        store = self.project.snapshots
        parent = store.create(
            store.capture_files(self.project.workspace), goal=self.project.goal,
            state=f"Now: parent.\nNext: {step}", run=None, outcome="wait", summary="Parent",
            wake_generation=self.project.control()["wake_generation"], next_step=step)
        store.publish(parent)
        self.ready()
        ctx = self.context()
        ctx.progress_tool = True
        message = self.refusal(ctx=ctx)
        self.assertIn("next_step repeats the published parent's step", message)
        self.assertIn(HANDOFF_REFUSAL, message)

    def test_refusal_names_missing_work_signal(self):
        self.ready()
        message = self.refusal()
        self.assertIn("no selected progress signal in the captured progress record "
                      "(tool, code, message)", message)
        self.assertIn(HANDOFF_REFUSAL, message)

    def test_refusal_names_malformed_progress_evidence(self):
        self.ready()
        ctx = self.context()
        with patch.object(ctx, "_finish_progress", return_value={"schema": 1}):
            with self.assertRaisesRegex(Denied, "captured progress evidence is malformed or incomplete"):
                ctx._op_finish({"outcome": "continue", "summary": "Checked the inputs",
                                "state": "Inputs checked", "next_step": "Inspect the inputs"})
        self.assertIsNone(ctx.finished)

    def test_refusal_names_missing_parent_snapshot(self):
        self.ready()
        ctx = self.context()
        ctx.progress_tool = True
        ctx.snapshot = {**ctx.snapshot, "id": "f" * 64}
        with self.assertRaisesRegex(Denied, "published parent snapshot is missing"):
            ctx._op_finish(
                {"outcome": "continue", "summary": "Checked the inputs",
                 "state": "Inputs checked", "next_step": "Inspect the inputs"})

    def test_refusal_names_outside_continuation(self):
        # The handoff resolves against the project's role policy, which may
        # change after the unit opened: it fails closed and names the cause.
        self.ready()
        ctx = self.context()
        changed = dataclasses.replace(ctx.role, outcome_effects={
            "continuation": ["bounded"], "waiting": ["wait", "blocked", "continue"]})
        self.project.config = dataclasses.replace(
            self.config, roles={**self.config.roles, "worker": changed})
        ctx.progress_tool = True
        message = self.refusal(ctx=ctx)
        self.assertIn("outcome 'continue' is not in the configured continuation outcomes",
                      message)
        self.assertIn("Finish effects: continue=[progress, no_progress, idle, waiting, "
                      "ready_check]", message)
        self.assertNotIn("next_step carries the continuation handoff.", message)
        # The ready page, not the absent continuation, is why parking is
        # refused; the handoff rule is only a diagnostic here.
        self.assertIn(READY_REFUSAL + "'continue' does not accept ready work.", message)
        self.assertIn(WAYS_FORWARD, message)
        self.assertIn("deadline, code_change, object_resolved, ci, "
                      "publication_ci, proposal_merged", message)
        self.assertIn(CI_WAIT_FACT, message)
        self.assertNotIn(HANDOFF_REFUSAL, message)

    def test_refusal_without_transition_grant_names_no_unachievable_action(self):
        """A writer lacking work_items_transition is not told to record blocked."""
        self.ready()
        raw = self.file.read_text()
        self.file.write_text(raw + "\n[limits.outcome_effects]\naccepts_ready = []\n")
        self.config = self.project.config = load(self.file)
        narrowed = dataclasses.replace(
            self.config.roles["worker"],
            capabilities=tuple(c for c in self.config.roles["worker"].capabilities
                               if c != "work_items_transition"))
        self.project.config = dataclasses.replace(
            self.config, roles={**self.config.roles, "worker": narrowed})
        ctx = self.context()
        with self.assertRaises(Denied) as caught:
            ctx._op_finish({"outcome": "wait", "summary": "Still ready",
                            "state": "The item is still open"})
        message = str(caught.exception)
        self.assertIn(READY_REFUSAL + "'wait' does not accept ready work.", message)
        self.assertIn("No item-transition grant is available here.", message)
        self.assertNotIn(WAYS_FORWARD, message)
        self.assertNotIn("record a structured wait on it", message)
        self.assertNotIn("record it blocked", message)

    def test_refusal_lists_configured_finishes_and_contract(self):
        self.ready()
        message = self.refusal()
        contract = _writer_continuation_contract(
            ("continue", "wait", "blocked", "done"), self.config, self.config.roles["worker"])
        self.assertEqual(message.count(contract), 1)
        self.assertEqual(message.count("Finish effects:"), 1)
        self.assertNotIn("Finishes available:", message)
        self.assertIn("Finish effects: continue=[progress, no_progress, continuation, "
                      "idle, ready_check]", message)
        self.assertIn("; wait=[progress, no_progress, idle, waiting, accepts_ready, ready_check]", message)
        self.assertIn("1 ready item(s), including", message)
        self.assertIn(HANDOFF_REFUSAL, message)

    def test_refusal_uses_role_outcomes_and_bound(self):
        self.ready("other ready")
        ctx = self.context()
        narrowed = dataclasses.replace(ctx.role, finish_outcomes=("continue", "blocked"))
        self.project.config = dataclasses.replace(
            self.config, roles={**self.config.roles, "worker": narrowed})
        ctx.bound_hit = "drain"
        with self.assertRaises(Denied) as caught:
            ctx._check_writer_parking({"outcome": "continue"})
        message = str(caught.exception)
        self.assertEqual(message.count("Finish effects:"), 1)
        self.assertIn("Finish effects: continue=[", message)
        self.assertIn("blocked=[no_progress, waiting, accepts_ready, ready_check]", message)
        self.assertNotIn("bounded=[", message)
        self.assertNotIn("wait=[", message)
        self.assertNotIn("done=[", message)
        self.assertIn("1 ready item(s), including", message)
        self.assertIn(HANDOFF_REFUSAL, message)

    def test_refusal_keeps_ready_count_and_ids(self):
        first = self.ready("first-ready")
        second = self.ready("second-ready")
        message = self.refusal()
        self.assertIn("2 ready item(s), including", message)
        for item in (first, second):
            self.assertIn(item["id"], message)
        self.assertIn(HANDOFF_REFUSAL, message)

    def test_ready_work_refusal_names_configured_ways_forward(self):
        """A wait with no ready acceptance names the item gate, not a handoff."""
        item = self.ready()
        raw = self.file.read_text()
        self.file.write_text(raw + "\n[limits.outcome_effects]\naccepts_ready = []\n")
        self.config = self.project.config = load(self.file)
        ctx = self.context()
        with self.assertRaises(Denied) as caught:
            ctx._op_finish({"outcome": "wait", "summary": "Still ready",
                            "state": "The item is still open"})
        message = str(caught.exception)
        self.assertIn(item["id"], message)
        self.assertIn(READY_REFUSAL + "'wait' does not accept ready work.", message)
        self.assertIn(WAYS_FORWARD, message)
        self.assertIn("advance an item by transitioning it", message)
        self.assertIn("record a structured wait on it (deadline, code_change, "
                      "object_resolved, ci, publication_ci, proposal_merged; "
                      + CI_WAIT_FACT + ")", message)
        self.assertIn("or record it blocked.", message)
        self.assertNotIn(HANDOFF_REFUSAL, message)
        self.assertEqual(message.count("Finish effects:"), 1)
