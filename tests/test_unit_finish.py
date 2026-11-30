"""Focused finish validation without running an engine or sealing a snapshot."""
import dataclasses
from unittest.mock import patch

from mizu.protocol import _writer_continuation_contract
from support import Fixture
from mizu.errors import Denied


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
        with self.assertRaisesRegex(Denied, message):
            ctx._op_finish({"outcome": "wait", "summary": "Checked the inputs",
                            "state": "Inputs checked", **args})
        self.assertIsNone(ctx.finished)
        self.assertFalse((ctx.run_dir / "finish-intent.json").exists())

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
        self.assert_finish_denied(r"1 ready item\(s\)", outcome="continue", next_step="Inspect the inputs")

    def test_refusal_names_missing_next_step(self):
        self.ready()
        ctx = self.context()
        with self.assertRaisesRegex(Denied, "no next_step was given"):
            ctx._check_writer_parking({"outcome": "continue"})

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
        self.assertIn("next_step repeats the published parent's step", self.refusal(ctx=ctx))

    def test_refusal_names_missing_work_signal(self):
        self.ready()
        message = self.refusal()
        self.assertIn("no selected progress signal in the captured progress record "
                      "(tool, code, message)", message)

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

    def test_refusal_keeps_ready_count_and_ids(self):
        first = self.ready("first-ready")
        second = self.ready("second-ready")
        message = self.refusal()
        self.assertIn("2 ready item(s), including", message)
        for item in (first, second):
            self.assertIn(item["id"], message)
