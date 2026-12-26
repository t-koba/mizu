"""Focused finish validation and finish-fact recording without a model call."""
import dataclasses
from unittest.mock import ANY, patch

from mizu_development import held_fact_events
from mizu.config import outcome_effects
from mizu.errors import Denied
from mizu.protocol import _writer_continuation_contract
from mizu.runtime import Engine
from mizu_development.progress import progress_projection, validate_progress
from mizu.engine_run import finish_progress
from mizu_development import open_pages
from mizu_development.work_queue_store import QueueWorkStore
from support import Fixture, ScriptDriver

HANDOFF_REFUSAL = "Next-step handoff unavailable:"
READY_FACT = "Ready work and progress are observed facts recorded at finish"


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

    def test_finish_effects_cannot_be_supplied_by_model(self):
        self.assertIn("host-recorded", self.refusal(finish_effects=outcome_effects(self.config).pin("continue")))

    def test_disallowed_outcome(self):
        self.assert_finish_denied("does not allow finish outcome", outcome="bounded")

    def test_empty_summary(self):
        self.assert_finish_denied("nonempty work summary", summary=" ")

    def test_undelivered_ack_token(self):
        self.assert_finish_denied("tokens delivered to this role", ack_events=["undelivered"])

    def test_finish_only_wait_cannot_park_beyond_the_default(self):
        ctx = self.context()
        self.assertEqual(ctx._op_finish({"outcome": "wait", "wait_seconds": 86400,
                                         "summary": "Nothing new", "state": "Idle"}),
                         {"sealed": True})
        self.assertEqual(ctx.finished["wait_seconds"], self.config.limits.default_wait_seconds)
        ctx = self.context()
        with patch.object(ctx, "activity_summary",
                          return_value={"counts": {"tool_call:read": 1}}):
            self.assertEqual(ctx._op_finish({"outcome": "wait", "wait_seconds": 86400,
                                             "summary": "Checked the inputs",
                                             "state": "Waiting for the answer"}),
                             {"sealed": True})
        self.assertEqual(ctx.finished["wait_seconds"], 86400)

    def test_no_progress_and_ready_work_do_not_refuse_a_valid_handoff(self):
        item = self.ready()
        ctx = self.context()
        self.assertEqual(ctx._op_finish({"outcome": "continue", "summary": "Checked inputs",
                                         "state": "No qualifying signal",
                                         "next_step": "Inspect the inputs"}), {"sealed": True})
        self.assertEqual(ctx.finish_ready_inventory["items"][0]["id"], item["id"])
        self.assertFalse(finish_progress(
            ctx, ctx.snapshot, ctx.finished, captured=ctx.snapshot)["has_progress"])

    def test_wait_and_continue_with_ready_work_are_not_refused(self):
        self.ready()
        ctx = self.context()
        self.assertEqual(ctx._op_finish({"outcome": "wait", "wait_seconds": 60, "summary": "Ready work remains",
                                         "state": "Waiting for the next wake"}), {"sealed": True})
        self.assertIs(ctx.finish_ready_work, True)
        self.assertEqual(ctx.finish_ready_inventory["total"], 1)
        self.assertEqual(ctx.finish_ready_inventory["status"], "observed")

        ctx = self.context()
        ctx.progress_tool = True
        self.assertEqual(ctx._op_finish({"outcome": "continue", "summary": "New step",
                                         "state": "Next: Inspect the inputs",
                                         "next_step": "Inspect the inputs"}), {"sealed": True})
        self.assertIs(ctx.finish_ready_work, True)
        self.assertEqual(ctx.finish_ready_inventory["status"], "observed")

    def test_refusal_names_missing_next_step(self):
        self.ready()
        ctx = self.context()
        with self.assertRaises(Denied) as caught:
            ctx._record_writer_finish_facts({"outcome": "continue",
                "finish_effects": outcome_effects(ctx.config, ctx.role).pin("continue")})
        message = str(caught.exception)
        self.assertIn("no next_step was given", message)
        self.assertIn(HANDOFF_REFUSAL + " no next_step was given.", message)

    def test_repeated_parent_step_is_a_valid_handoff(self):
        step = "Inspect the inputs"
        store = self.project.snapshots
        parent = store.create(
            store.capture_files(self.project.workspace), goal=self.project.goal,
            state=f"Now: parent.\nNext: {step}", run=None, outcome="wait", summary="Parent",
            wake_generation=self.project.control()["wake_generation"], next_step=step)
        store.publish(parent)
        self.ready()
        ctx = self.context()
        self.assertEqual(ctx._op_finish({"outcome": "continue", "summary": "Repeat the step",
                                         "state": "Inputs still need inspection",
                                         "next_step": step}), {"sealed": True})
        self.assertEqual(ctx.finished["next_step"], step)

    def test_missing_progress_signal_does_not_refuse_a_continue_finish(self):
        self.ready()
        ctx = self.context()
        self.assertEqual(ctx._op_finish({"outcome": "continue", "summary": "Checked inputs",
                                         "state": "Inputs checked",
                                         "next_step": "Inspect the inputs"}), {"sealed": True})
        progress = finish_progress(ctx, ctx.snapshot, ctx.finished, captured=ctx.snapshot)
        self.assertFalse(progress["has_progress"])

    def test_refusal_names_missing_parent_snapshot(self):
        self.ready()
        ctx = self.context()
        ctx.progress_tool = True
        ctx.snapshot = {**ctx.snapshot, "id": "f" * 64}
        with self.assertRaisesRegex(Denied, "published parent snapshot is missing"):
            ctx._op_finish(
                {"outcome": "continue", "summary": "Checked the inputs",
                 "state": "Inputs checked", "next_step": "Inspect the inputs"})

    def test_ready_work_is_recorded_when_continuation_is_not_configured(self):
        self.ready()
        ctx = self.context()
        changed = dataclasses.replace(ctx.role, outcome_effects={
            "continuation": ["bounded"], "waiting": ["wait", "blocked", "continue"]})
        self.project.config = dataclasses.replace(
            self.config, roles={**self.config.roles, "worker": changed})
        ctx.config = self.project.config
        self.assertEqual(
            ctx._op_finish({"outcome": "continue", "summary": "Checked the inputs",
                            "state": "Inputs checked", "next_step": "Inspect the inputs"}),
            {"sealed": True})
        self.assertIs(ctx.finish_ready_work, True)
        self.assertEqual(ctx.finish_ready_inventory["status"], "observed")
        text = _writer_continuation_contract(("continue",), self.project.config, changed)
        self.assertIn("Finish effects: continue=[progress, no_progress, idle, waiting]", text)
        self.assertNotIn("next_step carries the continuation handoff.", text)

    def test_wait_records_ready_work_without_item_transition_grant(self):
        """A writer lacking work_items_transition still records the ready fact."""
        self.ready()
        narrowed = dataclasses.replace(
            self.config.roles["worker"],
            capabilities=tuple(c for c in self.config.roles["worker"].capabilities
                               if c != "work_items_transition"))
        self.project.config = dataclasses.replace(
            self.config, roles={**self.config.roles, "worker": narrowed})
        ctx = self.context()
        self.assertEqual(ctx._op_finish({"outcome": "wait", "wait_seconds": 60, "summary": "Still ready",
                                         "state": "The item is still open"}), {"sealed": True})
        self.assertIs(ctx.finish_ready_work, True)
        self.assertEqual(ctx.finish_ready_inventory["total"], 1)
        self.assertNotIn("item-transition grant", str(ctx.finished))

    def test_missing_handoff_lists_configured_finishes_and_contract(self):
        self.ready()
        ctx = self.context()
        with self.assertRaises(Denied) as caught:
            ctx._record_writer_finish_facts({"outcome": "continue",
                "finish_effects": outcome_effects(ctx.config, ctx.role).pin("continue")})
        message = str(caught.exception)
        contract = _writer_continuation_contract(
            ("continue", "wait", "blocked", "done"), self.config, self.config.roles["worker"])
        self.assertEqual(message.count(contract), 1)
        self.assertEqual(message.count("Finish effects:"), 1)
        self.assertNotIn("Finishes available:", message)
        self.assertIn("Finish effects: continue=[progress, no_progress, continuation, idle]",
                      message)
        self.assertIn("; wait=[progress, no_progress, idle, waiting]", message)
        self.assertNotIn("ready item(s)", message)
        self.assertIn(HANDOFF_REFUSAL, message)
        self.assertIn(READY_FACT, message)

    def test_refusal_uses_role_outcomes_and_bound(self):
        self.ready("other ready")
        ctx = self.context()
        narrowed = dataclasses.replace(ctx.role, finish_outcomes=("continue", "blocked"))
        self.project.config = dataclasses.replace(
            self.config, roles={**self.config.roles, "worker": narrowed})
        ctx.bound_hit = "drain"
        with self.assertRaises(Denied) as caught:
            ctx._record_writer_finish_facts({"outcome": "continue",
                "finish_effects": outcome_effects(ctx.config, ctx.role).pin("continue")})
        message = str(caught.exception)
        self.assertEqual(message.count("Finish effects:"), 1)
        self.assertIn("Finish effects: continue=[", message)
        self.assertIn("blocked=[no_progress]", message)
        self.assertNotIn("bounded=[", message)
        self.assertNotIn("wait=[", message)
        self.assertNotIn("done=[", message)
        self.assertNotIn("ready item(s)", message)
        self.assertIn(HANDOFF_REFUSAL, message)

    def test_ready_count_is_recorded_without_a_refusal(self):
        self.ready("first-ready")
        self.ready("second-ready")
        ctx = self.context()
        self.assertEqual(ctx._op_finish({"outcome": "wait", "wait_seconds": 60, "summary": "Still ready",
                                         "state": "Two items remain"}), {"sealed": True})
        self.assertEqual(ctx.finish_ready_inventory["total"], 2)
        self.assertIs(ctx.finish_ready_work, True)

    def test_writer_without_seal_facts_uses_only_a_presence_probe(self):
        ctx = self.context()
        for items in ([], [{}]):
            with patch.object(open_pages, "page_ready", return_value={"items": items}) as probe:
                progress = finish_progress(ctx, ctx.snapshot, {"outcome": "wait", "state": ""},
                                           captured=ctx.snapshot)
            probe.assert_called_once_with(ANY, limit=1, role_name="worker")
            self.assertIsInstance(probe.call_args.args[0], QueueWorkStore)
            self.assertIs(progress["ready_work"], bool(items))
            self.assertEqual(progress["schema"], 8)
            self.assertEqual(progress["ready_inventory"], {"status": "unknown"})
            self.assertIsNone(progress["parked_with_undelivered_facts"])
            validate_progress(progress, writer=True)

    def test_malformed_page_bounds_leave_inventory_unknown(self):
        store = self.project.work_items
        page = open_pages.page_ready(store, role_name="worker")
        for field, value in (("truncated", 0), ("overflow_count", False), ("overflow_count", 0.0)):
            with self.subTest(field=field, value=value):
                ctx = self.context()
                with patch.object(open_pages, "page_ready", return_value={**page, field: value}):
                    ctx._op_finish({"outcome": "wait", "wait_seconds": 60, "summary": "Incomplete inventory",
                                    "state": "Waiting"})
                self.assertIsNone(ctx.finish_ready_work)
                self.assertEqual(ctx.finish_ready_inventory, {"status": "unknown"})

    def test_evidence_gap_records_unknown_fact_without_refusing(self):
        self.ready()
        with patch.object(open_pages, "page_ready", side_effect=OSError("unreadable inventory")):
            ctx = self.context()
            self.assertEqual(ctx._op_finish({"outcome": "wait", "wait_seconds": 60, "summary": "Inventory unavailable",
                                             "state": "Waiting without a ready verdict"}),
                             {"sealed": True})
            self.assertIsNone(ctx.finish_ready_work)
            self.assertEqual(ctx.finish_ready_inventory, {"status": "unknown"})
        progress = finish_progress(ctx, ctx.snapshot, ctx.finished, captured=ctx.snapshot)
        validate_progress(progress)
        self.assertIsNone(progress["ready_work"])
        self.assertEqual(progress["ready_inventory"], {"status": "unknown"})
        self.assertEqual(progress_projection(progress)["ready_inventory"], {"status": "unknown"})

    def test_parked_with_undelivered_facts_is_recorded_and_visible(self):
        evidence = "b" * 64
        authored = {"author": "worker", "id": "a" * 64}

        def arrive(ctx, *_):
            detail = held_fact_events.fact_detail("published", authored["id"], evidence)
            self.assertIsNotNone(held_fact_events.emit_snapshot_fact(
                self.project, authored, "published", detail, evidence))
            ctx.handle("finish", {"outcome": "wait", "wait_seconds": 60, "summary": "A fact arrived while parked",
                                  "state": "Now: awaiting the next wake"})

        result = Engine(self.config, driver=ScriptDriver(arrive)).run(self.project, "worker")
        snapshot = self.project.snapshots.get()
        self.assertEqual(result["finish"]["outcome"], "wait")
        self.assertEqual(snapshot["progress"]["parked_with_undelivered_facts"], 1)
        record = self.project.status()["progress"]["record"]
        self.assertEqual(record["parked_with_undelivered_facts"], 1)
        self.assertEqual(record["ready_inventory"]["status"], "observed")
        validate_progress(snapshot["progress"])

    def test_done_without_verification_is_still_refused(self):
        ctx = self.context()
        with self.assertRaisesRegex(Denied, "Completion requires passing"):
            ctx._op_finish({"outcome": "done", "summary": "Finished",
                            "state": "Work complete"})
        self.assertIsNone(ctx.finished)

    def test_handle_collision_requires_full_token(self):
        ctx = self.context()
        tokens = ["a" * 64, "b" * 64]
        ctx.message_acks.delivered.update(tokens)
        args = {"outcome": "wait", "wait_seconds": 60, "summary": "Handled events", "state": "Wait for next event"}
        with patch("mizu.unit_finish.ack_handle", return_value="c" * 16):
            with self.assertRaisesRegex(Denied, "ambiguous"):
                ctx._op_finish(dict(args, ack_events=["c" * 16]))
            self.assertIsNone(ctx.finished)
            ctx._op_finish(dict(args, ack_events=tokens))
            self.assertEqual(ctx.finished["ack_events"], tokens)
