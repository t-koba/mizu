"""Focused finish validation and finish-fact recording without a model call."""
import dataclasses
from unittest.mock import patch

from mizu import held_fact_events
from mizu.config import load
from mizu.errors import Denied
from mizu.protocol import _writer_continuation_contract
from mizu.runtime import Engine
from mizu.snapshot import progress_projection, validate_progress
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

    def test_disallowed_outcome(self):
        self.assert_finish_denied("does not allow finish outcome", outcome="bounded")

    def test_empty_summary(self):
        self.assert_finish_denied("nonempty work summary", summary=" ")

    def test_undelivered_ack_token(self):
        self.assert_finish_denied("tokens delivered to this role", ack_events=["undelivered"])

    def test_no_progress_and_ready_work_do_not_refuse_a_valid_handoff(self):
        item = self.ready()
        ctx = self.context()
        self.assertEqual(ctx._op_finish({"outcome": "continue", "summary": "Checked inputs",
                                         "state": "No qualifying signal",
                                         "next_step": "Inspect the inputs"}), {"sealed": True})
        self.assertEqual(ctx.finish_ready_inventory["items"][0]["id"], item["id"])
        self.assertFalse(ctx._finish_progress(ctx.snapshot, ctx.finished)["has_progress"])

    def test_wait_and_continue_with_ready_work_are_not_refused(self):
        self.ready()
        ctx = self.context()
        self.assertEqual(ctx._op_finish({"outcome": "wait", "summary": "Ready work remains",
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
            ctx._record_writer_finish_facts({"outcome": "continue"})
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
        progress = ctx._finish_progress(ctx.snapshot, ctx.finished)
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
        self.assertEqual(ctx._op_finish({"outcome": "wait", "summary": "Still ready",
                                         "state": "The item is still open"}), {"sealed": True})
        self.assertIs(ctx.finish_ready_work, True)
        self.assertEqual(ctx.finish_ready_inventory["total"], 1)
        self.assertNotIn("item-transition grant", str(ctx.finished))

    def test_missing_handoff_lists_configured_finishes_and_contract(self):
        self.ready()
        ctx = self.context()
        with self.assertRaises(Denied) as caught:
            ctx._record_writer_finish_facts({"outcome": "continue"})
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
            ctx._record_writer_finish_facts({"outcome": "continue"})
        message = str(caught.exception)
        self.assertEqual(message.count("Finish effects:"), 1)
        self.assertIn("Finish effects: continue=[", message)
        self.assertIn("blocked=[no_progress, waiting]", message)
        self.assertNotIn("bounded=[", message)
        self.assertNotIn("wait=[", message)
        self.assertNotIn("done=[", message)
        self.assertNotIn("ready item(s)", message)
        self.assertIn(HANDOFF_REFUSAL, message)

    def test_ready_count_is_recorded_without_a_refusal(self):
        self.ready("first-ready")
        self.ready("second-ready")
        ctx = self.context()
        self.assertEqual(ctx._op_finish({"outcome": "wait", "summary": "Still ready",
                                         "state": "Two items remain"}), {"sealed": True})
        self.assertEqual(ctx.finish_ready_inventory["total"], 2)
        self.assertIs(ctx.finish_ready_work, True)

    def test_ready_wait_records_facts_without_ways_forward(self):
        """An empty accepts_ready key no longer changes a wait finish."""
        item = self.ready()
        raw = self.file.read_text()
        self.file.write_text(raw + "\n[limits.outcome_effects]\naccepts_ready = []\n")
        self.config = self.project.config = load(self.file)
        ctx = self.context()
        self.assertEqual(ctx._op_finish({"outcome": "wait", "summary": "Still ready",
                                         "state": "The item is still open"}), {"sealed": True})
        self.assertIs(ctx.finish_ready_work, True)
        self.assertEqual(ctx.finish_ready_inventory["total"], 1)
        self.assertEqual(ctx.finish_ready_inventory["status"], "observed")
        self.assertIsNotNone(item["id"])

    def test_evidence_gap_records_unknown_fact_without_refusing(self):
        self.ready()
        def unavailable(*, limit=25, role_name=None, **kwargs):
            raise OSError("unreadable inventory")

        with patch.object(self.project.work_items, "page_ready", side_effect=unavailable):
            ctx = self.context()
            self.assertEqual(ctx._op_finish({"outcome": "wait", "summary": "Inventory unavailable",
                                             "state": "Waiting without a ready verdict"}),
                             {"sealed": True})
            self.assertIsNone(ctx.finish_ready_work)
            self.assertEqual(ctx.finish_ready_inventory, {"status": "unknown"})
        progress = ctx._finish_progress(ctx.snapshot, ctx.finished)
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
            ctx.handle("finish", {"outcome": "wait", "summary": "A fact arrived while parked",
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


class AckHandleTests(Fixture):
    """ack_events accepts exact tokens or unique per-unit prefixes."""

    TOK_A = "abcdef01" + "0" * 56
    TOK_B = "abcdef02" + "0" * 56

    def ctx_with(self, tokens):
        ctx = self.context()
        ctx.message_acks.delivered.update(tokens)
        return ctx

    def finish(self, ctx, handles):
        return ctx._op_finish({"outcome": "wait", "summary": "Handled events",
                               "state": "Next step is explicit.", "ack_events": handles})

    def test_exact_token_accepted(self):
        ctx = self.ctx_with([self.TOK_A, self.TOK_B])
        self.assertEqual(self.finish(ctx, [self.TOK_A]), {"sealed": True})
        self.assertEqual(ctx.finished["ack_events"], [self.TOK_A])

    def test_unique_prefix_accepted_and_resolves_to_full(self):
        ctx = self.ctx_with([self.TOK_A, self.TOK_B])
        prefix = self.TOK_A[:8]
        self.assertEqual(prefix, "abcdef01")
        self.assertEqual(self.finish(ctx, [prefix]), {"sealed": True})
        self.assertEqual(ctx.finished["ack_events"], [self.TOK_A])

    def test_ambiguous_prefix_refused_naming_matches(self):
        ctx = self.ctx_with([self.TOK_A, self.TOK_B])
        handle = "abcdef0"
        with self.assertRaisesRegex(Denied, f"{handle}.*matches 2") as caught:
            self.finish(ctx, [handle])
        self.assertIn("delivered to this role", str(caught.exception))
        self.assertIsNone(ctx.finished)
        self.assertFalse((ctx.run_dir / "finish-intent.json").exists())

    def test_unknown_prefix_refused(self):
        ctx = self.ctx_with([self.TOK_A])
        handle = "deadbeef"
        with self.assertRaisesRegex(Denied, f"{handle}.*matches 0") as caught:
            self.finish(ctx, [handle])
        self.assertIn("delivered to this role", str(caught.exception))
        self.assertIsNone(ctx.finished)
        self.assertFalse((ctx.run_dir / "finish-intent.json").exists())

    def test_full_plus_prefix_duplicate_refused(self):
        ctx = self.ctx_with([self.TOK_A])
        with self.assertRaisesRegex(Denied, "same delivered token|unique") as caught:
            self.finish(ctx, [self.TOK_A, self.TOK_A[:8]])
        self.assertIn("delivered to this role", str(caught.exception))
        self.assertIsNone(ctx.finished)
        self.assertFalse((ctx.run_dir / "finish-intent.json").exists())

    def test_foreign_token_refused(self):
        ctx = self.ctx_with([self.TOK_A])
        foreign = "f" * 64
        with self.assertRaisesRegex(Denied, f"{foreign}.*matches 0") as caught:
            self.finish(ctx, [foreign])
        self.assertIn("delivered to this role", str(caught.exception))
        self.assertIsNone(ctx.finished)
        self.assertFalse((ctx.run_dir / "finish-intent.json").exists())

    def test_settlement_receives_full_tokens(self):
        from mizu import work_item_events as tev
        rec = self.project.work_items.create(
            idempotency_key="term-settle", title="Settle", actor="worker")["record"]["work_item"]
        self.project.work_items.transition(
            rec["id"], expected_rev=1, status="dropped", actor="worker", reason="Obsolete")
        page = tev.pending(self.project.work_items, "worker", ("dropped",), sources="own", limit=10)
        delivered = tev.delivery("worker", page)
        self.assertEqual(len(delivered["events"]), 1)
        full = delivered["events"][0]["ack_token"]
        self.assertEqual(len(full), 64)
        prefix = full[:8]
        ctx = self.context()
        ctx.work_item_events = list(delivered["events"])
        self.assertEqual(self.finish(ctx, [prefix]), {"sealed": True})
        self.assertEqual(ctx.finished["ack_events"], [full])
        selected = [e for e in ctx.work_item_events
                    if e["ack_token"] in set(ctx.finished.get("ack_events", []))]
        self.assertEqual([e["ack_token"] for e in selected], [full])
