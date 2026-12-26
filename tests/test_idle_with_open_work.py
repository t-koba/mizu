"""Idle-with-open-work diagnostic: recorded-at-finish observation, never live-joined."""
import dataclasses
from contextlib import ExitStack
from unittest.mock import ANY, Mock, patch

from support import Fixture, ScriptDriver
from mizu.config import outcome_effects
from mizu.errors import Denied
from mizu.runtime import Engine
from mizu_development import open_pages
from mizu_development.finish import idle_with_open_work, progress_record as _progress_record
from mizu_development.work_queue_store import QueueWorkStore
from mizu_development.progress import ObsoleteProgressRecord, PROGRESS_SIGNALS, progress_projection, validate_progress
from mizu_development.work_bounds import MAX_PAGE_ROWS as MAX_OPEN_PAGE_ROWS


class IdleWithOpenWorkTests(Fixture):
    def item(self, key, status="open", wait=None):
        item = self.project.work_items.create(
            idempotency_key=key, title=f"Idle candidate {key}", actor="worker")["record"]["work_item"]
        if status != "open":
            self.project.work_items.transition(item["id"], expected_rev=1, actor="worker",
                                               status=status, wait=wait)
        return item

    def park(self, outcome="continue", has_progress=False, ready_work=True):
        current = self.project.snapshots.get()
        selected = self.config.limits.progress_signals
        signals = {selected[0]: has_progress}
        progress = _progress_record(current, "worker", tuple(selected), signals, outcome,
                                    ready_work=ready_work, ready_work_signature="c" * 64,
                                    ready_inventory={"status": "unknown"})
        snapshot = self.project.snapshots.create(
            self.project.snapshots.capture_files(self.project.workspace),
            goal=self.project.goal, state="Parked", run=None, outcome=outcome,
            summary="Parked test", wake_at=4102444800 if outcome == "wait" else None, wake_generation="test-wake",
            progress=progress, author="worker", parent=current["id"])
        self.project.snapshots.publish(snapshot)
        return self.project.snapshots.get()

    def status_idle(self):
        return self.project.status()["idle_with_open_work"]

    def ensure_baseline(self, state="Parked"):
        """Sync inbox/wake into a parked snapshot so the next writer run is input-quiet."""
        snapshot = self.project.snapshots.get()
        wake = self.project.control().get("wake_generation", "")
        if snapshot.get("wake_generation", "") == wake:
            return snapshot
        selected = list(self.config.limits.progress_signals)
        signals = {name: False for name in PROGRESS_SIGNALS}
        progress = _progress_record(snapshot, "worker", tuple(selected), signals, "continue",
                                    ready_work=False, ready_work_signature="c" * 64,
                                    ready_inventory={"status": "unknown"})
        created = self.project.snapshots.create(
            self.project.snapshots.capture_files(self.project.workspace),
            goal=self.project.goal, state=state, run=None, outcome="continue",
            summary="Baseline sync",
            wake_generation=wake, progress=progress, author="worker", parent=snapshot["id"])
        self.project.snapshots.publish(created)
        return self.project.snapshots.get()

    def run_writer(self, outcome="wait", with_progress=False, state="Parked\nNext: Inspect ready work",
                   *, finish_page=None):
        self.ensure_baseline()
        def finish(ctx, prompt, profile):
            if with_progress:
                (ctx.workspace / "progress.py").write_text("VALUE = 1\n")
            if finish_page is not None:
                # Leave the opening reads alone; observe finish through publication.
                finish_patches.enter_context(patch.object(open_pages, "page_ready", finish_page))
            extra = {}
            if outcome == "continue":
                extra = {"next_step": "Inspect ready work"}
            elif outcome == "wait":
                extra = {"wait_seconds": 3600}
            ctx.handle("finish", {"outcome": outcome, "summary": "Writer finished",
                                  "state": state, **extra})
        with ExitStack() as finish_patches:
            Engine(self.config, driver=ScriptDriver(finish)).run(self.project, "worker")
        return self.project.snapshots.get()

    # --- recorded diagnostic basics ---

    def test_only_wait_and_continue_can_mark_idle(self):
        self.assertEqual(outcome_effects(self.config).idle, ("wait", "continue"))
        for outcome in ("wait", "continue"):
            snap = self.park(outcome, has_progress=False, ready_work=True)
            idle = idle_with_open_work(snap)
            self.assertTrue(idle["active"], outcome)
            self.assertEqual(idle["reason"], "no_progress_with_ready_work")
            self.assertIs(idle["ready_work"], True)
            self.assertEqual(idle["outcome"], outcome)
            # No work-item descriptions leave the record: only existence.
            self.assertNotIn("items", idle)
            self.assertNotIn("Idle candidate", repr(idle))

    def test_idle_effect_comes_from_project_and_role_configuration(self):
        snap = self.park("bounded", has_progress=False, ready_work=True)
        self.assertFalse(idle_with_open_work(snap)["active"])
        project = dataclasses.replace(
            self.config,
            limits=dataclasses.replace(self.config.limits,
                                       outcome_effects={"idle": ("bounded",)}))
        # Changed policy applies only after a real seal under that policy.
        with patch.object(self.project.snapshots, "config", project):
            resealed = self.park("bounded", has_progress=False, ready_work=True)
        self.assertTrue(idle_with_open_work(resealed)["active"])
        # A later role override does not reinterpret the recorded pin; only a
        # new seal under the override loses the effect.
        role = dataclasses.replace(project.roles["worker"], outcome_effects={"idle": ()})
        roles = dict(project.roles, worker=role)
        narrowed = dataclasses.replace(project, roles=roles)
        with patch.object(self.project.snapshots, "config", narrowed):
            self.assertTrue(self.status_idle()["active"])
            resealed_narrow = self.park("bounded", has_progress=False, ready_work=True)
        self.assertFalse(idle_with_open_work(resealed_narrow)["active"])

    def test_bounded_never_marks_idle_even_with_recorded_ready_work(self):
        snap = self.park("bounded", has_progress=False, ready_work=True)
        idle = idle_with_open_work(snap)
        self.assertFalse(idle["active"])
        self.assertEqual(idle["reason"], "outcome_not_applicable")
        self.assertIs(idle["ready_work"], True)

    def test_only_configured_idle_marks_idle(self):
        snap = self.park("done", has_progress=False, ready_work=True)
        configured = dataclasses.replace(
            self.config,
            limits=dataclasses.replace(self.config.limits,
                                       outcome_effects={"terminal": (), "idle": ("done",)}))
        # Changed policy applies only after a real seal under that policy.
        with patch.object(self.project.snapshots, "config", configured):
            resealed = self.park("done", has_progress=False, ready_work=True)
        self.assertTrue(idle_with_open_work(resealed)["active"])
        idle = idle_with_open_work(snap)
        self.assertFalse(idle["active"])
        self.assertEqual(idle["reason"], "outcome_not_applicable")

    def test_progress_clears_recorded_ready_work(self):
        snap = self.park("continue", has_progress=True, ready_work=True)
        idle = idle_with_open_work(snap)
        self.assertFalse(idle["active"])
        self.assertEqual(idle["reason"], "has_progress")
        self.assertIs(idle["has_progress"], True)
        self.assertIs(idle["ready_work"], True)

    def test_recorded_false_and_empty_queue_stay_inactive(self):
        snap = self.park("wait", has_progress=False, ready_work=False)
        idle = idle_with_open_work(snap)
        self.assertFalse(idle["active"])
        self.assertEqual(idle["reason"], "no_ready_work")
        self.assertIs(idle["ready_work"], False)

    def test_recorded_unknown_fails_closed(self):
        snap = self.park("wait", has_progress=False, ready_work=None)
        idle = idle_with_open_work(snap)
        self.assertFalse(idle["active"])
        self.assertEqual(idle["reason"], "unreadable_work_state")
        self.assertIsNone(idle["ready_work"])

    def test_missing_and_obsolete_progress_stay_inactive(self):
        snap = self.park("continue", has_progress=False, ready_work=True)
        self.assertEqual(snap["progress"]["schema"], 8)
        legacy = {k: v for k, v in snap.items() if k != "progress"}
        idle = idle_with_open_work(legacy)
        self.assertFalse(idle["active"])
        self.assertEqual(idle["reason"], "missing_progress_record")
        malformed = dict(snap)
        malformed["progress"] = {**snap["progress"], "unexpected": 1}
        idle = idle_with_open_work(malformed)
        self.assertFalse(idle["active"])
        self.assertEqual(idle["reason"], "invalid_progress_record")
        # Retired schemas are refused with a named error and stay inactive.
        for schema in (1, 2, 4, 5, 6, 7, 9):
            retired = dict(snap["progress"])
            retired["schema"] = schema
            with self.assertRaises(ObsoleteProgressRecord):
                validate_progress(retired)
            idle = idle_with_open_work({**snap, "progress": retired})
            self.assertFalse(idle["active"])
            self.assertEqual(idle["reason"], "obsolete_progress_record")
        # Invalid current shapes are still rejected.
        bad = dict(snap["progress"])
        bad["ready_work"] = "yes"
        with self.assertRaises(Denied):
            validate_progress(bad)
        bad2 = {k: v for k, v in snap["progress"].items() if k != "ready_work"}
        with self.assertRaises(Denied):
            validate_progress(bad2)
        bad3 = {k: v for k, v in snap["progress"].items() if k != "ready_work_signature"}
        with self.assertRaises(ObsoleteProgressRecord):
            validate_progress(bad3)  # retired schema-2 shape

    def test_projection_preserves_schema_and_ready_work(self):
        snap_true = self.park("wait", has_progress=False, ready_work=True)
        projected = progress_projection(snap_true["progress"])
        self.assertEqual(projected["schema"], 8)
        self.assertIs(projected["ready_work"], True)
        self.assertEqual(projected["ready_work_signature"], "c" * 64)
        # Status projection carries the same.
        record = self.project.status()["progress"]["record"]
        self.assertEqual(record["schema"], 8)  # last published is current
        self.assertIs(record["ready_work"], True)
        self.park("wait", has_progress=False, ready_work=False)
        record2 = self.project.status()["progress"]["record"]
        self.assertEqual(record2["schema"], 8)
        self.assertIs(record2["ready_work"], False)
        self.assertIsNone(progress_projection(None))
        self.assertNotIn("obligations_digest", projected)
        self.assertIsNone(projected["parked_with_undelivered_facts"])

    def test_retired_delivery_fields_are_refused(self):
        current = self.park("wait", has_progress=False, ready_work=True)["progress"]
        for field in ("wait_resolution_tokens", "wait_resolution_high_water",
                      "wait_conversion", "deadline_wait_delivery"):
            with self.subTest(field=field), self.assertRaises(ObsoleteProgressRecord):
                progress_projection({**current, field: None})

    def test_finish_fact_fields_validate_and_project(self):
        base = _progress_record({}, "worker", (),
                                {name: False for name in PROGRESS_SIGNALS}, "wait",
                                ready_work=True, ready_work_signature="c" * 64,
                                ready_inventory={"status": "observed", "total": 2,
                                                 "items": [{"id": "a"}, {"id": "b"}],
                                                 "signature": "c" * 64,
                                                 "coverage_complete": True,
                                                 "unknown_blocked": 1},
                                parked_with_undelivered_facts=3)
        self.assertEqual(base["schema"], 8)
        with self.assertRaises(Denied):
            validate_progress(dict(base, ready_work=False))
        projected = progress_projection(base)
        self.assertEqual(projected["ready_inventory"], base["ready_inventory"])
        self.assertIsNot(projected["ready_inventory"], base["ready_inventory"])
        self.assertEqual(projected["parked_with_undelivered_facts"], 3)
        self.assertEqual(projected["ready_work_signature"], "c" * 64)
        with self.assertRaises(ObsoleteProgressRecord):
            validate_progress(dict(base, schema=9, ready_work_signature=None,
                                   deadline_wait_delivery={"tokens": [], "high_water": {
                                       "signature": "a" * 64, "token": None}}))
        for bad in ({"status": "observed"}, {"status": "unknown", "total": 0},
                    {**base["ready_inventory"], "total": 101},
                    {**base["ready_inventory"], "signature": "bad"},
                    {**base["ready_inventory"], "coverage_complete": "yes"}):
            with self.subTest(inventory=bad), self.assertRaises(Denied):
                validate_progress({**base, "ready_inventory": bad})
        for bad in (-1, True, 1 << 63, "1"):
            with self.subTest(count=bad), self.assertRaises(Denied):
                validate_progress({**base, "parked_with_undelivered_facts": bad})
        with self.assertRaises(Denied):
            validate_progress({k: v for k, v in base.items() if k != "ready_inventory"})

    def test_progress_counter_signal_and_timestamp_boundaries(self):
        progress = self.park("continue", has_progress=False, ready_work=False)["progress"]

        selected = list(PROGRESS_SIGNALS)
        self.assertEqual(validate_progress({**progress, "selected": selected})["selected"], selected)
        with self.assertRaises(Denied):
            validate_progress({**progress, "selected": selected + ["tool"]})

        self.assertEqual(validate_progress({**progress, "no_progress_count": 101})["no_progress_count"], 101)
        with self.assertRaises(Denied):
            validate_progress({**progress, "no_progress_count": 102})

        at_timestamp_limit = "2026-01-01T00:00:00." + "1" * 38 + "+00:00"
        self.assertEqual(len(at_timestamp_limit), 64)
        self.assertEqual(validate_progress({**progress, "recorded_at": at_timestamp_limit})["recorded_at"],
                         at_timestamp_limit)
        with self.assertRaises(Denied):
            validate_progress({**progress, "recorded_at": at_timestamp_limit + "1"})

    def test_wait_records_one_full_inventory_and_marks_idle(self):
        ids = [self.item(key)["id"] for key in ("first-ready", "second-ready")]
        original = open_pages.page_ready
        pages = []

        def capture(store, **kwargs):
            page = original(store, **kwargs)
            pages.append(page)
            return page

        probe = Mock(side_effect=capture)
        snap = self.run_writer("wait", state=self.ensure_baseline()["state"], finish_page=probe)
        probe.assert_called_once_with(ANY, limit=MAX_OPEN_PAGE_ROWS, role_name="worker")
        self.assertIsInstance(probe.call_args.args[0], QueueWorkStore)
        self.assertEqual(snap["outcome"], "wait")
        progress = snap["progress"]
        self.assertEqual(progress["schema"], 8)
        self.assertNotIn("wait_conversion", progress)
        self.assertIs(progress["has_progress"], False)
        self.assertIs(progress["ready_work"], True)
        page, = pages
        self.assertEqual(progress["ready_inventory"], {
            "status": "observed",
            **{key: page[key] for key in ("total", "items", "signature", "coverage_complete", "unknown_blocked")},
        })
        self.assertCountEqual([row["id"] for row in progress["ready_inventory"]["items"]], ids)
        idle = self.status_idle()
        self.assertTrue(idle["active"])
        self.assertEqual(idle["reason"], "no_progress_with_ready_work")
        self.assertEqual(idle["snapshot"], snap["id"])
        self.assertIs(idle["ready_work"], True)

    def test_writer_run_binds_false_when_queue_empty(self):
        snap = self.run_writer("continue")
        self.assertIs(snap["progress"]["ready_work"], False)
        idle = self.status_idle()
        self.assertFalse(idle["active"])
        self.assertEqual(idle["reason"], "no_ready_work")

    def test_status_performs_no_live_probe(self):
        snap = self.run_writer("wait")
        self.assertIs(snap["progress"]["ready_work"], False)
        self.item("later-work")
        # Even though live work is now ready, the recorded False stands.
        with patch.object(open_pages, "page_ready",
                           side_effect=AssertionError("status must not probe")):
            idle = self.status_idle()
        self.assertFalse(idle["active"])
        self.assertEqual(idle["reason"], "no_ready_work")
        self.assertEqual(idle["snapshot"], snap["id"])

    def test_recorded_true_survives_drop_and_due_transitions(self):
        item = self.item("ready-then-dropped")
        snap = self.park("continue", ready_work=True)
        self.assertTrue(self.status_idle()["active"])
        # Drop the item: the old run's diagnostic must not change.
        self.project.work_items.transition(item["id"], expected_rev=1, actor="worker",
                                           status="dropped", reason="Settled for next outcome")
        idle = self.status_idle()
        self.assertTrue(idle["active"])
        self.assertEqual(idle["snapshot"], snap["id"])
        self.assertIs(idle["ready_work"], True)

    def test_recorded_false_survives_later_creation_and_due_wait(self):
        snap = self.run_writer("wait")
        self.assertEqual(self.status_idle()["reason"], "no_ready_work")
        # Later creation cannot retroactively mark the old run idle.
        self.item("created-after-finish")
        self.assertEqual(self.status_idle()["reason"], "no_ready_work")
        self.assertEqual(self.status_idle()["snapshot"], snap["id"])
        self.assertFalse(self.status_idle()["active"])
        # Nor can a blocked wait becoming satisfied.
        with patch.object(self.project.work_items.snapshots, "get", return_value={"id": "b" * 64, "code_digest": "a" * 64}):
            self.item("blocked-after", "blocked", {"kind": "code_change"})
        self.assertEqual(self.status_idle()["reason"], "no_ready_work")
        self.assertFalse(self.status_idle()["active"])

    def test_blocked_due_at_finish_records_ready(self):
        with patch.object(self.project.work_items.snapshots, "get", return_value={"id": "b" * 64, "code_digest": "a" * 64}):
            self.item("blocked-due", "blocked", {"kind": "code_change"})
        snap = self.run_writer("continue", with_progress=True)
        self.assertIs(snap["progress"]["ready_work"], True)
        self.assertEqual(self.status_idle()["reason"], "has_progress")

    def test_doing_counts_as_ready_at_finish(self):
        item = self.item("doing-item")
        self.project.work_items.transition(item["id"], expected_rev=1, status="doing", actor="worker")
        snap = self.run_writer("continue", with_progress=True)
        self.assertIs(snap["progress"]["ready_work"], True)
        self.assertEqual(self.status_idle()["reason"], "has_progress")

    def test_progress_run_records_but_clears_diagnostic(self):
        self.item("ready-with-progress")
        snap = self.run_writer("continue", with_progress=True)
        self.assertTrue(snap["progress"]["has_progress"])
        self.assertIs(snap["progress"]["ready_work"], True)
        idle = self.status_idle()
        self.assertFalse(idle["active"])
        self.assertEqual(idle["reason"], "has_progress")

    def test_read_only_run_does_not_move_recorded_diagnostic(self):
        self.item("writer-work")
        snap = self.park("continue", ready_work=True)
        before = self.status_idle()
        self.assertTrue(before["active"])
        engine = Engine(self.config, driver=ScriptDriver())
        engine.run(self.project, "reviewer")
        after = self.status_idle()
        self.assertEqual(after, before)
        self.assertEqual(after["snapshot"], snap["id"])
        # Read-only run created no snapshot.
        self.assertEqual(self.project.snapshots.get()["id"], snap["id"])

    def test_unreadable_full_inventory_stays_unknown_and_is_not_retried(self):
        self.item("ready-unreadable")
        probe = Mock(side_effect=OSError("gone"))
        snap = self.run_writer("wait", state=self.ensure_baseline()["state"], finish_page=probe)
        probe.assert_called_once_with(ANY, limit=MAX_OPEN_PAGE_ROWS, role_name="worker")
        self.assertIsInstance(probe.call_args.args[0], QueueWorkStore)
        self.assertEqual(snap["outcome"], "wait")
        self.assertEqual(snap["progress"]["schema"], 8)
        self.assertIsNone(snap["progress"]["ready_work"])
        self.assertEqual(snap["progress"]["ready_inventory"], {"status": "unknown"})
        before = self.status_idle()
        self.assertFalse(before["active"])
        self.assertEqual(before["reason"], "unreadable_work_state")
        self.assertIsNone(before["ready_work"])
        self.assertEqual(before["snapshot"], snap["id"])
        # Later ledger changes do not resolve the recorded unknown.
        self.item("later-work")
        self.assertEqual(self.status_idle(), before)
