"""Ready ledger work is a bounded wake/input source, not a terminal event."""
import dataclasses
import datetime as dt
import json
import os
import time
import unittest
from threading import Event
from unittest.mock import patch

from support import external_wait, Fixture, deadline_wait, ScriptDriver, index_items
from mizu import work_items as work_items_module
from mizu_development import open_pages, waits
from mizu_development.open_pages import MAX_READY_WORK_AGE_SECONDS, ReadySelection, _ready_work_age
from mizu.errors import ConfigError, Denied
from mizu.project import Project
from mizu.config import load, role_no_progress_backoff_seconds
from mizu.distribution import public_source_identity
from mizu.fs import canonical, digest, read_json
from mizu.publication import Publication
from support import corrupt_history_record, history_record
from support import history_write_json as write_json
from mizu.runtime import Engine, daemon, prompt_delta_for, prompt_for, should_run
from mizu_development.finish import progress_record


class ReadyWorkTests(Fixture):
    def item(self, key, status="open", wait=None):
        item = self.project.work_items.create(
            idempotency_key=key, title=f"Ready candidate {key}", actor="worker")["record"]["work_item"]
        if status != "open":
            self.project.work_items.transition(item["id"], expected_rev=1, actor="worker",
                                               status=status, wait=wait)
        return item

    def parked(self, outcome="continue"):
        current = self.project.snapshots.get()
        progress = progress_record(current, "worker", self.config.limits.progress_signals, {}, outcome,
                                   ready_work=None, ready_work_signature=None,
                                   ready_inventory={"status": "unknown"})
        snapshot = self.project.snapshots.create(
            self.project.snapshots.capture_files(self.project.workspace),
            goal=self.project.goal, state="Parked", run=None, outcome=outcome,
            summary="Parked test", wake_at=4102444800 if outcome == "wait" else None,
            wake_generation=self.project.control().get("wake_generation", ""),
            progress=progress, parent=current["id"])
        self.project.snapshots.publish(snapshot)
        return snapshot

    def test_ready_measures_once_and_plain_open_measures_never(self):
        store = self.project.work_items
        self.item('older-open')
        item = self.item('code', 'blocked', {'kind': 'code_change'})
        with patch.object(waits, 'liveness', wraps=waits.liveness) as observe:
            ready = open_pages.page_ready(store, role_name='worker')
            observe.assert_called_once()
            observe.reset_mock()
            diagnostic = store.blocked_liveness_readonly()
            observe.assert_called_once()
            self.assertEqual(diagnostic['counts']['pending'], 1)
            observe.reset_mock()
            plain = store.page_open()
            observe.assert_not_called()
        for page in (plain, ready):
            self.assertEqual([row['status'] for row in page['items']], ['blocked', 'open'])
            self.assertEqual(page['items'][0]['id'], item['id'])
        self.assertNotIn('wait_liveness', plain['items'][0])
        self.item('second', 'blocked', {'kind': 'code_change'})
        diagnostic = store.blocked_liveness_readonly(limit=1)
        self.assertTrue(diagnostic['truncated'])
        self.assertNotIn('next_cursor', diagnostic)
        self.assertEqual(open_pages.page_ready(store, limit=1, role_name='worker')['next_cursor'],
                         store.page_open(limit=1)['next_cursor'])

    def test_open_and_doing_ready_work_does_not_wake_done_wait_or_no_progress(self):
        for outcome in ("done", "wait", "continue", "bounded"):
            snapshot = self.parked(outcome)
            self.assertFalse(should_run(self.project, snapshot, role_name="worker"))
            item = self.item(outcome)
            for status, rev in (("open", 1), ("doing", 2)):
                if status == "doing":
                    self.project.work_items.transition(item["id"], expected_rev=1,
                                                       status=status, actor="worker")
                self.assertFalse(should_run(self.project, snapshot, role_name="worker"))
            self.project.work_items.transition(
                item["id"], expected_rev=rev, status="blocked", actor="worker",
                wait=external_wait(self.project))

    def test_drain_bounded_finish_preserves_ready_work_for_next_independent_wake(self):
        item = self.item("drain-bound")
        def bounded_finish(ctx, *_):
            self.project.set_control(draining=True)
            ctx.bound_hit = "drain"
            ctx.wrap_up_attempted = True
            ctx.handle("finish", {"outcome": "blocked", "summary": "Tools were restricted",
                                   "state": "Now: yielding at the drain bound with ready work untouched."})
        result = Engine(self.config, driver=ScriptDriver(bounded_finish)).run(self.project, "worker")
        snapshot = self.project.snapshots.get()
        self.assertEqual(result["finish"]["outcome"], "bounded")
        self.assertEqual(result["finish"]["bound"], "drain")
        self.assertEqual(snapshot["outcome"], "bounded")
        self.assertEqual(self.project.work_items.get(item["id"])["status"], "open")
        due_time = time.time() + role_no_progress_backoff_seconds(
            self.config, self.config.roles["worker"]) + 1
        self.assertFalse(should_run(self.project, snapshot, current_time=due_time,
                                   role_name="worker"))
        generation_before_clear = self.project.control()["wake_generation"]
        self.project.set_control(draining=False)
        generation_after_clear = self.project.control()["wake_generation"]
        self.assertNotEqual(generation_after_clear, generation_before_clear)
        # Clearing drain is the independent edge that admits the preserved item;
        # unchanged readiness or another non-edge update cannot replay it.
        self.assertTrue(should_run(self.project, snapshot, current_time=due_time,
                                   role_name="worker"))
        self.project.set_control(draining=False)
        self.assertEqual(self.project.control()["wake_generation"], generation_after_clear)
        consumed = {**snapshot, "wake_generation": generation_after_clear}
        self.assertFalse(should_run(self.project, consumed, current_time=due_time,
                                    role_name="worker"))
        self.assertEqual(open_pages.page_ready(self.project.work_items, limit=1)["items"][0]["id"], item["id"])

    def test_blocked_rows_cannot_hide_ready_work_and_new_work_is_not_a_writer_wake(self):
        for key in range(3):
            self.item(str(key), "blocked", wait=external_wait(self.project))
        snapshot = self.parked("done")
        self.assertFalse(should_run(self.project, snapshot, role_name="worker"))
        self.assertEqual(open_pages.page_ready(self.project.work_items, limit=1)["total"], 0)
        ready = self.item("last")
        general = self.project.work_items.page_open(limit=2)
        self.assertTrue(general["truncated"])
        self.assertNotIn(ready["id"], [row["id"] for row in general["items"]])
        page = open_pages.page_ready(self.project.work_items, limit=1)
        self.assertEqual([row["id"] for row in page["items"]], [ready["id"]])
        self.assertFalse(should_run(self.project, snapshot, role_name="worker"))
        self.project.work_items.transition(ready["id"], expected_rev=1, actor="worker",
            status="blocked", wait=external_wait(self.project))
        self.assertFalse(should_run(self.project, snapshot, role_name="worker"))

    def test_store_ready_page_bounds_and_coverage(self):
        ids = [self.item(str(index))["id"] for index in range(3)]
        page = open_pages.page_ready(self.project.work_items, limit=2)
        total = sum(int(digest(b"ready-item-v1\0" + key.encode()), 16) for key in ids)
        self.assertEqual(page["signature"], digest(canonical(
            ["ready-set-v1", 3, f"{total % (1 << 256):064x}"])))
        self.assertEqual(len(page["items"]), 2)
        self.assertEqual((page["total"], page["overflow_count"], page["truncated"]), (3, 1, True))
        self.assertTrue(page["coverage_complete"])
        for limit in (0, 101, True):
            with self.assertRaises(Denied):
                open_pages.page_ready(self.project.work_items, limit=limit)

    def test_ready_read_fails_closed_and_explicit_wakes_keep_short_circuit(self):
        snapshot = self.parked("done")
        with patch.object(open_pages, "page_ready", side_effect=Denied("unsafe")):
            self.assertFalse(should_run(self.project, snapshot, role_name="worker"))
            with self.assertRaises(Denied):
                prompt_for(self.context())
            with self.assertRaises(Denied):
                prompt_delta_for(self.context())
        with patch.object(open_pages, "page_ready", side_effect=AssertionError("not needed")):
            self.assertTrue(should_run(self.project, {**snapshot, "goal_digest": "changed"}, role_name="worker"))
            self.project.set_control(wake_generation="explicit")
            self.assertTrue(should_run(self.project, snapshot, role_name="worker"))
            self.project.set_control(armed=False)
            self.assertFalse(should_run(self.project, snapshot, role_name="worker"))

    def test_writer_ready_work_does_not_bypass_unchanged_or_event_gates(self):
        self.config.roles["worker"] = dataclasses.replace(self.config.roles["worker"], on_change=True)
        engine = Engine(self.config, driver=ScriptDriver())
        engine.run(self.project, "worker")  # Mark code observed, then keep it unchanged.
        for outcome in ("done", "wait", "continue"):
            for event_trigger in (False, True):
                self.parked(outcome)
                self.item(f"dispatch-{outcome}-{event_trigger}")
                result = engine.run(self.project, "worker", event_trigger=event_trigger)
                self.assertEqual(result["skipped"], "no-event" if event_trigger else "unchanged")

    def test_read_only_admission_is_unchanged(self):
        self.item("writer-work")
        engine = Engine(self.config, driver=ScriptDriver())
        self.assertEqual(engine.run(self.project, "reviewer")["status"], "completed")
        self.assertEqual(engine.run(self.project, "reviewer")["skipped"], "unchanged")
        self.assertEqual(engine.run(self.project, "reviewer", event_trigger=True)["skipped"], "no-event")
        snapshot = self.parked("done")
        with patch.object(open_pages, "page_ready", side_effect=AssertionError("read role")):
            self.assertFalse(should_run(self.project, snapshot, role_name="reviewer"))

    def test_role_filter_precedes_ready_page_selection_and_counting(self):
        # An earlier other-holder row must not hide this role's later work.
        other = self.item("other", "doing")
        own = self.item("own")
        self.project.work_items.transition(own["id"], expected_rev=1,
                                           status="doing", actor="reviewer")
        page = open_pages.page_ready(self.project.work_items, limit=1, role_name="reviewer")
        self.assertEqual([row["id"] for row in page["items"]], [own["id"]])
        self.assertEqual((page["total"], page["overflow_count"]), (1, 0))
        self.project.work_items.transition(own["id"], expected_rev=2, status="blocked", actor="reviewer")
        opened = self.item("unheld")
        page = open_pages.page_ready(self.project.work_items, limit=1, role_name="reviewer")
        self.assertEqual(page["total"], 2)
        self.assertEqual(page["overflow_count"], 1)
        self.assertNotEqual(page["items"][0]["id"], other["id"])
        self.assertEqual(open_pages.page_ready(self.project.work_items, )["total"], 3)
        self.assertEqual(self.project.work_items.get(own["id"])["rev"], 3)
        with self.assertRaises(Denied):
            open_pages.page_ready(self.project.work_items, role_name="../invalid")

    def test_transition_capable_read_role_admits_without_source_authority(self):
        role = self.config.roles["reviewer"]
        self.config.roles["reviewer"] = dataclasses.replace(role, capabilities=(
            *role.capabilities, "work_items_transition"))
        engine = Engine(self.config, driver=ScriptDriver())
        engine.run(self.project, "reviewer")  # consume initial wake/code
        other = self.item("other-role", "doing")
        self.assertEqual(engine.run(self.project, "reviewer")["skipped"], "unchanged")
        opened = self.item("open-to-claim")
        before = self.project.snapshots.get()["id"]
        self.assertEqual(engine.run(self.project, "reviewer")["status"], "completed")
        self.assertEqual(self.project.snapshots.get()["id"], before)
        self.project.work_items.transition(opened["id"], expected_rev=1,
                                           status="doing", actor="reviewer")
        # Claiming the same ID changes no membership and creates no ready event.
        self.assertEqual(engine.run(self.project, "reviewer", event_trigger=True)["skipped"], "no-event")
        self.assertFalse(should_run(self.project, self.project.snapshots.get(), role_name="reviewer"))
        ctx = self.context("reviewer")
        self.assertEqual(ctx.role.workspace, "read")
        self.assertNotEqual(ctx.workspace, self.project.workspace)
        self.assertEqual(ctx.role.capabilities, (*role.capabilities, "work_items_transition"))
        self.assertEqual(self.project.work_items.get(other["id"])["holder"], "worker")

    def test_prompt_ready_page_is_independent_bounded_and_shared(self):
        for index in range(3):
            self.item(f"blocked-{index}", "blocked", wait=external_wait(self.project))
        with patch("mizu_development.creation.now", return_value="2026-01-01T01:00:00+01:00"):
            ready = [self.item(f"ready-{index}") for index in range(3)]
        ctx = self.context()
        ctx.config = dataclasses.replace(self.config, limits=dataclasses.replace(
            self.config.limits, work_items_prompt=2))
        stamp = dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc).timestamp()
        with patch("mizu_development.open_pages.time.time", return_value=stamp + 42.9):
            full = json.loads(prompt_for(ctx))
            delta = json.loads(prompt_delta_for(ctx))
        self.assertTrue(full["open_work_items"]["truncated"])
        self.assertTrue(all(row["status"] == "blocked" for row in full["open_work_items"]["items"]))
        page = full["ready_work"]
        self.assertEqual(page, delta["ready_work"])
        self.assertEqual((page["total"], page["overflow_count"], page["truncated"]), (3, 1, True))
        self.assertEqual(len(page["items"]), 2)
        self.assertTrue({row["id"] for row in page["items"]} <= {row["id"] for row in ready})
        for row in page["items"]:
            self.assertEqual(row["status"], "open")
            self.assertIn("Ready candidate", row["title"])
            self.assertEqual(row["age_seconds"], 42)

    def test_empty_ready_projection_is_present_when_the_section_is_included_without_capabilities(self):
        ctx = self.context("consult")
        ctx.role = dataclasses.replace(ctx.role, capabilities=(), context_include=("ready_work",))
        for prompt in (prompt_for(ctx), prompt_delta_for(ctx)):
            self.assertEqual(json.loads(prompt)["ready_work"], {
                "items": [], "total": 0, "overflow_count": 0, "truncated": False,
                "coverage_complete": True,
                "unknown_blocked": 0,
                "held_pending_waits": 0})

    def test_prompt_age_is_safe_for_future_missing_invalid_and_extreme_times(self):
        cases = [("2026-01-01T00:00:00+00:00", 0, 0),
                 (None, 0, None), ("bad", 0, None), ("2026-01-01T00:00:00", 0, None),
                 ("0001-01-01T00:00:00+00:00", 0, MAX_READY_WORK_AGE_SECONDS),
                 ("1970-01-01T00:00:00+00:00", float("nan"), None),
                 ("1970-01-01T00:00:00+00:00", float("inf"), None)]
        for updated_at, clock, expected in cases:
            with self.subTest(updated_at=updated_at, clock=clock):
                self.assertEqual(_ready_work_age(updated_at, clock), expected)

    def test_writer_daemon_sleeps_on_wait_deadline_with_only_ready_work(self):
        self.item("always-ready")
        self.parked("wait")
        event = Event()
        ticks = [1000.0]
        starts = []
        waits = []
        def wait(seconds):
            waits.append(seconds)
            ticks[0] += seconds
            if len(waits) >= 1:
                event.set()
        event.wait = wait
        def run(*args, **kwargs):
            starts.append(ticks[0])
            return {"status": "completed"}
        config = dataclasses.replace(self.config, limits=dataclasses.replace(
            self.config.limits, idle_seconds=10, cooldown_seconds=100))
        with patch("mizu.daemon_runtime.daemon_wake.wait", side_effect=deadline_wait), \
             patch("mizu.runtime.threading.Event", return_value=event), \
             patch("mizu.daemon_runtime.load", return_value=config), \
             patch("mizu.daemon_runtime.vcs_poll_enabled", return_value=False), \
             patch("mizu.probes.service_due", return_value=None), \
             patch("mizu.runtime.time.monotonic", side_effect=lambda: ticks[0]), \
             patch("mizu.probes.next_deadline", return_value=None), patch("builtins.print"), \
             patch.object(Engine, "run", side_effect=run):
            daemon(config, "sample", "worker")
        self.assertEqual(starts, [])
        self.assertEqual(len(waits), 1)
        self.assertGreater(waits[0], 100)
    def test_wait_records_ready_work_by_default(self):
        self.item("default-ready")
        ctx = self.context()
        self.assertEqual(
            ctx._op_finish({"outcome": "wait", "summary": "Ready work remains",
                            "wait_seconds": 3600, "state": "Waiting for the next wake"}), {"sealed": True})
        self.assertIs(ctx.finish_ready_work, True)

    def ci_receipt(self):
        raw = self.file.read_text().replace("poll_enabled = false", "poll_enabled = true", 1)
        raw = raw.replace("command = []", 'command = ["adapter"]', 1)
        self.file.write_text(raw)
        self.config = load(self.file)
        self.project.config = self.config
        self.project.work_items.vcs = self.config.vcs
        publication = Publication(self.project.root, "a" * 40, "c" * 64, "published", "push",
                                  projection=public_source_identity({}))
        intent, _ = publication.prepare("approval", "run")
        publication.mark_dispatch()
        return publication.complete(intent, "b" * 40)

    def test_wait_records_ready_work_with_ci_held_item(self):
        receipt = self.ci_receipt()
        self.item("ci-held", "blocked", {"kind": "ci",
                                         "publication_id": receipt["publication_id"],
                                         "checks": ["unit"]})
        open_item = self.item("open-at-finish")
        page = open_pages.page_ready(self.project.work_items, role_name="worker")
        self.assertEqual([row["id"] for row in page["items"]], [open_item["id"]])
        ctx = self.context()
        self.assertEqual(
            ctx._op_finish({"outcome": "wait", "summary": "CI is still running",
                            "wait_seconds": 3600, "state": "Waiting on CI and one open item"}), {"sealed": True})
        self.assertIs(ctx.finish_ready_work, True)
        self.assertEqual(ctx.finish_ready_inventory["total"], 1)
        self.assertEqual(ctx.finish_ready_inventory["status"], "observed")
        self.project.work_items.transition(
            open_item["id"], expected_rev=1, status="blocked", actor="worker",
            wait=external_wait(self.project))
        ctx = self.context()
        self.assertEqual(
            ctx._op_finish({"outcome": "wait", "summary": "CI is still running",
                            "wait_seconds": 3600, "state": "Waiting on CI"}), {"sealed": True})
        self.assertEqual(ctx.finished["outcome"], "wait")

    def test_ci_wait_removes_doing_item_from_ready_page(self):
        """A CI wait changes recorded readiness; neither state refuses a finish."""
        receipt = self.ci_receipt()
        # A doing item with no wait is ready: the finish records that fact.
        item = self.item("doing-no-wait")
        self.project.work_items.transition(item["id"], expected_rev=1,
                                           status="doing", actor="worker")
        page = open_pages.page_ready(self.project.work_items, role_name="worker")
        self.assertEqual([row["id"] for row in page["items"]], [item["id"]])
        ctx = self.context()
        self.assertEqual(
            ctx._op_finish({"outcome": "wait", "summary": "CI is still running",
                            "wait_seconds": 3600, "state": "Waiting on CI and one doing item"}), {"sealed": True})
        self.assertIs(ctx.finish_ready_work, True)
        self.assertEqual(ctx.finish_ready_inventory["total"], 1)
        # Registering that ci wait takes the item off the ready page; the
        # finish records the new empty inventory rather than judging it.
        self.project.work_items.transition(
            item["id"], expected_rev=2, status="blocked", actor="worker",
            wait={"kind": "ci", "publication_id": receipt["publication_id"],
                  "checks": ["unit"]})
        page = open_pages.page_ready(self.project.work_items, role_name="worker")
        self.assertNotIn(item["id"], [row["id"] for row in page["items"]])
        ctx = self.context()
        self.assertEqual(
            ctx._op_finish({"outcome": "wait", "summary": "CI is still running",
                            "wait_seconds": 3600, "state": "Waiting on CI"}), {"sealed": True})
        self.assertEqual(ctx.finished["outcome"], "wait")
        self.assertFalse(ctx.finish_ready_work)

class SatisfiedWorkWaitTests(Fixture):
    item = ReadyWorkTests.item
    parked = ReadyWorkTests.parked

    def test_pending_block_stays_out_of_ready_page(self):
        self.item('future', 'blocked', external_wait(self.project))
        self.assertEqual(open_pages.page_ready(self.project.work_items, )['total'], 0)

    def test_holder_only_code_wait_is_ready_until_published_change_makes_it_due(self):
        self.parked('done')
        item = self.item('code', 'blocked', {'kind': 'code_change'})
        # A holder-only code wait has no external wake: it stays an exact
        # blocked row in the ready set from the start, while the ledger stays blocked.
        page = open_pages.page_ready(self.project.work_items, )
        self.assertEqual(page['total'], 1)
        self.assertEqual(page['items'][0]['status'], 'blocked')
        self.assertEqual(page['items'][0]['wait_liveness']['state'], 'pending')
        self.assertEqual(page['items'][0]['wait_liveness']['self_resolvable'], 'sole_writer_code_change')
        self.assertIn('blocked_since', page['items'][0])
        self.assertEqual(self.project.work_items.get(item['id'])['status'], 'blocked')
        (self.project.workspace / 'changed.txt').write_text('changed\n')
        self.parked('done')
        # A published code change satisfies the registered wait: the item is
        # now genuinely due-blocked work awaiting its holder's transition.
        page = open_pages.page_ready(self.project.work_items, )
        self.assertEqual(page['total'], 1)
        self.assertEqual(page['items'][0]['status'], 'blocked')
        self.assertEqual(page['items'][0]['wait_liveness']['state'], 'due')
        self.assertIsNone(page['items'][0]['wait_liveness']['self_resolvable'])


class ReadyProjectionTests(Fixture):
    item = ReadyWorkTests.item

    def exact(self, **kwargs):
        # The unsupported-identity path retains the original live replay.
        with patch.object(work_items_module, "IS_WINDOWS", True):
            return open_pages.page_ready(self.project.work_items, **kwargs)

    @unittest.skipIf(os.name == "nt", "POSIX metadata cache")
    def test_next_call_sees_other_store_appends_new_items_and_corruption(self):
        store = self.project.work_items
        item = self.item("existing")
        other = work_items_module.WorkItems(store.root, store.snapshots, store._ledger, queues=store.queues)
        before = open_pages.page_ready(store)
        other.transition(item["id"], expected_rev=1, actor="worker", status="blocked",
                         wait=external_wait(self.project))
        self.assertEqual(open_pages.page_ready(store)["total"], 0)
        other.transition(item["id"], expected_rev=2, actor="worker", status="open")
        self.assertEqual(open_pages.page_ready(store)["signature"], before["signature"])
        added = other.create(idempotency_key="other-store", title="New", actor="worker")["record"]["work_item"]
        page = open_pages.page_ready(store)
        self.assertEqual(page["total"], 2)
        self.assertIn(added["id"], [row["id"] for row in page["items"]])
        # A terminal row is still scanned, and its old revisions still matter.
        other.transition(item["id"], expected_rev=3, actor="worker", status="dropped", reason="Settled")
        terminal = open_pages.page_ready(store, limit=1)
        self.assertEqual(terminal["total"], 1)
        self.assertEqual([row["id"] for row in terminal["items"]], [added["id"]])
        self.assertNotEqual(terminal["signature"], page["signature"])
        record = history_record(self.project, item["id"], 2)
        corrupt_history_record(self.project, item["id"], 2, record={**record, "rev": 9})
        with self.assertRaises(Denied):
            open_pages.page_ready(store, limit=1)

class ReadySetChangeTests(Fixture):
    item = ReadyWorkTests.item
    parked = ReadyWorkTests.parked

    def engine(self, callback=None):
        self.config.roles['worker'] = dataclasses.replace(self.config.roles['worker'], on_change=True)
        if callback is None:
            def callback(ctx, *_):
                ctx.handle("finish", {"outcome": "wait", "summary": "Idle parked wait",
                                      "state": "Now: waiting.\nNext: Await work",
                                      "wait_seconds": 3600})
        return Engine(self.config, driver=ScriptDriver(callback))

    def signature(self, role='worker', limit=1):
        return open_pages.page_ready(self.project.work_items, limit=limit, role_name=role)['signature']

    def delivered_ready_base(self):
        current = self.project.snapshots.get()
        progress = progress_record(current, "worker", self.config.limits.progress_signals, {}, "wait",
                                   ready_work=True, ready_work_signature=self.signature(),
                                   ready_inventory={"status": "unknown"})
        base = self.project.snapshots.create(
            self.project.snapshots.capture_files(self.project.workspace),
            goal=self.project.goal, state="Now: Ready work delivered\nNext: Reassess the task",
            run=None, outcome="wait", summary="Ready work already delivered",
            wake_at=4102444800,
            wake_generation=self.project.control().get("wake_generation", ""),
            progress=progress, parent=current["id"])
        self.project.snapshots.publish(base)
        return self.project.snapshots.get()

    def test_historical_ready_wait_has_no_timer_but_explicit_expiry_and_operator_wake_remain(self):
        self.item('persistent')
        engine = self.engine()
        snapshot = self.delivered_ready_base()
        write_json(self.project.root / 'observed' / 'worker.json',
                   {'code_digest': snapshot['code_digest']})
        stamp = dt.datetime.fromisoformat(snapshot['progress']['recorded_at']).timestamp()
        due = stamp + 1
        self.assertFalse(should_run(self.project, snapshot, current_time=due, role_name='worker'))
        with patch('mizu.runtime.time.time', return_value=due):
            self.assertEqual(engine.run(self.project, 'worker')['skipped'], 'unchanged')
            self.assertEqual(engine.run(self.project, 'worker', event_trigger=True)['skipped'], 'no-event')
        self.assertTrue(should_run(self.project, {**snapshot, 'wake_at': 1},
                                   current_time=2, role_name='worker'))
        self.project.set_control(wake_generation='independent-event')
        self.assertTrue(should_run(self.project, snapshot, role_name='worker'))

    def test_add_remove_and_equal_total_replacement_beyond_prompt_limit(self):
        self.config = dataclasses.replace(self.config, limits=dataclasses.replace(
            self.config.limits, work_items_prompt=1))
        self.project.config = self.config
        items = [self.item(f'offscreen-{i}') for i in range(3)]
        engine = self.engine()
        snapshot = self.delivered_ready_base()
        write_json(self.project.root / 'observed' / 'worker.json',
                   {'code_digest': snapshot['code_digest']})
        original = open_pages.page_ready(self.project.work_items, limit=1, role_name='worker')
        old_signature = self.signature()
        self.project.work_items.transition(items[-1]['id'], expected_rev=1, actor='worker',
                                           status='dropped', reason='Replaced candidate')
        self.item('replacement')
        page = open_pages.page_ready(self.project.work_items, limit=1, role_name='worker')
        self.assertEqual(page['total'], original['total'])
        self.assertEqual(page['items'][0]['id'], original['items'][0]['id'])
        self.assertNotEqual(self.signature(), old_signature)
        self.assertFalse(should_run(self.project, self.project.snapshots.get(), role_name='worker'))
        self.assertEqual(engine._dispatch_state(
            self.project, 'worker', self.config.roles['worker'], event_trigger=True)
            ['skip']['skipped'], 'no-event')
        self.delivered_ready_base()
        extra = self.item('addition')
        self.assertFalse(should_run(self.project, self.project.snapshots.get(), role_name='worker'))
        self.delivered_ready_base()
        self.project.work_items.transition(extra['id'], expected_rev=1, actor='worker',
                                           status='dropped', reason='Removed candidate')
        self.assertFalse(should_run(self.project, self.project.snapshots.get(), role_name='worker'))
        self.assertEqual(engine._dispatch_state(
            self.project, 'worker', self.config.roles['worker'], event_trigger=True)
            ['skip']['skipped'], 'no-event')
        self.delivered_ready_base()
        self.assertFalse(should_run(self.project, self.project.snapshots.get(), role_name='worker'))
    def test_removal_to_empty_is_not_a_writer_wake(self):
        item = self.item('last')
        engine = self.engine()
        snapshot = self.delivered_ready_base()
        before = self.signature()
        self.project.work_items.transition(item['id'], expected_rev=1, actor='worker',
                                           status='blocked', reason='Needs reassessment',
                                           wait=external_wait(self.project))
        self.assertNotEqual(self.signature(), before)
        self.assertFalse(should_run(self.project, snapshot, role_name='worker'))
        self.assertEqual(engine._dispatch_state(
            self.project, 'worker', self.config.roles['worker'], event_trigger=True)
            ['skip']['skipped'], 'no-event')
    def test_new_ready_item_during_unit_is_not_consumed_at_finish(self):
        self.item('offered')
        before = self.signature()
        def arrive_and_handoff(ctx, *_):
            self.item('arrived-during-run')
            (ctx.workspace / 'progress.py').write_text('VALUE = 1\n')
            ctx.handle('finish', {'outcome': 'continue', 'summary': 'New work arrived',
                                  "next_step": 'Handle newly arrived work',
                                  'state': 'Now: changed code.\nNext: Handle newly arrived work'})
        engine = self.engine(arrive_and_handoff)
        engine.run(self.project, 'worker')
        snapshot = self.project.snapshots.get()
        self.assertEqual(snapshot['progress']['ready_work_signature'], before)
        self.assertNotEqual(before, self.signature())
        self.assertTrue(snapshot['progress']['ready_work'])
        # The declared handoff, not ready-set membership, is the timed admission.
        self.assertTrue(should_run(self.project, snapshot, role_name='worker'))
        self.assertEqual(engine._dispatch_state(
            self.project, 'worker', self.config.roles['worker'], event_trigger=True)
            ['skip']['skipped'], 'no-event')
        self.delivered_ready_base()
        self.assertFalse(should_run(self.project, self.project.snapshots.get(), role_name='worker'))

    def test_blocked_wait_satisfaction_admits_once_via_holder_queue(self):
        blocked = self.item('waiting', 'blocked', external_wait(self.project))
        engine = self.engine()
        self.assertEqual(engine.run(self.project, 'worker')['status'], 'completed')
        snapshot = self.project.snapshots.get()
        self.assertFalse(should_run(self.project, snapshot, role_name='worker'))
        waiter = self.project.work_items.get(blocked['id'])
        target_id = waiter['wait']['subject']['id']
        target = self.project.work_items.get(target_id)
        self.project.work_items.transition(target_id, expected_rev=target['rev'], actor='maintainer',
                                           status='dropped', reason='Resolved the waited-on object')
        self.assertTrue(should_run(self.project, snapshot, role_name='worker'))

        def acknowledge(context, prompt, _):
            [message] = next(q['messages'] for q in json.loads(prompt)['queues']
                             if q['queue'] == 'worker_resolutions')
            self.assertEqual(message['body']['item'], blocked['id'])
            context.handle('finish', {'outcome': 'wait', 'summary': 'Observed resolution',
                                      'state': 'Wait resolved', 'wait_seconds': 3600,
                                      'ack_events': [message['ack_token']]})

        engine.driver = ScriptDriver(acknowledge)
        delivered = engine.run(self.project, 'worker', event_trigger=True)
        self.assertEqual(delivered['status'], 'completed')
        resolved = self.project.work_items.get(blocked['id'])
        self.assertEqual(resolved['status'], 'open')
        self.assertIn('wait_resolution', resolved)
        self.assertFalse(should_run(self.project, self.project.snapshots.get(), role_name='worker'))
    def test_full_and_delta_inputs_capture_same_role_scoped_signature(self):
        self.item('other-held', 'doing')
        own = self.item('claimable')
        ctx = self.context('reviewer')
        for build in (lambda: prompt_for(ctx), lambda: prompt_delta_for(ctx)):
            page = json.loads(build())['ready_work']
            self.assertEqual([r['id'] for r in page['items']], [own['id']])
            self.assertEqual(ctx.ready_work_signature, self.signature('reviewer'))
            self.assertNotEqual(ctx.ready_work_signature, self.signature('worker'))

    def test_unnamed_diagnostic_does_not_invent_a_change_for_empty_or_equal_sets(self):
        engine = self.engine()
        engine.run(self.project, 'worker')
        self.assertFalse(should_run(self.project, self.project.snapshots.get()))
        self.item('same-aggregate-and-worker-set')
        self.delivered_ready_base()
        self.assertFalse(should_run(self.project, self.project.snapshots.get()))

    def test_current_observation_empty_and_nonempty(self):
        from mizu_development.progress import ObsoleteProgressRecord, validate_progress
        role = self.config.roles['worker']
        base = self.parked('wait')
        current = base['progress']
        self.assertEqual(current['schema'], 8)
        for progress in (None, current):
            record = {**base, 'progress': progress}
            self.assertFalse(open_pages._ready_work_observation(self.project, record, role)[0])
        # Retired schemas fail closed and never admit.
        retired = dict(current, schema=1)
        with self.assertRaises(ObsoleteProgressRecord):
            validate_progress(retired)
        self.assertFalse(open_pages._ready_work_observation(self.project, {**base, 'progress': retired}, role)[0])
        self.item('new-to-current')
        for progress in (None, current):
            self.assertTrue(open_pages._ready_work_observation(self.project, {**base, 'progress': progress}, role)[0])
        self.assertFalse(open_pages._ready_work_observation(self.project, {**base, 'progress': retired}, role)[0])
        self.engine()
        snapshot = self.delivered_ready_base()
        self.assertEqual(snapshot['progress']['schema'], 8)
        self.assertFalse(open_pages._ready_work_observation(self.project, snapshot, role)[0])
        # Invalid evidence closes, never reinterpreted as permissive legacy.
        for bad in ({}, {**snapshot['progress'], 'ready_work_signature': 'bad'}):
            self.assertFalse(open_pages._ready_work_observation(self.project, {'progress': bad}, role)[0])

    def test_signature_schema_validation_and_projection(self):
        from mizu_development.progress import ObsoleteProgressRecord, progress_projection, validate_progress
        self.engine().run(self.project, 'worker')
        progress = self.project.snapshots.get()['progress']
        self.assertEqual(progress_projection(progress)['ready_work_signature'], self.signature())
        self.assertNotIn('wait_resolution_tokens', progress_projection(progress))
        with self.assertRaises(ObsoleteProgressRecord):
            validate_progress({**progress, 'wait_resolution_tokens': []})  # retired field
        with self.assertRaises(ObsoleteProgressRecord):
            progress_projection({**progress, 'wait_resolution_tokens': []})
        for bad in ('', 'a' * 65, 'A' * 64, 1, [], {}):
            with self.subTest(bad=bad), self.assertRaises(Denied):
                validate_progress({**progress, 'ready_work_signature': bad})
        validate_progress({**progress, 'ready_work_signature': None})
        with self.assertRaises(ObsoleteProgressRecord):
            validate_progress({k: v for k, v in progress.items() if k != 'ready_work_signature'})  # retired schema-2 shape

    def test_current_no_progress_continuations_never_self_admit_for_ready_work(self):
        self.item('persistent-ready-work')
        self.engine()
        snapshot = self.delivered_ready_base()
        stamp = dt.datetime.fromisoformat(snapshot['progress']['recorded_at']).timestamp()
        for outcome in ('continue', 'bounded'):
            for allowance in (0, 1):
                for signals in (self.config.limits.progress_signals, ()):
                    config = dataclasses.replace(self.config, limits=dataclasses.replace(
                        self.config.limits, no_progress_continuations=allowance,
                        progress_signals=signals))
                    for elapsed in (1, 601):
                        with self.subTest(outcome=outcome, allowance=allowance,
                                          signals=signals, elapsed=elapsed):
                            self.assertFalse(should_run(
                                self.project, {**snapshot, 'outcome': outcome},
                                role_name='worker', config=config, current_time=stamp + elapsed))

    def test_backoff_does_not_dispatch_work_held_by_another_role(self):
        item = self.item('other-role-work')
        self.project.work_items.transition(item['id'], expected_rev=1,
                                           status='doing', actor='reviewer')
        self.delivered_ready_base()
        def finish(ctx, *_):
            ctx.handle('finish', {'outcome': 'wait', 'wait_seconds': 3600,
                                  'summary': 'No eligible work for this role',
                                  'state': 'Observed only\nNext: Reassess eligible work'})
        engine = self.engine(finish)
        engine.run(self.project, 'worker')
        snapshot = self.project.snapshots.get()
        stamp = dt.datetime.fromisoformat(snapshot['progress']['recorded_at']).timestamp()
        self.assertEqual(open_pages.page_ready(self.project.work_items, limit=1)['total'], 1)
        self.assertEqual(open_pages.page_ready(self.project.work_items, limit=1, role_name='worker')['total'], 0)
        with patch('mizu.runtime.time.time', return_value=stamp + 301):
            self.assertFalse(should_run(self.project, snapshot, role_name='worker'))
            calls = len(engine.driver.calls)
            self.assertEqual(engine.run(self.project, 'worker')['skipped'], 'unchanged')
            self.assertEqual(engine.run(self.project, 'worker', event_trigger=True)['skipped'], 'no-event')
            self.assertEqual(len(engine.driver.calls), calls)

    def test_progress_is_recorded_and_writer_handoff_is_independently_actionable(self):
        base = self.delivered_ready_base()
        self.project.set_control(wake_generation='admit-first-writer-run')

        def finish(ctx, *_):
            (ctx.workspace / 'progress.py').write_text('VALUE = 1\n')
            ctx.handle('finish', {'outcome': 'continue', 'summary': 'Made progress',
                                  "next_step": 'Inspect the test result', 'state': base['state'].replace(
                                      'Reassess the task', 'Run the focused test')})

        Engine(self.config, driver=ScriptDriver(finish)).run(self.project, 'worker')
        snapshot = self.project.snapshots.get()
        self.assertTrue(snapshot['progress']['signals']['code'])
        self.assertTrue(should_run(self.project, snapshot, role_name='worker'))

    def test_observer_records_offered_signature_not_work_arriving_during_run(self):
        original = self.config.roles['reviewer']
        role = dataclasses.replace(original, capabilities=('work_items_transition', 'finish'))
        self.config.roles['reviewer'] = role
        before = self.signature('reviewer')
        before_event = open_pages.ready_work_event_signature(
            self.project.work_items, work_items_module.HISTORY_QUEUE)
        engine = Engine(self.config, driver=ScriptDriver(lambda *_: self.item('observer-new')))
        engine.run(self.project, 'reviewer')
        cursor = read_json(self.project.root / 'observed' / 'reviewer.json')
        self.assertEqual(cursor['progress']['ready_work_signature'], before)
        self.assertEqual(cursor['progress']['ready_work_event_signature'], before_event)
        snapshot = self.project.snapshots.get()
        probe_project = Project(self.config, 'sample', read_only=True)
        from mizu_development.consumers import ReadySet
        _, consumer = next((name, value) for name, value in self.config.queue_consumers.items()
                                       if isinstance(value, ReadySet))
        with patch.object(open_pages, 'ready_admission', wraps=open_pages.ready_admission) as admission_probe:
            self.assertTrue(consumer.changed(self.project, self.config, 'reviewer',
                                             self.config.roles['reviewer'], cursor))
            admission_probe.assert_called_once()
            self.assertEqual(admission_probe.call_args.kwargs['max_dynamic'],
                             self.config.limits.work_items_prompt)
        self.assertTrue(should_run(probe_project, snapshot, role_name='reviewer'))
        masked = dataclasses.replace(role, event_wakes=())
        with patch.dict(self.config.roles, reviewer=masked):
            self.assertTrue(should_run(probe_project, snapshot, role_name='reviewer'))
            with patch.object(open_pages, 'ready_admission') as scan:
                self.assertEqual(engine._dispatch_state(probe_project, 'reviewer', masked, event_trigger=True)
                                 ['skip']['skipped'], 'no-event')
                scan.assert_not_called()
            self.assertNotIn('skip', engine._dispatch_state(probe_project, 'reviewer', masked, event_trigger=False))
        engine.driver = ScriptDriver()
        self.assertEqual(engine.run(self.project, 'reviewer', event_trigger=True)['status'], 'completed')
        restarted = Project(self.config, 'sample')
        current_cursor = read_json(self.project.root / 'observed' / 'reviewer.json')
        self.assertEqual(current_cursor['progress']['ready_work_event_signature'],
                         open_pages.ready_work_event_signature(
                             self.project.work_items, work_items_module.HISTORY_QUEUE))
        with patch.object(open_pages, 'ready_admission', wraps=open_pages.ready_admission) as admission_probe:
            self.assertFalse(consumer.changed(self.project, self.config, 'reviewer',
                                              self.config.roles['reviewer'], current_cursor))
            admission_probe.assert_called_once()
            self.assertEqual(admission_probe.call_args.kwargs['max_dynamic'],
                             self.config.limits.work_items_prompt)
        self.assertFalse(should_run(restarted, snapshot, role_name='reviewer'))
        self.assertEqual(engine.run(restarted, 'reviewer', event_trigger=True)['skipped'], 'no-event')

    def test_event_cursor_bounds_dynamic_probe_and_survives_restart(self):
        role = dataclasses.replace(self.config.roles['reviewer'],
                                   capabilities=('work_items_transition', 'finish'))
        self.config.roles['reviewer'] = role
        engine = Engine(self.config, driver=ScriptDriver())
        engine.run(self.project, 'reviewer')
        cursor = read_json(self.project.root / 'observed' / 'reviewer.json')
        for index in range(2):
            target = self.item(f'event-target-{index}')
            waiter = self.item(f'event-waiter-{index}')
            self.project.work_items.transition(
                waiter['id'], expected_rev=1, status='blocked', actor='reviewer',
                wait={'kind': 'object_resolved',
                      'subject': {'type': 'work_item', 'id': target['id']}})
        from mizu_development.consumers import ReadySet
        _, consumer = next((name, value) for name, value in self.config.queue_consumers.items()
                                       if isinstance(value, ReadySet))
        effective = dataclasses.replace(
            self.config,
            limits=dataclasses.replace(self.config.limits, work_items_prompt=1))
        with patch.object(self.project.work_items, '_decode',
                          side_effect=AssertionError('overflow must be detected before decoding rows')):
            self.assertTrue(consumer.changed(self.project, effective, 'reviewer',
                                             effective.roles['reviewer'], cursor))
        bounded_project = Project(effective, 'sample')
        self.assertEqual(Engine(effective, driver=ScriptDriver()).run(
            bounded_project, 'reviewer')['status'], 'completed')
        current = read_json(self.project.root / 'observed' / 'reviewer.json')
        restarted = Project(effective, 'sample')
        with patch.object(restarted.work_items, '_decode',
                          side_effect=AssertionError('unchanged overflow must not decode rows')):
            self.assertFalse(consumer.changed(restarted, effective, 'reviewer',
                                              effective.roles['reviewer'], current))

    def test_overflow_cursor_detects_published_snapshot_identity_change(self):
        role = dataclasses.replace(self.config.roles['reviewer'],
                                   capabilities=('work_items_transition', 'finish'))
        self.config.roles['reviewer'] = role
        self.project.settings['published_snapshot_identity_change'] = {
            'register': True, 'reopen': True, 'sole_writer_actionable': True}

        target = self.project.work_items.create(
            idempotency_key='snapshot-target', title='Pending external work',
            actor='maintainer')['record']['work_item']
        self.project.work_items.transition(target['id'], expected_rev=1,
                                           status='doing', actor='maintainer')
        identity = self.project.work_items.create(
            idempotency_key='snapshot-identity-wait', title='Observe a new snapshot',
            actor='reviewer')['record']['work_item']
        self.project.work_items.transition(
            identity['id'], expected_rev=1, status='blocked', actor='reviewer',
            wait={'kind': 'snapshot_identity'})
        for index in range(2):
            waiter = self.project.work_items.create(
                idempotency_key=f'snapshot-dynamic-{index}', title='Wait for external work',
                actor='reviewer')['record']['work_item']
            self.project.work_items.transition(
                waiter['id'], expected_rev=1, status='blocked', actor='reviewer',
                wait={'kind': 'object_resolved',
                      'subject': {'type': 'work_item', 'id': target['id']}})

        Engine(self.config, driver=ScriptDriver()).run(self.project, 'reviewer')
        cursor = read_json(self.project.root / 'observed' / 'reviewer.json')
        baseline = cursor['progress']['ready_work_event_signature']
        from mizu_development.consumers import ReadySet
        consumer = next(value for value in self.config.queue_consumers.values()
                        if isinstance(value, ReadySet))
        effective = dataclasses.replace(
            self.config,
            limits=dataclasses.replace(self.config.limits, work_items_prompt=1))
        self.assertIsNone(open_pages.ready_admission(
            self.project.work_items, role_name='reviewer', max_dynamic=1))
        with patch.object(self.project.snapshots, 'get',
                          side_effect=AssertionError('overflow must not read snapshot manifest')):
            self.assertFalse(consumer.changed(self.project, effective, 'reviewer',
                                              role, cursor))

        previous = self.project.snapshots.get()
        from mizu.kernel.queues import QueueStore
        from mizu.work_items import HISTORY_QUEUE
        head_before = QueueStore(self.project.root, self.project.work_items.queues)._head(HISTORY_QUEUE)
        replacement = self.project.snapshots.create(
            self.project.snapshots.capture_files(self.project.workspace),
            goal=self.project.goal, state='New published identity', run=None,
            outcome='continue', summary='Same code, new snapshot', parent=previous['id'])
        self.project.snapshots.publish(replacement)
        current = self.project.snapshots.get()
        self.assertEqual(current['code_digest'], previous['code_digest'])
        self.assertNotEqual(current['id'], previous['id'])
        self.assertEqual(QueueStore(self.project.root, self.project.work_items.queues)._head(HISTORY_QUEUE),
                         head_before)
        self.assertNotEqual(open_pages.ready_work_event_signature(
            self.project.work_items, HISTORY_QUEUE), baseline)
        self.assertIsNone(open_pages.ready_admission(
            self.project.work_items, role_name='reviewer', max_dynamic=1))
        page = open_pages.page_ready(self.project.work_items, role_name='reviewer')
        self.assertIn(identity['id'], [row['id'] for row in page['items']])
        with patch.object(self.project.snapshots, 'get',
                          side_effect=AssertionError('overflow must not read snapshot manifest')):
            self.assertTrue(consumer.changed(self.project, effective, 'reviewer', role, cursor))

    def test_observer_requires_matching_source_grants_and_assignment(self):
        name = 'reviewer'
        original = self.config.roles[name]
        role = dataclasses.replace(original, capabilities=(*original.capabilities, 'work_items_transition'))
        self.config.roles[name] = role
        Engine(self.config, driver=ScriptDriver()).run(self.project, name)
        self.item('undelivered')
        snapshot = self.project.snapshots.get()

        def refused(project, effective):
            self.assertFalse(should_run(project, snapshot, role_name=name, config=effective))
            state = Engine(effective)._dispatch_state(project, name, effective.roles[name], event_trigger=True)
            self.assertEqual(state['skip']['skipped'], 'no-event')

        self.assertTrue(should_run(self.project, snapshot, role_name=name))
        omitted = dataclasses.replace(self.config, queue_consumers={})
        refused(Project(omitted, 'sample'), omitted)
        different = dataclasses.replace(role, capabilities=('work_items_transition', 'finish'))
        for change in ({'queue_consumers': {}}, {'queues': {}},
                       {'roles': {**self.config.roles, name: different}}):
            refused(self.project, dataclasses.replace(self.config, **change))
        with patch.dict(self.config.roles, reviewer=original):
            refused(self.project, self.config)
        self.project.roles = ('worker',)
        self.assertEqual(self.project.consumer_wake(name, role, {}, self.config), "")
        (self.project.root / 'project.toml').write_text('invalid')
        with self.assertRaises(ConfigError):
            self.project.refresh_settings()
        self.assertEqual(self.project._consumer_wakes, {})

    def test_fingerprint_scan_memory_output_and_order_are_bounded(self):
        import tracemalloc
        store = self.project.work_items
        seed = self.item('template')

        store.page_open()  # Build the index, then replace its rows with synthetic ones.

        def scan(count, reverse=False, limit=1):
            indices = range(count - 1, -1, -1) if reverse else range(count)
            index_items(self.project.root, ({**seed, 'id': f'wi_{i:032x}'} for i in indices),
                        replace=True)
            tracemalloc.start()
            try:
                page = store._page_open_impl(cursor=None, limit=limit, readonly=True,
                                             selection=ReadySelection(store, role_name='worker'))
                peak = tracemalloc.get_traced_memory()[1]
            finally:
                tracemalloc.stop()
            return page, peak

        # The three scans below exercise both count paths and so warm up
        # one-time sqlite/interpreter allocations before any peak is measured.
        small, _ = scan(10)
        large, _ = scan(5000)
        reordered, _ = scan(5000, reverse=True, limit=2)
        self.assertEqual(large['signature'], reordered['signature'])
        self.assertNotEqual(small['signature'], large['signature'])
        self.assertEqual(len(large['signature']), 64)
        self.assertEqual(len(large['items']), 1)
        self.assertLess(len(json.dumps(large)), 8192)
        # tracemalloc peak is an upper water mark: garbage-collection timing and
        # allocator behaviour only push it up, and version/allocator differences
        # made a single cold 5000-row peak exceed the ceiling on Python 3.12.
        # Take the minimum of a few warm repetitions, which approximates the
        # scan's true working set. Retaining O(count) row IDs/hashes would keep
        # even the smallest large-scan peak megabytes above the small one, so
        # this still fails a real regression of the bounded-memory guarantee.
        small_peak = min(scan(10)[1] for _ in range(3))
        large_peak = min(scan(5000)[1] for _ in range(3))
        # One heap row plus fixed-size accumulator, not retained IDs/hashes.
        self.assertLess(large_peak - small_peak, 128 * 1024)
