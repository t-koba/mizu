"""Ready ledger work is a bounded wake/input source, not a terminal event."""
import dataclasses
import datetime as dt
import json
import os
import time
import unittest
from threading import Event
from unittest.mock import patch

from support import Fixture, deadline_wait, ScriptDriver, index_items
from mizu import work_items as work_items_module
from mizu.errors import Denied
from mizu.config import load, role_no_progress_backoff_seconds
from mizu.distribution import public_source_identity
from mizu.fs import now, read_json
from mizu.publication import Publication
from support import history_write_json as write_json
from mizu.runtime import (Engine, MAX_READY_WORK_AGE_SECONDS, _ready_work_age,
                          daemon, prompt_delta_for, prompt_for, should_run)
from mizu.snapshot import PROGRESS_SIGNALS


def _external_wait(project):
    """A blocked wait only another party can end (stays pending): another open item."""
    import uuid
    other = project.work_items.create(idempotency_key=uuid.uuid4().hex, title="External",
                                      actor="maintainer")["record"]["work_item"]
    project.work_items.transition(other["id"], expected_rev=1, status="blocked", actor="maintainer",
                                  wait={"kind": "deadline", "at": "2099-01-01T00:00:00+00:00"})
    return {"kind": "object_resolved", "subject": {"type": "work_item", "id": other["id"]}}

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
        progress = {"schema": 1, "signals": {name: False for name in PROGRESS_SIGNALS},
                    "selected": list(self.config.limits.progress_signals), "role": "worker",
                    "has_progress": False, "no_progress_count": 1,
                    "obligations_digest": "0" * 64, "recorded_at": now()}
        snapshot = self.project.snapshots.create(
            self.project.snapshots.capture_files(self.project.workspace),
            goal=self.project.goal, state="Parked", run=None, outcome=outcome,
            summary="Parked test", wake_at=4102444800 if outcome == "wait" else None,
            wake_generation=self.project.control().get("wake_generation", ""),
            progress=progress, parent=current["id"])
        self.project.snapshots.publish(snapshot)
        return snapshot

    def test_open_and_doing_wake_done_wait_and_no_progress(self):
        for outcome in ("done", "wait", "continue", "bounded"):
            snapshot = self.parked(outcome)
            self.assertFalse(should_run(self.project, snapshot, role_name="worker"))
            item = self.item(outcome)
            for status, rev in (("open", 1), ("doing", 2)):
                if status == "doing":
                    self.project.work_items.transition(item["id"], expected_rev=1,
                                                       status=status, actor="worker")
                self.assertTrue(should_run(self.project, snapshot, role_name="worker"))
                for control in ({"armed": False}, {"paused": True}, {"draining": True}):
                    self.project.set_control(**control)
                    self.assertFalse(should_run(self.project, snapshot, role_name="worker"))
                    self.project.set_control(armed=True, paused=False, draining=False)
            self.project.work_items.transition(item["id"], expected_rev=rev,
                                               status="dropped", actor="worker", reason="Test candidate settled")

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
        self.assertEqual(self.project.work_items.page_ready(limit=1)["items"][0]["id"], item["id"])

    def test_blocked_rows_cannot_hide_ready_work_or_wake_on_their_own(self):
        for key in range(3):
            self.item(str(key), "blocked", wait=_external_wait(self.project))
        snapshot = self.parked("done")
        self.assertFalse(should_run(self.project, snapshot, role_name="worker"))
        self.assertEqual(self.project.work_items.page_ready(limit=1)["total"], 0)
        ready = self.item("last")
        general = self.project.work_items.page_open(limit=2)
        self.assertTrue(general["truncated"])
        self.assertNotIn(ready["id"], [row["id"] for row in general["items"]])
        page = self.project.work_items.page_ready(limit=1)
        self.assertEqual([row["id"] for row in page["items"]], [ready["id"]])
        self.assertTrue(should_run(self.project, snapshot, role_name="worker"))
        self.project.work_items.transition(ready["id"], expected_rev=1, actor="worker",
            status="blocked", wait=_external_wait(self.project))
        self.assertFalse(should_run(self.project, snapshot, role_name="worker"))

    def test_store_ready_page_bounds_and_coverage(self):
        for index in range(3):
            self.item(str(index))
        page = self.project.work_items.page_ready(limit=2)
        self.assertEqual(len(page["items"]), 2)
        self.assertEqual((page["total"], page["overflow_count"], page["truncated"]), (3, 1, True))
        self.assertTrue(page["coverage_complete"])
        for limit in (0, 101, True):
            with self.assertRaises(Denied):
                self.project.work_items.page_ready(limit=limit)

    def test_ready_read_fails_closed_and_explicit_wakes_keep_short_circuit(self):
        snapshot = self.parked("done")
        with patch.object(self.project.work_items, "page_ready", side_effect=Denied("unsafe")):
            self.assertFalse(should_run(self.project, snapshot, role_name="worker"))
            with self.assertRaises(Denied):
                prompt_for(self.context())
            with self.assertRaises(Denied):
                prompt_delta_for(self.context())
        with patch.object(self.project.work_items, "page_ready", side_effect=AssertionError("not needed")):
            self.assertTrue(should_run(self.project, {**snapshot, "goal_digest": "changed"}, role_name="worker"))
            self.project.set_control(wake_generation="explicit")
            self.assertTrue(should_run(self.project, snapshot, role_name="worker"))
            self.project.set_control(armed=False)
            self.assertFalse(should_run(self.project, snapshot, role_name="worker"))

    def test_dispatch_unchanged_and_event_gates_do_not_suppress_ready_work(self):
        self.config.roles["worker"] = dataclasses.replace(self.config.roles["worker"], on_change=True)
        def dispose(ctx, *_):
            for row in self.project.work_items.page_ready(role_name="worker")["items"]:
                self.project.work_items.transition(row["id"], expected_rev=row["rev"], actor="worker",
                                                   status="dropped", reason="Handled test candidate")
        driver = ScriptDriver(dispose)
        engine = Engine(self.config, driver=driver)
        engine.run(self.project, "worker")  # Mark code observed, then keep it unchanged.
        for outcome in ("done", "wait", "continue"):
            for event_trigger in (False, True):
                self.parked(outcome)
                self.item(f"dispatch-{outcome}-{event_trigger}")
                result = engine.run(self.project, "worker", event_trigger=event_trigger)
                self.assertEqual(result["status"], "completed")
                context = driver.calls[-1][0]
                self.assertEqual(read_json(context.run_dir / "started.json")["admission"], "ready_work")
                self.assertEqual(json.loads(driver.calls[-1][1])["ready_work"]["total"], 1)

    def test_read_only_admission_is_unchanged(self):
        self.item("writer-work")
        engine = Engine(self.config, driver=ScriptDriver())
        self.assertEqual(engine.run(self.project, "reviewer")["status"], "completed")
        self.assertEqual(engine.run(self.project, "reviewer")["skipped"], "unchanged")
        self.assertEqual(engine.run(self.project, "reviewer", event_trigger=True)["skipped"], "no-event")
        snapshot = self.parked("done")
        with patch.object(self.project.work_items, "page_ready", side_effect=AssertionError("read role")):
            self.assertFalse(should_run(self.project, snapshot, role_name="reviewer"))

    def test_role_filter_precedes_ready_page_selection_and_counting(self):
        # An earlier other-holder row must not hide this role's later work.
        other = self.item("other", "doing")
        own = self.item("own")
        self.project.work_items.transition(own["id"], expected_rev=1,
                                           status="doing", actor="reviewer")
        page = self.project.work_items.page_ready(limit=1, role_name="reviewer")
        self.assertEqual([row["id"] for row in page["items"]], [own["id"]])
        self.assertEqual((page["total"], page["overflow_count"]), (1, 0))
        self.project.work_items.transition(own["id"], expected_rev=2, status="blocked",
            actor="reviewer", wait={"kind": "deadline", "at": "2000-01-01T00:00:00+00:00"})
        opened = self.item("unheld")
        page = self.project.work_items.page_ready(limit=1, role_name="reviewer")
        self.assertEqual(page["total"], 2)
        self.assertEqual(page["overflow_count"], 1)
        self.assertNotEqual(page["items"][0]["id"], other["id"])
        self.assertEqual(self.project.work_items.page_ready()["total"], 3)
        self.assertEqual(self.project.work_items.get(own["id"])["rev"], 3)
        with self.assertRaises(Denied):
            self.project.work_items.page_ready(role_name="../invalid")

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
            self.item(f"blocked-{index}", "blocked", wait=_external_wait(self.project))
        with patch("mizu.work_items.now", return_value="2026-01-01T01:00:00+01:00"):
            ready = [self.item(f"ready-{index}") for index in range(3)]
        ctx = self.context()
        ctx.config = dataclasses.replace(self.config, limits=dataclasses.replace(
            self.config.limits, work_items_prompt=2))
        stamp = dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc).timestamp()
        with patch("mizu.runtime.time.time", return_value=stamp + 42.9):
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
                "capacity_in_use": 0, "capacity_limit": 1, "held_pending_waits": 0})

    def test_prompt_age_is_safe_for_future_missing_invalid_and_extreme_times(self):
        cases = [("2026-01-01T00:00:00+00:00", 0, 0),
                 (None, 0, None), ("bad", 0, None), ("2026-01-01T00:00:00", 0, None),
                 ("0001-01-01T00:00:00+00:00", 0, MAX_READY_WORK_AGE_SECONDS),
                 ("1970-01-01T00:00:00+00:00", float("nan"), None),
                 ("1970-01-01T00:00:00+00:00", float("inf"), None)]
        for updated_at, clock, expected in cases:
            with self.subTest(updated_at=updated_at, clock=clock):
                self.assertEqual(_ready_work_age(updated_at, clock), expected)

    def test_ready_work_preserves_configured_daemon_cooldown(self):
        self.item("always-ready")
        self.parked("wait")
        event = Event()
        ticks = [1000.0]
        starts = []
        waits = []
        def wait(seconds):
            waits.append(seconds)
            ticks[0] += seconds
            if len(waits) >= 12:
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
        # With no idle re-evaluation, each pass waits to the exact configured
        # cooldown and dispatches: spacing stays at 100s, never faster.
        self.assertEqual(starts, [1000 + 100 * i for i in range(12)])
        self.assertEqual(waits, [100] * 12)

    def test_wait_accepts_ready_work_by_default(self):
        self.item("default-ready")
        ctx = self.context()
        self.assertEqual(
            ctx._op_finish({"outcome": "wait", "summary": "Ready work remains",
                            "state": "Waiting for the next wake"}), {"sealed": True})
        self.assertIs(ctx.finish_ready_work, True)

    def test_wait_acceptance_is_independent_of_waiting_parking(self):
        raw = self.file.read_text().replace("poll_enabled = false", "poll_enabled = true", 1)
        raw = raw.replace("command = []", 'command = ["adapter"]', 1)
        self.file.write_text(raw + "\n[limits.outcome_effects]\naccepts_ready = []\n")
        self.config = load(self.file)
        self.project.config = self.config
        self.project.work_items.vcs = self.config.vcs
        publication = Publication(self.project.root, "a" * 40, "c" * 64, "published", "push",
                                  projection=public_source_identity({}))
        intent, _ = publication.prepare("approval", "run")
        publication.mark_dispatch()
        receipt = publication.complete(intent, "b" * 40)
        self.item("ci-held", "blocked", {"kind": "ci",
                                         "publication_id": receipt["publication_id"],
                                         "checks": ["unit"]})
        open_item = self.item("open-at-finish")
        page = self.project.work_items.page_ready(role_name="worker")
        self.assertEqual([row["id"] for row in page["items"]], [open_item["id"]])
        ctx = self.context()
        with self.assertRaises(Denied) as caught:
            ctx._op_finish({"outcome": "wait", "summary": "CI is still running",
                            "state": "Waiting on CI and one open item"})
        message = str(caught.exception)
        self.assertIn("1 ready item(s)", message)
        self.assertIn(open_item["id"], message)
        self.assertIn("Ready work is present and outcome 'wait' does not accept ready work", message)
        self.assertNotIn("Next-step handoff unavailable:", message)
        # wait still parks through `waiting`; only ready acceptance was removed.
        self.assertIn("wait=[progress, no_progress, idle, waiting, ready_check]", message)
        self.assertIsNone(ctx.finished)
        self.project.work_items.transition(
            open_item["id"], expected_rev=1, status="blocked", actor="worker",
            wait={"kind": "deadline", "at": "2099-01-01T00:00:00+00:00"})
        ctx = self.context()
        self.assertEqual(
            ctx._op_finish({"outcome": "wait", "summary": "CI is still running",
                            "state": "Waiting on CI"}), {"sealed": True})
        self.assertEqual(ctx.finished["outcome"], "wait")

    def test_ci_wait_removes_doing_item_from_ready_page(self):
        """A refused wait names the ci wait that releases its ready item."""
        raw = self.file.read_text().replace("poll_enabled = false", "poll_enabled = true", 1)
        raw = raw.replace("command = []", 'command = ["adapter"]', 1)
        raw = raw.replace('"work_items_transition", "work_order", "finish"]',
                          '"work_items_transition", "work_order", "vcs_read", "finish"]', 1)
        self.file.write_text(raw + "\n[limits.outcome_effects]\naccepts_ready = []\n")
        self.config = load(self.file)
        self.project.config = self.config
        self.project.work_items.vcs = self.config.vcs
        publication = Publication(self.project.root, "a" * 40, "c" * 64, "published", "push",
                                  projection=public_source_identity({}))
        intent, _ = publication.prepare("approval", "run")
        publication.mark_dispatch()
        receipt = publication.complete(intent, "b" * 40)
        # A doing item with no wait is ready, so a wait finish cannot park.
        item = self.item("doing-no-wait")
        self.project.work_items.transition(item["id"], expected_rev=1,
                                           status="doing", actor="worker")
        page = self.project.work_items.page_ready(role_name="worker")
        self.assertEqual([row["id"] for row in page["items"]], [item["id"]])
        ctx = self.context()
        with self.assertRaises(Denied) as caught:
            ctx._op_finish({"outcome": "wait", "summary": "CI is still running",
                            "state": "Waiting on CI and one doing item"})
        message = str(caught.exception)
        self.assertIn(item["id"], message)
        self.assertIn("Ready work is present and outcome 'wait' does not accept ready work", message)
        self.assertIn("a ci wait on the item removes it from the ready page", message)
        for kind in ("deadline", "code_change", "object_resolved", "ci",
                     "publication_ci", "proposal_merged"):
            self.assertIn(kind, message)
        self.assertNotIn("Next-step handoff unavailable:", message)
        self.assertIsNone(ctx.finished)
        # Registering that ci wait takes the item off the ready page; the same
        # wait finish now succeeds without polling for a check in next_step.
        self.project.work_items.transition(
            item["id"], expected_rev=2, status="blocked", actor="worker",
            wait={"kind": "ci", "publication_id": receipt["publication_id"],
                  "checks": ["unit"]})
        page = self.project.work_items.page_ready(role_name="worker")
        self.assertNotIn(item["id"], [row["id"] for row in page["items"]])
        ctx = self.context()
        self.assertEqual(
            ctx._op_finish({"outcome": "wait", "summary": "CI is still running",
                            "state": "Waiting on CI"}), {"sealed": True})
        self.assertEqual(ctx.finished["outcome"], "wait")
        self.assertFalse(ctx.finish_ready_work)

class SatisfiedWorkWaitTests(Fixture):
    item = ReadyWorkTests.item
    parked = ReadyWorkTests.parked

    def test_expired_deadline_wakes_and_preserves_blocked_revision(self):
        self.parked('done')
        original = self.item('expired', 'blocked', {'kind': 'deadline', 'at': '2000-01-01T00:00:00+00:00'})
        before = self.project.work_items.get(original['id'])
        page = self.project.work_items.page_ready(limit=1)
        self.assertEqual(page['total'], 1)
        self.assertEqual(page['items'][0]['status'], 'blocked')
        self.assertTrue(should_run(self.project, self.project.snapshots.get(), role_name='worker'))
        self.assertEqual(self.project.work_items.get(original['id']), before)
        ready = json.loads(prompt_for(self.context()))['ready_work']['items'][0]
        self.assertTrue(ready['wait_satisfied'])
        self.assertEqual(ready['wait']['kind'], 'deadline')

    def test_unexpired_block_stays_out_of_ready_page(self):
        self.item('future', 'blocked', _external_wait(self.project))
        self.assertEqual(self.project.work_items.page_ready()['total'], 0)

    def test_holder_only_code_wait_is_ready_until_published_change_makes_it_due(self):
        self.parked('done')
        item = self.item('code', 'blocked', {'kind': 'code_change'})
        # A holder-only code wait has no external wake: it reads as ordinary
        # held-open ready work from the start, while the ledger stays blocked.
        page = self.project.work_items.page_ready()
        self.assertEqual(page['total'], 1)
        self.assertEqual(page['items'][0]['status'], 'open')
        self.assertEqual(self.project.work_items.get(item['id'])['status'], 'blocked')
        (self.project.workspace / 'changed.txt').write_text('changed\n')
        self.parked('done')
        # A published code change satisfies the registered wait: the item is
        # now genuinely due-blocked work awaiting its holder's transition.
        page = self.project.work_items.page_ready()
        self.assertEqual(page['total'], 1)
        self.assertEqual(page['items'][0]['status'], 'blocked')
        self.assertEqual(page['items'][0]['wait_liveness']['state'], 'due')


class ReadyProjectionTests(Fixture):
    item = ReadyWorkTests.item

    def exact(self, **kwargs):
        # The unsupported-identity path retains the original live replay.
        with patch.object(work_items_module, "IS_WINDOWS", True):
            return self.project.work_items.page_ready(**kwargs)

    @unittest.skipIf(os.name == "nt", "POSIX metadata cache")
    def test_next_call_sees_other_store_appends_new_items_and_corruption(self):
        store = self.project.work_items
        item = self.item("existing")
        other = work_items_module.WorkItems(store.root, store.snapshots, store._ledger)
        before = store.page_ready()
        other.transition(item["id"], expected_rev=1, actor="worker", status="blocked",
                         wait=_external_wait(self.project))
        self.assertEqual(store.page_ready()["total"], 0)
        other.transition(item["id"], expected_rev=2, actor="worker", status="open")
        self.assertEqual(store.page_ready()["signature"], before["signature"])
        added = other.create(idempotency_key="other-store", title="New", actor="worker")["record"]["work_item"]
        page = store.page_ready()
        self.assertEqual(page["total"], 2)
        self.assertIn(added["id"], [row["id"] for row in page["items"]])
        # A terminal row is still scanned, and its old revisions still matter.
        other.transition(item["id"], expected_rev=3, actor="worker", status="dropped", reason="Settled")
        terminal = store.page_ready(limit=1)
        self.assertEqual(terminal["total"], 1)
        self.assertEqual([row["id"] for row in terminal["items"]], [added["id"]])
        self.assertNotEqual(terminal["signature"], page["signature"])
        path = store.root / "work-items" / item["id"] / "2.json"
        record = read_json(path)
        write_json(path, {**record, "rev": 9})
        with self.assertRaises(Denied):
            store.page_ready(limit=1)

class ReadySetChangeTests(Fixture):
    item = ReadyWorkTests.item
    parked = ReadyWorkTests.parked

    def engine(self, callback=None):
        self.config.roles['worker'] = dataclasses.replace(self.config.roles['worker'], on_change=True)
        return Engine(self.config, driver=ScriptDriver(callback))

    def signature(self, role='worker', limit=1):
        return self.project.work_items.page_ready(limit=limit, role_name=role)['signature']

    def delivered_ready_base(self):
        """A historical parked snapshot: new writers cannot park with ready work."""
        current = self.project.snapshots.get()
        progress = {"schema": 3, "signals": {name: False for name in PROGRESS_SIGNALS},
                    "selected": list(self.config.limits.progress_signals), "role": "worker",
                    "has_progress": False, "no_progress_count": 0,
                    "obligations_digest": "0" * 64, "recorded_at": now(),
                    "ready_work": True, "ready_work_signature": self.signature()}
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
        due = stamp + self.config.limits.writer_no_progress_backoff_seconds + 1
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
        self.delivered_ready_base()
        original = self.project.work_items.page_ready(limit=1, role_name='worker')
        old_signature = self.signature()
        self.project.work_items.transition(items[-1]['id'], expected_rev=1, actor='worker',
                                           status='dropped', reason='Replaced candidate')
        self.item('replacement')
        page = self.project.work_items.page_ready(limit=1, role_name='worker')
        self.assertEqual(page['total'], original['total'])
        self.assertEqual(page['items'][0]['id'], original['items'][0]['id'])
        self.assertNotEqual(self.signature(), old_signature)
        self.assertTrue(should_run(self.project, self.project.snapshots.get(), role_name='worker'))
        self.assertNotIn('skip', engine._dispatch_state(
            self.project, 'worker', self.config.roles['worker'], event_trigger=True))
        self.delivered_ready_base()
        extra = self.item('addition')
        self.assertTrue(should_run(self.project, self.project.snapshots.get(), role_name='worker'))
        self.assertNotIn('skip', engine._dispatch_state(
            self.project, 'worker', self.config.roles['worker'], event_trigger=False))
        self.delivered_ready_base()
        self.project.work_items.transition(extra['id'], expected_rev=1, actor='worker',
                                           status='dropped', reason='Removed candidate')
        self.assertTrue(should_run(self.project, self.project.snapshots.get(), role_name='worker'))
        self.assertNotIn('skip', engine._dispatch_state(
            self.project, 'worker', self.config.roles['worker'], event_trigger=True))
        self.delivered_ready_base()
        self.assertFalse(should_run(self.project, self.project.snapshots.get(), role_name='worker'))

    def test_removal_to_empty_wakes_once(self):
        item = self.item('last')
        engine = self.engine()
        self.delivered_ready_base()
        self.project.work_items.transition(item['id'], expected_rev=1, actor='worker',
                                           status='blocked', reason='Needs reassessment',
                                           wait=_external_wait(self.project))
        self.assertTrue(should_run(self.project, self.project.snapshots.get(), role_name='worker'))
        engine.run(self.project, 'worker', event_trigger=True)
        self.assertFalse(should_run(self.project, self.project.snapshots.get(), role_name='worker'))
        self.assertEqual(engine.run(self.project, 'worker', event_trigger=True)['skipped'], 'no-event')

    def test_new_ready_item_during_unit_is_not_consumed_at_finish(self):
        self.item('offered')
        before = self.signature()
        def arrive_and_handoff(ctx, *_):
            self.item('arrived-during-run')
            (ctx.workspace / 'progress.py').write_text('VALUE = 1\n')
            ctx.handle('finish', {'outcome': 'continue', 'summary': 'New work arrived',
                                  "next_step": 'Handle newly arrived work', 'state': 'Now: changed code.\nNext: Handle newly arrived work'})
        engine = self.engine(arrive_and_handoff)
        engine.run(self.project, 'worker')
        snapshot = self.project.snapshots.get()
        self.assertEqual(snapshot['progress']['ready_work_signature'], before)
        self.assertNotEqual(before, self.signature())
        self.assertTrue(snapshot['progress']['ready_work'])
        self.assertTrue(should_run(self.project, snapshot, role_name='worker'))
        self.assertNotIn('skip', engine._dispatch_state(
            self.project, 'worker', self.config.roles['worker'], event_trigger=True))
        self.delivered_ready_base()
        self.assertFalse(should_run(self.project, self.project.snapshots.get(), role_name='worker'))

    def test_blocked_wait_satisfaction_changes_membership_without_transition(self):
        blocked = self.item('waiting', 'blocked', _external_wait(self.project))
        engine = self.engine()
        engine.run(self.project, 'worker')
        snapshot = self.project.snapshots.get()
        self.assertFalse(should_run(self.project, snapshot, role_name='worker'))
        # Controlled wait fact, no clock sleeps or ledger transition.
        with patch('mizu.work_items.liveness', return_value={
                'state': 'due', 'reason': 'condition_met', 'wait_kind': 'deadline'}):
            self.assertTrue(should_run(self.project, snapshot, role_name='worker'))
            self.assertNotIn('skip', engine._dispatch_state(
                self.project, 'worker', self.config.roles['worker'], event_trigger=True))
            self.delivered_ready_base()
            self.assertFalse(should_run(self.project, self.project.snapshots.get(), role_name='worker'))
        self.assertEqual(self.project.work_items.get(blocked['id'])['rev'], 2)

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

    def test_legacy_migration_empty_and_nonempty(self):
        from mizu.runtime import _ready_work_changed
        role = self.config.roles['worker']
        base = self.parked('wait')
        v1 = base['progress']
        v2 = {**v1, 'schema': 2, 'ready_work': False}
        for progress in (None, v1, v2):
            record = {**base, 'progress': progress}
            self.assertFalse(_ready_work_changed(self.project, record, role))
        self.item('new-to-legacy')
        for progress in (None, v1, v2):
            self.assertTrue(_ready_work_changed(self.project, {**base, 'progress': progress}, role))
        self.engine()
        snapshot = self.delivered_ready_base()
        self.assertEqual(snapshot['progress']['schema'], 3)
        self.assertFalse(_ready_work_changed(self.project, snapshot, role))
        # Invalid evidence closes, never reinterpreted as permissive legacy.
        for bad in ({}, {**snapshot['progress'], 'ready_work_signature': 'bad'}):
            self.assertFalse(_ready_work_changed(self.project, {'progress': bad}, role))

    def test_signature_schema_validation_and_projection(self):
        from mizu.snapshot import progress_projection, validate_progress
        self.engine().run(self.project, 'worker')
        progress = self.project.snapshots.get()['progress']
        self.assertEqual(progress_projection(progress)['ready_work_signature'], self.signature())
        self.assertEqual(progress_projection(progress)['wait_resolution_tokens'], [])
        for tokens in (['bad'], ['wi_' + 'a' * 32 + ':0'],
                       ['wi_' + 'a' * 32 + ':257'], ['wi_' + 'a' * 32 + ':1'] * 2,
                       [f'wi_{index:032x}:1' for index in range(201)]):
            with self.subTest(tokens=len(tokens)), self.assertRaises(Denied):
                validate_progress({**progress, 'wait_resolution_tokens': tokens})
        for bad in ('', 'a' * 65, 'A' * 64, 1, [], {}):
            with self.subTest(bad=bad), self.assertRaises(Denied):
                validate_progress({**progress, 'ready_work_signature': bad})
        validate_progress({**progress, 'ready_work_signature': None})
        with self.assertRaises(Denied):
            validate_progress({k: v for k, v in progress.items() if k != 'ready_work_signature'})

    def test_historical_no_progress_continuations_never_self_admit_for_ready_work(self):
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
            ctx.handle('finish', {'outcome': 'continue', 'summary': 'No selected progress',
                                  "next_step": 'Reassess eligible work', 'state': 'Observed only\nNext: Reassess eligible work'})
        engine = self.engine(finish)
        engine.run(self.project, 'worker')
        snapshot = self.project.snapshots.get()
        stamp = dt.datetime.fromisoformat(snapshot['progress']['recorded_at']).timestamp()
        self.assertEqual(self.project.work_items.page_ready(limit=1)['total'], 1)
        self.assertEqual(self.project.work_items.page_ready(limit=1, role_name='worker')['total'], 0)
        with patch('mizu.runtime.time.time', return_value=stamp + 301):
            self.assertFalse(should_run(self.project, snapshot, role_name='worker'))
            calls = len(engine.driver.calls)
            self.assertEqual(engine.run(self.project, 'worker')['skipped'], 'unchanged')
            self.assertEqual(engine.run(self.project, 'worker', event_trigger=True)['skipped'], 'no-event')
            self.assertEqual(len(engine.driver.calls), calls)

    def test_progress_driven_next_handoff_remains_immediate(self):
        self.item('progress-driven-work')
        self.config = dataclasses.replace(self.config, limits=dataclasses.replace(
            self.config.limits, writer_no_progress_backoff_seconds=600))
        self.project.config = self.config
        base = self.delivered_ready_base()
        def finish(ctx, *_):
            (ctx.workspace / 'progress.py').write_text('VALUE = 1\n')
            ctx.handle('finish', {'outcome': 'continue', 'summary': 'Made progress',
                                  "next_step": 'Inspect the test result', 'state': base['state'].replace(
                                      'Reassess the task', 'Run the focused test')})
        Engine(self.config, driver=ScriptDriver(finish)).run(self.project, 'worker')
        snapshot = self.project.snapshots.get()
        self.assertTrue(snapshot['progress']['signals']['code'])
        self.assertTrue(should_run(self.project, snapshot,
                                   current_time=dt.datetime.fromisoformat(
                                       snapshot['progress']['recorded_at']).timestamp() + 1,
                                   role_name='worker'))

    def test_observer_records_offered_signature_not_work_arriving_during_run(self):
        role = self.config.roles['reviewer']
        self.config.roles['reviewer'] = dataclasses.replace(
            role, capabilities=(*role.capabilities, 'work_items_transition'))
        before = self.signature('reviewer')
        engine = Engine(self.config, driver=ScriptDriver(lambda *_: self.item('observer-new')))
        engine.run(self.project, 'reviewer')
        cursor = read_json(self.project.root / 'observed' / 'reviewer.json')
        self.assertEqual(cursor['progress']['ready_work_signature'], before)
        snapshot = self.project.snapshots.get()
        self.assertTrue(should_run(self.project, snapshot, role_name='reviewer'))
        engine.driver = ScriptDriver()
        self.assertEqual(engine.run(self.project, 'reviewer', event_trigger=True)['status'], 'completed')
        self.assertFalse(should_run(self.project, snapshot, role_name='reviewer'))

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
                                             ready_only=True, role_name='worker')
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
